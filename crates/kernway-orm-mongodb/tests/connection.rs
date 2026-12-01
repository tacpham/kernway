//! Connecting: authentication mechanisms, TLS and X.509, compression, the
//! Unix socket, timeouts, server selection errors, `mongodb+srv://` (against
//! an in-process DNS server), and host names resolved off the reactor.

mod common;
use common::{block, env};
use kernway_orm_mongodb::conn::Connection;
use kernway_orm_mongodb::*;
use std::time::{Duration, Instant};

fn with_creds(url: &str, creds: &str) -> String {
    url.replacen("kernway:kernway_pw", creds, 1)
}

async fn whoami(c: &Client) -> String {
    let r = c.run_command("admin", doc! { "connectionStatus" => 1 }).await.unwrap();
    let users = r.get_document("authInfo").and_then(|a| a.get_array("authenticatedUsers")).cloned().unwrap_or_default();
    users.first().and_then(|u| u.as_document()?.get_str("user").map(String::from)).unwrap_or_default()
}

#[test]
fn scram_mechanisms_and_wrong_passwords() {
    let Some(url) = env("KERNWAY_MONGO_URL") else { return };
    block(async move {
        for (creds, mech, user) in [
            ("kernway:kernway_pw", "", "kernway"),                          // negotiated: SCRAM-SHA-256, speculative
            ("kernway:kernway_pw", "&authMechanism=SCRAM-SHA-1", "kernway"),
            ("kw_sha1:sha1_pw", "", "kw_sha1"),                           // negotiated down to SHA-1
            ("kw_sha256:sha256_pw", "&authMechanism=SCRAM-SHA-256", "kw_sha256"),
            ("kw%3Asha256:x", "", ""),                                      // (no such user: below)
        ] {
            if user.is_empty() {
                continue;
            }
            let c = Client::connect(&format!("{}{mech}", with_creds(&url, creds))).await.unwrap();
            assert_eq!(whoami(&c).await, user, "{creds}{mech}");
        }
        for (creds, mech) in [("kernway:nope", ""), ("kw_sha1:nope", ""), ("kw_sha256:sha256_pw", "&authMechanism=SCRAM-SHA-1"), ("nobody:x", "")] {
            let o = ClientOptions::parse(&format!("{}{mech}", with_creds(&url, creds))).unwrap();
            let err = Connection::connect_for_test(&o).await.err().unwrap_or_else(|| panic!("{creds}{mech} accepted"));
            assert_eq!(err.kind, ErrorKind::Auth, "{creds}{mech}: {err}");
        }
        // The client surfaces an auth failure on the first operation, clearly.
        let c = Client::connect(&with_creds(&url, "kernway:nope")).await.unwrap();
        let err = c.database("x").collection::<Document>("y").count_documents(doc! {}).await.unwrap_err();
        assert!(err.to_string().contains("Authentication failed"), "{err}");
    });
}

/// Percent-encode a URL user-info component.
fn pct(s: &str) -> String {
    s.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-._~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
}

#[test]
fn scram_sha256_passwords_are_saslprepped() {
    let Some(url) = env("KERNWAY_MONGO_URL") else { return };
    block(async move {
        // The server stores the SASLprep form: the soft hyphen vanishes,
        // U+2168 is "IX", the Vietnamese letter may come composed or not.
        let admin = Client::connect(&url).await.unwrap();
        let _ = admin.run_command("admin", doc! { "dropUser" => "kw_prep" }).await;
        admin
            .run_command(
                "admin",
                doc! { "createUser" => "kw_prep", "pwd" => "pw\u{AD}\u{2168}-kh\u{1EA9}u", "roles" => Vec::<Bson>::new(), "mechanisms" => vec![Bson::from("SCRAM-SHA-256")] },
            )
            .await
            .unwrap();
        for pw in ["pw\u{AD}\u{2168}-kh\u{1EA9}u", "pwIX-kh\u{1EA9}u", "pw\u{2168}-kha\u{302}\u{309}u"] {
            let o = ClientOptions::parse(&with_creds(&url, &format!("kw_prep:{}", pct(pw)))).unwrap();
            Connection::connect_for_test(&o).await.unwrap_or_else(|err| panic!("{pw:?}: {err}"));
        }
        for pw in ["pwIX-khau", "pw-\u{1F600}"] {
            let o = ClientOptions::parse(&with_creds(&url, &format!("kw_prep:{}", pct(pw)))).unwrap();
            let err = Connection::connect_for_test(&o).await.err().unwrap_or_else(|| panic!("{pw:?} accepted"));
            assert_eq!(err.kind, ErrorKind::Auth, "{pw:?}: {err}");
        }
        // No SASLprep form (an emoji is unassigned in Unicode 3.2): refused
        // before anything is sent.
        let o = ClientOptions::parse(&with_creds(&url, &format!("kw_prep:{}", pct("pw-\u{1F600}")))).unwrap();
        let err = Connection::connect_for_test(&o).await.err().unwrap();
        assert!(err.to_string().contains("SASLprep"), "{err}");
        admin.run_command("admin", doc! { "dropUser" => "kw_prep" }).await.unwrap();
    });
}

#[test]
fn compression_is_negotiated_and_used() {
    let Some(url) = env("KERNWAY_MONGO_URL") else { return };
    block(async move {
        for (opt, want) in [("&compressors=snappy", Some(Compressor::Snappy)), ("&compressors=zlib&zlibCompressionLevel=9", Some(Compressor::Zlib(9))), ("", None)] {
            let o = ClientOptions::parse(&format!("{url}{opt}")).unwrap();
            let mut conn = Connection::connect_for_test(&o).await.unwrap();
            assert_eq!(conn.compressor(), want, "{opt}");
            // A large, compressible document both ways.
            let big = "x".repeat(4 << 20);
            let r = conn.command("admin", doc! { "ping" => 1, "comment" => big.clone() }).await.unwrap();
            assert_eq!(r.get_i64("ok"), Some(1));
            let c = Client::connect(&format!("{url}{opt}")).await.unwrap();
            let coll = c.database("kernway_test").collection::<Document>(&common::unique("compress"));
            coll.insert_one(&doc! { "_id" => 1, "s" => big.clone() }).await.unwrap();
            let got = coll.find_one(doc! { "_id" => 1 }, FindOptions::default()).await.unwrap().unwrap();
            assert_eq!(got.get_str("s").map(str::len), Some(big.len()));
            coll.drop().await.unwrap();
        }
    });
}

#[test]
fn tls_certificates_and_x509() {
    let Some(dir) = env("KERNWAY_MONGO_TLS_DIR") else { return };
    block(async move {
        let ca = format!("{dir}/ca.pem");
        let client_pem = format!("{dir}/client.pem");
        let x509 = format!("mongodb://localhost:27101/?tls=true&tlsCAFile={ca}&tlsCertificateKeyFile={client_pem}&authMechanism=MONGODB-X509&directConnection=true");
        let c = Client::connect(&x509).await.unwrap();
        let who = whoami(&c).await;
        assert!(who.contains("CN=kw_x509"), "authenticated by the certificate: {who:?}");
        // SCRAM over TLS.
        let scram = format!("mongodb://root:root_pw@localhost:27101/?tls=true&tlsCAFile={ca}&directConnection=true");
        let o = ClientOptions::parse(&scram).unwrap();
        let conn = Connection::connect_for_test(&o).await.unwrap();
        assert!(conn.is_tls());
        // The server certificate names localhost only.
        let wrong_name = format!("mongodb://root:root_pw@127.0.0.1:27101/?tls=true&tlsCAFile={ca}&directConnection=true");
        let err = Connection::connect_for_test(&ClientOptions::parse(&wrong_name).unwrap()).await.err().unwrap();
        assert!(err.to_string().contains("TLS"), "{err}");
        let lenient = format!("{wrong_name}&tlsAllowInvalidHostnames=true");
        assert!(Connection::connect_for_test(&ClientOptions::parse(&lenient).unwrap()).await.is_ok());
        // Without our CA the chain does not verify; tlsInsecure accepts anything.
        let no_ca = "mongodb://root:root_pw@localhost:27101/?tls=true&directConnection=true";
        assert!(Connection::connect_for_test(&ClientOptions::parse(no_ca).unwrap()).await.is_err());
        assert!(Connection::connect_for_test(&ClientOptions::parse(&format!("{no_ca}&tlsInsecure=true")).unwrap()).await.is_ok());
        // Plaintext against a TLS-only server fails, without hanging.
        let started = Instant::now();
        let plain = "mongodb://root:root_pw@localhost:27101/?directConnection=true&connectTimeoutMS=3000";
        assert!(Connection::connect_for_test(&ClientOptions::parse(plain).unwrap()).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(10));
        // A missing CA file is a clear configuration error.
        let err = Client::connect("mongodb://localhost:27101/?tls=true&tlsCAFile=/no/such/ca.pem").await.err().unwrap();
        assert!(err.to_string().contains("tlsCAFile"), "{err}");
    });
}

#[test]
fn unix_domain_socket() {
    if cfg!(windows) {
        eprintln!("n/a: no Unix-domain sockets on Windows");
        return;
    }
    let Some(sock) = env("KERNWAY_MONGO_SOCKET") else { return };
    block(async move {
        let url = format!("mongodb://kernway:kernway_pw@{}/?authSource=admin", sock.replace('/', "%2F"));
        let c = Client::connect(&url).await.unwrap();
        assert_eq!(whoami(&c).await, "kernway");
        assert!(matches!(c.topology().servers.keys().next(), Some(Address::Unix(_))));
    });
}

#[test]
fn timeouts_and_selection_errors_are_bounded() {
    block(async move {
        // Nothing listens: selection gives up after serverSelectionTimeoutMS,
        // naming the server and why.
        let c = Client::connect("mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=800&connectTimeoutMS=500").await.unwrap();
        let started = Instant::now();
        let err = c.ping().await.unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
        assert_eq!(err.kind, ErrorKind::ServerSelection);
        assert!(err.to_string().contains("127.0.0.1:1"), "{err}");
        // An address that never answers: the connect timeout bounds it.
        let o = ClientOptions::parse("mongodb://10.255.255.1:27017/?connectTimeoutMS=700").unwrap();
        let started = Instant::now();
        assert!(Connection::connect_for_test(&o).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
    });
}

#[test]
fn host_names_resolve_off_the_reactor() {
    let Some(url) = env("KERNWAY_MONGO_URL") else { return };
    block(async move {
        let ticks = std::rc::Rc::new(std::cell::Cell::new(0));
        let t = ticks.clone();
        rt_core::spawn(async move {
            for _ in 0..5 {
                rt_core::sleep(Duration::from_millis(1)).await;
                t.set(t.get() + 1);
            }
        });
        let c = Client::connect(&url.replace("127.0.0.1", "localhost")).await.unwrap();
        c.ping().await.unwrap();
        let started = Instant::now();
        while ticks.get() < 5 && started.elapsed() < Duration::from_secs(2) {
            rt_core::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(ticks.get(), 5);
        let c = Client::connect("mongodb://no-such-host.invalid/?serverSelectionTimeoutMS=2000").await.unwrap();
        let err = c.ping().await.unwrap_err();
        assert!(err.to_string().contains("no-such-host.invalid"), "{err}");
    });
}

#[test]
fn srv_connection_strings() {
    use common::fake_dns::{self, Answer};
    let _env = fake_dns::env_lock();
    block(async move {
        let port = fake_dns::start(
            [
                ("_mongodb._tcp.rs.kw.test", vec![Answer::Srv(vec![(27111, "a.kw.test"), (27112, "b.kw.test")])]),
                ("rs.kw.test", vec![Answer::Txt(vec![vec!["replicaSet=rs0&authSource=other"]])]),
                ("_mongodb._tcp.evil.kw.test", vec![Answer::Srv(vec![(27017, "mongo.attacker.example")])]),
                ("none.kw.test", vec![]),
            ]
            .into_iter()
            .collect(),
        );
        // The variable is read when the resolver is built; the test owns this process's env.
        unsafe { std::env::set_var("KERNWAY_DNS_SERVER", format!("127.0.0.1:{port}")) };
        let mut o = ClientOptions::parse("mongodb+srv://u:p@rs.kw.test/db?retryWrites=false").unwrap();
        o.resolve_srv().await.unwrap();
        assert_eq!(o.hosts, [Address::Tcp("a.kw.test".into(), 27111), Address::Tcp("b.kw.test".into(), 27112)]);
        assert_eq!(o.replica_set.as_deref(), Some("rs0"), "from TXT");
        assert_eq!(o.credential.as_ref().unwrap().source, "other", "authSource from TXT");
        assert!(o.tls.is_some(), "SRV implies TLS");
        let mut o = ClientOptions::parse("mongodb+srv://rs.kw.test/?srvMaxHosts=1&tls=false").unwrap();
        // srvMaxHosts with the TXT record's replicaSet is refused after the lookup.
        assert!(o.resolve_srv().await.is_err());
        // Targets must lie inside the SRV name's domain.
        let mut o = ClientOptions::parse("mongodb+srv://evil.kw.test/").unwrap();
        let err = o.resolve_srv().await.unwrap_err();
        assert!(err.to_string().contains("outside"), "{err}");
        // No records at all.
        let mut o = ClientOptions::parse("mongodb+srv://none.kw.test/").unwrap();
        assert!(o.resolve_srv().await.is_err());
        unsafe { std::env::remove_var("KERNWAY_DNS_SERVER") };
    });
}

/// The Initial DNS Seedlist Discovery spec's prose tests, against a stub DNS.
#[test]
fn seedlist_discovery_prose_tests() {
    use common::fake_dns::{self, Answer};
    let _env = fake_dns::env_lock();
    block(async move {
        let srv = |t: &'static str| vec![Answer::Srv(vec![(27017, t)])];
        let port = fake_dns::start(
            [
                ("_mongodb._tcp.localhost", srv("localhost.mongodb")),
                ("_mongodb._tcp.mongo.local", srv("test_1.evil.local")),
                ("_mongodb._tcp.blogs.mongodb.com", srv("blogs.evil.com")),
            ]
            .into_iter()
            .collect(),
        );
        unsafe { std::env::set_var("KERNWAY_DNS_SERVER", format!("127.0.0.1:{port}")) };
        // 1. Fewer than three parts are allowed before resolution.
        for uri in ["mongodb+srv://localhost", "mongodb+srv://mongo.local"] {
            assert!(ClientOptions::parse(uri).is_ok(), "{uri}");
        }
        // 2. A returned address outside the SRV's domain is refused.
        for uri in ["mongodb+srv://localhost", "mongodb+srv://mongo.local", "mongodb+srv://blogs.mongodb.com"] {
            let mut o = ClientOptions::parse(uri).unwrap();
            assert!(o.resolve_srv().await.is_err(), "{uri}");
        }
        // 5. srvHostValidator replaces the default verification: accepting all.
        let mut o = ClientOptions::parse("mongodb+srv://blogs.mongodb.com").unwrap();
        o.srv_host_validator = Some(SrvHostValidator::new(|_| true));
        o.resolve_srv().await.unwrap();
        assert_eq!(o.hosts, [Address::Tcp("blogs.evil.com".into(), 27017)]);
        // 6. …and rejecting a host the default verification would accept.
        unsafe { std::env::remove_var("KERNWAY_DNS_SERVER") };
        let port = fake_dns::start(
            [("_mongodb._tcp.blogs.mongodb.com", srv("cluster.mongodb.com")), ("_mongodb._tcp.mongo.local", srv("mongo.local"))].into_iter().collect(),
        );
        unsafe { std::env::set_var("KERNWAY_DNS_SERVER", format!("127.0.0.1:{port}")) };
        let mut o = ClientOptions::parse("mongodb+srv://blogs.mongodb.com").unwrap();
        o.resolve_srv().await.unwrap();
        o.srv_host_validator = Some(SrvHostValidator::new(|_| false));
        assert!(o.resolve_srv().await.is_err(), "the validator's no is final");
        // 5 (second case) and 3: an SRV name returned as itself.
        let mut o = ClientOptions::parse("mongodb+srv://mongo.local").unwrap();
        assert!(o.resolve_srv().await.is_err(), "identical to a two-part SRV name");
        let mut o = ClientOptions::parse("mongodb+srv://mongo.local").unwrap();
        o.srv_host_validator = Some(SrvHostValidator::new(|_| true));
        o.resolve_srv().await.unwrap();
        assert_eq!(o.hosts, [Address::Tcp("mongo.local".into(), 27017)]);
        // Both a validator and srvAllowedHostsSuffix: an error.
        let mut o = ClientOptions::parse("mongodb+srv://mongo.local/?srvAllowedHostsSuffix=mongo.local").unwrap();
        o.srv_host_validator = Some(SrvHostValidator::new(|_| true));
        assert!(o.resolve_srv().await.is_err());
        // A validator on a non-SRV connection string: an error.
        let mut o = ClientOptions::parse("mongodb://localhost").unwrap();
        o.srv_host_validator = Some(SrvHostValidator::new(|_| true));
        assert!(Client::with_options(o).await.is_err());
        unsafe { std::env::remove_var("KERNWAY_DNS_SERVER") };
    });
}

/// The SOCKS5 Support spec's prose tests: hello through a proxy requiring
/// username:p4ssw0rd and one requiring nothing, both mapping localhost:12345
/// to a replica set member (so reaching it proves the proxy was used), with
/// the options in the connection string and set in code; then the same over
/// TLS to the TLS server (mapped as localhost:12346).
#[test]
fn socks5_proxy_prose_tests() {
    use common::socks5_proxy;
    let (Some(rs), Some(tls_dir)) = (env("KERNWAY_MONGO_RS_URL"), env("KERNWAY_MONGO_TLS_DIR")) else { return };
    let hosts = rs.trim_start_matches("mongodb://").split(['/', '?']).next().unwrap().to_string();
    let member = hosts.split(',').next().unwrap().to_string();
    // The TLS server by its IPv4 address: native mongod binds 127.0.0.1 for
    // `localhost`, and on Windows a refused ::1 first costs ~2 s per attempt.
    let maps = vec![("localhost:12345".to_string(), member), ("localhost:12346".to_string(), "127.0.0.1:27101".to_string())];
    let auth = socks5_proxy::start(Some(("username", "p4ssw0rd")), maps.clone()).port;
    let open = socks5_proxy::start(None, maps).port;
    block(async move {
        let fast = "serverSelectionTimeoutMS=3000&connectTimeoutMS=3000";
        let ca = format!("{tls_dir}/ca.pem");
        let tls = format!("&tls=true&tlsCAFile={ca}");
        // (connection string, expected to succeed) — the spec's table.
        let mapped = "localhost:12345";
        let cases: Vec<(String, bool)> = vec![
            (format!("mongodb://{mapped}/?proxyHost=localhost&proxyPort={auth}&directConnection=true"), false),
            (format!("mongodb://{mapped}/?proxyHost=localhost&proxyPort={open}&directConnection=true"), true),
            (format!("mongodb://{hosts}/?proxyHost=localhost&proxyPort={auth}"), false),
            (format!("mongodb://{hosts}/?proxyHost=localhost&proxyPort={open}"), true),
            (format!("mongodb://{mapped}/?proxyHost=localhost&proxyPort={auth}&proxyUsername=nonexistentuser&proxyPassword=badauth&directConnection=true"), false),
            (format!("mongodb://{mapped}/?proxyHost=localhost&proxyPort={open}&proxyUsername=nonexistentuser&proxyPassword=badauth&directConnection=true"), true),
            (format!("mongodb://{hosts}/?proxyHost=localhost&proxyPort={open}&proxyUsername=nonexistentuser&proxyPassword=badauth"), true),
            (format!("mongodb://{mapped}/?proxyHost=localhost&proxyPort={auth}&proxyUsername=username&proxyPassword=p4ssw0rd&directConnection=true"), true),
            (format!("mongodb://{hosts}/?proxyHost=localhost&proxyPort={auth}&proxyUsername=username&proxyPassword=p4ssw0rd"), true),
        ];
        let tls_cases: Vec<(String, bool)> = vec![
            (format!("mongodb://localhost:12346/?proxyHost=localhost&proxyPort={auth}&directConnection=true{tls}"), false),
            (format!("mongodb://localhost:12346/?proxyHost=localhost&proxyPort={open}&directConnection=true{tls}"), true),
            (format!("mongodb://localhost:12346/?proxyHost=localhost&proxyPort={auth}&proxyUsername=username&proxyPassword=p4ssw0rd&directConnection=true{tls}"), true),
        ];
        for (uri, ok) in cases.into_iter().chain(tls_cases) {
            let uri = format!("{uri}&{fast}");
            // As a connection string, and as options set in code.
            let from_uri = ClientOptions::parse(&uri).unwrap_or_else(|e| panic!("valid: {uri}: {e}"));
            let mut in_code = ClientOptions::parse(&uri.replace("proxyHost=", "x_ph=").replace("proxyPort=", "x_pp=").replace("proxyUsername=", "x_pu=").replace("proxyPassword=", "x_pw=")).unwrap();
            in_code.proxy = from_uri.proxy.clone();
            assert!(in_code.proxy.is_some());
            for o in [from_uri, in_code] {
                let c = Client::with_options(o).await.unwrap();
                let seen = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
                let s = seen.clone();
                c.on_command(move |e| s.borrow_mut().push(format!("{:?}", e.context().address)));
                let r = c.run_command("admin", doc! { "hello" => 1 }).await;
                assert_eq!(r.is_ok(), ok, "{uri}: {r:?}");
                if ok {
                    // Events name the server, never the proxy.
                    let seen = seen.borrow();
                    assert!(!seen.is_empty() && seen.iter().all(|a| !a.contains(&format!(":{auth}")) && !a.contains(&format!(":{open}"))), "{seen:?}");
                }
                c.shutdown().await;
            }
        }
    });
}

/// Tasks spawned on this executor that are still alive.
fn live_tasks() -> usize {
    rt_core::try_handle().expect("inside the executor").task_count()
}

/// Wait up to `within` for the live task count to fall to `target`.
async fn tasks_fall_to(target: usize, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while live_tasks() > target {
        if Instant::now() >= deadline {
            return false;
        }
        rt_core::sleep(Duration::from_millis(1)).await;
    }
    true
}

/// A closed client leaves no monitor (and no monitor socket) behind: the monitors stop
/// at their next poll when the client is shut down or its last clone dropped — not
/// after the next heartbeat wait (50 ms polls) — so a thread that closes its client
/// and ends has nothing left to tear down.
#[test]
fn closing_a_client_stops_its_monitors_at_once() {
    let Some(url) = env("KERNWAY_MONGO_URL") else { return };
    block(async move {
        let before = live_tasks();
        // Dropping the last clone.
        let client = Client::connect(&url).await.unwrap();
        client.ping().await.unwrap();
        assert!(live_tasks() > before, "a monitor is running");
        drop(client);
        assert!(tasks_fall_to(before, Duration::from_millis(15)).await, "monitors still alive {} ms after drop", 15);
        // Explicit shutdown, with a clone still held.
        let client = Client::connect(&url).await.unwrap();
        let clone = client.clone();
        client.ping().await.unwrap();
        client.shutdown().await;
        assert!(tasks_fall_to(before, Duration::from_millis(15)).await, "monitors still alive after shutdown");
        drop(clone);
    });
}
