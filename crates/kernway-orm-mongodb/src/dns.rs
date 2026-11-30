//! `mongodb+srv://` — the Initial DNS Seedlist Discovery spec: the seed list
//! from the SRV records `_{srvServiceName}._tcp.{hostname}`, default options
//! from the TXT record, every returned host validated before any connection.
//! DNS itself is the shared `kernway-dns` resolver (UDP, TCP when truncated;
//! the system's name servers, or `KERNWAY_DNS_SERVER=host:port` for tests).

use crate::error::{Error, Result};
use crate::options::{Address, ClientOptions};
use kernway_dns::message::Record;

/// Single labels `srvAllowedHostsSuffix` may be (RFC 6761 / 6762 special-use
/// names and names reserved or commonly used privately), per the spec.
const SINGLE_LABEL_SUFFIXES: &[&str] = &["test", "localhost", "invalid", "example", "local", "internal", "corp", "home", "mail"];

/// The resolver, configured from the system (a blocking read: on the
/// blocking pool).
async fn resolver() -> Result<kernway_dns::Resolver> {
    rt_core::spawn_blocking(kernway_dns::Resolver::from_system).await.ok_or_else(|| Error::network("DNS: could not read the resolver configuration"))
}

fn dns_error(what: &str, e: kernway_dns::DnsError) -> Error {
    match e {
        kernway_dns::DnsError::NameNotFound => Error::config(format!("{what}: no such DNS name")),
        other => Error::network(format!("{what}: {other:?}")),
    }
}

/// Normalize a host name for comparison (spec "Querying DNS"): strip one
/// trailing `.`, convert each label to its A-label (Punycode) form, fold
/// ASCII case.
pub(crate) fn normalize_host(host: &str) -> Result<String> {
    let host = host.strip_suffix('.').unwrap_or(host);
    let mut labels = Vec::new();
    for label in host.split('.') {
        labels.push(if label.is_ascii() { label.to_ascii_lowercase() } else { format!("xn--{}", punycode(&label.to_lowercase())?) });
    }
    Ok(labels.join("."))
}

/// `srvAllowedHostsSuffix`, normalized and validated (spec, in order):
/// strip leading / trailing dots (empty → error), A-label, lowercase, at
/// least two labels unless a listed special-use single label, then a
/// leading `.`. (The optional Public Suffix List check is not done.)
pub(crate) fn allowed_hosts_suffix(v: &str) -> Result<String> {
    let stripped = v.trim_matches('.');
    if stripped.is_empty() {
        return Err(Error::config("srvAllowedHostsSuffix is empty"));
    }
    let s = normalize_host(stripped)?;
    if !s.contains('.') && !SINGLE_LABEL_SUFFIXES.contains(&s.as_str()) {
        return Err(Error::config(format!("srvAllowedHostsSuffix {v:?} is a top-level domain: it needs at least two labels")));
    }
    Ok(format!(".{s}"))
}

/// Whether `host` (normalized) may be used for the SRV name `name`.
fn check_host(o: &ClientOptions, name: &str, host: &str) -> Result<()> {
    if let Some(v) = &o.srv_host_validator {
        // The validator's verdict is the whole verdict.
        return if v.accepts(host) { Ok(()) } else { Err(Error::config(format!("SRV target {host} refused by srvHostValidator"))) };
    }
    if let Some(suffix) = &o.srv_allowed_hosts_suffix {
        return if host.ends_with(suffix.as_str()) { Ok(()) } else { Err(Error::config(format!("SRV target {host} does not end with {suffix}"))) };
    }
    // {domainname}: all but the first label of a name with 3+ parts, else the
    // whole name — and a target must end with "." + it, which for a 1–2 part
    // name also means one more level than the name itself.
    let domain = if name.split('.').count() >= 3 { name.split_once('.').map_or(name, |(_, d)| d) } else { name };
    if host.ends_with(&format!(".{domain}")) {
        Ok(())
    } else {
        Err(Error::config(format!("SRV target {host} is outside {domain}")))
    }
}

/// Replace the hosts (and merge the TXT options) of an SRV connection string.
pub(crate) async fn apply_srv(o: &mut ClientOptions, name: &str) -> Result<()> {
    o.check_combinations()?;
    let resolver = resolver().await?;
    o.hosts = srv_hosts_with(&resolver, o, name).await?;
    let txt = resolver.lookup_txt(name).await.or_else(|e| match e {
        // No TXT record is fine; the SRV records were found.
        kernway_dns::DnsError::NameNotFound | kernway_dns::DnsError::NoAddresses => Ok(Vec::new()),
        other => Err(dns_error(&format!("TXT {name}"), other)),
    })?;
    if txt.len() > 1 {
        return Err(Error::config(format!("{name} has more than one TXT record")));
    }
    if let Some(strings) = txt.first() {
        // A record's strings are one string, concatenated in order.
        let t = String::from_utf8(strings.concat()).map_err(|_| Error::config(format!("{name}: the TXT record is not UTF-8")))?;
        for pair in t.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').ok_or_else(|| Error::config(format!("TXT option {pair:?} has no value")))?;
            // Options in the connection string (or code) win over the TXT record.
            match k.to_ascii_lowercase().as_str() {
                "replicaset" => {
                    if o.replica_set.is_none() {
                        o.replica_set = Some(v.to_string());
                    }
                }
                "authsource" => {
                    if o.auth_source.is_none() {
                        o.auth_source = Some(v.to_string());
                        if let Some(c) = &mut o.credential {
                            c.source = v.to_string();
                        }
                    }
                }
                "loadbalanced" => match v {
                    "true" => o.load_balanced = true,
                    "false" => o.load_balanced = false,
                    _ => return Err(Error::config(format!("TXT option loadBalanced={v:?} is not true or false"))),
                },
                _ => return Err(Error::config(format!("TXT record option {k:?} is not allowed (only replicaSet, authSource, loadBalanced)"))),
            }
        }
    }
    o.check_combinations()
}

/// The hosts the SRV records of `name` name, validated (SRV polling uses it
/// too).
pub(crate) async fn srv_hosts(o: &ClientOptions, name: &str) -> Result<Vec<Address>> {
    srv_hosts_with(&resolver().await?, o, name).await
}

async fn srv_hosts_with(resolver: &kernway_dns::Resolver, o: &ClientOptions, name: &str) -> Result<Vec<Address>> {
    let name = normalize_host(name)?;
    let query = format!("_{}._tcp.{name}", o.srv_service_name);
    let records = resolver.lookup_srv(&query).await.map_err(|e| dns_error(&format!("SRV {query}"), e))?;
    let mut hosts = Vec::new();
    for r in records {
        // Priority and weight are ignored, as the spec asks.
        if let Record::Srv { target, port, .. } = r {
            let host = normalize_host(&target)?;
            check_host(o, &name, &host)?;
            let a = Address::Tcp(host, port);
            if !hosts.contains(&a) {
                hosts.push(a);
            }
        }
    }
    if hosts.is_empty() {
        return Err(Error::config(format!("no SRV records for {query}")));
    }
    if o.srv_max_hosts > 0 && hosts.len() > o.srv_max_hosts {
        // A random subset: Fisher–Yates, then the first srvMaxHosts.
        let mut rnd = vec![0u8; hosts.len() * 4];
        let _ = kernway_tls::fill_random(&mut rnd);
        for i in (1..hosts.len()).rev() {
            let r = u32::from_le_bytes([rnd[i * 4], rnd[i * 4 + 1], rnd[i * 4 + 2], rnd[i * 4 + 3]]) as usize;
            hosts.swap(i, r % (i + 1));
        }
        hosts.truncate(o.srv_max_hosts);
    }
    Ok(hosts)
}

/// Punycode (RFC 3492) of one label's code points — the A-label body.
fn punycode(input: &str) -> Result<String> {
    const BASE: u32 = 36;
    const TMIN: u32 = 1;
    const TMAX: u32 = 26;
    const SKEW: u32 = 38;
    const DAMP: u32 = 700;
    let adapt = |mut delta: u32, num: u32, first: bool| {
        delta = if first { delta / DAMP } else { delta / 2 };
        delta += delta / num;
        let mut k = 0;
        while delta > ((BASE - TMIN) * TMAX) / 2 {
            delta /= BASE - TMIN;
            k += BASE;
        }
        k + (((BASE - TMIN + 1) * delta) / (delta + SKEW))
    };
    let digit = |d: u32| (if d < 26 { b'a' + d as u8 } else { b'0' + (d - 26) as u8 }) as char;
    let overflow = || Error::config("host name label too long for Punycode");
    let cps: Vec<u32> = input.chars().map(u32::from).collect();
    let mut out: String = input.chars().filter(char::is_ascii).collect();
    let basic = out.len() as u32;
    let mut h = basic;
    if basic > 0 {
        out.push('-');
    }
    let (mut n, mut delta, mut bias) = (0x80u32, 0u32, 72u32);
    while (h as usize) < cps.len() {
        let m = cps.iter().copied().filter(|&c| c >= n).min().ok_or_else(overflow)?;
        delta = delta.checked_add((m - n).checked_mul(h + 1).ok_or_else(overflow)?).ok_or_else(overflow)?;
        n = m;
        for &c in &cps {
            if c < n {
                delta = delta.checked_add(1).ok_or_else(overflow)?;
            }
            if c == n {
                let mut q = delta;
                let mut k = BASE;
                loop {
                    let t = if k <= bias { TMIN } else if k >= bias + TMAX { TMAX } else { k - bias };
                    if q < t {
                        break;
                    }
                    out.push(digit(t + (q - t) % (BASE - t)));
                    q = (q - t) / (BASE - t);
                    k += BASE;
                }
                out.push(digit(q));
                bias = adapt(delta, h + 1, h == basic);
                delta = 0;
                h += 1;
            }
        }
        delta += 1;
        n += 1;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn punycode_matches_rfc_3492() {
        // RFC 3492 §7.1 (A) Arabic (Egyptian), (L) "3年B組金八先生", and the classic.
        assert_eq!(punycode("ليهمابتكلموشعربي؟").unwrap(), "egbpdaj6bu4bxfgehfvwxn");
        assert_eq!(punycode("3年b組金八先生").unwrap(), "3b-ww4c5e180e575a65lsy2b");
        assert_eq!(punycode("bücher").unwrap(), "bcher-kva");
        assert_eq!(normalize_host("Bücher.Example.COM.").unwrap(), "xn--bcher-kva.example.com");
    }

    #[test]
    fn allowed_hosts_suffix_is_normalized_and_validated() {
        assert_eq!(allowed_hosts_suffix(".mydomain.net.").unwrap(), ".mydomain.net");
        assert_eq!(allowed_hosts_suffix("BUILD.10gen.CC").unwrap(), ".build.10gen.cc");
        assert_eq!(allowed_hosts_suffix("test").unwrap(), ".test");
        for bad in [".", "..", "net", ".cc", "COM"] {
            assert!(allowed_hosts_suffix(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn default_domain_rules() {
        // The Initial DNS Seedlist Discovery spec's prose tests 1–4, on the check itself.
        let o = ClientOptions::default();
        let ok = |name: &str, host: &str| check_host(&o, name, host).is_ok();
        assert!(ok("localhost", "a.localhost") && ok("mongo.local", "test_1.mongo.local") && ok("blogs.mongodb.com", "cluster.mongodb.com"));
        assert!(!ok("localhost", "localhost.mongodb") && !ok("mongo.local", "test_1.evil.local") && !ok("blogs.mongodb.com", "blogs.evil.com"));
        assert!(!ok("localhost", "localhost") && !ok("mongo.local", "mongo.local"), "identical to a 1–2 part SRV name");
        assert!(!ok("localhost", "test_1.cluster_1localhost") && !ok("mongo.local", "test_1.my_hostmongo.local") && !ok("blogs.mongodb.com", "cluster.testmongodb.com"));
        assert!(ok("test.build.10gen.cc", "test.build.10gen.cc"), "identical to a 3+ part name is fine");
    }
}
