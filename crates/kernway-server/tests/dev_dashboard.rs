//! The development dashboard (`/__kernway/`) in development mode: it lists the
//! panels and the routes, a panel answers GET and POST, and a POST from another
//! site is refused. (Its own process: `KW_DEV` is read once.)

use kernway_server::testing::TestClient;
use kernway_server::{KernwayApp, Request, RequestScope, Response, StatusCode};

fn app() -> TestClient {
    std::env::set_var("KW_DEV", "1");
    KernwayApp::builder()
        .health_endpoints("/livez", "/readyz")
        .get("/orders/{id}", |_req: Request, _s: &RequestScope| async { Response::new(StatusCode::OK) })
        .dev_panel("queue", "Work <queue>", |req: Request| async move {
            if req.method == "POST" {
                let mut done = Response::new(StatusCode(303));
                done.headers.insert("location", "/__kernway/queue");
                return done;
            }
            kernway_server::dev::page("Work queue", "<p>3 waiting</p>")
        })
        .build()
        .test_client()
}

#[test]
fn the_dashboard_lists_panels_and_routes() {
    let client = app();
    let home = client.get("/__kernway/").send();
    assert_eq!(home.status(), StatusCode::OK);
    let html = home.text();
    assert!(html.contains("<a href=\"/__kernway/queue\">Work &lt;queue&gt;</a>"), "{html}");
    assert!(html.contains("<code>/orders/{id}</code>"), "{html}");
    assert!(html.contains("<code>/readyz</code>"), "health checks too: {html}");
    assert!(!html.contains("<code>/__kernway/reload</code>"), "its own routes are not listed");
    assert!(html.contains("/__kernway/reload.js"), "and it reloads like any dev page");

    let panel = client.get("/__kernway/queue").send();
    assert!(panel.text().contains("<p>3 waiting</p>"));
}

#[test]
fn a_panel_post_must_come_from_the_dashboard() {
    let client = app();
    let own = client.post("/__kernway/queue").header("host", "localhost:8080").header("origin", "http://localhost:8080").send();
    assert_eq!(own.status(), StatusCode(303));
    let foreign = client.post("/__kernway/queue").header("host", "localhost:8080").header("origin", "https://evil.example").send();
    assert_eq!(foreign.status(), StatusCode::FORBIDDEN);
}
