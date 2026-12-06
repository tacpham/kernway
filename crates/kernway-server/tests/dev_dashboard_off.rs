//! Outside development mode the dashboard and its panels do not exist.

use kernway_server::{KernwayApp, Request, Response, StatusCode};

#[test]
fn without_kw_dev_there_is_no_dashboard() {
    std::env::remove_var("KW_DEV");
    let client = KernwayApp::builder()
        .dev_panel("queue", "Work queue", |_req: Request| async { Response::new(StatusCode::OK) })
        .build()
        .test_client();
    assert_eq!(client.get("/__kernway/").send().status(), StatusCode::NOT_FOUND);
    assert_eq!(client.get("/__kernway/queue").send().status(), StatusCode::NOT_FOUND);
    assert_eq!(client.post("/__kernway/queue").send().status(), StatusCode::NOT_FOUND);
}
