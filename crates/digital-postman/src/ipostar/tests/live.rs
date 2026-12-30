//! Explicit opt-in checks against the fixed iPoštár REST endpoint.

use std::time::Duration;

use crate::{IPOSTAR_ENDPOINT, http::client};

#[tokio::test]
#[ignore = "contacts iPoštár without credentials"]
async fn account_requires_key() {
    assert_eq!(IPOSTAR_ENDPOINT, "https://ipostar.app/api/v1");
    let response = client()
        .get(format!("{IPOSTAR_ENDPOINT}/account"))
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .expect("GET /account without credentials");
    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
}
