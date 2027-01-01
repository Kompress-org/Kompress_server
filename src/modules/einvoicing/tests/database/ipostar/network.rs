use super::*;
use serde::Deserialize;
use std::time::Duration;
use tokio::time::sleep;

async fn require_sandbox(db: &DatabaseContext, participant: &str, key: &str) {
    // Check the environment first, so that a production inbox is never read.
    #[derive(Deserialize, PartialEq, Eq)]
    #[serde(rename_all = "lowercase")]
    enum Environment {
        Sandbox,
        Production,
    }
    #[derive(Deserialize)]
    struct Validator {
        environment: Environment,
    }
    assert_eq!(IPOSTAR_ENDPOINT, "https://ipostar.app/api/v1");
    let client = checked(
        "validator client",
        common::http_client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(20))
            .build(),
    );
    let mut secret = checked("sandbox key", reqwest::header::HeaderValue::from_str(key));
    secret.set_sensitive(true);
    // This independent request runs outside the connector's rate limiter.
    sleep(Duration::from_millis(334)).await;
    let response = checked(
        "validator request",
        client
            .get(format!("{IPOSTAR_ENDPOINT}/validator"))
            .header("X-API-Key", secret)
            .send()
            .await,
    );
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let bytes = checked("validator response", response.bytes().await);
    let validator: Validator = checked("validator environment", serde_json::from_slice(&bytes));
    assert!(
        validator.environment == Environment::Sandbox,
        "Sandbox validator required"
    );
    sleep(Duration::from_millis(334)).await;
    let account = checked(
        "sandbox account",
        service::test_channel(db, PROFILE, CHANNEL).await,
    );
    assert!(account.participant_id == participant && account.inbox_readable);
    assert_eq!(account.environment(), api::ProviderEnvironment::Sandbox);
}

/// Read the inbox to its end, with the same durable cursor as the app.
async fn drain(db: &DatabaseContext, actor: Uuid) {
    loop {
        let page = checked(
            "receive",
            receive_documents(
                db,
                actor,
                &api::ReceiveDocumentsRequest {
                    profile_name: PROFILE.into(),
                    channel: CHANNEL.into(),
                },
            )
            .await,
        );

        if let Some(failure) = page.failures.first() {
            panic!("Inbox item {} failed: {}", failure.provider_document_id, failure.error);
        }
        if !page.has_more {
            return;
        }
    }
}

/// Without its saved position the inbox offers every document again.
async fn receive_twice(db: &DatabaseContext, actor: Uuid) {
    let kept = async || {
        sqlx::query_as::<_, (i64, i64)>("SELECT count(*), count(*) FILTER (WHERE settled_at IS NOT NULL) FROM e_inbox")
            .fetch_one(&**db).await.unwrap()
    };
    drain(db, actor).await;
    let first = kept().await;
    assert_eq!(first.0, first.1, "Unsettled inbox documents");
    checked(
        "inbox position",
        sqlx::query("UPDATE einvoicing_channels SET inbox_cursor = NULL WHERE name = $1")
            .bind(CHANNEL)
            .execute(&**db)
            .await,
    );
    drain(db, actor).await;
    assert_eq!(kept().await, first);
}

#[sqlx::test(migrations = false)]
#[ignore = "reads the inbox of the verified iPoštár sandbox"]
async fn sandbox_inbox(pool: sqlx::PgPool) {
    let key = std::env::var("IPOSTAR_SANDBOX_API_KEY")
        .ok()
        .filter(|k| !k.is_empty() && k.trim() == k)
        .expect("Missing sandbox key");
    let participant = std::env::var("IPOSTAR_SANDBOX_PARTICIPANT").expect("Missing participant");
    tax_id(&participant);
    let (db, actor) = profile(&pool).await;
    let result = report::capture(async {
        configure(&db, &participant, &key).await;
        require_sandbox(&db, &participant, &key).await;
        receive_twice(&db, actor).await;
    })
    .await;
    // SQLx retains a failed test database. Remove the key before propagating
    // an assertion failure or timeout, even if the first connection failed.
    checked(
        "remove sandbox credentials",
        sqlx::query(
            "UPDATE einvoicing_channels SET credentials = '{}', disabled = TRUE
             WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND name = $2",
        )
        .bind(PROFILE)
        .bind(CHANNEL)
        .execute(&pool)
        .await,
    );
    if let Err(error) = result {
        panic!("{}", report::redact(report::reason(&*error).to_owned()));
    }
}
