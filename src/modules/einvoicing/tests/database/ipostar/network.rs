use super::*;
use crate::modules::einvoicing::format::Severity;
use futures::FutureExt;
use invoices::Document;
use serde::Deserialize;
use std::panic::AssertUnwindSafe;
use std::time::Duration;
use tokio::time::{sleep, timeout};

struct Sandbox<'a> {
    db: &'a DatabaseContext,
    actor: Uuid,
    participant: &'a str,
    client: reqwest::Client,
    run: i64,
    date: Date,
}

async fn require_sandbox(db: &DatabaseContext, participant: &str, key: &str) -> reqwest::Client {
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
        reqwest::Client::builder()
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
            .header("X-API-Key", secret.clone())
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
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("X-API-Key", secret);
    checked(
        "sandbox client",
        reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .default_headers(headers)
            .timeout(Duration::from_secs(20))
            .build(),
    )
}

async fn receive(
    db: &DatabaseContext,
    actor: Uuid,
    number: Option<&str>,
) -> Option<api::ReceivedDocument> {
    let mut received = None;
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
        for doc in page.documents {
            if Some(doc.document_id.as_str()) == number {
                assert!(received.replace(doc).is_none(), "Duplicate inbox document");
            }
        }
        if !page.has_more {
            return received;
        }
    }
}

async fn track(db: &DatabaseContext, delivery_id: i64, expected: Outcome) {
    timeout(Duration::from_secs(60), async {
        loop {
            let delivery = checked("sandbox tracking", postman::sync(db, PROFILE, delivery_id).await);
            assert!(delivery.archive_id.is_none());
            let tracking = delivery.tracking.as_ref().expect("Missing delivery tracking");
            let status = match tracking.transfer() {
                api::TransferStatus::Queued | api::TransferStatus::Sending => api::DeliveryStatus::Submitted,
                api::TransferStatus::Sent | api::TransferStatus::Failed => api::DeliveryStatus::Tested,
                _ => panic!("Unexpected sandbox transfer state"),
            };
            assert_eq!(delivery.status(), status, "{}", delivery.response);
            assert_eq!(tracking.environment(), api::ProviderEnvironment::Sandbox);
            match tracking.transfer() {
                api::TransferStatus::Failed => {
                    assert_eq!(expected, Outcome::Failed, "Transfer failed: {}", tracking.failure);
                    assert!(!tracking.failure.trim().is_empty());
                    break;
                }
                api::TransferStatus::Sent if tracking.mls() == api::MlsStatus::Rejected => {
                    assert_eq!(expected, Outcome::Rejected, "MLS rejected: {}", tracking.mls_reason);
                    assert!(!tracking.mls_reason.trim().is_empty());
                    break;
                }

                api::TransferStatus::Sent if tracking.mls() == api::MlsStatus::Simulated => {
                    assert_eq!(expected, Outcome::Delivered);
                    assert!(tracking.has_evidence && tracking.receipt_received == Some(true));
                    break;
                }
                api::TransferStatus::Queued
                | api::TransferStatus::Sending
                | api::TransferStatus::Sent => {}
                _ => panic!("Unexpected sandbox transfer state"),
            }
            sleep(Duration::from_secs(3)).await;
        }
    })
    .await
    .expect("Timed out waiting for sandbox transfer");
    if expected != Outcome::Delivered {
        return;
    }
    let report = checked(
        "saved evidence",
        postman::evidence(
            db,
            &api::GetDeliveryEvidenceRequest {
                profile_name: PROFILE.into(),
                delivery_id,
            },
        )
        .await,
    );
    let evidence: serde_json::Value = checked(
        "transfer evidence",
        serde_json::from_str(&report.evidence_json),
    );
    assert!(evidence["simulated"] == true && evidence["receipt"]["received"] == true);
    assert!(
        report
            .history
            .first()
            .is_some_and(|latest| latest.transfer() == api::TransferStatus::Sent)
    );
    if evidence["receipt"]["xml_available"] == true {
        let sample = checked("receipt UTF-8", std::str::from_utf8(&report.receipt_xml));
        assert!(sample.contains("Receipt") && !sample.contains("SignatureValue"));
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Outcome {
    Delivered,
    Failed,
    Rejected,
}

impl Sandbox<'_> {
    async fn build(&self, label: &str, receiver: &str, case: Case) -> Document {
        let sent = invoice(
            self.db,
            self.participant,
            receiver,
            &format!("K-{}-{label}", self.run),
            self.date,
            case,
            invoices::Validator::Configured,
        )
        .await;
        if case != Case::Invalid {
            assert!(sent.check.can_send, "Local check failed{}", report::issues(&sent.check));
        }
        sent
    }

    async fn validate(&self, case: Case) {
        let sent = self
            .build(&format!("{case:?}"), self.participant, case)
            .await;
        self.validate_document(&sent).await;
    }

    async fn validation_report(&self, sent: &Document) -> postman::routing::ValidationResult {
        let mut tx = self.db.begin().await.unwrap();
        let schema = service::require_enabled(&mut tx, PROFILE).await.unwrap();
        let channel = checked(
            "channel",
            storage::load_channel(&mut tx, schema, sent.channel).await,
        );
        tx.rollback().await.unwrap();
        let (provider, sandbox) = checked(
            "connect",
            postman::connect(self.db, PROFILE, schema, &channel).await,
        );
        assert_eq!(sandbox, Some(true));
        checked(
            "POST /validate",
            postman::routing::validate(&provider, self.participant, &sent.check.xml).await,
        )
    }

    async fn validate_document(&self, sent: &Document) {
        let report = self.validation_report(sent).await;
        if !report.accepted || report.issues.iter().any(|issue| issue.severity == Severity::Error) {
            let mut details = String::new();
            for issue in report.issues {
                details.push_str(&format!("\n  {}: {}", issue.path, issue.message));
            }
            panic!("Provider validation failed{details}");
        }
    }

    async fn submit(&self, sent: &Document) -> api::SendDocumentResponse {
        checked(
            "submission",
            service::send_document(
                self.db,
                &api::SendDocumentRequest {
                    profile_name: PROFILE.into(),
                    channel: sent.channel.into(),
                    record_id: sent.id,
                    xml_sha256: sent.check.xml_sha256.clone(),
                    ..Default::default()
                },
                Some(self.actor),
                self.date,
            )
            .await,
        )
    }

    async fn send(&self, sent: &Document, expected: Outcome) {
        let db = self.db;
        let record_id = sent.id;
        let xml = &sent.check.xml;
        let result = self.submit(sent).await;
        let validation = result.check.expect("Missing provider check");
        assert!(validation.can_send, "Submission blocked{}", report::issues(&validation));
        assert!(validation.requires_provider_validation && validation.xml == *xml);
        let delivery = result
            .delivery
            .expect("Provider validation blocked submission");
        assert_eq!(delivery.status(), api::DeliveryStatus::Submitted, "{}", delivery.response);
        assert!(
            !delivery.provider_document_id.is_empty()
                && delivery.document_sha256 == sha256_hex(xml.as_bytes())
        );
        assert!(delivery.archive_id.is_none() && result.archive_id.is_none());
        let attempts = checked(
            "submission history",
            service::list_deliveries(db, PROFILE, sent.channel, record_id).await,
        );
        assert!(attempts.len() == 1 && attempts[0].id == delivery.id && !attempts[0].retried);

        track(db, delivery.id, expected).await;
        let saved = checked(
            "stored delivery",
            service::list_deliveries(db, PROFILE, sent.channel, record_id).await,
        );
        assert_eq!(saved[0].status(), api::DeliveryStatus::Tested);
        assert!(saved[0].archive_id.is_none());
        let check = service::check_document(db, &api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: sent.channel.into(), record_id,
        }, Some(self.actor), self.date).await.unwrap();
        assert_eq!(check.freeze_state(), common::proto::kompress::tables_data::RowFreezeState::Frozen);
        // The sandbox already has this number, so only a new one could go out.
        assert!(check.already_sent && !check.can_send);
        let tracking = saved[0].tracking.as_ref().unwrap();
        match expected {
            Outcome::Delivered => assert_eq!(tracking.transfer(), api::TransferStatus::Sent),
            Outcome::Failed => assert!(
                tracking.transfer() == api::TransferStatus::Failed
                    && !tracking.failure.trim().is_empty()
            ),
            Outcome::Rejected => assert!(
                tracking.mls() == api::MlsStatus::Rejected
                    && !tracking.mls_reason.trim().is_empty()
            ),
        }
    }

    async fn inbox(&self, number: &str) -> api::ReceivedDocument {
        timeout(Duration::from_secs(120), async {
            loop {
                if let Some(doc) = receive(self.db, self.actor, Some(number)).await {
                    return doc;
                }
                sleep(Duration::from_secs(3)).await;
            }
        })
        .await
        .expect("Missing sandbox document")
    }
}

mod scenarios;

#[sqlx::test(migrations = false)]
#[ignore = "sends synthetic invoices, a credit note and a correction to the verified iPoštár sandbox"]
async fn sandbox_suite(pool: sqlx::PgPool) {
    let key = std::env::var("IPOSTAR_SANDBOX_API_KEY")
        .ok()
        .filter(|k| !k.is_empty() && k.trim() == k)
        .expect("Missing sandbox key");
    let participant = std::env::var("IPOSTAR_SANDBOX_PARTICIPANT").expect("Missing participant");
    tax_id(&participant);
    let (db, actor) = profile(&pool).await;
    let result = report::capture(async {
        configure(&db, &participant, &key).await;
        let client = require_sandbox(&db, &participant, &key).await;
        scenarios::run(Sandbox {
            db: &db,
            actor,
            participant: &participant,
            client,
            run: Timestamp::now().as_microsecond(),
            date: today(),
        })
        .await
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
    match result {
        Ok(true) => {}
        Ok(false) => std::panic::resume_unwind(Box::new("Sandbox scenarios failed")),
        Err(error) => panic!("{}", report::redact(report::reason(&*error).to_owned())),
    }
}
