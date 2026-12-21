//! Explicit opt-in checks against the fixed iPoštár REST endpoint.

use std::time::Duration;

use crate::ipostar::{Request, object};
use crate::{
    DeliveryStatus, Direction, Failure, Metadata, MlsStatus, Provider, Severity, TransferStatus,
};
use crate::{IPOSTAR_ENDPOINT, Issue, ValidationResult, http::client};
use jiff::{Timestamp, tz::TimeZone};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::time::{Instant, sleep, timeout};
use uuid::Builder;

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

fn checked<T>(step: &str, result: Result<T, Failure>) -> T {
    result.unwrap_or_else(|failure| {
        panic!(
            "{step} failed ({:?}, HTTP {})",
            failure.kind, failure.http_status
        )
    })
}

// A finding path also contains an untrusted XPath. Keep only a recognized
// rule token, excluding long digit sequences such as company identifiers.
fn rule_id(issue: &Issue) -> Option<&str> {
    let rule = issue.path.strip_prefix("iPoštár ")?.split_ascii_whitespace().next()?;
    if matches!(rule, "XSD" | "IPOSTAR-SIZE" | "IPOSTAR-LINES" | "IPOSTAR-STRUCTURE") {
        return Some(rule);
    }
    let (family, suffix) = rule.split_once('-')?;
    if !matches!(family, "SK" | "BR" | "PEPPOL" | "UBL" | "EN16931" | "CIUS" | "IPOSTAR")
        || rule.len() > 40 || !suffix.ends_with(|ch: char| ch.is_ascii_digit())
    {
        return None;
    }
    suffix.split('-').all(|part| {
        let digits = part.trim_start_matches(|ch: char| ch.is_ascii_uppercase());
        !part.is_empty() && part.len() <= 8 && digits.len() <= 5
            && digits.bytes().all(|byte| byte.is_ascii_digit())
    }).then_some(rule)
}

fn diagnostics(report: &ValidationResult) -> String {
    report.issues.iter().take(12)
        .map(|issue| format!("{:?} {}", issue.severity, rule_id(issue).unwrap_or("[redacted]")))
        .collect::<Vec<_>>().join(", ")
}

async fn require_sandbox(provider: Provider<'_>, expected: &str) {
    #[derive(Deserialize)]
    struct Validator {
        environment: String,
    }
    let account = checked("account", provider.account(expected).await);
    assert!(
        account.sandbox == Some(true) && account.participant_id == expected,
        "Sandbox account mismatch"
    );
    let body = checked(
        "validator",
        provider.native().unwrap().get(&["validator"]).await,
    );
    let validator: Validator = checked("validator environment", object(&body));
    assert!(
        validator.environment == "sandbox",
        "Sandbox validator required"
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scenario {
    OwnInbox,
    FailedTransfer,
    RejectedMls,
}

async fn run_invoice(provider: Provider<'_>, own: &str, case: Scenario) {
    let target = match case {
        Scenario::OwnInbox => own,
        Scenario::FailedTransfer => "0245:9999999998",
        Scenario::RejectedMls => "0245:9999999997",
    };
    let now = Timestamp::now();
    let digest = Sha256::digest(format!("kompress-{now}-{}-{case:?}", std::process::id()));
    let key = Builder::from_random_bytes(digest[..16].try_into().unwrap()).into_uuid();
    let number = format!("KT{}", &key.simple().to_string()[..16]);
    let date = now.to_zoned(TimeZone::UTC).date();
    let xml = format!(
        include_str!("../fixtures/sandbox.xml"),
        number = number,
        date = date,
        sender = &own[5..],
        receiver = &target[5..]
    );
    let metadata = Metadata {
        document_id: number.clone(),
        sender_participant_id: own.into(),
        receiver_participant_id: target.into(),
        creation_date_time: now,
        document_type_id: concat!(
            "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2::Invoice##",
            "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0::2.1"
        )
        .into(),
        process_id: "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0".into(),
    };

    require_sandbox(provider, own).await;
    let report = checked("positive validation", provider.validate(own, &xml).await);
    assert!(
        report.accepted,
        "{case:?} synthetic XML rejected, {} findings ({})",
        report.issues.len(),
        diagnostics(&report)
    );
    if case == Scenario::OwnInbox {
        let invalid = xml.replace("<cbc:BuyerReference>SANDBOX</cbc:BuyerReference>", "");
        assert!(invalid != xml);
        let report = checked(
            "negative validation",
            provider.validate(own, &invalid).await,
        );
        assert!(
            !report.accepted && report.issues.iter().any(|issue| {
                issue.severity == Severity::Error && rule_id(issue) == Some("PEPPOL-EN16931-R003")
            }),
            "Expected missing buyer reference rule PEPPOL-EN16931-R003 ({})",
            diagnostics(&report)
        );
    }
    let body = provider.submission(&metadata, &xml);
    assert!(body == xml);
    let mut id = String::new();
    for replay in [false, true] {
        if replay && case != Scenario::OwnInbox {
            break;
        }
        require_sandbox(provider, own).await;
        let result = provider
            .send(
                &metadata,
                &body,
                key,
                Instant::now() + Duration::from_secs(40),
            )
            .await;
        assert!(
            result.status == DeliveryStatus::Accepted && result.sandbox == Some(true),
            "{case:?} submission failed ({:?}, HTTP {})",
            result.status,
            result.http_status
        );
        assert_eq!(result.replayed, replay);
        assert!(!result.provider_document_id.is_empty());
        if replay {
            assert!(
                id == result.provider_document_id,
                "replay changed provider ID"
            );
        }
        id = result.provider_document_id;
    }

    let expected = match case {
        Scenario::OwnInbox => (TransferStatus::Sent, Some(MlsStatus::Simulated)),
        Scenario::FailedTransfer => (TransferStatus::Failed, None),
        Scenario::RejectedMls => (TransferStatus::Sent, Some(MlsStatus::Rejected)),
    };
    timeout(Duration::from_secs(55), async {
        loop {
            let state = checked("transfer status", provider.status(&id).await);
            assert!(state.sandbox == Some(true) && state.id == id);
            if (state.status, state.mls_status) == expected {
                if case == Scenario::FailedTransfer {
                    assert!(state.error.is_some_and(|text| !text.is_empty()));
                }
                if case == Scenario::RejectedMls {
                    assert!(state.mls_reason.is_some_and(|text| !text.is_empty()));
                }
                break;
            }
            sleep(Duration::from_secs(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Timed out waiting for {case:?}"));
    assert!(
        checked("outgoing XML", provider.outgoing_xml(&id).await) == xml,
        "Outgoing XML bytes changed"
    );
    let evidence = checked(
        "outgoing evidence",
        provider.evidence(Direction::Outgoing, &id).await,
    );
    assert!(evidence.simulated == Some(true) && evidence.sender_id == own && evidence.receiver_id == target);
    if case == Scenario::FailedTransfer {
        assert!(evidence.receipt_received != Some(true) && !evidence.receipt_xml_available);
    } else {
        assert!(evidence.receipt_received == Some(true) && evidence.receipt_xml_available);
        let receipt = checked("sample receipt", provider.receipt(&id).await);
        assert!(receipt.contains("Receipt") && !receipt.contains("SignatureValue"));
    }
    if case == Scenario::OwnInbox {
        timeout(
            Duration::from_secs(40),
            check_inbox(provider, own, &number, &xml),
        )
        .await
        .expect("Timed out waiting for sandbox inbox");
    }
}

// The change stream lags the searchable inbox by a few seconds. Limit
// discovery to three nonempty pages and never download another row's XML.
async fn check_cursor(provider: Provider<'_>, own: &str, id: &str) {
    let mut cursor = None;
    let mut pages = 0;
    loop {
        let page = checked(
            "inbox changes",
            provider.inbox(own, cursor.as_deref()).await,
        );
        if !page.items.is_empty() {
            pages += 1;
        }
        cursor = page.next_cursor;
        if page.items.iter().any(|item| item.id == id) {
            let next = cursor.as_deref().expect("Missing sandbox cursor");
            checked(
                "resume inbox changes",
                provider.inbox(own, Some(next)).await,
            );
            return;
        }
        assert!(pages < 3, "Sandbox invoice outside bounded inbox scan");
        if !page.has_more {
            sleep(Duration::from_secs(3)).await;
        }
    }
}

// Limit the read to this run's unique reference, then compare download flags
// before and after the normal connector fetch. Never call approve or reject.
async fn check_inbox(provider: Provider<'_>, own: &str, number: &str, xml: &str) {
    #[derive(Deserialize, PartialEq)]
    struct Row {
        id: std::num::NonZeroU64,
        read: bool,
        downloaded: bool,
    }
    #[derive(Deserialize)]
    struct Listing {
        documents: Vec<Row>,
    }
    let native = provider.native().unwrap();
    let mut url = native.url(&["inbox"]);
    url.query_pairs_mut()
        .append_pair("q", number)
        .append_pair("includePending", "true");
    let mut original = None;
    loop {
        let result = checked(
            "sandbox inbox",
            native.request(url.clone(), Request::Get).await,
        );
        let listing: Listing = checked("inbox flags", object(&result.body));
        if let Some(before) = original {
            assert!(
                listing.documents == [before],
                "Silent fetch changed inbox state"
            );
            return;
        }
        let mut rows = listing.documents;
        if let Some(row) = rows.pop() {
            assert!(
                rows.is_empty() && !row.downloaded,
                "Expected one fresh sandbox document"
            );
            let id = row.id.to_string();
            check_cursor(provider, own, &id).await;
            let (metadata, received) = checked("silent fetch", provider.fetch(own, &id).await);
            assert!(
                received == xml
                    && metadata["senderParticipantId"] == own
                    && metadata["receiverParticipantId"] == own
                    && metadata["evidence"]["id"].as_u64() == Some(row.id.get())
                    && metadata["evidence"]["direction"] == "inbound"
                    && metadata["evidence"].get("simulated").is_none_or(|flag| flag == true)
            );
            original = Some(row);
        } else {
            sleep(Duration::from_secs(2)).await;
        }
    }
}

#[tokio::test]
#[ignore = "creates three synthetic invoices in an explicitly verified iPoštár sandbox"]
async fn sandbox_lifecycle() {
    assert_eq!(IPOSTAR_ENDPOINT, "https://ipostar.app/api/v1");
    let key = std::env::var("IPOSTAR_SANDBOX_API_KEY")
        .ok()
        .expect("Missing sandbox API key");
    let own = std::env::var("IPOSTAR_SANDBOX_PARTICIPANT")
        .ok()
        .expect("Missing expected sandbox participant");
    assert!(
        own.strip_prefix("0245:")
            .is_some_and(|id| id.len() == 10 && id.bytes().all(|b| b.is_ascii_digit())),
        "Expected a Slovak sandbox Peppol ID"
    );
    let provider = checked("configuration", Provider::ipostar(&key));
    timeout(Duration::from_secs(240), async {
        for case in [
            Scenario::OwnInbox,
            Scenario::FailedTransfer,
            Scenario::RejectedMls,
        ] {
            run_invoice(provider, &own, case).await;
        }
    })
    .await
    .expect("Sandbox lifecycle exceeded four minutes");
}
