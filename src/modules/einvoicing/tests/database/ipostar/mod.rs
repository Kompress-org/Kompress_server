//! Use a fresh SQLx database and the shipped Slovak profile, including its
//! table links, UBL mapping, local checks and delivery reservations.

use super::{
    CHANNEL, FORMAT, MAPPING,
    import_blueprint, insert, receive_documents, setup,
};
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::tables_data::write_transaction;
use crate::modules::einvoicing::{postman, received, service, storage};
use api::{ChannelChange as Change, WaitingPolicy as Waiting, put_channel_response::Outcome};
use common::proto::kompress::einvoicing as api;
use digital_postman::IPOSTAR_ENDPOINT;
use invoices::{Case, invoice};
use jiff::{Timestamp, civil::Date};
use std::io::Write;
use uuid::Uuid;

macro_rules! report_line {
    ($($arg:tt)*) => {
        println!("{}", report::redact(format!($($arg)*)))
    };
}

mod report;
mod activated;
mod compare;
mod invoices;
mod keys;
mod late_warnings;
mod network;
mod order;
mod printed;
mod receiving;
mod registered;

pub(in crate::modules::einvoicing) const PROFILE: &str = "global";
const CHAIRS: &str = "Stolička";

fn checked<T, E: std::fmt::Display>(step: &str, result: Result<T, E>) -> T {
    result.unwrap_or_else(|error| panic!("{}", report::redact(format!("{step} failed: {error}"))))
}

fn today() -> Date {
    Timestamp::now().in_tz("Europe/Bratislava").unwrap().date()
}

pub(in crate::modules::einvoicing) async fn profile(pool: &sqlx::PgPool) -> (DatabaseContext, Uuid) {
    let (db, writer) = setup(pool, &[]).await;
    import_blueprint(&db, PROFILE, crate::modules::einvoicing::presets::SK_EFAKTURA, writer.actor).await;
    (db, writer.actor)
}

pub(in crate::modules::einvoicing) async fn configure(db: &DatabaseContext, participant: &str, key: &str) {
    let channel = api::Channel {
        profile_name: PROFILE.into(),
        name: CHANNEL.into(),
        format: FORMAT.into(),
        mapping: MAPPING.into(),
        layouts: super::layouts(),
        protocol: api::Protocol::Ipostar.into(),
        participant_id: participant.into(),
        credentials: [("api_key".into(), key.into())].into(),
        ..Default::default()
    };
    let saved = checked("channel configuration", service::put_channel(db, channel).await);
    assert!(saved.credentials.values().all(String::is_empty));
    assert_eq!(saved.credentials.contains_key("api_key"), !key.is_empty());
    assert!(saved.endpoint == IPOSTAR_ENDPOINT && !saved.disabled);
}

fn tax_id(participant: &str) -> &str {
    participant
        .strip_prefix("0245:")
        .filter(|dic| dic.len() == 10 && dic.bytes().all(|b| b.is_ascii_digit()))
        .expect("Expected a Slovak sandbox Peppol ID")
}

async fn synthetic_party(
    db: &DatabaseContext,
    dic: &str,
    name: &str,
    street: &str,
    city: &str,
    postal_code: &str,
) -> i64 {
    insert(
        db,
        PROFILE,
        "einvoice_adresar",
        &[
            ("Nazov", name),
            ("ICO", "12345679"),
            ("Registration ID scheme", "0158"),
            ("DIC", dic),
            ("IC DPH", &format!("SK{dic}")),
            ("Ulica", street),
            ("Mesto", city),
            ("PSC", postal_code),
            ("Stat", "SK"),
            ("Currency code", "EUR"),
            ("Electronic address", dic),
            ("Electronic address scheme", "0245"),
        ],
    )
    .await
}

fn selection(change: Change, target: i64, expected: &[i64]) -> service::Selection {
    service::Selection { change, target, expected: expected.to_vec(), waiting: Waiting::Fetch }
}

async fn no_import() -> Result<(&'static tokio::sync::mpsc::Sender<crate::search::IndexCommand>, crate::modules::xml::Writer), tonic::Status> {
    panic!("Unexpected inbox authorization");
}

#[sqlx::test(migrations = false)]
async fn refused_keys_leave_the_first_and_existing_channel_untouched(pool: sqlx::PgPool) {
    fn refuse(_: &str, _: Option<&str>) -> (reqwest::StatusCode, String) {
        (reqwest::StatusCode::UNAUTHORIZED, "{}".into())
    }

    let (db, _) = profile(&pool).await;
    let reject = async || {
        let (_, before) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        let mut draft = before.to_proto(PROFILE);
        draft.protocol = api::Protocol::Ipostar.into();
        draft.credentials.insert("api_key".into(), "refused".into());
        draft.disabled = true;
        let action = if before.disabled {
            draft.name = "Replacement".into();
            selection(Change::Connect, 0, &[])
        } else {
            selection(Change::ChangeKey, before.id, &[before.id])
        };
        let error = digital_postman::IPOSTAR_TRANSPORT.scope(refuse, service::connect_channel(&db, draft, action, no_import()))
            .await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-key");
        let (_, after) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        assert!(after == before);
    };
    reject().await;
    assert!(service::list_channels(&db, PROFILE).await.unwrap()[0].credentials.is_empty());
    configure(&db, "0245:1234567890", "working").await;
    reject().await;
    let mut off = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
    off.disabled = true;
    service::put_channel(&db, off).await.unwrap();
    reject().await;
}

#[sqlx::test(migrations = false)]
async fn replacement_key_restarts_only_the_inbox_and_keeps_known_documents(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    let (schema, original) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let mut conn = db.acquire().await.unwrap();
    storage::keep_received(&mut conn, storage::NewReceived {
        schema_id: schema, channel_id: original.id, actor, receiver: &original.participant_id,
        provider_document_id: "73", metadata: &serde_json::json!({}), xml: "<Invoice/>",
    }).await.unwrap();
    drop(conn);
    sqlx::query("UPDATE einvoicing_channels SET inbox_cursor = 'in', outgoing_cursor = 'out', sandbox = TRUE WHERE id = $1")
        .bind(original.id).execute(&pool).await.unwrap();
    for (key, expected) in [("working", Some("in")), ("replacement", None)] {
        let mut draft = original.to_proto(PROFILE);
        draft.credentials.insert("api_key".into(), key.into());
        let change = selection(Change::ChangeKey, original.id, &[original.id]);
        digital_postman::IPOSTAR_TRANSPORT.scope(sandbox,
            service::connect_channel(&db, draft, change, no_import()),
        ).await.unwrap();
        let (incoming, outgoing, sandbox, xml) = sqlx::query_as::<_, (Option<String>, String, bool, String)>(
            "SELECT c.inbox_cursor, c.outgoing_cursor, c.sandbox, i.xml
             FROM einvoicing_channels c JOIN e_inbox i ON i.channel_id = c.id
             WHERE c.id = $1 AND i.provider_document_id = '73'",
        ).bind(original.id).fetch_one(&pool).await.unwrap();
        assert_eq!(incoming.as_deref(), expected);
        assert_eq!(outgoing, "out");
        assert!(sandbox);
        assert_eq!(xml, "<Invoice/>");
    }
}

#[sqlx::test(migrations = false)]
async fn failed_inbox_check_leaves_no_new_channel(pool: sqlx::PgPool) {
    fn reply(path: &str, _: Option<&str>) -> (reqwest::StatusCode, String) {
        match path {
            "/api/v1/account" => (reqwest::StatusCode::OK, r#"{"dic":"1234567890","sandbox":true}"#.into()),
            "/api/v1/inbox" => (reqwest::StatusCode::UNAUTHORIZED, "{}".into()),
            _ => panic!("Unexpected request {path}"),
        }
    }

    let (db, _) = profile(&pool).await;
    let before = service::list_channels(&db, PROFILE).await.unwrap();
    let mut draft = before[0].clone();
    draft.name = "New channel".into();
    draft.protocol = api::Protocol::Ipostar.into();
    draft.credentials.insert("api_key".into(), "refused".into());
    draft.disabled = true;
    let error = digital_postman::IPOSTAR_TRANSPORT.scope(reply, service::connect_channel(&db, draft, selection(Change::Connect, 0, &[]), no_import()))
        .await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-key");
    assert_eq!(service::list_channels(&db, PROFILE).await.unwrap(), before);
}

#[sqlx::test(migrations = false)]
async fn verified_connection_saves_the_discovered_id_and_masks_the_key(pool: sqlx::PgPool) {
    let (db, _) = profile(&pool).await;
    let mut draft = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
    draft.protocol = api::Protocol::Ipostar.into();
    draft.name = "ipostar-test".into();
    draft.credentials.insert("api_key".into(), "working".into());
    draft.disabled = true;
    let outcome = digital_postman::IPOSTAR_TRANSPORT.scope(sandbox,
        service::connect_channel(&db, draft, selection(Change::Connect, 0, &[]), no_import()),
    ).await.unwrap();
    let Outcome::Saved(api::SavedChannel { channel: Some(saved), test: Some(test) }) = outcome else { panic!() };
    assert!(test.inbox_readable);
    assert_eq!(test.company_name, "Example");
    assert_eq!(test.environment(), api::ProviderEnvironment::Sandbox);
    assert_eq!(saved.participant_id, "0245:1234567890");
    assert_eq!(saved.credentials["api_key"], "");
    let (_, stored) = service::load_channel(&db, PROFILE, "ipostar-test").await.unwrap();
    assert!(!stored.disabled);
    assert_eq!(stored.participant_id, saved.participant_id);
    assert_eq!(stored.credentials["api_key"], "working");
}

fn sandbox(path: &str, _: Option<&str>) -> (reqwest::StatusCode, String) {
    let body = match path {
        "/api/v1/account" => r#"{"dic":"1234567890","name":"Example","sandbox":true}"#,
        "/api/v1/inbox" => r#"{"documents":[],"hasMore":false}"#,
        _ => panic!("Unexpected request {path}"),
    };
    (reqwest::StatusCode::OK, body.into())
}

#[sqlx::test(migrations = false)]
async fn switch_checks_snapshot_then_key_then_import_permission(pool: sqlx::PgPool) {
    fn refuse(_: &str, _: Option<&str>) -> (reqwest::StatusCode, String) {
        (reqwest::StatusCode::UNAUTHORIZED, "{}".into())
    }
    let (db, _) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    let (_, old) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let mut draft = old.to_proto(PROFILE);
    draft.name = "Next".into();
    draft.credentials.insert("api_key".into(), "replacement".into());
    let switch = || selection(Change::Connect, 0, &[old.id]);
    let stale = digital_postman::IPOSTAR_TRANSPORT.scope(refuse,
        service::connect_channel(&db, draft.clone(), selection(Change::Connect, 0, &[]), no_import()),
    ).await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    let refused = digital_postman::IPOSTAR_TRANSPORT.scope(refuse,
        service::connect_channel(&db, draft.clone(), switch(), no_import()),
    ).await.unwrap_err();
    assert_eq!(refused.metadata().get("kompress-message-key").unwrap(), "server-postman-key");
    let denied = digital_postman::IPOSTAR_TRANSPORT.scope(sandbox,
        service::connect_channel(&db, draft, switch(), async { Err(tonic::Status::permission_denied("import")) }),
    ).await.unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    assert!(service::load_channel(&db, PROFILE, CHANNEL).await.unwrap().1 == old);
}

#[sqlx::test(migrations = false)]
async fn stale_account_during_final_receive_never_offers_switch_anyway(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    let (_, old) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let mut draft = old.to_proto(PROFILE);
    draft.name = "Next".into();
    draft.credentials.insert("api_key".into(), "replacement".into());
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let authorize = async {
        sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE WHERE id = $1")
            .bind(old.id).execute(&pool).await.unwrap();
        Ok((&indexer, crate::modules::xml::Writer { actor, timezone: "Europe/Bratislava".into() }))
    };
    let stale = digital_postman::IPOSTAR_TRANSPORT.scope(sandbox,
        service::connect_channel(&db, draft, selection(Change::Connect, 0, &[old.id]), authorize),
    ).await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    assert_eq!(stale.metadata().get("kompress-message-key").unwrap(), "server-postman-changed");
    assert!(service::load_channel(&db, PROFILE, "Next").await.is_err());
}

#[sqlx::test(migrations = false)]
async fn one_existing_account_rename_switch_and_reuse_keep_history(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    sqlx::query("UPDATE einvoicing_channels SET name = 'ipostar-test', sandbox = TRUE")
        .execute(&pool).await.unwrap();
    let (schema, original) = service::load_channel(&db, PROFILE, "ipostar-test").await.unwrap();
    let mut conn = db.acquire().await.unwrap();
    storage::require_current(&mut conn, &original).await.unwrap();
    storage::keep_received(&mut conn, storage::NewReceived {
        schema_id: schema, channel_id: original.id, actor, receiver: &original.participant_id,
        provider_document_id: "73", metadata: &serde_json::json!({}), xml: "<Invoice/>",
    }).await.unwrap();
    drop(conn);
    let mut draft = original.to_proto(PROFILE);
    draft.name = "Sales".into();
    let rename = selection(Change::Rename, original.id, &[original.id]);
    service::rename(&db, &draft, &rename).await.unwrap();
    let (_, renamed) = service::load_channel(&db, PROFILE, "SALES").await.unwrap();
    assert_eq!(renamed.id, original.id);
    assert_eq!(renamed.credentials, original.credentials);
    draft.name = "Next".into();
    draft.credentials.insert("api_key".into(), "second".into());
    let switch = || selection(Change::Connect, 0, &[original.id]);
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let writer = crate::modules::xml::Writer { actor, timezone: "Europe/Bratislava".into() };
    let authorize = || async {
        Ok((&indexer, crate::modules::xml::Writer { actor, timezone: writer.timezone.clone() }))
    };
    digital_postman::IPOSTAR_TRANSPORT.scope(sandbox, async {
        service::connect_channel(&db, draft.clone(), switch(), authorize()).await.unwrap();
        let (_, next) = service::load_channel(&db, PROFILE, "Next").await.unwrap();
        let (_, previous) = service::load_channel(&db, PROFILE, "Sales").await.unwrap();
        assert!(previous.disabled && !next.disabled);
        let mut duplicate = draft.clone();
        duplicate.name = "sALeS".into();
        assert!(service::rename(&db, &duplicate, &selection(Change::Rename, next.id, &[next.id])).await.is_err());
        let request = api::ReceiveDocumentsRequest { profile_name: PROFILE.into(), channel: "Sales".into() };
        assert!(receive_documents(&db, actor, &request).await.is_err());
        let mut connection = db.acquire().await.unwrap();
        storage::keep_received(&mut connection, storage::NewReceived {
            schema_id: schema, channel_id: next.id, actor, receiver: &next.participant_id,
            provider_document_id: "74", metadata: &serde_json::json!({}), xml: "<Invoice/>",
        }).await.unwrap();
        drop(connection);
        let history = api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(), page_size: 1, ..Default::default()
        };
        let latest = service::list_received(&db, &history).await.unwrap();
        assert_eq!(latest.documents[0].channel, "Next");
        assert_eq!(latest.next_before_id, latest.documents[0].id);
        let page = service::list_received(&db, &api::ListReceivedDocumentsRequest {
            before_id: latest.next_before_id, ..history.clone()
        }).await.unwrap();
        assert_eq!(page.documents[0].channel, "Sales");
        assert_eq!(page.next_before_id, 0);
        let filtered = service::list_received(&db, &api::ListReceivedDocumentsRequest {
            channel: "Sales".into(), ..history
        }).await.unwrap();
        assert_eq!(filtered.documents, page.documents);
        let target = api::GetReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: "Sales".into(), id: page.documents[0].id,
        };
        assert_eq!(service::get_received(&db, &target).await.unwrap().xml, "<Invoice/>");
        assert!(postman::inbox::import_again(&db, &indexer, &writer, &target).await.unwrap().settled);
        assert!(service::delete_channel(&db, PROFILE, "Sales").await.is_err());
        service::connect_channel(&db, previous.to_proto(PROFILE),
            selection(Change::UseAgain, previous.id, &[next.id]), authorize()).await.unwrap();
        let (_, current) = service::load_channel(&db, PROFILE, "Sales").await.unwrap();
        assert!(!current.disabled && current.id == original.id && current.credentials == original.credentials);
        assert!(receive_documents(&db, actor, &request).await.is_ok());
    }).await;
}

#[sqlx::test(migrations = false)]
async fn failed_switch_rolls_back_and_production_requires_a_separate_account(pool: sqlx::PgPool) {
    fn production(path: &str, body: Option<&str>) -> (reqwest::StatusCode, String) {
        let (status, json) = sandbox(path, body);
        (status, json.replace("true", "false"))
    }

    let (db, _) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    sqlx::query("UPDATE einvoicing_channels SET sandbox = TRUE").execute(&pool).await.unwrap();
    let (_, original) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let mut draft = original.to_proto(PROFILE);
    draft.credentials.insert("api_key".into(), "production".into());
    digital_postman::IPOSTAR_TRANSPORT.scope(production, async {
        let key = selection(Change::ChangeKey, original.id, &[original.id]);
        assert!(service::connect_channel(&db, draft.clone(), key, no_import()).await.is_err());
        let switch = || service::Selection {
            waiting: Waiting::SwitchAnyway, ..selection(Change::Connect, 0, &[original.id])
        };
        draft.name = "Production".into();
        let mut broken = draft.clone();
        broken.mapping = "Missing mapping".into();
        assert!(service::connect_channel(&db, broken, switch(), no_import()).await.is_err());
        assert!(service::load_channel(&db, PROFILE, CHANNEL).await.unwrap().1 == original);
        let outcome = service::connect_channel(&db, draft, switch(), no_import()).await.unwrap();
        let Outcome::Saved(api::SavedChannel { channel: Some(saved), test: Some(test) }) = outcome else { panic!() };
        assert!(!saved.disabled);
        assert_eq!(test.environment(), api::ProviderEnvironment::Production);
        let (schema, previous) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        let mut conn = db.acquire().await.unwrap();
        let (_, account) = storage::accounts(&mut conn, schema, true).await.unwrap().into_iter()
            .find(|(channel, _)| channel.id == previous.id).unwrap();
        assert!(previous.disabled && !account.until.is_empty());
        assert_eq!(account.environment(), api::ProviderEnvironment::Sandbox);
    }).await;
}

#[sqlx::test(migrations = false)]
async fn several_enabled_accounts_require_an_explicit_choice(pool: sqlx::PgPool) {
    let (db, _) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    let (_, old) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let mut second = old.to_proto(PROFILE);
    second.name = "Second".into();
    second.disabled = true;
    second.credentials.insert("api_key".into(), "second".into());
    service::put_channel(&db, second).await.unwrap();
    sqlx::query("UPDATE einvoicing_channels SET disabled = FALSE").execute(&pool).await.unwrap();
    let (_, other) = service::load_channel(&db, PROFILE, "Second").await.unwrap();
    let mut conn = db.acquire().await.unwrap();
    assert!(storage::require_current(&mut conn, &old).await.is_err());
    assert!(storage::require_current(&mut conn, &other).await.is_err());
    let mut choice = selection(Change::UseAgain, other.id, &[old.id, other.id]);
    choice.waiting = Waiting::SwitchAnyway;
    digital_postman::IPOSTAR_TRANSPORT.scope(sandbox,
        service::connect_channel(&db, other.to_proto(PROFILE), choice, no_import()),
    ).await.unwrap();
    assert_eq!(storage::active_ids(&mut conn).await.unwrap(), [other.id]);
}

#[sqlx::test(migrations = false)]
async fn two_switches_from_one_snapshot_have_one_winner(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    let (_, old) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let switch = |name: &str| {
        let mut draft = old.to_proto(PROFILE);
        draft.name = name.into();
        draft.credentials.insert("api_key".into(), "other".into());
        service::connect_channel(&db, draft, selection(Change::Connect, 0, &[old.id]), async {
            Ok((&indexer, crate::modules::xml::Writer { actor, timezone: "Europe/Bratislava".into() }))
        })
    };
    let (a, b) = digital_postman::IPOSTAR_TRANSPORT.scope(sandbox, async {
        tokio::join!(switch("One"), switch("Two"))
    }).await;
    assert_ne!(a.is_ok(), b.is_ok());
    let loser = a.err().or_else(|| b.err()).unwrap();
    assert_eq!(loser.code(), tonic::Code::Aborted);
    let accounts = service::list_channels(&db, PROFILE).await.unwrap();
    assert_eq!(accounts.len(), 2);
    assert_eq!(accounts.iter().filter(|c| !c.disabled).count(), 1);
    assert!(accounts.iter().find(|c| c.name == CHANNEL).unwrap().disabled);
}

#[sqlx::test(migrations = false)]
async fn send_all_layouts_through_ipostar(pool: sqlx::PgPool) {
    use reqwest::StatusCode;

    fn respond(path: &str, xml: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/account" => (StatusCode::OK, r#"{"dic":"1234567890","sandbox":true}"#.into()),
            "/api/v1/validate" => {
                assert!(xml.is_some());
                (StatusCode::OK, r#"{"valid":true,"errors":0,"issues":[]}"#.into())
            }
            "/api/v1/invoices" => {
                let root = crate::modules::xml::parse(xml.unwrap()).unwrap();
                let number = crate::modules::einvoicing::ubl::Node(&root).value("ID").unwrap();
                (StatusCode::ACCEPTED, serde_json::json!({
                    "id": number.parse::<u64>().unwrap(), "invoiceRef": number,
                    "status": "QUEUED", "sandbox": true,
                    "billing": "bundle", "balanceCents": 9700,
                }).to_string())
            }
            _ => panic!("Unexpected request {path}"),
        }
    }

    let (db, actor) = profile(&pool).await;
    let sender = "0245:1234567890";
    configure(&db, sender, "fixture").await;
    let date = today();
    let layouts = super::layouts();
    let (_, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let format = crate::modules::einvoicing::format::Format::from_proto(&service::get_format(&db, FORMAT).await.unwrap()).unwrap();
    for code in invoices::TYPES {
        let doc = invoice(&db, sender, sender, code, date, Case::Kind(code), invoices::Validator::Fixture).await;
        assert!(doc.check.can_send, "{code}{}", report::issues(&doc.check));
        if code == "380" {
            for extra in [" ".repeat(5_000_000), "<cac:InvoiceLine/>".repeat(5_000)] {
                let xml = doc.check.xml.replace("</Invoice>", &format!("{extra}</Invoice>"));
                assert_eq!(xml.len(), doc.check.xml.len() + extra.len());
                let (_, checked) = crate::modules::einvoicing::review::validate(&channel, &format, &xml, &Default::default()).unwrap();
                assert!(checked.can_send(), "{:?}", checked.issues);
                assert!(checked.requires_provider);
            }
        }
        let request = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: doc.id,
            xml_sha256: doc.check.xml_sha256, ..Default::default()
        };
        let sent = digital_postman::IPOSTAR_TRANSPORT.scope(respond,
            service::send_document(&db, &request, Some(actor), date),
        ).await.unwrap();
        let delivery = sent.delivery.unwrap();
        assert_eq!(delivery.status(), api::DeliveryStatus::Submitted, "{code}: {}", delivery.response);
        assert_eq!(delivery.provider_document_id, code);
        let billing = delivery.billing.unwrap();
        assert_eq!(billing.plan.as_deref(), Some("bundle"));
        assert_eq!(billing.balance_cents, Some(9700));
        let route: serde_json::Value = sqlx::query_scalar("SELECT route FROM einvoicing_deliveries WHERE id = $1")
            .bind(delivery.id).fetch_one(&pool).await.unwrap();
        let layout = layouts.iter().find(|layout| layout.type_codes.iter().any(|c| c == code));
        assert_eq!(route["mapping"], layout.map_or(MAPPING, |l| &l.mapping));
        assert_eq!(route["format"], layout.map_or(FORMAT, |l| &l.format));
    }
}

#[sqlx::test(migrations = false)]
async fn tracked_transfers_settle_once_and_keep_issued_invoices(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::{RecordDelivery, RowFreezeState};
    use digital_postman::{MlsStatus, TransferStatus::{Failed, Issued, Sending, Sent}};
    use storage::DeliveryStatus::{Accepted, Rejected, Submitted, Tested, Unconfirmed};

    let (db, actor) = profile(&pool).await;
    if crate::auth::rbac::init_rbac(&pool).await.is_err() {
        crate::auth::rbac::reload(&pool).await.unwrap();
    }
    let sender = "0245:1234567890";
    configure(&db, sender, "fixture").await;
    let mut conn = db.acquire().await.unwrap();
    let schema = service::require_enabled(&mut conn, PROFILE).await.unwrap();
    let channel = storage::load_channel(&mut conn, schema, CHANNEL).await.unwrap();
    // Nothing was sent yet, so this only reads the database.
    postman::poll(&db, &mut Default::default(), true).await.unwrap();
    let date = today();
    for (transfer, sandbox) in [(Sent, false), (Failed, false),
        (Sent, true), (Failed, true), (Issued, false)] {
        let number = format!("K-{transfer:?}-{sandbox}");
        let doc = invoice(&db, sender, sender, &number, date, Case::Single, invoices::Validator::Fixture).await;
        assert!(doc.check.can_send, "{}", report::issues(&doc.check));
        let id = doc.id;
        let reserve = || storage::BeginDelivery {
            follows: false,
            sandbox: false,
            number: "",
            schema_id: schema, channel: &channel, layout: channel.primary_layout(), table_id: channel.table_id, record_id: id,
            xml: &doc.check.xml, document_sha256: &doc.check.xml_sha256,
            source_table_ids: std::slice::from_ref(&channel.table_id), request_sha256: &doc.check.xml_sha256,
        };
        let request = api::CheckDocumentRequest { profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: id };
        let check = || service::check_with_validator(
            &db, &request, Some(actor), date, Some(crate::auth::rbac::SUPERADMIN),
            async |_| crate::modules::einvoicing::local_validation::LocalCheck::Skipped,
        );
        let unlock = async || {
            let rev = super::values(&db, PROFILE, "einvoices", id, &["row_revision"]).await[0].parse().unwrap();
            crate::tables_data::unfreeze_row(&db, PROFILE, "einvoices", id, rev, Some(actor), "").await
        };
        let first = storage::begin_delivery(&mut conn, reserve()).await.unwrap().unwrap();
        storage::finish_delivery(&db, PROFILE, None, storage::FinishDelivery {
            billing: None,
            submission: None,
            id: first.id, status: Submitted, http_status: 202, response: "QUEUED", provider_document_id: "27",
        }).await.unwrap();
        let apply = |state, mls| postman::apply_test_transfer(&db, PROFILE, schema, &channel, first.id, state, sandbox, mls, false);
        assert_eq!(apply(Sending, None).await, None);
        let waiting = check().await.unwrap();
        assert_eq!(waiting.freeze_state(), RowFreezeState::Frozen);
        assert_eq!(waiting.delivery_state(), RecordDelivery::Waiting);
        assert!(!waiting.can_send);
        assert!(unlock().await.is_err());
        assert!(storage::begin_delivery(&mut conn, reserve()).await.unwrap().is_none());
        assert!(crate::modules::einvoicing::archive::archive_delivery(&db, PROFILE, first.id, None).await.is_err());
        let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await.unwrap();
        listener.listen("kompress_record_change").await.unwrap();
        let status = apply(transfer, None).await.unwrap();
        let notice = tokio::time::timeout(std::time::Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
        assert_eq!(notice.payload(), format!("{}:{id}", channel.table_id));
        if transfer == Sent && !sandbox {
            assert_eq!(apply(transfer, None).await, None);
            // The marker must be next, with no change from the identical observation.
            sqlx::query("NOTIFY kompress_record_change, 'done'").execute(&pool).await.unwrap();
            assert_eq!(listener.recv().await.unwrap().payload(), "done");
        }
        drop(listener);
        assert_eq!(status, if sandbox { Tested } else if transfer == Issued { Rejected } else { Accepted });
        // Simulate process loss after saving the result and before settlement.
        if transfer == Sent {
            storage::retry_pending(&db, PROFILE).await;
        } else {
            storage::settle_submission(&db, PROFILE, None, first.id, status).await;
        }
        let history = || service::list_deliveries(&db, PROFILE, CHANNEL, id);
        let saved = history().await.unwrap().remove(0);
        assert_eq!(saved.archive_id.is_some(), status == Accepted);
        assert!(!saved.can_reconcile);
        if status == Accepted {
            if transfer == Sent {
                let evidence = async || postman::evidence(&db, &api::GetDeliveryEvidenceRequest {
                    profile_name: PROFILE.into(), delivery_id: first.id,
                }).await.unwrap();
                assert!(evidence().await.evidence_json.is_empty());
                assert_eq!(postman::apply_test_transfer(&db, PROFILE, schema, &channel, first.id,
                    Sent, false, None, true).await, None);
                let before = evidence().await;
                assert!(!before.evidence_json.is_empty() && !before.receipt_xml.is_empty());
                let status = async || super::values(&db, PROFILE, "einvoices", id, &["Status", "row_revision"]).await;
                let delivered = status().await;
                assert_eq!(delivered[0], "delivered");
                assert_eq!(apply(Sent, Some(MlsStatus::Rejected)).await, None);
                let refused = status().await;
                assert_eq!(refused[0], "refused by buyer");
                assert_eq!(delivered[1], refused[1]);
                let after = evidence().await;
                assert_eq!(after.history[0].mls(), api::MlsStatus::Rejected);
                assert_eq!(after.evidence_json, before.evidence_json);
                assert_eq!(after.receipt_xml, before.receipt_xml);
                assert_eq!(history().await.unwrap()[0].archive_id, saved.archive_id);
            }
            let sealed = check().await.unwrap();
            let limited = service::check_document_for_role(&db, &request, Some(actor), date, "no_source_access").await.unwrap();
            assert_eq!(limited.delivery_state(), sealed.delivery_state());
            assert!(limited.delivery_reason.is_empty());
            assert_eq!(sealed.freeze_state(), RowFreezeState::Sealed);
            assert!(!sealed.can_send);
            if transfer == Sent {
                assert_eq!(sealed.delivery_state(), RecordDelivery::ReceiverRefused);
                assert_eq!(sealed.delivery_reason, "Receiver refused");
            } else {
                assert_eq!(sealed.delivery_state(), RecordDelivery::Undelivered);
                assert_eq!(sealed.delivery_reason, "Transfer failed");
            }
            assert!(unlock().await.is_err());
            assert!(storage::begin_delivery(&mut conn, reserve()).await.unwrap().is_none());
        } else {
            let checked = check().await.unwrap();
            assert_eq!(checked.freeze_state(), RowFreezeState::Frozen);
            assert_eq!(checked.delivery_state(), if sandbox { RecordDelivery::Tested } else { RecordDelivery::Refused });
            unlock().await.unwrap();
            assert!(check().await.unwrap().can_send);
            if sandbox && transfer == Failed {
                let real = storage::begin_delivery(&mut conn, reserve()).await.unwrap().unwrap();
                assert_ne!(first.key, real.key);
                storage::finish_delivery(&db, PROFILE, None, storage::FinishDelivery {
                    billing: None,
                    submission: None,
                    id: real.id, status: Submitted, http_status: 202, response: "QUEUED", provider_document_id: "29",
                }).await.unwrap();
                let result = postman::apply_test_transfer(&db, PROFILE, schema, &channel, real.id, Sent, false, None, false).await;
                assert_eq!(result, Some(Accepted));
                storage::retry_pending(&db, PROFILE).await;
                let delivered = check().await.unwrap();
                assert_eq!(delivered.delivery_state(), RecordDelivery::Delivered);
                assert_eq!(delivered.freeze_state(), RowFreezeState::Sealed);
                continue;
            }
            for (provider_id, expected) in [("27", api::DeliveryStatus::Rejected),
                ("28", api::DeliveryStatus::Unconfirmed), ("28", api::DeliveryStatus::Unconfirmed)] {
                let next = storage::begin_delivery(&mut conn, reserve()).await.unwrap().unwrap();
                assert_ne!(first.key, next.key);
                storage::finish_delivery(&db, PROFILE, None, storage::FinishDelivery {
                    billing: None,
                    submission: None,
                    id: next.id, status: Unconfirmed, http_status: 409, response: "Conflict", provider_document_id: provider_id,
                }).await.unwrap();
                let latest = history().await.unwrap().remove(0);
                assert_eq!(latest.status(), expected);
                if expected == api::DeliveryStatus::Unconfirmed {
                    service::reconcile_delivery(&db, &super::not_accepted(PROFILE, &latest), actor).await.unwrap();
                }
            }
        }
    }
    sqlx::query("UPDATE einvoicing_channels SET sandbox = FALSE WHERE id = $1")
        .bind(channel.id).execute(&pool).await.unwrap();
    let doc = invoice(&db, sender, sender, "K-WAITING", date, Case::Single, invoices::Validator::Fixture).await;
    let pending = storage::begin_delivery(&mut conn, storage::BeginDelivery {
        follows: false,
        sandbox: false,
        number: "",
        schema_id: schema, channel: &channel, layout: channel.primary_layout(), table_id: channel.table_id, record_id: doc.id,
        xml: &doc.check.xml, document_sha256: &doc.check.xml_sha256,
        source_table_ids: &[channel.table_id], request_sha256: &doc.check.xml_sha256,
    }).await.unwrap().unwrap();
    storage::finish_delivery(&db, PROFILE, None, storage::FinishDelivery {
        billing: None,
        submission: None,
        id: pending.id, status: Submitted, http_status: 202, response: "QUEUED", provider_document_id: "30",
    }).await.unwrap();
    let history = || service::list_deliveries(&db, PROFILE, CHANNEL, doc.id);
    let mut decision = super::not_accepted(PROFILE, &history().await.unwrap()[0]);
    decision.resolution = api::DeliveryResolution::Accepted.into();
    decision.evidence = "Provider confirmed acceptance, ticket 88".into();
    assert!(service::reconcile_delivery(&db, &decision, actor).await.is_err());
    sqlx::query("UPDATE einvoicing_deliveries SET created_at = CURRENT_TIMESTAMP - INTERVAL '25 hours' WHERE id = $1")
        .bind(pending.id).execute(&pool).await.unwrap();
    let stale = history().await.unwrap().remove(0);
    assert!(!stale.can_reconcile);
    assert!(service::reconcile_delivery(&db, &decision, actor).await.is_err());
}

#[sqlx::test(migrations = false)]
async fn blueprint_chairs_xml(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    let synthetic = "0245:1234567890";
    configure(&db, synthetic, "").await;
    let date = today();
    let invoices::Document { id: record, check, .. } =
        invoice(&db, synthetic, synthetic, "KOMPRESS-CHAIRS", date, Case::Single, invoices::Validator::Fixture).await;
    assert!(!check.can_send);
    assert!(check.issues.iter().any(|issue| issue.path == CHANNEL
        && issue.severity() == api::Severity::Error && issue.message.contains("api_key")));
    let blocked = service::send_document(&db, &api::SendDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: record,
        ..Default::default()
    }, None, date).await.unwrap_err();
    assert_eq!(blocked.code(), tonic::Code::FailedPrecondition);
    let xml = check.xml;
    for text in [CHAIRS, &date.to_string(), "Kompress Sandbox A", "Kompress Sandbox B", "KOMPRESS-CHAIRS",
        ">380<", ">EUR<", ">SANDBOX<", "<cbc:PaymentMeansCode>10<", "unitCode=\"H87\">2<",
        ">23</cbc:Percent>", ">S</cbc:ID>", ">10.00</cbc:PriceAmount>", ">20.00</cbc:LineExtensionAmount>",
        ">20.00</cbc:TaxableAmount>", ">24.60</cbc:TaxInclusiveAmount>",
    ] {
        assert!(xml.contains(text), "Unexpected synthetic invoice");
    }
    assert_eq!(xml.matches("<cac:PaymentMeans>").count(), 1);
    assert_eq!(xml.matches(r#"<cbc:CompanyID schemeID="0158">12345679</cbc:CompanyID>"#).count(), 2);
    assert_eq!(xml.matches("<cbc:CompanyID>SK1234567890</cbc:CompanyID>").count(), 2);
    save_xml(&xml);
    assert!(
        service::list_deliveries(&db, PROFILE, CHANNEL, record)
            .await
            .unwrap()
            .is_empty()
    );

    let mut tx = db.begin().await.unwrap();
    let schema_id = service::require_enabled(&mut tx, PROFILE).await.unwrap();
    let channel = storage::load_channel(&mut tx, schema_id, CHANNEL).await.unwrap();
    let channel_id = channel.id;
    let metadata = serde_json::json!({
        "senderParticipantId": synthetic,
        "receiverParticipantId": synthetic,
        "evidence": {"id": 73, "direction": "inbound", "simulated": true, "receipt": {"sent": true}}
    });
    let receipt = || storage::NewReceived {
        schema_id, channel_id, actor, receiver: synthetic, provider_document_id: "73",
        metadata: &metadata, xml: &xml,
    };
    storage::keep_received(&mut tx, receipt()).await.unwrap();
    tx.commit().await.unwrap();

    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let writer = crate::modules::xml::Writer { actor, timezone: "Europe/Bratislava".into() };
    let (id, pending) = write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(&db).await?;
        let storage::Progress::Kept(id) = storage::received_progress(&mut tx, channel_id, "73").await? else {
            panic!("Expected an unsettled inbox entry");
        };
        let claimed = storage::claim_received(&mut tx, schema_id, channel_id, id)
            .await?.expect("Missing inbox entry");
        let template = crate::modules::xml::service::template_for(
            &mut tx, schema_id, received::INVOICE_MAPPING, &claimed.xml,
        ).await?;
        let imported = crate::modules::xml::service::import_kept_on(
            &db, &mut tx, &indexer, &writer, PROFILE, &template, &claimed.xml,
        ).await?;
        let archive_id = crate::modules::einvoicing::archive::store_received(
            &mut tx, schema_id, &channel, id, &claimed, Some(actor),
        ).await?;
        storage::settle_received(&mut tx, storage::Settled {
            schema_id, channel_id, id, import_id: Some(imported.import_id), import_error: &imported.error, archive_id,
        }).await?;
        write_transaction::commit(tx, Some(actor)).await?;
        Ok((id, imported.pending))
    }).await.unwrap();
    if let Some(pending) = pending {
        pending.notify(&indexer, PROFILE);
    }

    storage::keep_received(&mut db.acquire().await.unwrap(), receipt()).await.unwrap();
    let inbox = service::list_received(&db, &api::ListReceivedDocumentsRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
    }).await.unwrap();
    assert!(inbox.documents.len() == 1 && inbox.documents[0].id == id);
    verify_receipt(&db, id, synthetic, "KOMPRESS-CHAIRS", Some(&xml)).await;
}

fn save_xml(xml: &str) {
    let Some(path) = std::env::var_os("IPOSTAR_SANDBOX_XML_PATH") else {
        return;
    };
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = checked("create new synthetic invoice file", options.open(path));
    checked("save synthetic invoice", file.write_all(xml.as_bytes()));
    checked("sync synthetic invoice", file.sync_all());
}

async fn verify_receipt(
    db: &DatabaseContext,
    id: i64,
    participant: &str,
    reference: &str,
    expected: Option<&str>,
) {
    let detail = checked(
        "received document detail",
        service::get_received(
            db,
            &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                id,
            },
        )
        .await,
    );
    let document = detail.document.expect("Missing inbox entry");
    assert!(document.settled && document.archive_id.is_some());
    assert!(document.import_error.is_empty(), "Import failed: {}", document.import_error);
    assert!(document.record_id.is_some(), "Missing imported invoice");
    assert!(document.xml_sha256 == sha256_hex(detail.xml.as_bytes()));
    assert!(
        expected.is_none_or(|xml| xml == detail.xml),
        "The returned XML changed"
    );
    assert!(
        document.sender_participant_id == participant
            && document.receiver_participant_id == participant
    );
    let evidence: serde_json::Value = checked(
        "inbox evidence",
        serde_json::from_str(&detail.evidence_json),
    );
    assert!(evidence["receipt"]["sent"] == true);
    assert!(detail.xml.contains(&format!("<cbc:ID>{reference}</cbc:ID>")));
}

#[sqlx::test(migrations = false)]
async fn journal_debit_requires_a_copy_of_the_invoice_total(pool: sqlx::PgPool) {
    use super::{PROFILE as BOOKS, fill_invoice, setup_accounts, td, values};
    use crate::catalog::shared::{column_mapping, row_data::ColumnNames, table_resolution};
    use crate::modules::accounting;

    let (db, writer) = setup(&pool, &["accounting"]).await;
    setup_accounts(&db, "EUR").await;
    import_blueprint(&db, PROFILE, crate::modules::einvoicing::presets::SK_EFAKTURA, writer.actor).await;
    let invoice = fill_invoice(&db, PROFILE, "1234567890").await;
    let column = |name: &str, field_type: &str| td::ColumnDefinition {
        name: name.into(), field_type: field_type.into(), ..Default::default()
    };
    for (table, mode) in [("journal_copy", td::LinkMode::Copied), ("journal_lookup", td::LinkMode::Lookup)] {
        crate::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
            profile_name: BOOKS.into(),
            table_name: table.into(),
            columns: vec![
                column("Number", "text"),
                column("Issued", "date"),
                column("Account", "link(accounts)"),
                column("Invoice", "link(einvoices)"),
                td::ColumnDefinition {
                    name: "Debit".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Invoice".into(),
                        source_column: "Tax inclusive total".into(),
                        mode: mode.into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                td::ColumnDefinition { currency: "EUR".into(), ..column("Credit", "money") },
            ],
            ..Default::default()
        }).await.unwrap();
        let entry = insert(&db, BOOKS, table, &[
            ("Number", "J-1"), ("Issued", "2027-01-05"), ("Invoice", &invoice.to_string()),
        ]).await;
        assert_eq!(values(&db, BOOKS, table, entry, &["Debit"]).await, ["184.50"]);

        let id = table_resolution::resolve_visible_table(&db, BOOKS, table).await.unwrap().table_definition_id;
        let columns = column_mapping::load_table_column_mappings(&db, id, &[]).await.unwrap();
        let names = ColumnNames::from_mappings(&columns).unwrap();
        let [number, account, issued, debit, credit] = ["Number", "Account", "Issued", "Debit", "Credit"]
            .map(|name| names.physical(name).unwrap());
        let mut tx = db.begin().await.unwrap();
        let result = accounting::register_accounting_definition(
            &mut tx, id, number, account, issued, debit, credit, None,
        ).await;
        if mode == td::LinkMode::Copied {
            result.unwrap();
            tx.commit().await.unwrap();
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-ledger-lookup-source");
            assert!(error.message().contains("journal_lookup.Debit"), "{error}");
            assert!(error.message().contains("journal_lookup.Invoice"), "{error}");
            tx.rollback().await.unwrap();
        }
    }
}

fn user_request<T>(actor: Uuid, input: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(input);
    request.extensions_mut().insert(crate::auth::jwt::Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
    request
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn channel_selection_and_results_travel_in_the_rpc_body(pool: sqlx::PgPool) {
    use api::einvoicing_server::Einvoicing;
    use crate::auth::rbac;
    let (db, actor) = profile(&pool).await;
    sqlx::query("UPDATE users SET role = $1 WHERE id = $2").bind(rbac::SUPERADMIN).bind(actor).execute(&pool).await.unwrap();
    if rbac::init_rbac(&pool).await.is_err() { rbac::reload(&pool).await.unwrap(); }
    let mut draft = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
    draft.name = "ipostar-test".into();
    draft.protocol = api::Protocol::Ipostar.into();
    draft.participant_id.clear();
    draft.credentials.insert("api_key".into(), "working".into());
    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(8);
    let server = crate::modules::einvoicing::grpc::EinvoicingService { db_pool: db, indexer_tx };
    let connect = || user_request(actor, api::PutChannelRequest {
        channel: Some(draft.clone()),
        selection: Some(api::ChannelSelection {
            change: Change::Connect.into(), waiting: Waiting::Fetch.into(), ..Default::default()
        }),
    });
    let mut invalid = connect();
    invalid.get_mut().selection = None;
    assert_eq!(server.put_channel(invalid).await.unwrap_err().code(), tonic::Code::Aborted);
    for value in [0, 99] {
        let mut invalid = connect();
        invalid.get_mut().selection.as_mut().unwrap().waiting = value;
        assert_eq!(server.put_channel(invalid).await.unwrap_err().code(), tonic::Code::Aborted);
    }
    let mut oversized = connect();
    oversized.get_mut().selection.as_mut().unwrap().expected_active_ids = (1..=65).rev().collect();
    assert_eq!(server.put_channel(oversized).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    let missing = digital_postman::IPOSTAR_TRANSPORT.scope(|path, _| {
        assert_eq!(path, "/api/v1/account");
        (reqwest::StatusCode::OK, r#"{"sandbox":true}"#.into())
    }, server.put_channel(connect())).await.unwrap().into_inner();
    assert!(matches!(missing.outcome, Some(Outcome::ParticipantRequired(_))));
    let refused = digital_postman::IPOSTAR_TRANSPORT.scope(|_, _| {
        (reqwest::StatusCode::UNAUTHORIZED, "{}".into())
    }, server.put_channel(connect())).await.unwrap().into_inner();
    assert!(matches!(refused.outcome, Some(Outcome::Rejected(_))));
    let response = digital_postman::IPOSTAR_TRANSPORT.scope(sandbox, server.put_channel(connect())).await.unwrap().into_inner();
    let Some(Outcome::Saved(api::SavedChannel { channel: Some(saved), test: Some(test) })) = response.outcome else { panic!() };
    assert_eq!(test.environment(), api::ProviderEnvironment::Sandbox);
    assert!(test.inbox_readable);
    assert_eq!(saved.credentials["api_key"], "");
    let listed = server.list_channels(user_request(actor, api::ListChannelsRequest {
        profile_name: PROFILE.into(), include_history: false,
    })).await.unwrap().into_inner();
    let current = listed.channels.iter().find(|item| item.channel.as_ref() == Some(&saved)).unwrap();
    let account = current.account.as_ref().unwrap();
    assert_eq!(account.environment(), api::ProviderEnvironment::Sandbox);
    assert!(account.id > 0 && account.sent.is_none());
    // A superadmin manages the connection but does not send, so the customer check is not offered.
    assert!(!account.may_lookup_participant && account.may_read_account, "{account:?}");
    assert_eq!(server.put_channel(connect()).await.unwrap_err().code(), tonic::Code::Aborted);
    let rename = api::PutChannelRequest {
        channel: Some(api::Channel { name: "Sales".into(), ..saved }),
        selection: Some(api::ChannelSelection {
            change: Change::Rename.into(), target_id: account.id, expected_active_ids: vec![account.id],
            waiting: Waiting::Fetch.into(),
        }),
    };
    let response = server.put_channel(user_request(actor, rename)).await.unwrap().into_inner();
    let Some(Outcome::Saved(api::SavedChannel { channel: Some(renamed), test: None })) = response.outcome else { panic!() };
    assert_eq!(renamed.name, "Sales");
    assert_eq!(renamed.credentials["api_key"], "");
    let (_, stored) = service::load_channel(&server.db_pool, PROFILE, "Sales").await.unwrap();
    assert_eq!(stored.credentials["api_key"], "working");
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1").bind(actor).execute(&pool).await.unwrap();
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant'").execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let access = async || {
        let response = server.list_channels(user_request(actor, api::ListChannelsRequest {
            profile_name: PROFILE.into(), include_history: false,
        })).await.unwrap().into_inner();
        response.channels.into_iter().find_map(|row| row.account.filter(|a| a.id == account.id)).unwrap()
    };
    let restricted = access().await;
    assert!(!restricted.may_read_account && !restricted.may_lookup_participant);
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:*', 'read')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let reader = access().await;
    assert!(reader.may_read_account && !reader.may_lookup_participant);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn delivery_cursors_and_account_history_are_response_fields(pool: sqlx::PgPool) {
    use api::einvoicing_server::Einvoicing;
    use crate::auth::rbac;
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    sqlx::query(
        "INSERT INTO einvoicing_deliveries (schema_id, channel_id, source_table_id, source_table_ids, record_id,
             idempotency_key, request_sha256, route, status, document_sha256, xml, sandbox)
         SELECT $1, $2, $3, ARRAY[$3], n, gen_random_uuid(), 'req', $4, 'tested', $5, '<Invoice/>', true
         FROM generate_series(1, 51) AS n",
    ).bind(schema).bind(channel.id).bind(channel.table_id)
        .bind(serde_json::json!({"protocol":channel.protocol, "endpoint":channel.endpoint, "mapping":MAPPING}))
        .bind(sha256_hex(b"<Invoice/>")).execute(&pool).await.unwrap();
    sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE, sandbox = TRUE WHERE id = $1")
        .bind(channel.id).execute(&pool).await.unwrap();
    sqlx::query("UPDATE users SET role = $1 WHERE id = $2").bind(rbac::SUPERADMIN).bind(actor).execute(&pool).await.unwrap();
    if rbac::init_rbac(&pool).await.is_err() { rbac::reload(&pool).await.unwrap(); }
    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(8);
    let server = crate::modules::einvoicing::grpc::EinvoicingService { db_pool: db, indexer_tx };
    let page = |before_id| server.list_deliveries(user_request(actor, api::ListDeliveriesRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: 0, before_id,
    }));
    assert_eq!(page(-1).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    let first = page(0).await.unwrap().into_inner();
    assert_eq!(first.deliveries.len(), 50);
    assert_eq!(first.next_before_id, first.deliveries[49].id);
    let last = page(first.next_before_id).await.unwrap().into_inner();
    assert_eq!(last.deliveries.len(), 1);
    assert!(last.deliveries[0].id < first.next_before_id);
    assert_eq!(last.next_before_id, 0);
    let history = async |include_history| {
        let accounts = server.list_channels(user_request(actor, api::ListChannelsRequest {
            profile_name: PROFILE.into(), include_history,
        })).await.unwrap().into_inner();
        accounts.channels.into_iter().find_map(|item| item.account.filter(|a| a.id == channel.id)).unwrap()
    };
    assert_eq!(history(false).await.sent, None);
    assert_eq!(history(true).await.sent, Some(51));
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1").bind(actor).execute(&pool).await.unwrap();
    let previous = history(true).await;
    assert_eq!(previous.sent, Some(51));
    assert_eq!(previous.received, Some(0));
    assert!(!previous.first_document.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn pdf_requires_inbox_read_before_contacting_the_provider(pool: sqlx::PgPool) {
    use api::einvoicing_server::Einvoicing;
    use crate::auth::rbac;
    fn historical(path: &str, body: Option<&str>) -> (reqwest::StatusCode, String) {
        assert!(body.is_none());
        let reply = match path {
            "/api/v1/account" => r#"{"dic":"1234567890","sandbox":true}"#,
            "/api/v1/invoices/82/xml" => "<Invoice/>",
            "/api/v1/invoices/82/pdf" => "%PDF-1.7 sent",
            "/api/v1/inbox/73/pdf" => "%PDF-1.7 received",
            "/api/v1/inbox/73/sbd" => "<StandardBusinessDocument/>",
            _ => panic!("Unexpected request {path}"),
        };
        (reqwest::StatusCode::OK, reply.into())
    }
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let inbox: i64 = sqlx::query_scalar(
        "INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, metadata, xml, xml_sha256, receiver, received_by)
         VALUES ($1, $2, '73', '{}', '<Invoice/>', $3, $4, $5) RETURNING id",
    ).bind(schema).bind(channel.id).bind(sha256_hex(b"<Invoice/>"))
        .bind(&channel.participant_id).bind(actor).fetch_one(&pool).await.unwrap();
    let delivery: i64 = sqlx::query_scalar(
        "INSERT INTO einvoicing_deliveries (schema_id, channel_id, source_table_id, source_table_ids, record_id,
             idempotency_key, request_sha256, route, status, document_sha256, provider_document_id, xml, sandbox)
         VALUES ($1, $2, $3, ARRAY[$3], 1, gen_random_uuid(), 'req', $5, 'tested', $4, '82', '<Invoice/>', true)
         RETURNING id",
    ).bind(schema).bind(channel.id).bind(channel.table_id).bind(sha256_hex(b"<Invoice/>"))
        .bind(serde_json::json!({"protocol":channel.protocol, "endpoint":channel.endpoint, "participant_id":channel.participant_id}))
        .fetch_one(&pool).await.unwrap();
    sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE, sandbox = TRUE WHERE id = $1")
        .bind(channel.id).execute(&pool).await.unwrap();
    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(8);
    let server = crate::modules::einvoicing::grpc::EinvoicingService { db_pool: db, indexer_tx };
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1").bind(actor).execute(&pool).await.unwrap();
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant'").execute(&pool).await.unwrap();
    if rbac::init_rbac(&pool).await.is_err() { rbac::reload(&pool).await.unwrap(); }
    let input = api::GetInvoicePdfRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), source: api::PdfSource::Auto.into(),
        document: Some(api::get_invoice_pdf_request::Document::InboxId(inbox)),
    };
    let sent = api::GetInvoicePdfRequest {
        document: Some(api::get_invoice_pdf_request::Document::DeliveryId(delivery)), ..input.clone()
    };
    let original = api::GetDeliveryXmlRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), delivery_id: delivery,
    };
    let envelope = api::GetReceivedDocumentRequest { profile_name: PROFILE.into(), channel: CHANNEL.into(), id: inbox };
    let denied = server.get_received_envelope(user_request(actor, envelope.clone())).await.unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    let denied = server.get_delivery_xml(user_request(actor, original.clone())).await.unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    for request in [&input, &sent] {
        let error = server.get_invoice_pdf(user_request(actor, request.clone())).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
    }
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:*', 'read')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let xml = server.get_delivery_xml(user_request(actor, original)).await.unwrap().into_inner();
    assert_eq!(xml.xml, "<Invoice/>");
    digital_postman::IPOSTAR_TRANSPORT.scope(historical, async {
        let file = server.get_received_envelope(user_request(actor, envelope)).await.unwrap().into_inner();
        assert_eq!(file.xml, "<StandardBusinessDocument/>");
        for (request, expected) in [(input.clone(), "%PDF-1.7 received"), (sent.clone(), "%PDF-1.7 sent")] {
            let file = server.get_invoice_pdf(user_request(actor, request)).await.unwrap().into_inner();
            assert_eq!(file.pdf, expected.as_bytes());
        }
    }).await;
    digital_postman::IPOSTAR_TRANSPORT.scope(|_, _| panic!("Unexpected provider request"), async {
        for field in ["protocol", "endpoint", "participant_id"] {
            let route = serde_json::json!({
                "protocol":channel.protocol, "endpoint":channel.endpoint, "participant_id":channel.participant_id,
                (field): "foreign",
            });
            sqlx::query("UPDATE einvoicing_deliveries SET route = $1 WHERE id = $2")
                .bind(route).bind(delivery).execute(&pool).await.unwrap();
            let error = server.get_invoice_pdf(user_request(actor, sent.clone())).await.unwrap_err();
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-account");
        }
        sqlx::query("UPDATE e_inbox SET receiver = '0245:1111111111' WHERE id = $1")
            .bind(inbox).execute(&pool).await.unwrap();
        let history = api::GetReceivedDocumentRequest { profile_name: PROFILE.into(), channel: CHANNEL.into(), id: inbox };
        let error = server.get_download_history(user_request(actor, history.clone())).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-account");
        let error = server.get_invoice_pdf(user_request(actor, input.clone())).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-account");

        sqlx::query("UPDATE einvoicing_channels SET protocol = 'sapi_sk', credentials = '{}' WHERE id = $1")
            .bind(channel.id).execute(&pool).await.unwrap();
        let error = server.get_invoice_pdf(user_request(actor, input)).await.unwrap_err();
        assert!(error.message().contains("does not provide PDFs"));
        let error = server.get_download_history(user_request(actor, history)).await.unwrap_err();
        assert!(error.message().contains("does not provide download history"));
    }).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn only_postman_managers_can_set_the_threshold(pool: sqlx::PgPool) {
    use api::einvoicing_server::Einvoicing;
    use crate::auth::rbac;
    let (db, actor) = profile(&pool).await;
    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(8);
    let server = crate::modules::einvoicing::grpc::EinvoicingService { db_pool: db, indexer_tx };
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1").bind(actor).execute(&pool).await.unwrap();
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant'").execute(&pool).await.unwrap();
    if rbac::init_rbac(&pool).await.is_err() { rbac::reload(&pool).await.unwrap(); }
    let invalid = api::SetNotifyThresholdRequest { account: None, pct: Some(101) };
    let error = server.set_notify_threshold(user_request(actor, invalid.clone())).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
    sqlx::query("UPDATE users SET role = $1 WHERE id = $2").bind(rbac::SUPERADMIN).bind(actor).execute(&pool).await.unwrap();
    let error = server.set_notify_threshold(user_request(actor, invalid)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[sqlx::test(migrations = false)]
async fn live_account_refuses_injection_before_any_post(pool: sqlx::PgPool) {
    fn production(path: &str, body: Option<&str>) -> (reqwest::StatusCode, String) {
        assert_eq!(path, "/api/v1/account");
        assert!(body.is_none());
        (reqwest::StatusCode::OK, r#"{"dic":"1234567890","sandbox":false}"#.into())
    }
    let (db, _) = profile(&pool).await;
    configure(&db, "0245:1234567890", "working").await;
    let (_, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let input = api::AddSandboxInvoiceRequest {
        account: Some(api::PostmanAccount { profile_name: PROFILE.into(), channel: CHANNEL.into(), channel_id: channel.id }),
        source: Some(api::add_sandbox_invoice_request::Source::Xml(super::EXPECTED.into())),
    };
    let error = digital_postman::IPOSTAR_TRANSPORT.scope(production,
        postman::sandbox::add(&db, "accountant", &input)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("sandbox"));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn provider_warnings_follow_the_import_into_record_review(pool: sqlx::PgPool) {
    use crate::auth::rbac;
    use common::proto::kompress::common::{provider_warning::Code, record_warning::Kind};
    fn reply(path: &str, _: Option<&str>) -> (reqwest::StatusCode, String) {
        let body = match path {
            "/api/v1/account" => r#"{"dic":"2020654321","sandbox":true}"#,
            "/api/v1/inbox" => r#"{"documents":[{"id":73,"updated_at":"2026-12-01T10:00:00Z","approval":null,"warnings":[
                {"code":"iban_changed","message":"…5671"},{"code":"future","message":"Keep me"}
            ]}],"hasMore":false,"nextCursor":"first"}"#,
            "/api/v1/inbox/73/evidence" => r#"{"id":73,"direction":"inbound","sender_id":"0245:2020999999",
                "receiver_id":"0245:2020654321","simulated":true}"#,
            "/api/v1/inbox/73/xml" => super::FULL_INVOICE,
            _ => panic!("Unexpected request {path}"),
        };
        (reqwest::StatusCode::OK, body.into())
    }
    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:2020654321", "ipk_mock_only").await;
    if rbac::init_rbac(&pool).await.is_err() { rbac::reload(&pool).await.unwrap(); }
    let request = api::ReceiveDocumentsRequest { profile_name: PROFILE.into(), channel: CHANNEL.into() };
    let mut result = digital_postman::IPOSTAR_TRANSPORT.scope(reply, receive_documents(&db, actor, &request)).await.unwrap();
    assert!(result.failures.is_empty() && !result.has_more);
    storage::report_links(&db, rbac::SUPERADMIN, &mut result.documents).await.unwrap();
    let document = &result.documents[0];
    assert!(document.settled && document.import_error.is_empty());
    assert_eq!(document.warnings.len(), 3);
    let Some(Kind::ProviderWarning(sender)) = &document.warnings[2].kind else { panic!() };
    assert_eq!(sender.code(), Code::SenderMismatch);
    let Some(Kind::ProviderWarning(first)) = &document.warnings[0].kind else { panic!() };
    assert_eq!(first.code(), Code::IbanChanged);
    let Some(Kind::ProviderWarning(next)) = &document.warnings[1].kind else { panic!() };
    assert_eq!(next.unknown_code, "future");
    assert_eq!(next.message, "Keep me");
    let table = crate::modules::xml::service::template(&db, PROFILE, received::INVOICE_MAPPING)
        .await.unwrap().scopes[0].table_id;
    let record = document.record_id.unwrap();
    let check_saved = async || {
        let mut page = service::list_received(&db, &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
        }).await.unwrap();
        storage::report_links(&db, rbac::SUPERADMIN, &mut page.documents).await.unwrap();
        assert_eq!(page.documents[0].warnings, document.warnings);
        let mut tx = db.begin().await.unwrap();
        let modules = crate::capabilities::for_table_on(&mut tx, table).await.unwrap();
        let review = modules.record_warnings(&mut tx, rbac::SUPERADMIN, table, &[record]).await.unwrap();
        assert_eq!(review[&record], document.warnings);
    };
    check_saved().await;
    let renamed = "Incoming UBL";
    let changed = sqlx::query("UPDATE xml_mappings SET name = $3 WHERE table_id = $1 AND name = $2")
        .bind(table).bind(received::INVOICE_MAPPING).bind(renamed).execute(&pool).await.unwrap();
    assert_eq!(changed.rows_affected(), 1);
    check_saved().await;
    crate::modules::xml::service::delete_mapping(&db, PROFILE, renamed).await.unwrap();
    check_saved().await;

    // A rejection made here warns in review, also while its message is queued.
    use crate::modules::einvoicing::{answers, checklist};
    let input = api::GetReceivedDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), id: document.id,
    };
    let result = digital_postman::IPOSTAR_TRANSPORT.scope(|path, body| {
        match path {
            "/api/v1/inbox/73/responses" => (reqwest::StatusCode::OK, "[]".into()),
            "/api/v1/inbox/73/response" => {
                assert!(body.is_some());
                (reqwest::StatusCode::ACCEPTED, r#"{"id":42,"status":"QUEUED"}"#.into())
            }
            _ => reply(path, body),
        }
    }, async {
        let reject = api::DecideReceivedInvoiceRequest {
            checklist: Some(api::ChecklistRequest { document: Some(input.clone()), ..Default::default() }),
            decision: api::ProviderApproval::Rejected.into(),
            tell_supplier: Some(api::InvoiceAnswer {
                status: api::AnswerStatus::Rejected.into(),
                reason_code: Some(api::AnswerReason::Price.into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        checklist::decide(&db, actor, &reject).await.unwrap();
        checklist::telling::round(&db).await.unwrap();
        answers::open(&db, &input, true).await.unwrap()
    }).await;
    assert_eq!(result.history.last().unwrap().delivery(), api::AnswerDelivery::Queued);
    assert_eq!(result.decision.unwrap().approval(), api::ProviderApproval::Rejected);
    let mut tx = db.begin().await.unwrap();
    let modules = crate::capabilities::for_table_on(&mut tx, table).await.unwrap();
    let review = modules.record_warnings(&mut tx, rbac::SUPERADMIN, table, &[record]).await.unwrap();
    let warnings = &review[&record];
    assert_eq!(warnings.len(), document.warnings.len() + 1);
    assert!(warnings.iter().any(|warning| matches!(&warning.kind, Some(Kind::RejectedDocument(_)))));
}

async fn grant_invoice_access(pool: &sqlx::PgPool, actor: Uuid) {
    use crate::auth::rbac;

    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1").bind(actor).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES
                 ('accountant', 'data:*', 'read'), ('accountant', 'data:*', 'update') ON CONFLICT DO NOTHING")
        .execute(pool).await.unwrap();
    if rbac::init_rbac(pool).await.is_err() { rbac::reload(pool).await.unwrap(); }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn outgoing_rpcs_reject_before_freezing_or_contacting_the_provider(pool: sqlx::PgPool) {
    use api::{add_sandbox_invoice_request::Source, einvoicing_server::Einvoicing};
    use crate::tables_data::{operations::row_lifecycle, row_locks::FreezeState};

    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:1234567890", "ipk_mock_only").await;
    let (_, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let record_id = super::fill_invoice(&db, PROFILE, "1234567890").await;
    let account = api::PostmanAccount { profile_name: PROFILE.into(), channel: CHANNEL.into(), channel_id: channel.id };
    grant_invoice_access(&pool, actor).await;
    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(8);
    let server = crate::modules::einvoicing::grpc::EinvoicingService { db_pool: db.clone(), indexer_tx };
    digital_postman::IPOSTAR_TRANSPORT.scope(|path, _| panic!("Unexpected provider request {path}"), async {
        let listed = server.list_channels(user_request(actor, api::ListChannelsRequest {
            profile_name: PROFILE.into(), include_history: false,
        })).await.unwrap().into_inner();
        let current = listed.channels.into_iter().find_map(|row| row.account.filter(|a| a.id == channel.id)).unwrap();
        assert!(current.may_read_account && !current.may_lookup_participant);

        assert_disabled(server.check_document(user_request(actor, api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id,
        })).await.unwrap_err());
        assert_disabled(server.send_document(user_request(actor, api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id,
            xml_sha256: sha256_hex(super::EXPECTED.as_bytes()), ..Default::default()
        })).await.unwrap_err());
        assert_disabled(server.lookup_participant(user_request(actor, api::LookupParticipantRequest {
            account: Some(account.clone()), participant_id: "0245:2020654321".into(),
        })).await.unwrap_err());
        for source in [Source::Xml(super::EXPECTED.into()), Source::IssuedRecord(record_id)] {
            assert_disabled(server.add_sandbox_invoice(user_request(actor, api::AddSandboxInvoiceRequest {
                account: Some(account.clone()), source: Some(source),
            })).await.unwrap_err());
        }
    }).await;
    assert!(service::list_deliveries(&db, PROFILE, CHANNEL, record_id).await.unwrap().is_empty());
    let mut tx = db.begin().await.unwrap();
    assert_eq!(row_lifecycle::preview_for_check(&mut tx, PROFILE, "einvoices", record_id).await.unwrap(), FreezeState::Open);
}

fn assert_disabled(error: tonic::Status) {
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-unsupported");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn interrupted_delivery_stays_locked_without_background_or_rpc_replay(pool: sqlx::PgPool) {
    use api::einvoicing_server::Einvoicing;

    let (db, actor) = profile(&pool).await;
    grant_invoice_access(&pool, actor).await;
    let sender = "0245:1234567890";
    configure(&db, sender, "ipk_mock_only").await;
    let doc = invoice(&db, sender, sender, "INTERRUPTED", today(), Case::Single, invoices::Validator::Fixture).await;
    let reservation = service::reserve_for_test(&db, PROFILE, CHANNEL, doc.id, false).await;
    let (id, key) = (reservation.id, reservation.key);
    drop(reservation);

    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(8);
    let server = crate::modules::einvoicing::grpc::EinvoicingService { db_pool: db.clone(), indexer_tx };
    digital_postman::IPOSTAR_TRANSPORT.scope(|path, _| panic!("Unexpected provider request {path}"), async {
        let mut schedule = Default::default();
        postman::poll(&db, &mut schedule, true).await.unwrap();
        assert_disabled(server.send_document(user_request(actor, api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: doc.id,
            xml_sha256: doc.check.xml_sha256.clone(), ..Default::default()
        })).await.unwrap_err());
        postman::poll(&db, &mut schedule, true).await.unwrap();
    }).await;
    let history = service::list_deliveries(&db, PROFILE, CHANNEL, doc.id).await.unwrap();
    assert_eq!(history.len(), 1);
    let original = &history[0];
    assert_eq!((original.id, original.status()), (id, api::DeliveryStatus::Failed));
    assert_eq!(original.submission_key, key.to_string());
    assert!(original.can_reconcile && !original.retried);
    let rev = super::values(&db, PROFILE, "einvoices", doc.id, &["row_revision"]).await[0].parse().unwrap();
    let error = crate::tables_data::unfreeze_row(&db, PROFILE, "einvoices", doc.id, rev, Some(actor), "").await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-invoice-waiting");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn legacy_acceptance_seals_and_archives_xml_without_issuing_the_saved_template(pool: sqlx::PgPool) {
    use crate::documents::{self, DocumentFormat, DocumentTemplateVersionInput};
    use crate::tables_data::{operations::row_lifecycle, row_locks::FreezeState};
    use common::proto::kompress::{document_data::TextTemplateAttachment, table_definition::ApplyInvoiceTemplateTableRequest};

    let (db, writer) = setup(&pool, &["documents_text"]).await;
    import_blueprint(&db, PROFILE, crate::modules::einvoicing::presets::SK_EFAKTURA, writer.actor).await;
    grant_invoice_access(&pool, writer.actor).await;
    let sender = "0245:1234567890";
    configure(&db, sender, "ipk_mock_only").await;
    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let doc = invoice(&db, sender, sender, "LEGACY", today(), Case::Single, invoices::Validator::Fixture).await;
    let name = "Legacy invoice";
    let version = documents::register_document_template_version(&db, DocumentTemplateVersionInput {
        template_name: name.into(), input_table_name: "einvoices".into(), format: DocumentFormat::PlainText,
        source_code: "Invoice {{ einvoices.Number }}".into(), renderer_version: common::text_template::VERSION.into(),
        pdf_layout: None, created_by: None,
    }).await.unwrap();
    crate::table_definition::apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        profile_name: super::PROFILE.into(), template_name: name.into(), template_version_id: version.id,
        existing_tables: Some(TextTemplateAttachment { root_table: "einvoices".into(), lists: vec![] }),
        ..Default::default()
    }).await.unwrap();

    // An earlier server saved the template at reservation. Acceptance arrived later.
    let id = service::reserve_for_test(&db, PROFILE, CHANNEL, doc.id, false).await.id;
    let choice = serde_json::json!({"profile": super::PROFILE, "template": name, "actor": writer.actor});
    sqlx::query("UPDATE einvoicing_deliveries SET route = route || jsonb_build_object('printed', $2::jsonb) WHERE id = $1")
        .bind(id).bind(choice).execute(&pool).await.unwrap();
    storage::finish_delivery(&db, PROFILE, Some(writer.actor), storage::FinishDelivery {
        id, status: storage::DeliveryStatus::Submitted, http_status: 202, response: "QUEUED",
        provider_document_id: "27", submission: None, billing: None,
    }).await.unwrap();
    let status = postman::apply_test_transfer(&db, PROFILE, schema, &channel, id,
        digital_postman::TransferStatus::Sent, false, None, true).await;
    assert_eq!(status, Some(storage::DeliveryStatus::Accepted));
    storage::retry_pending(&db, PROFILE).await;
    let saved = service::list_deliveries(&db, PROFILE, CHANNEL, doc.id).await.unwrap().remove(0);
    let tracking = saved.tracking.unwrap();
    assert_eq!(tracking.transfer(), api::TransferStatus::Sent);
    assert!(tracking.has_evidence && tracking.has_receipt);
    let entry = crate::modules::legal_archive::service::get_entry(&db, PROFILE, saved.archive_id.unwrap()).await.unwrap();
    assert_eq!(entry.media_type, "application/xml");
    assert_eq!(entry.content, doc.check.xml.as_bytes());
    let mut tx = db.begin().await.unwrap();
    assert_eq!(row_lifecycle::preview_for_check(&mut tx, PROFILE, "einvoices", doc.id).await.unwrap(), FreezeState::Sealed);
    let issued: i64 = sqlx::query_scalar("SELECT count(*) FROM doc_draft_cycles WHERE finalized_at IS NOT NULL")
        .fetch_one(&mut *tx).await.unwrap();
    assert_eq!(issued, 0);
    assert!(!crate::modules::einvoicing::issuance::exists(&mut tx, schema, channel.table_id, doc.id).await.unwrap());
}

#[sqlx::test(migrations = false)]
async fn receive_finishes_the_page_before_limited_warning_details(pool: sqlx::PgPool) {
    use reqwest::StatusCode;
    use std::sync::atomic::{AtomicUsize, Ordering};
    static XML: AtomicUsize = AtomicUsize::new(0);

    fn reply(path: &str, _: Option<&str>) -> (StatusCode, String) {
        let body = match path {
            "/api/v1/account" => r#"{"dic":"2020654321","sandbox":true}"#.to_owned(),
            "/api/v1/inbox" => r#"{"documents":[
                {"id":73,"updated_at":"2026-12-01T10:00:00Z"},
                {"id":74,"updated_at":"2026-12-01T10:00:01Z"},
                {"id":75,"updated_at":"2026-12-01T10:00:02Z"}
            ],"hasMore":false,"nextCursor":"first"}"#.to_owned(),
            "/api/v1/inbox/73/evidence" | "/api/v1/inbox/74/evidence" | "/api/v1/inbox/75/evidence" =>
                r#"{"direction":"inbound","sender_id":"0245:2020123456","receiver_id":"0245:2020654321","simulated":true}"#.to_owned(),
            "/api/v1/inbox/73/xml" | "/api/v1/inbox/74/xml" | "/api/v1/inbox/75/xml" => {
                let n = XML.fetch_add(1, Ordering::SeqCst);
                super::FULL_INVOICE.replace("INV-7", &format!("INV-{n}"))
            }
            "/api/v1/inbox/73" => {
                assert_eq!(XML.load(Ordering::SeqCst), 3);
                r#"{"id":73,"warnings":[{"code":"new_supplier","message":"New"}]}"#.to_owned()
            }
            "/api/v1/inbox/74" => return (StatusCode::FORBIDDEN, "{}".into()),
            _ => panic!("Unexpected request {path}"),
        };
        (StatusCode::OK, body)
    }
    fn limited(path: &str, _: Option<&str>) -> (StatusCode, String) {
        match path {
            "/api/v1/account" => reply(path, None),
            "/api/v1/inbox" => (StatusCode::OK, r#"{"documents":[
                {"id":74,"updated_at":"2026-12-02T10:00:01Z"},
                {"id":75,"updated_at":"2026-12-02T10:00:02Z"}
            ],"hasMore":false,"nextCursor":"second"}"#.into()),
            "/api/v1/inbox/74" => (StatusCode::TOO_MANY_REQUESTS, "{}".into()),
            _ => panic!("Unexpected request {path}"),
        }
    }

    let (db, actor) = profile(&pool).await;
    configure(&db, "0245:2020654321", "ipk_mock_only").await;
    let input = api::ReceiveDocumentsRequest { profile_name: PROFILE.into(), channel: CHANNEL.into() };
    let receive = || receive_documents(&db, actor, &input);
    let first = digital_postman::IPOSTAR_TRANSPORT.scope(reply, receive()).await.unwrap();
    assert_eq!(first.documents.len(), 3);
    assert_eq!(first.documents[0].warnings.len(), 1);
    assert!(first.warning_notice.contains("denied access") && first.failures.is_empty() && !first.has_more);
    let second = digital_postman::IPOSTAR_TRANSPORT.scope(limited, receive()).await.unwrap();
    assert!(second.warning_notice.contains("Too many requests") && second.failures.is_empty() && !second.has_more);
    assert!(second.documents.is_empty());
}

#[sqlx::test(migrations = false)]
async fn outgoing_cursor_keeps_a_late_refusal_for_a_previous_postman_until_verified(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::RecordDelivery;
    use digital_postman::IPOSTAR_TRANSPORT;
    fn reply(path: &str, body: Option<&str>) -> (reqwest::StatusCode, String) {
        assert!(body.is_none());
        let reply = match path {
            "/api/v1/account" => r#"{"dic":"2020123456","sandbox":false}"#,
            "/api/v1/invoices" => r#"{"items":[
                {"id":812,"updated_at":"2026-11-19T10:00:02Z","status":"SENT"},
                {"id":812,"updated_at":"2026-12-01T10:00:02Z","status":"SENT","mls_status":"ACCEPTED"},
                {"id":999,"updated_at":"2026-12-02T10:00:02Z","status":"SENT"},
                {"id":812,"updated_at":"2026-12-03T10:00:02Z","status":"SENT","mls_status":"REJECTED","mls_reason":"Wrong order"}
            ],"nextCursor":"out-2","hasMore":false}"#,
            "/api/v1/invoices/812/xml" => super::FULL_INVOICE,
            "/api/v1/invoices/812" => r#"{"id":812,"invoice_ref":"INV-7","status":"SENT","sandbox":false,
                "mls_status":"ACCEPTED","mls_at":"2026-12-01T10:00:02Z"}"#,
            "/api/v1/invoices/812/evidence" => r#"{"id":812,"direction":"outbound","simulated":false,
                "sender_id":"0245:2020123456","receiver_id":"0245:2020654321","receipt":{"received":true}}"#,
            _ => panic!("Unexpected request {path}"),
        };
        (reqwest::StatusCode::OK, reply.into())
    }
    let (db, _) = profile(&pool).await;
    configure(&db, "0245:2020123456", "working").await;
    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO einvoicing_deliveries (schema_id, channel_id, source_table_id, source_table_ids, record_id,
            idempotency_key, request_sha256, route, status, document_sha256, provider_document_id, xml, created_at)
         VALUES ($1, $2, $3, ARRAY[$3], 1, gen_random_uuid(), 'req', $4, 'accepted', $5, '812', $6,
                 CURRENT_TIMESTAMP - INTERVAL '30 days') RETURNING id",
    ).bind(schema).bind(channel.id).bind(channel.table_id)
        .bind(serde_json::json!({"protocol":channel.protocol, "endpoint":channel.endpoint,
            "participant_id":channel.participant_id, "mapping":MAPPING}))
        .bind(sha256_hex(super::FULL_INVOICE.as_bytes())).bind(super::FULL_INVOICE)
        .fetch_one(&pool).await.unwrap();
    sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE, sandbox = FALSE WHERE id = $1")
        .bind(channel.id).execute(&pool).await.unwrap();
    let snapshot = async || sqlx::query_as::<_, (String, bool, i32)>(
        "SELECT c.outgoing_cursor, d.pending_change IS NOT NULL, d.record_delivery
         FROM einvoicing_channels c JOIN einvoicing_deliveries d ON d.channel_id = c.id WHERE d.id = $1",
    ).bind(id).fetch_one(&pool).await.unwrap();

    // A provider ID alone cannot establish that this is our invoice.
    let mut schedule = Default::default();
    IPOSTAR_TRANSPORT.scope(|path, body| {
        if path.ends_with("/xml") {
            return (reqwest::StatusCode::OK, "<Other/>".into());
        }
        reply(path, body)
    }, postman::poll(&db, &mut schedule, true)).await.unwrap();
    assert_eq!(snapshot().await, ("out-2".into(), true, RecordDelivery::Accepted as i32));
    IPOSTAR_TRANSPORT.scope(|_, _| panic!("Too early to retry verification"),
        postman::poll(&db, &mut schedule, false)).await.unwrap();

    // A new worker sees a revoked key. One failed account probe defers the
    // pending verification as well as the feed, without forgetting either.
    use std::sync::atomic::{AtomicUsize, Ordering};
    static PROBES: AtomicUsize = AtomicUsize::new(0);
    let mut restarted = Default::default();
    IPOSTAR_TRANSPORT.scope(|path, _| {
        assert_eq!(path, "/api/v1/account");
        PROBES.fetch_add(1, Ordering::SeqCst);
        (reqwest::StatusCode::UNAUTHORIZED, "{}".into())
    }, postman::poll(&db, &mut restarted, true)).await.unwrap();
    assert_eq!(PROBES.load(Ordering::SeqCst), 1);
    // The refused key of an earlier postman matters only while its last invoices can change.
    for (age, shown) in [(1, true), (30, false)] {
        sqlx::query("UPDATE einvoicing_deliveries SET created_at = CURRENT_TIMESTAMP - make_interval(days => $2) WHERE id = $1")
            .bind(id).bind(age).execute(&pool).await.unwrap();
        assert_eq!(service::following_problem(&db, PROFILE, "").await.unwrap().is_some(), shown);
    }
    IPOSTAR_TRANSPORT.scope(|_, _| panic!("Too early to retry the revoked key"),
        postman::poll(&db, &mut restarted, true)).await.unwrap();
    assert_eq!(snapshot().await, ("out-2".into(), true, RecordDelivery::Accepted as i32));

    sqlx::query("UPDATE einvoicing_channels SET credentials = $2, updated_at = clock_timestamp() WHERE id = $1")
        .bind(channel.id).bind(serde_json::json!({"api_key":"replacement"})).execute(&pool).await.unwrap();
    IPOSTAR_TRANSPORT.scope(|path, body| {
        if path == "/api/v1/invoices" {
            return (reqwest::StatusCode::OK, r#"{"items":[],"nextCursor":"out-3","hasMore":false}"#.into());
        }
        reply(path, body)
    }, postman::poll(&db, &mut restarted, true)).await.unwrap();
    assert_eq!(snapshot().await, ("out-3".into(), false, RecordDelivery::ReceiverRefused as i32));
    // A successful collection returns this account to its normal schedule.
    IPOSTAR_TRANSPORT.scope(|path, body| {
        if path == "/api/v1/invoices" {
            return (reqwest::StatusCode::OK, r#"{"items":[],"nextCursor":"out-4","hasMore":false}"#.into());
        }
        reply(path, body)
    }, postman::poll(&db, &mut restarted, true)).await.unwrap();
    assert_eq!(snapshot().await, ("out-4".into(), false, RecordDelivery::ReceiverRefused as i32));

    // The change was consumed. The detail still reports the December 1 acceptance.
    let refreshed = IPOSTAR_TRANSPORT.scope(reply, postman::sync(&db, PROFILE, id)).await.unwrap();
    assert_eq!(refreshed.tracking.unwrap().mls(), api::MlsStatus::Rejected);
    assert_eq!(snapshot().await, ("out-4".into(), false, RecordDelivery::ReceiverRefused as i32));
    let evidence = postman::evidence(&db, &api::GetDeliveryEvidenceRequest {
        profile_name: PROFILE.into(), delivery_id: id,
    }).await.unwrap();
    assert_eq!(evidence.history.len(), 1);
    assert_eq!(evidence.history[0].mls(), api::MlsStatus::Rejected);
    assert!(evidence.history[0].mls_at.is_empty());
    assert_eq!(evidence.history[0].mls_reason, "Wrong order");
}
