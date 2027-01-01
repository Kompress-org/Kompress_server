//! A delivery an earlier server left open keeps its invoice and its key.

use super::super::{type_over, values};
use super::*;
use common::proto::kompress::tables_data::{RecordDelivery, RecordLockState};
use storage::DeliveryStatus::{Failed, Submitted, Tested, Unconfirmed};

const SENDER: &str = "0245:1234567890";

/// The numbers a person can still issue.
async fn listed(db: &DatabaseContext) -> Vec<String> {
    crate::modules::einvoicing::prepared::page(db, crate::auth::rbac::SUPERADMIN, &api::ListPreparedInvoicesRequest {
        profile_name: PROFILE.into(), before_id: 0,
    }).await.unwrap().invoices.into_iter().map(|invoice| invoice.number).collect()
}

#[sqlx::test(migrations = false)]
async fn an_open_delivery_holds_the_invoice_until_it_was_only_a_try(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    configure(&db, SENDER, "fixture").await;
    let id = invoice(&db, SENDER, SENDER, "KEY-1", today(), Case::Single, invoices::Validator::Fixture).await.id;
    assert_eq!(listed(&db).await, ["KEY-1"]);
    let sent = deliveries::seed(&db, PROFILE, CHANNEL, id, true).await;
    let held = async || {
        assert!(listed(&db).await.is_empty());
        let refused = preview(&db, PROFILE, id).await.unwrap_err();
        assert_eq!(message_key(&refused), "server-outgoing-pending");
    };
    held().await;
    for (status, http, provider_id) in [(Failed, 0, ""), (Unconfirmed, 202, ""), (Submitted, 202, "27")] {
        deliveries::answer(&db, sent.id, status, http, provider_id, "").await;
        held().await;
    }

    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let settled = postman::apply_test_transfer(&db, PROFILE, schema, &channel, sent.id,
        digital_postman::TransferStatus::Sent, true, None, false).await.unwrap();
    assert_eq!(settled, Tested);
    storage::settle_submission(&db, PROFILE, None, sent.id, settled).await;
    assert_eq!(listed(&db).await, ["KEY-1"]);
    assert!(preview(&db, PROFILE, id).await.unwrap().can_issue);

    let revision = values(&db, PROFILE, "einvoices", id, &["row_revision"]).await[0].parse().unwrap();
    crate::tables_data::unlock_record_manually(&db, PROFILE, "einvoices", id, revision, Some(actor), "").await.unwrap();
    type_over(&db, "einvoices", id, &[("Number", "KEY-2")]).await;
    assert_eq!(listed(&db).await, ["KEY-2"]);
    assert!(preview(&db, PROFILE, id).await.unwrap().xml.contains("<cbc:ID>KEY-2</cbc:ID>"));
}

#[sqlx::test(migrations = false)]
async fn an_interrupted_send_stays_out_of_manual_issuance_and_keeps_its_key(pool: sqlx::PgPool) {
    let (db, _) = profile(&pool).await;
    configure(&db, SENDER, "fixture").await;
    let id = invoice(&db, SENDER, SENDER, "KEY-3", today(), Case::Single, invoices::Validator::Fixture).await.id;
    invoice(&db, SENDER, SENDER, "KEY-4", today(), Case::Single, invoices::Validator::Fixture).await;

    // The earlier server stopped in the middle and left only the saved reservation.
    let deliveries::Seeded { key, .. } = deliveries::seed(&db, PROFILE, CHANNEL, id, false).await;
    // A list read neither releases the reservation nor offers manual issuance.
    assert_eq!(listed(&db).await, ["KEY-4"]);
    assert_eq!(record_state(&db, PROFILE, id).await, (RecordLockState::Locked, RecordDelivery::Waiting));
    storage::release_abandoned(&db, PROFILE).await;
    assert_eq!(listed(&db).await, ["KEY-4"]);
    assert_eq!(message_key(&preview(&db, PROFILE, id).await.unwrap_err()), "server-outgoing-pending");
    assert_eq!(record_state(&db, PROFILE, id).await, (RecordLockState::Locked, RecordDelivery::SendAgain));
    let uncertain = crate::i18n::text("server-postman-uncertain");
    let history = service::list_deliveries(&db, PROFILE, CHANNEL, id).await.unwrap();
    assert_eq!((history[0].status(), &history[0].submission_key), (api::DeliveryStatus::Failed, &key.to_string()));
    assert_eq!(history[0].submission_advice, uncertain);
    // After a change of the postman the key is of no use, so nothing says so.
    for (disabled, advice) in [(true, ""), (false, uncertain.as_str())] {
        sqlx::query("UPDATE einvoicing_channels SET disabled = $1").bind(disabled).execute(&pool).await.unwrap();
        let history = service::list_deliveries(&db, PROFILE, CHANNEL, id).await.unwrap();
        assert_eq!(history[0].submission_advice, advice);
    }
}
