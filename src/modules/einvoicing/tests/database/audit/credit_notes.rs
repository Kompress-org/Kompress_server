//! Amounts that a new credit note takes over from the issued invoice.

use super::super::{
    CHANNEL, MAPPING, PROFILE, build_preset, child_ids, fill_document_in, fill_invoice, insert,
    outgoing_sapi_channel, setup, type_over, values,
};
use crate::auth::rbac;
use crate::db::DatabaseContext;
use crate::modules::einvoicing::{service, storage};
use crate::modules::xml::service as xml;
use common::proto::kompress::einvoicing as api;
use tokio::sync::mpsc;

/// Issues the invoice and presses both buttons on its delivery. Returns the
/// new credit note and the new correction.
async fn drafts(
    pool: &sqlx::PgPool,
    db: &DatabaseContext,
    actor: uuid::Uuid,
    invoice: i64,
) -> [i64; 2] {
    if rbac::init_rbac(pool).await.is_err() {
        rbac::reload(pool).await.expect("setup: roles");
    }
    service::put_channel(db, outgoing_sapi_channel("http://127.0.0.1:8080".into()))
        .await
        .expect("setup: channel");
    let (schema, channel) = service::load_channel(db, PROFILE, CHANNEL)
        .await
        .expect("setup: channel");
    let mut tx = db.begin().await.expect("setup: transaction");
    crate::tables_data::operations::row_lifecycle::freeze_for_check(
        &mut tx,
        PROFILE,
        "einvoices",
        invoice,
        Some(actor),
    )
    .await
    .expect("setup: lock");
    let (_, template) = xml::mapping_on(&mut tx, schema, MAPPING)
        .await
        .expect("setup: mapping");
    let sent = xml::export_template_on(&mut tx, schema, &template, invoice)
        .await
        .expect("setup: export")
        .xml;
    let hash = crate::digest::sha256_hex(sent.as_bytes());
    let delivery = storage::begin_delivery(
        &mut tx,
        storage::BeginDelivery {
            follows: false,
            sandbox: false,
            schema_id: schema,
            channel: &channel,
            layout: channel.primary_layout(),
            table_id: channel.table_id,
            record_id: invoice,
            xml: &sent,
            document_sha256: &hash,
            source_table_ids: &[channel.table_id],
            request_sha256: &hash,
        },
    )
    .await
    .expect("setup: delivery")
    .expect("setup: first delivery")
    .id;
    tx.commit().await.expect("setup: commit");
    storage::finish_delivery(
        db,
        PROFILE,
        Some(actor),
        storage::FinishDelivery {
            id: delivery,
            status: storage::DeliveryStatus::Accepted,
            http_status: 200,
            response: "OK",
            provider_document_id: "issued",
        },
    )
    .await
    .expect("setup: acceptance");
    let preferences = crate::tables_data::grpc::load_user_table_preferences(db, actor)
        .await
        .expect("setup: preferences");
    let (indexer, _receiver) = mpsc::channel(64);
    let mut ids = [0i64; 2];
    for (id, kind) in ids
        .iter_mut()
        .zip([api::DraftKind::CreditNote, api::DraftKind::Correction])
    {
        let request = api::CreateInvoiceDraftRequest {
            profile_name: PROFILE.into(),
            delivery_id: delivery,
            kind: kind.into(),
            operation_id: uuid::Uuid::new_v4().to_string(),
        };
        *id = service::draft::create(
            db,
            &request,
            actor,
            rbac::SUPERADMIN,
            &preferences,
            &indexer,
        )
        .await
        .expect("setup: draft")
        .record_id;
    }
    ids
}

/// The document's row in a child table whose `column` reads `value`.
async fn child(db: &DatabaseContext, table: &str, document: i64, column: &str, value: &str) -> i64 {
    for id in child_ids(db, table, "Invoice", document).await {
        if values(db, PROFILE, table, id, &[column]).await == [value] {
            return id;
        }
    }
    panic!("setup: {table} of {document} has no {column} {value}")
}

/// Leaves one piece of `item` on the credit note.
async fn return_one(db: &DatabaseContext, credit: i64, item: &str) {
    let line = child(db, "einvoice_lines", credit, "Item", item).await;
    type_over(db, "einvoice_lines", line, &[("Quantity", "1")]).await;
}

/// The customer paid the invoice and returns everything, but the new credit note says nothing is to be paid back.
#[sqlx::test(migrations = false)]
async fn a_new_credit_note_drops_the_amount_paid_on_the_invoice(pool: sqlx::PgPool) {
    let (db, writer) = setup(&pool, &[]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    type_over(&db, "einvoices", invoice, &[("Prepaid amount", "184.50")]).await;
    let [credit, correction] = drafts(&pool, &db, writer.actor, invoice).await;
    let read = async |id: i64| {
        values(
            &db,
            PROFILE,
            "einvoices",
            id,
            &[
                "Type code",
                "Tax inclusive total",
                "Prepaid amount",
                "Payable amount",
            ],
        )
        .await
    };
    assert_eq!(
        read(correction).await,
        ["384", "184.50", "184.50", "0.00"],
        "setup: a correction repeats the invoice"
    );
    let copy = read(credit).await;
    assert_eq!(
        copy[..2],
        ["381", "184.50"],
        "setup: everything is credited"
    );
    assert_ne!(
        copy[2], "184.50",
        "AMT-1: the credit note keeps the amount paid on the invoice and pays back {}",
        copy[3]
    );
}

/// A part of an invoice in CZK is returned, but the credit note states the VAT in EUR of the whole invoice.
/// A full credit note may keep the amount, so this looks only after a part is taken back.
#[sqlx::test(migrations = false)]
async fn a_partial_credit_note_drops_the_vat_in_eur_of_the_invoice(pool: sqlx::PgPool) {
    let (db, writer) = setup(&pool, &[]).await;
    build_preset(&db).await;
    let invoice = fill_document_in(&db, PROFILE, "2020123456", "CZK").await;
    type_over(
        &db,
        "einvoices",
        invoice,
        &[("VAT currency code", "EUR"), ("VAT in EUR", "1.38")],
    )
    .await;
    let [credit, correction] = drafts(&pool, &db, writer.actor, invoice).await;
    let read = async |id: i64| {
        values(
            &db,
            PROFILE,
            "einvoices",
            id,
            &["Type code", "Currency code", "Tax total", "VAT in EUR"],
        )
        .await
    };
    assert_eq!(
        read(correction).await,
        ["384", "CZK", "34.50", "1.38"],
        "setup: a correction repeats the invoice"
    );
    return_one(&db, credit, "Consulting").await;
    let copy = read(credit).await;
    assert_eq!(
        copy[..3],
        ["381", "CZK", "9.66"],
        "setup: a part of the VAT is credited"
    );
    assert_ne!(
        copy[3], "1.38",
        "AMT-2: 9.66 CZK of the 34.50 CZK is credited, but the VAT in EUR is that of the whole invoice"
    );
}

/// VAT amounts typed on the invoice stay whole when a part is returned, and Peppol then refuses the credit note.
/// The typed amounts equal the calculated ones, as on every invoice made from an order. This covers the copy,
/// not the sales profile that types them.
#[sqlx::test(migrations = false)]
async fn typed_vat_amounts_follow_a_partial_credit_note(pool: sqlx::PgPool) {
    let (db, writer) = setup(&pool, &[]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    let typed = child(&db, "einvoice_vat", invoice, "VAT rate", "23").await;
    type_over(
        &db,
        "einvoice_vat",
        typed,
        &[("Taxable amount", "150.00"), ("Tax amount", "34.50")],
    )
    .await;
    // Nobody types over this rate, so it is the control.
    let root = invoice.to_string();
    let automatic = insert(
        &db,
        PROFILE,
        "einvoice_vat",
        &[("Invoice", &root), ("VAT category", "S"), ("VAT rate", "5")],
    )
    .await;
    insert(
        &db,
        PROFILE,
        "einvoice_lines",
        &[
            ("Invoice", &root),
            ("Line ID", "3"),
            ("Item", "Book"),
            ("Quantity", "2"),
            ("Unit price", "10.00"),
            ("VAT row", &automatic.to_string()),
        ],
    )
    .await;
    let [credit, _] = drafts(&pool, &db, writer.actor, invoice).await;
    for item in ["Consulting", "Book"] {
        return_one(&db, credit, item).await;
    }
    let read = async |rate: &str| {
        let row = child(&db, "einvoice_vat", credit, "VAT rate", rate).await;
        values(
            &db,
            PROFILE,
            "einvoice_vat",
            row,
            &["Taxable amount", "Tax amount"],
        )
        .await
    };
    assert_eq!(
        read("5").await,
        ["10.00", "0.50"],
        "setup: calculated VAT follows the returned part"
    );
    assert_eq!(
        read("23").await,
        ["42.00", "9.66"],
        "AMT-4: the VAT of the credit note does not match its lines"
    );
}
