use super::*;
use common::proto::kompress::tables_data::{self as wire, tables_data_server::TablesData};

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn issued_invoice_stays_valid_and_copy_has_no_order_number_delivery_or_archive(
    pool: sqlx::PgPool,
) {
    let case = Case::new(&pool).await;
    let actor = case.actor;
    let order = case.order(YEAR, "F-COPY").await;
    let preview = case.preview(actor, order.invoice, None).await.unwrap();
    let mut issue = reviewed(order.invoice, &preview);
    issue.confirm_missing_file = true;
    let issued = case.issue(actor, &issue).await.unwrap();
    let service = crate::tables_data::grpc::TablesDataService {
        db_pool: case.db.clone(),
        indexer_tx: case.service.indexer_tx.clone(),
    };
    let before = case.footprint().await;
    let original = wire::ProtectedRecord {
        profile_name: YEAR.into(),
        table_name: "einvoices".into(),
        id: order.invoice,
    };
    let expected_revision = values(
        &case.db,
        PROFILE,
        "einvoices",
        order.invoice,
        &["row_revision"],
    )
    .await[0]
        .parse()
        .unwrap();
    let review = service
        .review_record_protection(case.asks(
            actor,
            wire::RecordProtectionRequest {
                record: Some(original.clone()),
                expected_revision,
                columns: vec![],
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(review.outcome(), wire::ProtectionOutcome::CreateCopy);
    assert_eq!(
        review.reasons[0].cause(),
        wire::ProtectionCause::InvoiceIssued
    );
    let change = wire::ProtectedChangeRequest {
        confirmation: review.confirmation.clone(),
        change: Some(wire::protected_change_request::Change::Update(
            wire::PutTableDataConfirmedRequest {
                update: Some(wire::PutTableDataRequest {
                    profile_name: YEAR.into(),
                    table_name: "einvoices".into(),
                    id: order.invoice,
                    expected_revision,
                    data: [(
                        "Note".into(),
                        crate::catalog::shared::cell::Cell::Text("Changed".into())
                            .to_proto()
                            .into(),
                    )]
                    .into(),
                }),
                owner_move: None,
            },
        )),
    };
    assert!(
        service
            .apply_protected_change(case.asks(actor, change))
            .await
            .is_err()
    );
    let copy = wire::CopyIssuedInvoiceRequest {
        record: Some(original),
        expected_revision,
        confirmation: review.confirmation,
    };
    let draft = service
        .copy_issued_invoice(case.asks(actor, copy.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(draft.new_id, order.invoice);
    assert!(
        service
            .copy_issued_invoice(case.asks(actor, copy))
            .await
            .is_err()
    );
    assert_eq!(
        values(&case.db, PROFILE, "einvoices", draft.new_id, &["Number"]).await,
        [""]
    );
    assert_eq!(
        tables_status(&case.db, draft.new_id).await.as_deref(),
        Some("draft")
    );
    assert_eq!(
        tables_status(&case.db, order.invoice).await.as_deref(),
        Some("issued")
    );
    let linked:bool=sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM table_connection_reviews r JOIN table_definitions t ON t.id = r.target_table WHERE t.table_name = 'einvoices' AND r.target_id = $1)")
        .bind(draft.new_id).fetch_one(&pool).await.unwrap();
    assert!(!linked);
    let copied:i64=sqlx::query_scalar("SELECT (details->>'new_id')::bigint FROM row_audit_events WHERE event_kind = 'issued_copied' AND row_id = $1 AND actor_id = $2")
        .bind(order.invoice).bind(actor).fetch_one(&pool).await.unwrap();
    assert_eq!(copied, draft.new_id);
    let after = case.footprint().await;
    for key in ["archive", "issues", "deliveries", "locks"] {
        assert_eq!(before[key], after[key])
    }
    try_type_over(
        &case.db,
        PROFILE,
        "einvoices",
        draft.new_id,
        &[("Note", "Change")],
    )
    .await
    .unwrap();
    case.archive(order.invoice, &issued, &preview.xml, &[])
        .await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn correcting_a_frozen_order_keeps_the_issued_invoice_and_hides_it_from_nonreaders(
    pool: sqlx::PgPool,
) {
    let case = Case::new(&pool).await;
    let actor = case.actor;
    let order = case.order(YEAR, "F-ORIGINAL").await;
    let preview = case.preview(actor, order.invoice, None).await.unwrap();
    let mut issue = reviewed(order.invoice, &preview);
    issue.confirm_missing_file = true;
    case.issue(actor, &issue).await.unwrap();
    let service = crate::tables_data::grpc::TablesDataService {
        db_pool: case.db.clone(),
        indexer_tx: case.service.indexer_tx.clone(),
    };
    let expected_revision = values(&case.db, YEAR, "orders", order.id, &["row_revision"]).await[0]
        .parse()
        .unwrap();
    let request = wire::RecordProtectionRequest {
        record: Some(wire::ProtectedRecord {
            profile_name: YEAR.into(),
            table_name: "orders".into(),
            id: order.id,
        }),
        expected_revision,
        columns: vec!["Number".into()],
    };
    let reader = person(
        &case.db,
        "order_reader",
        &[(&rbac::table_object(YEAR, "orders"), "read")],
    )
    .await;
    let redacted = service
        .review_record_protection(case.asks(reader, request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(
        redacted
            .reasons
            .iter()
            .all(|r| r.source.is_none() && r.source_label.is_empty())
    );
    let review = service
        .review_record_protection(case.asks(actor, request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(review.outcome(), wire::ProtectionOutcome::EditOnce);
    let issued = review
        .reasons
        .iter()
        .find(|r| r.cause() == wire::ProtectionCause::ConnectedDocumentIssued)
        .unwrap();
    assert_eq!(issued.source.as_ref().unwrap().id, order.invoice);
    let before = case.footprint().await;
    let original = values(
        &case.db,
        PROFILE,
        "einvoices",
        order.invoice,
        &["Number", "row_revision"],
    )
    .await;
    let save = wire::ProtectedChangeRequest {
        confirmation: review.confirmation,
        change: Some(wire::protected_change_request::Change::Update(
            wire::PutTableDataConfirmedRequest {
                update: Some(wire::PutTableDataRequest {
                    profile_name: YEAR.into(),
                    table_name: "orders".into(),
                    id: order.id,
                    expected_revision,
                    data: [(
                        "Number".into(),
                        crate::catalog::shared::cell::Cell::Text("F-CORRECTED".into())
                            .to_proto()
                            .into(),
                    )]
                    .into(),
                }),
                owner_move: None,
            },
        )),
    };
    service
        .apply_protected_change(case.asks(actor, save))
        .await
        .unwrap();
    assert_eq!(
        values(&case.db, YEAR, "orders", order.id, &["Number"]).await,
        ["F-CORRECTED"]
    );
    assert_eq!(
        values(
            &case.db,
            PROFILE,
            "einvoices",
            order.invoice,
            &["Number", "row_revision"]
        )
        .await,
        original
    );
    assert_eq!(case.footprint().await["locks"], before["locks"]);
}
