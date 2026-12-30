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
                new_line: false,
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
        new_line: false,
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

impl Case {
    fn tables(&self) -> crate::tables_data::grpc::TablesDataService {
        crate::tables_data::grpc::TablesDataService {
            db_pool: self.db.clone(),
            indexer_tx: self.service.indexer_tx.clone(),
        }
    }

    async fn revision(&self, table: &str, id: i64) -> i64 {
        values(&self.db, YEAR, table, id, &["row_revision"]).await[0].parse().unwrap()
    }

    async fn protection(&self, table: &str, id: i64, columns: &[&str], new_line: bool) -> wire::RecordProtection {
        self.tables().review_record_protection(self.asks(self.actor, wire::RecordProtectionRequest {
            record: Some(wire::ProtectedRecord {
                profile_name: YEAR.into(), table_name: table.into(), id,
            }),
            expected_revision: self.revision(table, id).await,
            columns: columns.iter().map(|name| name.to_string()).collect(),
            new_line,
        })).await.unwrap().into_inner()
    }

    async fn correction(
        &self, table: &str, id: i64, column: &str, value: crate::catalog::shared::cell::Cell,
    ) -> wire::ProtectedChangeRequest {
        let review = self.protection(table, id, &[column], false).await;
        assert_eq!(review.outcome(), wire::ProtectionOutcome::EditOnce);
        wire::ProtectedChangeRequest {
            confirmation: review.confirmation,
            change: Some(wire::protected_change_request::Change::Update(wire::PutTableDataConfirmedRequest {
                update: Some(wire::PutTableDataRequest {
                    profile_name: YEAR.into(), table_name: table.into(), id,
                    expected_revision: self.revision(table, id).await,
                    data: [(column.to_owned(), value.to_proto().into())].into(),
                }),
                owner_move: None,
            })),
        }
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn confirmed_line_and_new_connected_part_refresh_sibling_vat_and_order(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let case = Case::with_year(&pool, include_str!("vat.json")).await;
    let db = &case.db;
    let order = insert(db, YEAR, "orders", &[("Number", "A")]).await;
    let rate = insert(db, YEAR, "rates", &[("Order", &order.to_string())]).await;
    let line = insert(db, YEAR, "lines", &[
        ("Order", &order.to_string()), ("Rate", &rate.to_string()), ("Quantity", "2"),
    ]).await;
    let totals = async |expected: &str| {
        assert_eq!(values(db, YEAR, "rates", rate, &["Subtotal"]).await, [expected]);
        assert_eq!(values(db, YEAR, "orders", order, &["Total"]).await, [expected]);
    };
    totals("2").await;
    crate::tables_data::operations::freeze_row(
        db, YEAR, "orders", order, case.revision("orders", order).await, Some(case.actor), "",
    ).await.unwrap();
    let service = case.tables();
    let save = case.correction("lines", line, "Quantity", Cell::Integer(3)).await;
    service.preview_protected_change(case.asks(case.actor, save.clone())).await.unwrap();
    totals("2").await;
    service.apply_protected_change(case.asks(case.actor, save)).await.unwrap();
    totals("3").await;
    let owner = case.protection("orders", order, &[], true).await;
    let link = |id| Cell::Link { id, version: None }.to_proto().into();
    let add = wire::ProtectedChangeRequest {
        confirmation: owner.confirmation,
        change: Some(wire::protected_change_request::Change::Insert(wire::PostTableDataRequest {
            profile_name: YEAR.into(), table_name: "lines".into(),
            data: [
                ("Order".into(), link(order)), ("Rate".into(), link(rate)),
                ("Quantity".into(), Cell::Integer(4).to_proto().into()),
            ].into(),
        })),
    };
    service.apply_protected_change(case.asks(case.actor, add)).await.unwrap();
    totals("7").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn followed_invoice_line_requires_the_source_for_deletion_only(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let order = case.order(YEAR, "F-DRAFT").await;
    let line: i64 = sqlx::query_scalar(
        "SELECT (line->'targets'->>'line')::bigint FROM table_connection_reviews r
         CROSS JOIN LATERAL jsonb_array_elements(r.taken->'rows') line
         WHERE r.target_id = $1 AND line->>'group' = 'items' LIMIT 1",
    ).bind(order.invoice).fetch_one(&pool).await.unwrap();
    let plain = case.protection("einvoice_lines", line, &["Unit"], false).await;
    assert_eq!(plain.outcome(), wire::ProtectionOutcome::Open);
    assert!(plain.reasons.iter().all(|reason| reason.owner.is_none()));
    let edit = case.protection("einvoice_lines", line, &["Item"], false).await;
    assert_eq!(edit.outcome(), wire::ProtectionOutcome::EditOnce);
    let delete = case.protection("einvoice_lines", line, &[], false).await;
    assert_eq!(delete.outcome(), wire::ProtectionOutcome::ResolveFirst);
    assert_eq!(delete.reasons[0].source.as_ref().unwrap().id, order.id);
    assert!(delete.confirmation.is_none());
    let request = wire::ProtectedChangeRequest {
        confirmation: edit.confirmation,
        change: Some(wire::protected_change_request::Change::Delete(wire::DeleteTableDataRequest {
            profile_name: YEAR.into(), table_name: "einvoice_lines".into(), record_id: line,
            expected_revision: case.revision("einvoice_lines", line).await,
        })),
    };
    assert!(case.tables().apply_protected_change(case.asks(case.actor, request)).await.is_err());
    try_type_over(&case.db, YEAR, "orders", order.id, &[("Number", "F-EDIT")]).await.unwrap();
}
