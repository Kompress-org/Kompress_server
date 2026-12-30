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
    let iban = "SK3112000000198742637541";
    let account = insert(&case.db, PROFILE, "einvoice_accounts", &[
        ("Invoice", &order.invoice.to_string()), ("Payment means", "30"),
        ("IBAN", iban), ("Payment ID", "270001"),
    ]).await;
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
    let (accounts, link): (i64, String) = sqlx::query_as(
        "SELECT t.id, c.physical_name FROM table_definitions t JOIN table_definition_columns c ON c.table_definition_id = t.id
         WHERE t.is_global AND t.table_name = 'einvoice_accounts' AND c.display_name = 'Invoice'",
    ).fetch_one(&pool).await.unwrap();
    let source = crate::catalog::shared::table_source::load(&pool, accounts).await.unwrap();
    let copied_account: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE {} = $1 AND NOT deleted",
        source.read_sql(), crate::catalog::shared::table_source::quote(&link),
    ))).bind(draft.new_id).fetch_one(&pool).await.unwrap();
    let columns = ["IBAN", "Payment ID"];
    assert_eq!(values(&case.db, PROFILE, "einvoice_accounts", account, &columns).await, [iban, "270001"]);
    assert_eq!(values(&case.db, PROFILE, "einvoice_accounts", copied_account, &columns).await, [iban, ""]);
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

async fn vat_order(pool: &sqlx::PgPool, quantities: &[&str]) -> (Case, i64, Vec<i64>) {
    let case = Case::with_year(pool, include_str!("vat.json")).await;
    let order = insert(&case.db, YEAR, "orders", &[("Number", "A")]).await;
    let mut lines = Vec::new();
    for &quantity in quantities {
        lines.push(insert(&case.db, YEAR, "lines", &[
            ("Order", &order.to_string()), ("Rate", "23"), ("Quantity", quantity),
        ]).await);
    }
    crate::tables_data::operations::freeze_row(
        &case.db, YEAR, "orders", order, case.revision("orders", order).await, Some(case.actor), "",
    ).await.unwrap();
    (case, order, lines)
}

async fn vat_totals(case: &Case, order: i64, rates: &[[&str; 2]], total: &str) {
    use crate::catalog::shared::{table_resolution::resolve_visible_table, table_source};
    let table = resolve_visible_table(&case.db, YEAR, "rates").await.unwrap().table_definition_id;
    let source = table_source::load(&case.db, table).await.unwrap();
    let rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE NOT deleted ORDER BY id", source.physical_relation(),
    ))).fetch_all(&*case.db).await.unwrap();
    assert_eq!(rows.len(), rates.len());
    for (row, expected) in rows.into_iter().zip(rates) {
        assert_eq!(values(&case.db, YEAR, "rates", row, &["Rate", "Subtotal"]).await, *expected);
    }
    assert_eq!(values(&case.db, YEAR, "orders", order, &["Total"]).await, [total]);
}

async fn add_line(case: &Case, order: i64, rate: i64) -> i64 {
    use crate::catalog::shared::cell::Cell;
    let owner = case.protection("orders", order, &[], true).await;
    let add = wire::ProtectedChangeRequest {
        confirmation: owner.confirmation,
        change: Some(wire::protected_change_request::Change::Insert(wire::PostTableDataRequest {
            profile_name: YEAR.into(), table_name: "lines".into(),
            data: [
                ("Order".into(), Cell::Link { id: order, version: None }.to_proto().into()),
                ("Rate".into(), Cell::Integer(rate).to_proto().into()),
                ("Quantity".into(), Cell::Integer(4).to_proto().into()),
            ].into(),
        })),
    };
    let Some(wire::protected_change_response::Result::Inserted(row)) =
        case.tables().apply_protected_change(case.asks(case.actor, add)).await.unwrap().into_inner().result
    else { panic!() };
    row.inserted_id
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn confirmed_line_and_new_connected_part_refresh_sibling_vat_and_order(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let (case, order, lines) = vat_order(&pool, &["2"]).await;
    let service = case.tables();
    let save = case.correction("lines", lines[0], "Quantity", Cell::Integer(3)).await;
    service.preview_protected_change(case.asks(case.actor, save.clone())).await.unwrap();
    vat_totals(&case, order, &[["23", "2"]], "2").await;
    service.apply_protected_change(case.asks(case.actor, save)).await.unwrap();
    vat_totals(&case, order, &[["23", "3"]], "3").await;
    add_line(&case, order, 23).await;
    vat_totals(&case, order, &[["23", "7"]], "7").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn confirmed_line_creates_and_holds_a_new_vat_rate(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let (case, order, _) = vat_order(&pool, &["2"]).await;
    let added = add_line(&case, order, 5).await;
    vat_totals(&case, order, &[["23", "2"], ["5", "4"]], "6").await;
    let held = async || sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT s.lookup_values FROM table_row_lookup_suspensions s
         JOIN table_definitions t ON t.id = s.table_definition_id
         WHERE t.table_name = 'rates' ORDER BY s.row_id",
    ).fetch_all(&pool).await.unwrap();
    let captured = held().await;
    assert_eq!(captured.len(), 2);
    let save = case.correction("orders", order, "Number", Cell::Text("B".into())).await;
    case.tables().apply_protected_change(case.asks(case.actor, save)).await.unwrap();
    assert_eq!(held().await, captured);
    let events: Vec<i64> = sqlx::query_scalar(
        "SELECT row_id FROM row_audit_events WHERE event_kind = 'protected_change' ORDER BY id",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(events, [added, order]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn confirmed_deletes_and_rate_changes_hand_over_then_remove_vat_rows(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let (case, order, lines) = vat_order(&pool, &["1", "2", "4", "8"]).await;
    let delete = async |id| {
        let review = case.protection("lines", id, &[], false).await;
        case.tables().apply_protected_change(case.asks(case.actor, wire::ProtectedChangeRequest {
            confirmation: review.confirmation,
            change: Some(wire::protected_change_request::Change::Delete(wire::DeleteTableDataRequest {
                profile_name: YEAR.into(), table_name: "lines".into(), record_id: id,
                expected_revision: case.revision("lines", id).await,
            })),
        })).await.unwrap();
    };
    let change = async |id, rate| {
        let save = case.correction("lines", id, "Rate", Cell::Integer(rate)).await;
        case.tables().apply_protected_change(case.asks(case.actor, save)).await.unwrap();
    };
    delete(lines[1]).await;
    vat_totals(&case, order, &[["23", "13"]], "13").await;
    delete(lines[0]).await;
    vat_totals(&case, order, &[["23", "12"]], "12").await;
    change(lines[2], 5).await;
    vat_totals(&case, order, &[["23", "8"], ["5", "4"]], "12").await;
    change(lines[3], 5).await;
    vat_totals(&case, order, &[["5", "12"]], "12").await;
    change(lines[2], 19).await;
    vat_totals(&case, order, &[["5", "8"], ["19", "4"]], "12").await;
    delete(lines[3]).await;
    vat_totals(&case, order, &[["19", "4"]], "4").await;
    let events: Vec<i64> = sqlx::query_scalar(
        "SELECT row_id FROM row_audit_events WHERE event_kind = 'protected_change' ORDER BY id",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(events, [lines[1], lines[0], lines[2], lines[3], lines[2], lines[3]]);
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

impl Case {
    async fn issued_order(&self, number: &str) -> Order {
        let order = self.order(YEAR, number).await;
        let preview = self.preview(self.actor, order.invoice, None).await.unwrap();
        let mut issue = reviewed(order.invoice, &preview);
        issue.confirm_missing_file = true;
        self.issue(self.actor, &issue).await.unwrap();
        order
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn correction_skips_a_second_connection_into_the_issued_posting(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    use serde_json::json;
    let mut year: serde_json::Value = serde_json::from_str(YEAR_BLUEPRINT).unwrap();
    year["tables"].as_array_mut().unwrap().push(json!({
        "name": "dates", "columns": [
            {"name": "Order", "field_type": "link(orders)", "required": true, "unique": true},
            {"name": "Number", "field_type": "text"}, {"name": "State", "field_type": "text"}
        ]
    }));
    let connections = year["profile"]["table_connections"].as_array_mut().unwrap();
    connections[0]["groups"][0]["targets"].as_array_mut().unwrap().push(json!({
        "key": "posted", "table": {"name": "dates"},
        "find": [{"pairs": [{"column": {"name": "Order"}, "value": {"kind": {"ThisRecord": {}}}}]}],
        "on_issue": [{"column": {"name": "State"}, "value": {"kind": {"Fixed": {"kind": {"Text": "issued"}}}}}]
    }));
    connections.push(json!({
        "name": "Order dates", "source": {"name": "orders"}, "follow": true,
        "groups": [{"key": "dates", "main": "entry", "targets": [{
            "key": "entry", "table": {"name": "dates"}, "can_create": true,
            "pairs": [
                {"column": {"name": "Order"}, "value": {"kind": {"ThisRecord": {}}}},
                {"column": {"name": "Number"}, "value": {"kind": {"Source": {"table": {"name": "orders"}, "name": "Number"}}}}
            ]
        }]}]
    }));
    let case = Case::with_year(&pool, &year.to_string()).await;
    let order = case.issued_order("F-DATES").await;
    let dates: i64 = sqlx::query_scalar(
        "SELECT r.target_id FROM table_connection_reviews r JOIN table_definitions t ON t.id = r.target_table
         WHERE t.table_name = 'dates' AND r.source_id = $1",
    ).bind(order.id).fetch_one(&pool).await.unwrap();
    let before = values(&case.db, YEAR, "dates", dates, &["Number", "State", "row_revision"]).await;
    assert_eq!(&before[..2], ["F-DATES", "issued"]);
    let save = case.correction("orders", order.id, "Number", Cell::Text("F-NEW".into())).await;
    case.tables().apply_protected_change(case.asks(case.actor, save)).await.unwrap();
    assert_eq!(values(&case.db, YEAR, "orders", order.id, &["Number"]).await, ["F-NEW"]);
    assert_eq!(values(&case.db, YEAR, "dates", dates, &["Number", "State", "row_revision"]).await, before);
    assert_eq!(values(&case.db, PROFILE, "einvoices", order.invoice, &["Number"]).await, ["F-DATES"]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn issued_order_refuses_an_ordinary_quantity_edit_on_an_unowned_line(pool: sqlx::PgPool) {
    let mut year: serde_json::Value = serde_json::from_str(YEAR_BLUEPRINT).unwrap();
    let lines = year["tables"].as_array_mut().unwrap().iter_mut()
        .find(|table| table["name"] == "order_lines").unwrap();
    lines.as_object_mut().unwrap().remove("lifecycle_policy").unwrap();
    let case = Case::with_year(&pool, &year.to_string()).await;
    let order = case.issued_order("F-UNOWNED").await;
    let before = case.footprint().await;
    let columns = ["Quantity", "row_revision"];
    let original = values(&case.db, YEAR, "order_lines", order.line, &columns).await;
    let error = try_type_over(&case.db, YEAR, "order_lines", order.line, &[("Quantity", "3")])
        .await.unwrap_err();
    assert_eq!(key(&error), "server-connect-sent");
    assert_eq!(values(&case.db, YEAR, "order_lines", order.line, &columns).await, original);
    assert_eq!(case.footprint().await, before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn discarded_reviews_cannot_issue_another_invoice_with_or_without_a_pass(pool: sqlx::PgPool) {
    use crate::capabilities::contracts::{RecordEvent, RowMutation, SaveOrigin};
    use crate::catalog::shared::cell::Cell;
    use crate::tables_data::operations::row_batch::TransactionScope;

    let case = Case::new(&pool).await;
    sqlx::query("UPDATE table_connections SET definition = definition #- '{groups,0,targets,3,on_issue}'")
        .execute(&pool).await.unwrap();
    let order = case.issued_order("F-ONCE").await;
    assert_eq!(case.state(order).await, "k");
    let (connection, table): (i64, i64) = sqlx::query_as(
        "SELECT c.id, c.source_id FROM table_connections c JOIN table_connection_reviews r ON r.connection_id = c.id
         WHERE r.target_id = $1 AND r.source_id = $2",
    ).bind(order.invoice).bind(order.id).fetch_one(&pool).await.unwrap();
    // Changing the groups discards column locks and reviews, leaving the source freeze.
    sqlx::query("DELETE FROM table_row_locks WHERE owner_module = $1 AND lock_level = 'columns' AND owner_ref LIKE $2")
        .bind(crate::modules::connect_tables::ID).bind(format!("{connection}:%")).execute(&pool).await.unwrap();
    sqlx::query("DELETE FROM table_connection_reviews WHERE connection_id = $1")
        .bind(connection).execute(&pool).await.unwrap();
    let save = case.correction("orders", order.id, "Number", Cell::Text("F-REVISED".into())).await;
    case.tables().apply_protected_change(case.asks(case.actor, save)).await.unwrap();
    let count = "SELECT count(*) FROM table_connection_reviews WHERE connection_id = $1";
    assert_eq!(sqlx::query_scalar::<_, i64>(count).bind(connection).fetch_one(&pool).await.unwrap(), 0);

    let mut tx = write_transaction::begin(&pool).await.unwrap();
    let event = RecordEvent::Saved {
        mutation: RowMutation::Update, origin: SaveOrigin::Direct,
        previous: None, pool: &pool, actor: Some(case.actor), indexer: &case.service.indexer_tx,
    };
    crate::capabilities::registry().record_event(&mut TransactionScope::Borrowed(&mut tx), table, order.id, event)
        .await.unwrap();
    assert_eq!(sqlx::query_scalar::<_, i64>(count).bind(connection).fetch_one(&mut *tx).await.unwrap(), 0);
    tx.rollback().await.unwrap();
    assert_eq!(values(&case.db, PROFILE, "einvoices", order.invoice, &["Number"]).await, ["F-ONCE"]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_invoiced_order_cannot_be_retired_or_confirmed_for_retirement(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let order = case.issued_order("F-RETIRED").await;
    let revision = case.revision("orders", order.id).await;
    let error = case.tables().retire_row(case.asks(case.actor, wire::RowLifecycleActionRequest {
        profile_name: YEAR.into(), table_name: "orders".into(), id: order.id,
        expected_revision: revision, reason: "Archive".into(), ..Default::default()
    })).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(error.message(), crate::i18n::text("server-record-closed"));
    assert!(common::grpc_error::protected_record(&error).is_none());
    assert_eq!(case.revision("orders", order.id).await, revision);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn related_lock_names_the_record_only_for_readers(pool: sqlx::PgPool) {
    use crate::table_validation::calculated::{CheckSite, related};
    use crate::tables_data::row_locks::{RowMutationKind, guard_row_mutation};

    let case = Case::new(&pool).await;
    let order = case.issued_order("F-PRIVATE").await;
    let reader = person(&case.db, "order_reader", &[(&rbac::table_object(YEAR, "orders"), "read")]).await;
    let table = crate::catalog::shared::table_resolution::resolve_visible_table(&pool, YEAR, "einvoices").await.unwrap();
    let mut tx = write_transaction::begin(&pool).await.unwrap();
    for actor in [case.actor, reader] {
        let guard = guard_row_mutation(
            &mut tx, table.schema_id, table.table_definition_id, order.invoice, &[], RowMutationKind::Update,
        ).await.unwrap_err();
        let error = related(
            &mut tx, Some(actor), table.table_definition_id, "einvoices", CheckSite::Dependent(order.invoice), guard,
        ).await;
        if actor == reader {
            assert_eq!(error.message(), crate::i18n::text("server-calculated-restricted"));
            assert!(common::grpc_error::protected_record(&error).is_none());
        } else {
            assert!(error.message().contains("einvoices"));
            assert_eq!(common::grpc_error::protected_record(&error).unwrap().id, order.invoice);
        }
    }
}
