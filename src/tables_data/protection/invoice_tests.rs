use super::*;
use common::proto::kompress::tables_data::{self as wire, tables_data_server::TablesData};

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
    assert_eq!(review.reasons[0].outcome(), wire::ProtectionOutcome::Unlock);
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
    case.unlock("orders", order.id).await;
    let save = case.correction("orders", order.id, "Number", crate::catalog::shared::cell::Cell::Text("F-CORRECTED".into())).await;
    service.put_table_data(case.asks(actor, save)).await.unwrap();
    case.relock("orders", order.id).await;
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

    fn record(&self, table: &str, id: i64) -> wire::ProtectedRecord {
        wire::ProtectedRecord { profile_name: YEAR.into(), table_name: table.into(), id }
    }

    async fn protection(&self, table: &str, id: i64) -> wire::RecordProtection {
        self.tables().review_record_protection(self.asks(self.actor, wire::RecordProtectionRequest {
            record: Some(self.record(table, id)), expected_revision: self.revision(table, id).await,
        })).await.unwrap().into_inner()
    }

    async fn unlock(&self, table: &str, id: i64) -> wire::RecordStatus {
        let review = self.protection(table, id).await;
        self.tables().unlock_record(self.asks(self.actor, wire::UnlockRecordRequest {
            record: Some(self.record(table, id)), expected_revision: self.revision(table, id).await,
            confirmation: review.confirmation,
        })).await.unwrap().into_inner()
    }

    async fn relock(&self, table: &str, id: i64) -> wire::RecordStatus {
        let status = async || self.tables().get_record_status(self.asks(self.actor, GetTableDataRequest {
            profile_name: YEAR.into(), table_name: table.into(), id,
        })).await.unwrap().into_inner();
        let unlock_id = status().await.unlock.unwrap().id;
        self.tables().relock_record(self.asks(self.actor, wire::RelockRecordRequest { unlock_id })).await.unwrap();
        status().await
    }

    async fn save(
        &self, table: &str, id: i64, column: &str, value: crate::catalog::shared::cell::Cell,
    ) -> Result<(), Status> {
        let save = self.correction(table, id, column, value).await;
        self.tables().put_table_data(self.asks(self.actor, save)).await.map(|_| ())
    }

    async fn invoices(&self) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM table_connection_reviews r JOIN table_definitions t ON t.id = r.target_table
             WHERE t.table_name = 'einvoices'",
        ).fetch_one(&*self.db).await.unwrap()
    }

    async fn correction(
        &self, table: &str, id: i64, column: &str, value: crate::catalog::shared::cell::Cell,
    ) -> wire::PutTableDataRequest {
        wire::PutTableDataRequest {
            profile_name: YEAR.into(), table_name: table.into(), id,
            expected_revision: self.revision(table, id).await,
            data: [(column.to_owned(), value.to_proto().into())].into(),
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
    let locked = case.correction("lines", lines[0], "Quantity", crate::catalog::shared::cell::Cell::Integer(99)).await;
    assert!(case.tables().put_table_data(case.asks(case.actor, locked)).await.is_err());
    case.unlock("orders", order).await;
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
    let mut add = case.asks(case.actor, wire::PostTableDataRequest {
            profile_name: YEAR.into(), table_name: "lines".into(),
            data: [
                ("Order".into(), Cell::Link { id: order, version: None }.to_proto().into()),
                ("Rate".into(), Cell::Integer(rate).to_proto().into()),
                ("Quantity".into(), Cell::Integer(4).to_proto().into()),
            ].into(),
    });
    add.metadata_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    add.metadata_mut().insert("operation-created-at", jiff::Timestamp::now().to_string().parse().unwrap());
    let row = case.tables().post_table_data(add).await.unwrap().into_inner();
    row.inserted_id
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn unlocked_line_and_new_connected_part_refresh_sibling_vat_and_order(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let (case, order, lines) = vat_order(&pool, &["2"]).await;
    let service = case.tables();
    let save = case.correction("lines", lines[0], "Quantity", Cell::Integer(3)).await;
    vat_totals(&case, order, &[["23", "2"]], "2").await;
    service.put_table_data(case.asks(case.actor, save)).await.unwrap();
    vat_totals(&case, order, &[["23", "3"]], "3").await;
    add_line(&case, order, 23).await;
    vat_totals(&case, order, &[["23", "7"]], "7").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn unlocked_line_creates_and_holds_a_new_vat_rate(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let (case, order, _) = vat_order(&pool, &["2"]).await;
    let added = add_line(&case, order, 5).await;
    vat_totals(&case, order, &[["23", "2"], ["5", "4"]], "6").await;
    let held = async || sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT s.lookup_values FROM table_row_lookup_suspensions s
         JOIN table_definitions t ON t.id = s.table_definition_id
         WHERE t.table_name = 'rates' ORDER BY s.row_id",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(held().await.len(), 1);
    let rates: Vec<i64> = sqlx::query_scalar("SELECT DISTINCT row_id FROM table_row_locks l JOIN table_definitions t
        ON t.id = l.table_definition_id WHERE t.table_name = 'rates' ORDER BY row_id").fetch_all(&pool).await.unwrap();
    let numbers = async || {
        let mut shown = Vec::new();
        for &rate in &rates {
            shown.extend(values(&case.db, YEAR, "rates", rate, &["Number"]).await);
        }
        shown
    };
    assert_eq!(numbers().await, ["A", "A"]);
    case.save("orders", order, "Number", Cell::Text("B".into())).await.unwrap();
    assert_eq!(numbers().await, ["B", "B"]);
    case.relock("orders", order).await;
    assert_eq!(held().await.len(), 2);
    assert_eq!(numbers().await, ["B", "B"]);
    let events: Vec<i64> = sqlx::query_scalar(
        "SELECT row_id FROM row_audit_events WHERE event_kind = 'unlocked_change' ORDER BY id",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(events, [added, order]);
}

/// The VAT row is filled from the lines of its own order and stays locked in the unlocked order.
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn what_stays_locked_is_busy_only_for_other_people(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let (case, order, _) = vat_order(&pool, &["2"]).await;
    let rate: i64 = sqlx::query_scalar(
        "SELECT l.row_id FROM table_row_locks l JOIN table_definitions t ON t.id = l.table_definition_id WHERE t.table_name = 'rates'",
    ).fetch_one(&pool).await.unwrap();
    let save = case.save("rates", rate, "Rate", Cell::Integer(5)).await.unwrap_err();
    assert_eq!(common::grpc_error::protected_record(&save), Some(case.record("rates", rate)));
    let own = case.protection("rates", rate).await;
    assert!(own.confirmation.is_none());
    assert!(own.reasons.iter().any(|r| r.cause() == wire::ProtectionCause::FilledFromRecord && r.columns.contains(&"Rate".to_owned())));

    let colleague = person(&case.db, "colleague", &["read", "update"].map(|action| ("data:*", action))).await;
    let busy = case.tables().review_record_protection(case.asks(colleague, wire::RecordProtectionRequest {
        record: Some(case.record("rates", rate)), expected_revision: case.revision("rates", rate).await,
    })).await.unwrap_err();
    assert_eq!(key(&busy), "server-protection-busy");
    case.relock("orders", order).await;
    assert!(case.protection("rates", rate).await.confirmation.is_some());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn unlocked_deletes_and_rate_changes_hand_over_then_remove_vat_rows(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let (case, order, lines) = vat_order(&pool, &["1", "2", "4", "8"]).await;
    let delete = async |id| {
        case.tables().delete_table_data(case.asks(case.actor, wire::DeleteTableDataRequest {
            profile_name: YEAR.into(), table_name: "lines".into(), record_id: id,
            expected_revision: case.revision("lines", id).await,
        })).await.unwrap();
    };
    let change = async |id, rate| {
        let save = case.correction("lines", id, "Rate", Cell::Integer(rate)).await;
        case.tables().put_table_data(case.asks(case.actor, save)).await.unwrap();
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
        "SELECT row_id FROM row_audit_events WHERE event_kind = 'unlocked_change' ORDER BY id",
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
    let review = case.protection("einvoice_lines", line).await;
    assert!(review.reasons.iter().any(|r| r.source_replaces && r.columns.contains(&"Item".to_string())));
    let opened = case.unlock("einvoice_lines", line).await;
    let delete = async || {
        case.tables().delete_table_data(case.asks(case.actor, wire::DeleteTableDataRequest {
            profile_name: YEAR.into(), table_name: "einvoice_lines".into(), record_id: line,
            expected_revision: opened.row_revision,
        })).await.unwrap_err()
    };
    assert_eq!(key(&delete().await), "server-row-lock-source");
    // The lock still names the order while it is off, also when the links of the line are gone.
    sqlx::query("DELETE FROM table_connection_version_links WHERE target_id = $1").bind(line).execute(&pool).await.unwrap();
    assert_eq!(key(&delete().await), "server-row-lock-source");
    let save = case.correction("orders", order.id, "Number", crate::catalog::shared::cell::Cell::Text("F-EDIT".into())).await;
    case.tables().put_table_data(case.asks(case.actor, save)).await.unwrap();
}

/// Nothing on the note is locked. Only its link tells which line made it.
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_made_row_without_a_lock_goes_only_with_its_source(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    use serde_json::json;
    let mut year: serde_json::Value = serde_json::from_str(include_str!("vat.json")).unwrap();
    year["tables"].as_array_mut().unwrap().push(json!({"name": "notes", "columns": [{"name": "Text", "field_type": "text"}]}));
    year["profile"]["table_connections"][0]["groups"][0]["targets"].as_array_mut().unwrap().push(json!({
        "key": "note", "table": {"name": "notes"}, "can_create": true,
        "pairs": [{"column": {"name": "Text"}, "value": {"kind": {"Fixed": {"kind": {"Text": "check"}}}}}]
    }));
    let case = Case::with_year(&pool, &year.to_string()).await;
    let order = insert(&case.db, YEAR, "orders", &[("Number", "A")]).await;
    let mut lines = Vec::new();
    for quantity in ["2", "4"] {
        lines.push(insert(&case.db, YEAR, "lines", &[
            ("Order", &order.to_string()), ("Rate", "23"), ("Quantity", quantity),
        ]).await);
    }
    let notes = async || sqlx::query_scalar::<_, i64>(
        "SELECT (line->'targets'->>'note')::bigint FROM table_connection_reviews r
         CROSS JOIN LATERAL jsonb_array_elements(r.taken->'rows') line ORDER BY r.source_id",
    ).fetch_all(&pool).await.unwrap();
    let delete = async |table: &str, id: i64| {
        case.tables().delete_table_data(case.asks(case.actor, wire::DeleteTableDataRequest {
            profile_name: YEAR.into(), table_name: table.into(), record_id: id,
            expected_revision: case.revision(table, id).await,
        })).await
    };
    let made = notes().await;
    let by_hand = insert(&case.db, YEAR, "notes", &[("Text", "check")]).await;
    assert_eq!(key(&delete("notes", made[0]).await.unwrap_err()), "server-row-lock-source");
    delete("notes", by_hand).await.unwrap();
    case.save("lines", lines[0], "Quantity", Cell::Integer(3)).await.unwrap();
    assert_eq!(notes().await, made);
    // The connection removes its own rows without asking, and only those of this line.
    delete("lines", lines[0]).await.unwrap();
    assert_eq!(notes().await, made[1..]);
    assert_eq!(key(&delete("notes", made[1]).await.unwrap_err()), "server-row-lock-source");
    vat_totals(&case, order, &[["23", "4"]], "4").await;
}

impl Case {
    async fn issued_order(&self, number: &str) -> Order {
        let order = self.order(YEAR, number).await;
        let preview = self.preview(self.actor, order.invoice, None).await.unwrap();
        let mut issue = reviewed(order.invoice, &preview);
        issue.confirm_missing_file = true;
        issue.accept_validation_errors = true;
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
    case.unlock("orders", order.id).await;
    let save = case.correction("orders", order.id, "Number", Cell::Text("F-NEW".into())).await;
    case.tables().put_table_data(case.asks(case.actor, save)).await.unwrap();
    assert_eq!(values(&case.db, YEAR, "orders", order.id, &["Number"]).await, ["F-NEW"]);
    assert_eq!(values(&case.db, YEAR, "dates", dates, &["Number", "State", "row_revision"]).await, before);
    assert_eq!(values(&case.db, PROFILE, "einvoices", order.invoice, &["Number"]).await, ["F-DATES"]);
    sqlx::query("DELETE FROM table_connection_reviews").execute(&pool).await.unwrap();
    let save = case.correction("orders", order.id, "Number", Cell::Text("F-LATER".into())).await;
    case.tables().put_table_data(case.asks(case.actor, save)).await.unwrap();
    assert_eq!(values(&case.db, YEAR, "dates", dates, &["Number", "State", "row_revision"]).await, before);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM table_connection_reviews").fetch_one(&pool).await.unwrap();
    assert_eq!(count, 0);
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
    sqlx::query("DELETE FROM table_connection_reviews").execute(&pool).await.unwrap();
    let error = try_type_over(&case.db, YEAR, "order_lines", order.line, &[("Quantity", "3")])
        .await.unwrap_err();
    assert_eq!(key(&error), "server-connect-sent");
    assert_eq!(values(&case.db, YEAR, "order_lines", order.line, &columns).await, original);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn discarded_reviews_cannot_issue_another_invoice(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;

    let case = Case::new(&pool).await;
    sqlx::query("UPDATE table_connections SET definition = definition #- '{groups,0,targets,3,on_issue}'")
        .execute(&pool).await.unwrap();
    let order = case.issued_order("F-ONCE").await;
    assert_eq!(case.state(order).await, "k");
    let (connection, _table): (i64, i64) = sqlx::query_as(
        "SELECT c.id, c.source_id FROM table_connections c JOIN table_connection_reviews r ON r.connection_id = c.id
         WHERE r.target_id = $1 AND r.source_id = $2",
    ).bind(order.invoice).bind(order.id).fetch_one(&pool).await.unwrap();
    // Changing the groups discards column locks and reviews, leaving the source freeze.
    sqlx::query("DELETE FROM table_row_locks WHERE owner_module = $1 AND lock_level = 'columns' AND owner_ref LIKE $2")
        .bind(crate::modules::connect_tables::ID).bind(format!("{connection}:%")).execute(&pool).await.unwrap();
    sqlx::query("DELETE FROM table_connection_reviews WHERE connection_id = $1")
        .bind(connection).execute(&pool).await.unwrap();
    case.unlock("orders", order.id).await;
    let save = case.correction("orders", order.id, "Number", Cell::Text("F-REVISED".into())).await;
    case.tables().put_table_data(case.asks(case.actor, save)).await.unwrap();
    let count = "SELECT count(*) FROM table_connection_reviews WHERE connection_id = $1";
    assert_eq!(sqlx::query_scalar::<_, i64>(count).bind(connection).fetch_one(&pool).await.unwrap(), 0);

    case.relock("orders", order.id).await;
    let save = case.correction("orders", order.id, "Number", Cell::Text("F-AGAIN".into())).await;
    assert!(case.tables().put_table_data(case.asks(case.actor, save)).await.is_err());
    assert_eq!(sqlx::query_scalar::<_, i64>(count).bind(connection).fetch_one(&pool).await.unwrap(), 0);
    assert_eq!(values(&case.db, PROFILE, "einvoices", order.invoice, &["Number"]).await, ["F-ONCE"]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_invoiced_order_cannot_be_retired_or_deleted_locked_or_not(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let order = case.issued_order("F-RETIRED").await;
    let revision = case.revision("orders", order.id).await;
    for unlocked in [false, true] {
        if unlocked {
            case.unlock("orders", order.id).await;
        }
        // Said before anybody deletes its lines for nothing.
        let asked = case.tables().list_deletion_blockers(case.asks(case.actor, wire::DeletionBlockersRequest {
            profile_name: YEAR.into(), table_name: "orders".into(), id: order.id, ..Default::default()
        })).await.unwrap_err();
        let deleted = case.tables().delete_table_data(case.asks(case.actor, wire::DeleteTableDataRequest {
            profile_name: YEAR.into(), table_name: "orders".into(), record_id: order.id, expected_revision: revision,
        })).await.unwrap_err();
        let retired = case.tables().retire_row(case.asks(case.actor, wire::RowLifecycleActionRequest {
            profile_name: YEAR.into(), table_name: "orders".into(), id: order.id,
            expected_revision: revision, reason: "Archive".into(), ..Default::default()
        })).await.unwrap_err();
        // No code would help, so nothing offers one.
        for refusal in [asked, deleted, retired] {
            assert_eq!(refusal.code(), Code::FailedPrecondition);
            assert_eq!(key(&refusal), "server-protection-keep");
            assert!(common::grpc_error::protected_record(&refusal).is_none());
        }
    }
    assert_eq!(case.revision("orders", order.id).await, revision);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn related_lock_names_the_record_only_for_readers(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let order = case.issued_order("F-PRIVATE").await;
    let reader = person(&case.db, "order_reader", &[(&rbac::table_object(YEAR, "orders"), "read")]).await;
    let api = case.tables();
    case.unlock("orders", order.id).await;
    for actor in [case.actor, reader] {
        let history = api.list_row_audit_events(case.asks(actor, wire::ListRowAuditEventsRequest {
            profile_name: YEAR.into(), table_name: "orders".into(), id: order.id, limit: 0,
        })).await.unwrap().into_inner();
        let event = history.events.iter().find(|e| e.event_kind() == wire::RowAuditEventKind::RecordUnlocked).unwrap();
        assert!(!event.actor_name.is_empty());
        let details: serde_json::Value = serde_json::from_str(&event.details_json).unwrap();
        let reasons = details["reasons"].as_array().unwrap();
        assert!(!reasons.is_empty());
        assert_eq!(reasons.iter().any(|r| r["source"]["table_name"] == "einvoices"), actor == case.actor);
        let status = api.get_record_status(case.asks(actor, GetTableDataRequest {
            profile_name: YEAR.into(), table_name: "einvoices".into(), id: order.invoice,
        })).await;
        if actor == reader {
            assert_eq!(status.unwrap_err().code(), Code::PermissionDenied);
        } else {
            assert_eq!(status.unwrap().into_inner().freeze_state(), wire::RowFreezeState::Sealed);
        }
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn draft_follows_while_unlocked_and_stops_at_issue(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let case = Case::new(&pool).await;
    let order = case.order(YEAR, "F-DRAFT").await;
    case.unlock("einvoices", order.invoice).await;
    let save = case.correction("orders", order.id, "Number", Cell::Text("F-NEW".into())).await;
    case.tables().put_table_data(case.asks(case.actor, save)).await.unwrap();
    assert_eq!(values(&case.db, PROFILE, "einvoices", order.invoice, &["Number"]).await, ["F-NEW"]);
    assert!(case.protection("einvoices", order.invoice).await.reasons.is_empty());
    crate::tables_data::freeze_row(&case.db, YEAR, "orders", order.id, case.revision("orders", order.id).await,
        Some(case.actor), "").await.unwrap();
    case.unlock("orders", order.id).await;
    let preview = case.preview(case.actor, order.invoice, None).await.unwrap();
    let mut issue = reviewed(order.invoice, &preview);
    issue.confirm_missing_file = true;
    case.issue(case.actor, &issue).await.unwrap();
    let save = case.correction("orders", order.id, "Number", Cell::Text("F-CORRECTED".into())).await;
    case.tables().put_table_data(case.asks(case.actor, save)).await.unwrap();
    assert_eq!(values(&case.db, PROFILE, "einvoices", order.invoice, &["Number"]).await, ["F-NEW"]);
    let closed = case.relock("orders", order.id).await;
    assert_eq!(closed.freeze_state(), wire::RowFreezeState::Frozen);
    assert!(closed.protections.iter().any(|r| r.cause() == wire::ProtectionCause::ConnectedDocumentIssued));
    let save = case.correction("einvoices", order.invoice, "Note", Cell::Text("late".into())).await;
    assert!(case.tables().put_table_data(case.asks(case.actor, save)).await.is_err());
    let status = case.relock("einvoices", order.invoice).await;
    assert_eq!(status.freeze_state(), wire::RowFreezeState::Sealed);
}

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
                record: Some(original.clone()),
                expected_revision,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(review.reasons[0].outcome(), wire::ProtectionOutcome::CreateCopy);
    assert_eq!(
        review.reasons[0].cause(),
        wire::ProtectionCause::InvoiceIssued
    );
    let change = wire::UnlockRecordRequest {
        record: Some(original.clone()), expected_revision, confirmation: review.confirmation.clone(),
    };
    assert!(service.unlock_record(case.asks(actor, change)).await.is_err());
    let write = case.correction("einvoices", order.invoice, "Note", crate::catalog::shared::cell::Cell::Text("Changed".into())).await;
    assert!(service.put_table_data(case.asks(actor, write)).await.is_err());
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
async fn two_years_share_an_invoice_unlock_but_not_an_order_or_a_code(pool: sqlx::PgPool) {
    let case = Case::new(&pool).await;
    let admin = sqlx::query_scalar("SELECT id FROM users WHERE username = 'xml-test'")
        .fetch_one(&pool).await.unwrap();
    import_blueprint(&case.db, NEXT, YEAR_BLUEPRINT, admin).await;
    let a = case.order(YEAR, "F-A").await;
    let b = case.order(NEXT, "F-B").await;
    let api = case.tables();
    let review = case.protection("einvoices", a.invoice).await;
    let mut input = wire::UnlockRecordRequest {
        record: Some(case.record("einvoices", a.invoice)),
        expected_revision: case.revision("einvoices", a.invoice).await,
        confirmation: review.confirmation,
    };
    input.record.as_mut().unwrap().profile_name = NEXT.into();
    assert!(api.unlock_record(case.asks(case.actor, input.clone())).await.is_err());
    input.record.as_mut().unwrap().profile_name = YEAR.into();
    api.unlock_record(case.asks(case.actor, input)).await.unwrap();
    for (id, open) in [(a.invoice, true), (b.invoice, false)] {
        let status = api.get_record_status(case.asks(case.actor, GetTableDataRequest {
            profile_name: NEXT.into(), table_name: "einvoices".into(), id,
        })).await.unwrap().into_inner();
        assert_eq!(status.unlock.is_some(), open);
    }
    crate::tables_data::freeze_row(&case.db, YEAR, "orders", a.id, case.revision("orders", a.id).await,
        Some(case.actor), "").await.unwrap();
    case.unlock("orders", a.id).await;
    let other = api.get_record_status(case.asks(case.actor, GetTableDataRequest {
        profile_name: NEXT.into(), table_name: "orders".into(), id: b.id,
    })).await.unwrap().into_inner();
    assert!(other.unlock.is_none());
}

/// The advance does not close the whole order. The final invoice has a connection of its own.
fn advance_and_final() -> serde_json::Value {
    use serde_json::json;
    let mut year: serde_json::Value = serde_json::from_str(YEAR_BLUEPRINT).unwrap();
    let orders = year["tables"].as_array_mut().unwrap().iter_mut().find(|table| table["name"] == "orders").unwrap();
    for name in ["Settled", "Final number", "Remark"] {
        orders["columns"].as_array_mut().unwrap().push(json!({"name": name, "field_type": "text"}));
    }
    let connections = year["profile"]["table_connections"].as_array_mut().unwrap();
    connections[0].as_object_mut().unwrap().remove("seal_source").unwrap();
    let mut last = connections[0].clone();
    last["name"] = "Final invoice".into();
    last["conditions"] = json!([{"column": {"name": "Settled"}, "values": ["yes"]}]);
    let groups = last["groups"].as_array_mut().unwrap();
    groups.truncate(1);
    let targets = groups[0]["targets"].as_array_mut().unwrap();
    targets.retain(|target| target["key"] == "invoice");
    let number = targets[0]["pairs"].as_array_mut().unwrap().iter_mut()
        .find(|pair| pair["column"]["name"] == "Number").unwrap();
    number["value"]["kind"]["Source"]["name"] = "Final number".into();
    connections.push(last);
    year
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn issued_values_are_locked_and_another_connection_still_makes_its_invoice(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let case = Case::with_year(&pool, &advance_and_final().to_string()).await;
    let order = case.issued_order("F-ADVANCE").await;
    let quantity = || Cell::Decimal("3".parse().unwrap());
    let number = async || values(&case.db, PROFILE, "einvoices", order.invoice, &["Number", "row_revision"]).await;
    let issued = number().await;

    // As before the unlock existed: what went into the invoice stays, the rest is free.
    for (table, id, column, value) in [
        ("orders", order.id, "Number", Cell::Text("F-OTHER".into())),
        ("order_lines", order.line, "Quantity", quantity()),
    ] {
        let refusal = case.save(table, id, column, value).await.unwrap_err();
        assert_eq!(key(&refusal), "server-connect-sent");
        assert_eq!(common::grpc_error::protected_record(&refusal), Some(case.record(table, id)));
        let locked = case.protection(table, id).await;
        assert!(locked.confirmation.is_some());
        assert!(locked.reasons.iter().any(|reason| reason.columns.contains(&column.to_owned())));
    }
    case.save("orders", order.id, "Remark", Cell::Text("call first".into())).await.unwrap();

    case.save("orders", order.id, "Final number", Cell::Text("F-FINAL".into())).await.unwrap();
    case.save("orders", order.id, "Settled", Cell::Text("yes".into())).await.unwrap();
    assert_eq!(case.invoices().await, 2);

    case.unlock("orders", order.id).await;
    case.save("order_lines", order.line, "Quantity", quantity()).await.unwrap();
    case.save("orders", order.id, "Number", Cell::Text("F-CORRECTED".into())).await.unwrap();
    assert_eq!(case.invoices().await, 2);
    assert_eq!(number().await, issued);
    case.relock("orders", order.id).await;
    let refusal = case.save("order_lines", order.line, "Quantity", Cell::Decimal("4".parse().unwrap())).await.unwrap_err();
    assert_eq!(key(&refusal), "server-connect-sent");
}

/// Price and quantity make the amount of a line, and the amounts make the sum of the order. An
/// issued invoice does not close the whole order.
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_invoice_made_only_from_lines_leaves_an_order_that_can_be_unlocked(pool: sqlx::PgPool) {
    let case = Case::with_year(&pool, &advance_and_final().to_string()).await;
    let order = case.issued_order("F-LINES").await;
    for sql in [
        "DELETE FROM table_connection_columns i USING table_definition_columns f, table_definitions t
         WHERE f.id = i.column_id AND t.id = f.table_definition_id AND t.table_name = 'orders'",
        "UPDATE table_row_locks SET locked_columns = '{}' WHERE owner_ref LIKE 'sealed:%'",
    ] {
        assert!(sqlx::query(sql).execute(&pool).await.unwrap().rows_affected() > 0);
    }
    let review = case.protection("orders", order.id).await;
    let reason = &review.reasons[0];
    assert_eq!(reason.cause(), wire::ProtectionCause::ConnectedDocumentIssued);
    assert!(!reason.whole_record && reason.columns.is_empty());
    case.unlock("orders", order.id).await;
}

fn calculated_amounts() -> serde_json::Value {
    use serde_json::json;
    let mut year: serde_json::Value = serde_json::from_str(YEAR_BLUEPRINT).unwrap();
    for table in year["tables"].as_array_mut().unwrap() {
        if table["name"] == "orders" {
            table["columns"].as_array_mut().unwrap()
                .push(json!({"name": "Sum", "field_type": "money", "currency": "EUR", "rounding": "half_up"}));
            table["scripts"] = json!([{"column": "Sum",
                "script": "(steel_related_aggregate \"sum\" \"order_lines\" \"Amount\" \"order_lines\")"}]);
        } else if table["name"] == "order_lines" {
            table["scripts"] = json!([{"column": "Amount",
                "script": "(money-mul (steel_get_column \"Price\") (steel_get_column \"Quantity\"))"}]);
        }
    }
    year["profile"]["table_connections"][0].as_object_mut().unwrap().remove("seal_source").unwrap();
    year
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_sum_of_an_order_follows_its_lines_after_an_advance_took_it(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    use serde_json::json;
    let mut year = calculated_amounts();
    let groups = year["profile"]["table_connections"][0]["groups"].as_array_mut().unwrap();
    groups.truncate(1);
    let targets = groups[0]["targets"].as_array_mut().unwrap();
    targets.retain(|target| target["key"] == "invoice");
    targets[0]["pairs"] = json!([
        {"column": {"name": "Type code"}, "value": {"kind": {"Fixed": {"kind": {"Text": "380"}}}}},
        {"column": {"name": "Currency code"}, "value": {"kind": {"Fixed": {"kind": {"Text": "EUR"}}}}},
        {"column": {"name": "Payable amount"}, "value": {"kind": {"Source": {"table": {"name": "orders"}, "name": "Sum"}}}}
    ]);
    let case = Case::with_year(&pool, &year.to_string()).await;
    let order = case.issued_order("F-SUM").await;
    let sum = async || values(&case.db, YEAR, "orders", order.id, &["Sum"]).await;
    let payable = async || values(&case.db, PROFILE, "einvoices", order.invoice, &["Payable amount"]).await;
    assert_eq!(sum().await, ["40.00"]);
    case.save("order_lines", order.line, "Quantity", Cell::Decimal("2".parse().unwrap())).await.unwrap();
    assert_eq!(sum().await, ["60.00"]);
    assert_eq!(payable().await, ["40.00"]);

    // Nobody entered anything the advance took, so nothing is locked. The order still knows its invoice.
    let locked: Vec<Vec<String>> = sqlx::query_scalar("SELECT locked_columns FROM table_row_locks WHERE owner_ref LIKE 'sealed:%'")
        .fetch_all(&pool).await.unwrap();
    assert_eq!(locked, [Vec::<String>::new()]);
    let review = case.protection("orders", order.id).await;
    assert!(review.confirmation.is_some());
    assert!(review.reasons[0].columns.contains(&"Sum".to_owned()));
    let refusal = case.tables().delete_table_data(case.asks(case.actor, wire::DeleteTableDataRequest {
        profile_name: YEAR.into(), table_name: "orders".into(), record_id: order.id,
        expected_revision: case.revision("orders", order.id).await,
    })).await.unwrap_err();
    assert_eq!(key(&refusal), "server-protection-keep");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_person_cannot_change_an_issued_amount_through_its_quantity(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let mut year = calculated_amounts();
    // The invoice takes the amount of a line, but nothing the amount is calculated from.
    year["profile"]["table_connections"][0]["groups"][1]["targets"][0]["pairs"].as_array_mut().unwrap()
        .retain(|pair| pair["column"]["name"] != "Quantity" && pair["column"]["name"] != "Unit price");
    let case = Case::with_year(&pool, &year.to_string()).await;
    let order = case.issued_order("F-AMOUNT").await;
    let double = async || case.save("order_lines", order.line, "Quantity", Cell::Decimal("2".parse().unwrap())).await;
    let amount = async || values(&case.db, YEAR, "order_lines", order.line, &["Amount"]).await;
    let invoice = async || values(&case.db, PROFILE, "einvoices", order.invoice, &["Line total", "row_revision"]).await;
    let issued = invoice().await;

    let refusal = double().await.unwrap_err();
    assert_eq!(key(&refusal), "server-connect-sent");
    assert_eq!(common::grpc_error::protected_record(&refusal), Some(case.record("orders", order.id)));
    assert_eq!(amount().await, ["20.00"]);
    case.unlock("orders", order.id).await;
    double().await.unwrap();
    assert_eq!(amount().await, ["40.00"]);
    assert_eq!(values(&case.db, YEAR, "orders", order.id, &["Sum"]).await, ["60.00"]);
    assert_eq!(invoice().await, issued);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn issuing_a_draft_left_behind_by_a_change_of_setup_still_locks_its_order(pool: sqlx::PgPool) {
    use crate::catalog::shared::cell::Cell;
    let case = Case::new(&pool).await;
    let order = case.order(YEAR, "F-LEFT").await;
    sqlx::query("DELETE FROM table_row_locks WHERE owner_module = $1")
        .bind(crate::modules::connect_tables::ID).execute(&pool).await.unwrap();
    sqlx::query("DELETE FROM table_connection_reviews").execute(&pool).await.unwrap();
    let preview = case.preview(case.actor, order.invoice, None).await.unwrap();
    let mut issue = reviewed(order.invoice, &preview);
    issue.confirm_missing_file = true;
    case.issue(case.actor, &issue).await.unwrap();
    let refusal = case.save("orders", order.id, "Number", Cell::Text("F-OTHER".into())).await.unwrap_err();
    assert_eq!(refusal.message(), crate::i18n::text("server-record-closed"));
    case.unlock("orders", order.id).await;
    case.save("orders", order.id, "Number", Cell::Text("F-OTHER".into())).await.unwrap();
    assert_eq!(case.invoices().await, 0);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_person_who_unlocked_the_order_issues_its_invoice(pool: sqlx::PgPool) {
    let mut year: serde_json::Value = serde_json::from_str(YEAR_BLUEPRINT).unwrap();
    let postings = year["tables"].as_array_mut().unwrap().iter_mut()
        .find(|table| table["name"] == "postings").unwrap();
    postings["lifecycle_policy"] = serde_json::json!({"owner_link_column": "Order"});
    let case = Case::with_year(&pool, &year.to_string()).await;
    // Somebody else saved the draft last.
    let order = case.order(YEAR, "F-SHARED").await;
    crate::tables_data::freeze_row(&case.db, YEAR, "orders", order.id, case.revision("orders", order.id).await,
        Some(case.actor), "").await.unwrap();
    case.unlock("orders", order.id).await;
    let preview = case.preview(case.actor, order.invoice, None).await.unwrap();
    let mut issue = reviewed(order.invoice, &preview);
    issue.confirm_missing_file = true;
    case.issue(case.actor, &issue).await.unwrap();
    assert_eq!(case.state(order).await, "fv");
}
