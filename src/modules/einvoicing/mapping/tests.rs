use super::*;
use crate::modules::einvoicing::checklist::tests::{
    Case, LATER, enable_year, of, request, role, user,
};
use crate::modules::einvoicing::tests::database::{
    CHANNEL, FULL_CREDIT_NOTE, FULL_INVOICE, ipostar::PROFILE as SHARED,
};
use crate::modules::xml::tests::database::PROFILE as YEAR;
use api::{ChecklistItemKind as Kind, einvoicing_server::Einvoicing};
use common::proto::kompress::common::cell_value;
use sqlx::PgPool;
use uuid::Uuid;

const THIRD: &str = "mapping_third";

async fn third_year(case: &Case) {
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
        .bind(THIRD)
        .execute(case.db.pool())
        .await
        .unwrap();
    enable_year(&case.db, THIRD).await;
}

fn page(year: &str, document: i64) -> InvoiceMappingRequest {
    InvoiceMappingRequest {
        profile_name: SHARED.into(),
        channel: CHANNEL.into(),
        year: year.into(),
        document,
    }
}

async fn read_as(case: &Case, actor: Uuid, year: &str, document: i64) -> api::InvoiceMapping {
    case.server
        .get_invoice_mapping(request(actor, page(year, document)))
        .await
        .unwrap()
        .into_inner()
}

async fn save_as(
    case: &Case,
    actor: Uuid,
    changes: Vec<api::MappingChange>,
) -> Result<api::SaveInvoiceMappingResponse, Status> {
    let save = api::SaveInvoiceMappingRequest {
        mapping: Some(page(YEAR, 0)),
        changes,
    };
    Ok(case
        .server
        .save_invoice_mapping(request(actor, save))
        .await?
        .into_inner())
}

fn table<'a>(page: &'a api::InvoiceMapping, name: &str) -> &'a api::MappedTable {
    page.tables
        .iter()
        .find(|table| table.table == name)
        .unwrap()
}

fn column<'a>(table: &'a api::MappedTable, name: &str) -> &'a api::MappedColumn {
    table
        .columns
        .iter()
        .find(|column| column.column == name)
        .unwrap()
}

fn source<'a>(table: &'a api::MappedTable, name: &str) -> &'a str {
    &table
        .values
        .iter()
        .find(|value| !value.calculated && value.label == name)
        .unwrap()
        .key
}

fn change(table: &api::MappedTable, name: &str, value: &str) -> api::MappingChange {
    api::MappingChange {
        table: table.table.clone(),
        link_column: table.link_column.clone(),
        revision: table.revision,
        column: name.into(),
        value: value.into(),
    }
}

fn target<'a>(item: &'a api::ChecklistItem, name: &str) -> &'a api::LinkTarget {
    item.targets
        .iter()
        .find(|target| target.table == name)
        .unwrap()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn one_save_changes_two_years_skips_a_missing_column_and_refuses_a_stale_page(pool: PgPool) {
    let case = Case::new(&pool).await;
    third_year(&case).await;
    for year in [YEAR, LATER, THIRD] {
        let mut fields = vec![("Name", "text"), ("Line", "link(received_lines)")];
        if year != THIRD {
            fields.push((if year == YEAR { "Count" } else { "COUNT" }, "numeric"));
        }
        case.table(year, "Issues", &fields).await;
        case.table(
            year,
            "Tax",
            &[("Rate", "numeric"), ("Row", "link(received_vat)")],
        )
        .await;
    }
    let blank = read_as(&case, case.root, YEAR, 0).await;
    assert!(blank.can_save && blank.example_number.is_empty());
    let issues = table(&blank, "Issues");
    let tax = table(&blank, "Tax");
    assert!(issues.form_only && issues.connection.is_empty() && issues.revision == 0);
    assert!(issues.values.iter().all(|value| value.example.is_none()));
    let changes = vec![
        change(tax, "Rate", source(tax, "VAT rate")),
        change(issues, "Name", source(issues, "Item")),
        change(issues, "Count", source(issues, "Quantity")),
    ];
    let result = save_as(&case, case.root, changes.clone()).await.unwrap();
    assert_eq!(result.years, [YEAR, LATER]);
    assert_eq!(result.left_out.len(), 1);
    assert_eq!(result.left_out[0].year, THIRD);
    assert!(result.left_out[0].reason.contains("Count"));
    let chosen = result.mapping.unwrap();
    let later = read_as(&case, case.root, LATER, 0).await;
    let third = read_as(&case, case.root, THIRD, 0).await;
    assert!(third.tables.iter().all(|table| table.revision == 0));
    for (page, count) in [(&chosen, "Count"), (&later, "COUNT")] {
        let saved = table(page, "Issues");
        assert!(saved.revision > 0 && saved.form_only);
        assert_eq!(saved.connection, table(page, "Tax").connection);
        assert_eq!(saved.revision, table(page, "Tax").revision);
        assert_eq!(column(saved, count).value, source(issues, "Quantity"));
        assert_eq!(column(saved, "Name").value, source(issues, "Item"));
    }

    // The page had no connection. It has one now, so revision zero is stale.
    let error = save_as(&case, case.root, changes).await.unwrap_err();
    assert_eq!(error.code(), Code::Aborted);
    let stale = change(table(&chosen, "Issues"), "Name", "");
    let id = case.receive("1", FULL_INVOICE).await;
    let checklist = case.read(id).await;
    assert_eq!(
        target(of(&checklist, Kind::Line)[0], "Issues").values["Count"],
        "2"
    );
    assert_eq!(
        target(of(&checklist, Kind::Vat)[0], "Tax").values["Rate"],
        "23"
    );
    let newer = change(table(&chosen, "Tax"), "Rate", "");
    let saved = save_as(&case, case.root, vec![newer])
        .await
        .unwrap()
        .mapping
        .unwrap();
    let other = read_as(&case, case.root, LATER, 0).await;
    assert_eq!(
        save_as(&case, case.root, vec![stale])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    assert_eq!(read_as(&case, case.root, YEAR, 0).await, saved);
    assert_eq!(read_as(&case, case.root, LATER, 0).await, other);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn create_fills_open_finished_and_credited_lines_without_writing_a_record(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.table(
        YEAR,
        "Issues",
        &[
            ("Name", "text"),
            ("Count", "numeric"),
            ("Note", "text"),
            ("Line", "link(received_lines)"),
        ],
    )
    .await;
    case.require("Issues", "Note").await;
    let id = case.receive("1", FULL_INVOICE).await;
    let page = read_as(&case, case.root, YEAR, 0).await;
    assert_eq!(page.example_number, "INV-7");
    let issues = table(&page, "Issues");
    assert!(!column(issues, "Note").required);
    let changes = vec![
        change(issues, "Name", source(issues, "Item")),
        change(issues, "Count", source(issues, "Quantity")),
    ];
    save_as(&case, case.root, changes).await.unwrap();
    let open = case.read(id).await;
    assert!(!open.can_create_missing);
    let lines = of(&open, Kind::Line);
    let first = target(lines[0], "Issues");
    assert_eq!(first.values["Name"], "Chair");
    assert_eq!(first.values["Count"], "2");
    assert_eq!(
        case.create(case.anna, id).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    for line in lines {
        case.mark(case.anna, id, line, false).await.unwrap();
    }
    let done = case.read(id).await;
    assert!(done.items.iter().all(|item| item.not_needed.is_some()
        && item.not_certain.is_empty()
        && item.may_be.is_none()));
    assert_eq!(target(&done.items[0], "Issues"), first);
    assert!(!done.can_create_missing);
    let credit = case.receive("2", FULL_CREDIT_NOTE).await;
    let credited = case.read(credit).await;
    let values = &target(&credited.items[0], "Issues").values;
    assert_eq!(values["Name"], "Returned chair");
    assert_eq!(values["Count"], "1");
    assert_eq!(case.count("Issues").await, 0);
    assert_eq!(
        read_as(&case, case.root, YEAR, 0).await.example_number,
        "CN-7"
    );
    assert_eq!(
        read_as(&case, case.root, YEAR, id).await.example_number,
        "INV-7"
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn create_uses_the_moved_value_and_finished_rows_still_give_examples(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    let page = read_as(&case, case.root, YEAR, id).await;
    let bills = table(&page, "Bills");
    assert!(!bills.form_only);
    assert!(
        !column(bills, "Firm")
            .fitting
            .contains(&source(bills, "Payable amount").to_owned())
    );
    let old = column(bills, "Number");
    let changes = vec![
        change(bills, "Number", ""),
        change(bills, "Firm", &old.value),
    ];
    let result = save_as(&case, case.root, changes).await.unwrap();
    let saved = result.mapping.unwrap();
    let now = table(&saved, "Bills");
    assert!(column(now, "Number").value.is_empty());
    assert_eq!(column(now, "Firm").value, old.value);
    let checklist = case.read(id).await;
    let bill = target(of(&checklist, Kind::Document)[0], "Bills");
    assert_eq!(bill.values["Firm"], "INV-7");
    assert!(!bill.values.contains_key("Number"));

    let first = of(&checklist, Kind::Line)[0];
    case.insert(
        YEAR,
        "Goods",
        &[
            ("Name", "Chair"),
            ("Count", "2"),
            ("Line", &first.row.to_string()),
        ],
    )
    .await;
    let finished = read_as(&case, case.root, YEAR, id).await;
    let goods = table(&finished, "Goods");
    let count = &goods.values[0];
    assert!(count.calculated && count.label.contains('×'));
    assert_eq!(column(goods, "Count").value, count.key);
    assert_eq!(
        count.example.as_ref().unwrap().kind,
        Some(cell_value::Kind::Decimal("2".into()))
    );
    let money = table(&finished, "Bills")
        .values
        .iter()
        .find(|value| value.key == source(bills, "Payable amount"))
        .unwrap();
    let Some(cell_value::Kind::Money(amount)) = &money.example.as_ref().unwrap().kind else {
        panic!()
    };
    assert_eq!(
        (amount.amount.as_str(), amount.currency.as_str()),
        ("131.00", "EUR")
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_reader_sees_only_readable_tables_and_connections(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let page = read_as(&case, case.anna, YEAR, 0).await;
    assert!(!page.can_save);
    let edit = change(table(&page, "Bills"), "Number", "");
    assert_eq!(
        save_as(&case, case.anna, vec![edit])
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let inbox = rbac::table_object(SHARED, "e_inbox");
    let bills = rbac::table_object(YEAR, "Bills");
    let issues = rbac::table_object(YEAR, "Issues");
    role(
        &case.db,
        "mapping_reader",
        &[(&inbox, "read"), (&bills, "read"), (&issues, "read")],
    )
    .await;
    let reader = user(&case.db, "mapping_reader", "mapping_reader").await;
    let page = read_as(&case, reader, YEAR, 0).await;
    assert_eq!(page.tables.len(), 1);
    assert_eq!(page.tables[0].table, "Issues");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn moving_a_calculation_keeps_the_old_value_and_skips_a_different_one(pool: PgPool) {
    use serde_json::json;

    let case = Case::new(&pool).await;
    third_year(&case).await;
    for (year, factor) in [(YEAR, "2"), (LATER, "2"), (THIRD, "3")] {
        case.table(
            year,
            "Issues",
            &[
                ("Count", "numeric"),
                ("Pieces", "numeric"),
                ("Line", "link(received_lines)"),
            ],
        )
        .await;
        let lines = json!({"name": "received_lines", "global": true});
        case.put(
            serde_json::from_value(json!({
                "profile": year, "name": "issues", "form_only": true,
                "source": {"name": "received_invoices", "global": true},
                "groups": [{
                    "key": "lines", "main": "issue", "link_back": {"name": "Line"},
                    "each": {"table": lines, "name": "Invoice"},
                    "targets": [{
                        "key": "issue", "table": {"name": "Issues"}, "can_create": true,
                        "pairs": [{"column": {"name": "Count"}, "value": {"kind": {"Multiply": {
                            "left": {"kind": {"Source": {"table": lines, "name": "Quantity"}}},
                            "right": {"kind": {"Fixed": {"kind": {"Decimal": factor}}}}
                        }}}}]
                    }]
                }]
            }))
            .unwrap(),
        )
        .await;
    }
    let id = case.receive("1", FULL_INVOICE).await;
    let third = read_as(&case, case.root, THIRD, id).await;
    let page = read_as(&case, case.root, YEAR, id).await;
    let issues = table(&page, "Issues");
    let key = &column(issues, "Count").value;
    let changes = vec![change(issues, "Count", ""), change(issues, "Pieces", key)];
    let saved = save_as(&case, case.root, changes).await.unwrap();
    assert_eq!(saved.years, [YEAR, LATER]);
    assert_eq!(saved.left_out.len(), 1);
    assert_eq!(saved.left_out[0].year, THIRD);
    assert_eq!(read_as(&case, case.root, THIRD, id).await, third);
    let checklist = case.read(id).await;
    let form = target(of(&checklist, Kind::Line)[0], "Issues");
    assert_eq!(form.values["Pieces"], "4");
    assert!(!form.values.contains_key("Count"));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn counts_of_receipts_and_forms_are_never_added_together(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    let page = read_as(&case, case.root, YEAR, id).await;
    let issues = table(&page, "Issues");
    save_as(
        &case,
        case.root,
        vec![change(issues, "Count", source(issues, "Quantity"))],
    )
    .await
    .unwrap();
    let open = case.read(id).await;
    let line = of(&open, Kind::Line)[0];
    assert!(line.not_certain.is_empty());
    assert_eq!(target(line, "Issues").values["Count"], "2");
    let row = line.row.to_string();
    case.insert(
        YEAR,
        "Issues",
        &[("Name", "Out"), ("Count", "1"), ("Line", &row)],
    )
    .await;
    let one = case.read(id).await;
    let linked = of(&one, Kind::Line)[0];
    assert_eq!(linked.differences[0].in_tables, "1");
    assert!(!target(linked, "Goods").values.contains_key("Count"));
    assert_eq!(target(linked, "Issues").values["Count"], "2");
    case.insert(
        YEAR,
        "Goods",
        &[("Name", "In"), ("Count", "2"), ("Line", &row)],
    )
    .await;
    let both = case.read(id).await;
    assert!(of(&both, Kind::Line)[0].differences.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_closed_year_or_approved_books_leave_the_mapping_read_only(pool: PgPool) {
    use common::proto::kompress::table_definition as td;

    let case = Case::new(&pool).await;
    for year in [YEAR, LATER] {
        crate::capabilities::runtime::configuration::set_configuration(
            &case.db,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName(year.into())),
                }),
                enabled_modules: vec!["connect_tables".into(), "accounting".into()],
                accounting_currency: "EUR".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        case.table(
            year,
            "Issues",
            &[("Count", "numeric"), ("Line", "link(received_lines)")],
        )
        .await;
    }
    sqlx::query(
        "INSERT INTO periods (schema_id, period_start, period_end, period_type, status, closed_at, closed_by)
         SELECT id, DATE '2026-01-01', DATE '2026-12-31', 'year', 'closed', CURRENT_TIMESTAMP, $2
         FROM schemas WHERE name = $1",
    ).bind(LATER).bind(case.root).execute(&pool).await.unwrap();
    let closed = read_as(&case, case.root, LATER, 0).await;
    assert!(!closed.can_save);
    let open = read_as(&case, case.root, YEAR, 0).await;
    let issues = table(&open, "Issues");
    let edit = change(issues, "Count", source(issues, "Quantity"));
    let saved = save_as(&case, case.root, vec![edit]).await.unwrap();
    assert_eq!(saved.years, [YEAR]);
    assert_eq!(saved.left_out[0].year, LATER);
    assert_eq!(read_as(&case, case.root, LATER, 0).await, closed);

    sqlx::query("INSERT INTO book_approvals (schema_id, approved_by_user_id) SELECT id, $2 FROM schemas WHERE name = $1")
        .bind(YEAR).bind(case.root).execute(&pool).await.unwrap();
    let approved = read_as(&case, case.root, YEAR, 0).await;
    assert!(!approved.can_save);
    let edit = change(table(&approved, "Issues"), "Count", "");
    assert_eq!(
        save_as(&case, case.root, vec![edit])
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(read_as(&case, case.root, YEAR, 0).await, approved);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_mapping_resolves_renamed_columns_and_rejects_duplicate_or_unknown_aliases(
    pool: PgPool,
) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    crate::modules::xml::tests::database::rename(&case.db, "Bills", "Firm", "1").await;
    let page = read_as(&case, case.root, YEAR, 0).await;
    let bills = table(&page, "Bills");
    let number = &column(bills, "Number").value;
    for edits in [
        vec![change(bills, "Firm", number)],
        vec![change(bills, "Number", ""), change(bills, "NUMBER", number)],
    ] {
        assert_eq!(
            save_as(&case, case.root, edits).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    let saved = save_as(&case, case.root, vec![change(bills, "1", number)])
        .await
        .unwrap()
        .mapping
        .unwrap();
    let result = table(&saved, "Bills");
    assert_eq!(column(result, "1").value, *number);
    assert_eq!(column(result, "Number").value, *number);
}
