//! What the program writes without asking, and what it leaves to the person.

use super::register::{city, registered, with_companies};
use super::*;
use crate::auth::rbac;
use crate::modules::connect_tables::setup;
use crate::tables_data::grpc::load_user_table_preferences;
use crate::tables_data::operations::row_batch::RowBatch;
use checklist::{Created, Known, OpenRows, Person, Refusals};
use common::proto::kompress::table_definition as td;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

type Rows = BTreeMap<(i64, i64), Known>;

/// The table of these rows of the shared profile.
async fn table(f: &Fixture, name: &str) -> i64 {
    sqlx::query_scalar("SELECT t.id FROM table_definitions t JOIN schemas s ON s.id = t.schema_id WHERE s.name = 'global' AND t.table_name = $1")
        .bind(name)
        .fetch_one(&f.api.db)
        .await
        .unwrap()
}

async fn open(f: &Fixture, source: i64, lines: &[i64]) -> OpenRows {
    let documents = table(f, "review_documents").await;
    let each = table(f, "review_lines").await;
    let mut open = lines
        .iter()
        .map(|line| (each, *line))
        .collect::<BTreeSet<_>>();
    open.insert((documents, source));
    OpenRows {
        source: (documents, source),
        all: open.clone(),
        open,
        doubts: BTreeMap::new(),
        form: None,
        packed: BTreeSet::new(),
        measured: BTreeSet::new(),
        measures: [(column_of(f, each, "Quantity").await, Measure::Quantity)].into(),
        units: BTreeSet::new(),
        number: None,
        unconfirmed: BTreeSet::new(),
    }
}

async fn look(f: &Fixture, rows: &OpenRows) -> Option<Rows> {
    let preferences = load_user_table_preferences(&f.api.db, f.actor)
        .await
        .unwrap();
    let person = Person {
        role: "accountant",
        actor: f.actor,
        preferences: &preferences,
    };
    let mut tx = f.api.db.begin().await.unwrap();
    checklist::look(&mut tx, &person, YEAR, rows).await.unwrap()
}

async fn create(f: &Fixture, rows: &OpenRows, refusals: &Refusals) -> Result<Created> {
    let preferences = load_user_table_preferences(&f.api.db, f.actor).await?;
    let person = Person {
        role: "accountant",
        actor: f.actor,
        preferences: &preferences,
    };
    let options = crate::capabilities::RowOptions::new(Default::default(), vec![]);
    let mut batch = RowBatch::begin(&f.api.db, &f.api.indexer, options).await?;
    let created = checklist::create(&mut batch, &person, YEAR, rows, refusals).await?;
    if matches!(created, Created::Records(_)) {
        batch.commit().await?;
    }
    Ok(created)
}

/// The tables of the new records, in the order they were written.
async fn created(f: &Fixture, rows: &OpenRows) -> Vec<String> {
    let Created::Records(records) = create(f, rows, &Refusals::default()).await.unwrap() else {
        panic!("a table refused a row")
    };
    records
        .into_iter()
        .map(|record| record.table.unwrap().name)
        .collect()
}

async fn document(f: &Fixture, codes: &[&str]) -> (i64, Vec<i64>) {
    let first = f.invoice("380", codes[0]).await;
    let mut lines = vec![first.answers[0].source_row];
    for code in &codes[1..] {
        let cells = [
            ("Document", link(first.source)),
            ("Code", text(code)),
            ("Quantity", Cell::Decimal(dec!(2))),
        ];
        lines.push(f.insert("global", "review_lines", &cells).await);
    }
    (first.source, lines)
}

fn doubt(rows: &Rows, row: (i64, i64)) -> Option<&str> {
    rows[&row].doubt.as_deref()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_line_that_is_not_certain_does_not_stop_the_others(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let (source, lines) = document(&f, &["A", "B", "C"]).await;
    let hours = lines[1];
    let mut rows = open(&f, source, &lines).await;
    let each = table(&f, "review_lines").await;
    rows.doubts.insert((each, hours), "Hours".into());

    let known = look(&f, &rows).await.unwrap();
    let reasons = lines
        .iter()
        .map(|line| doubt(&known, (each, *line)))
        .collect::<Vec<_>>();
    assert_eq!(reasons, [None, Some("Hours"), None]);
    // A person who creates it by hand still gets everything that is known. The
    // card does not exist yet, so nothing is said about it.
    for (line, quantity) in [(lines[0], "5"), (hours, "2")] {
        let values = known[&(each, line)].values.values().next().unwrap();
        let values = values
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(values, [("Quantity", quantity), ("Rate", "1.13")]);
    }
    // Looking writes nothing, however often.
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM connect_tables_left_out")
            .fetch_one(&f.api.db)
            .await
            .unwrap(),
        0
    );

    let names = [
        "review_firms",
        "review_items",
        "review_cards",
        "review_receipts",
        "review_items",
        "review_cards",
        "review_receipts",
    ];
    assert_eq!(created(&f, &rows).await, names);
    // Everything certain is written, and the rest makes no second supplier.
    let rows = OpenRows {
        open: [(each, hours)].into(),
        ..rows
    };
    assert!(created(&f, &rows).await.is_empty());
    let count = async |name: &str| {
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM \"{YEAR}\".\"{name}\""
        )))
        .fetch_one(&f.api.db)
        .await
        .unwrap()
    };
    assert_eq!(
        (count("review_firms").await, count("review_receipts").await),
        (1, 2)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn remembered_goods_come_first_and_open_deliveries_are_left_to_the_person(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let (first, lines) = document(&f, &["A"]).await;
    created(&f, &open(&f, first, &lines).await).await;
    // The same goods again: their item and the supplier are only linked.
    let (second, lines) = document(&f, &["A"]).await;
    assert_eq!(
        created(&f, &open(&f, second, &lines).await).await,
        ["review_cards", "review_receipts"]
    );

    let item = f.records(id_of(&f, "review_items").await, 9).await[0].id;
    let firm = f.records(id_of(&f, "review_firms").await, 9).await[0].id;
    let delivery = f.delivery(item, firm, "77", 5).await;
    let (third, lines) = document(&f, &["A", "new"]).await;
    let rows = open(&f, third, &lines).await;
    let known = look(&f, &rows).await.unwrap();
    let each = table(&f, "review_lines").await;
    // It can be this delivery. Only the person knows.
    assert!(
        doubt(&known, (each, lines[0]))
            .unwrap()
            .contains("review_receipts")
    );
    assert_eq!(doubt(&known, (each, lines[1])), None);
    created(&f, &rows).await;
    assert_eq!(
        f.receipt(delivery)
            .await
            .data
            .get("Line")
            .map(String::as_str)
            .unwrap_or_default(),
        ""
    );
}

async fn id_of(f: &Fixture, name: &str) -> i64 {
    sqlx::query_scalar("SELECT t.id FROM table_definitions t JOIN schemas s ON s.id = t.schema_id WHERE s.name = $1 AND t.table_name = $2")
        .bind(YEAR)
        .bind(name)
        .fetch_one(&f.api.db)
        .await
        .unwrap()
}

/// Finds the supplier by two numbers. The document tells them as Tax and Type.
async fn two_numbers(f: &Fixture) {
    let mut tx = f.api.db.begin().await.unwrap();
    let schema = crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, YEAR)
        .await
        .unwrap();
    let mut def = setup::load(&mut tx, schema, "bills").await.unwrap();
    let source = json!({"name": "review_documents", "global": true});
    def.groups[0].targets[0].find.push(serde_json::from_value(json!({"pairs": [{
        "column": {"name": "registration_number"}, "value": {"kind": {"Source": {"table": source, "name": "Type"}}}
    }]})).unwrap());
    setup::put(&mut tx, def, "").await.unwrap();
    tx.commit().await.unwrap();
}

async fn company(f: &Fixture, tax: &str, number: &str) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO company_directory (schema_id, name, country_code, tax_id, registration_number)
         SELECT id, 'Company', 'SK', $1, $2 FROM schemas WHERE name = $3 RETURNING id",
    )
    .bind(tax)
    .bind(number)
    .bind(YEAR)
    .fetch_one(&f.api.db)
    .await
    .unwrap()
}

async fn bill(f: &Fixture, tax: &str) -> i64 {
    f.insert(
        "global",
        "review_documents",
        &[("Type", text("380")), ("Tax", text(tax))],
    )
    .await
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_supplier_that_fits_only_in_part_is_not_certain(pool: PgPool) {
    let f = with_companies(pool).await;
    two_numbers(&f).await;
    let doubts = async |tax: &str| {
        let source = bill(&f, tax).await;
        let rows = open(&f, source, &[]).await;
        let known = look(&f, &rows).await.unwrap();
        doubt(&known, rows.source).map(str::to_owned)
    };
    // One number fits, the other one is not filled in. That is enough.
    company(&f, "100", "").await;
    assert_eq!(doubts("100").await, None);
    // One number fits and the other one says somebody else.
    company(&f, "200", "999").await;
    assert!(doubts("200").await.unwrap().contains("fits only in part"));
    // Each number finds another company.
    company(&f, "300", "").await;
    company(&f, "301", "380").await;
    assert!(doubts("300").await.unwrap().starts_with("Choose"));
    let source = bill(&f, "200").await;
    assert!(created(&f, &open(&f, source, &[]).await).await.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_supplier_without_any_number_is_created_but_not_silently(pool: PgPool) {
    let f = with_companies(pool).await;
    let source = bill(&f, "").await;
    let rows = open(&f, source, &[]).await;
    let known = look(&f, &rows).await.unwrap();
    let known = known.values().next().unwrap();
    assert_eq!(known.doubt, None);
    assert!(known.notice.as_ref().unwrap().contains("no number"));
    assert_eq!(
        created(&f, &rows).await,
        ["company_directory", "review_bills"]
    );
    // With a number nothing is said, whether the supplier is known or not. The
    // new company of the same name has another one by now.
    sqlx::query("UPDATE company_directory SET tax_id = '900' WHERE name = '380'")
        .execute(&f.api.db)
        .await
        .unwrap();
    company(&f, "100", "").await;
    for tax in ["100", "555"] {
        let source = bill(&f, tax).await;
        let known = look(&f, &open(&f, source, &[]).await).await.unwrap();
        assert!(known.values().next().unwrap().notice.is_none());
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_found_record_is_linked_and_never_changed(pool: PgPool) {
    let f = with_companies(pool).await;
    let register = registered(&f).await;
    let by_hand = company(&f, "100", "").await;
    for (tax, supplier) in [("123", register), ("100", by_hand)] {
        let source = bill(&f, tax).await;
        assert_eq!(
            created(&f, &open(&f, source, &[]).await).await,
            ["review_bills"]
        );
        assert_eq!(city(&f, supplier).await, (String::new(), 1), "{tax}");
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_right_that_is_missing_holds_only_its_own_rows(pool: PgPool) {
    let f = with_companies(pool).await;
    let (source, lines) = document(&f, &["A"]).await;
    let rows = open(&f, source, &lines).await;
    let line = (table(&f, "review_lines").await, lines[0]);
    // Both connections take the document, each its own rows of it.
    let known = look(&f, &rows).await.unwrap();
    assert_eq!(
        (doubt(&known, rows.source), doubt(&known, line)),
        (None, None)
    );
    let forbid = async |action: &str, change: &str| {
        let sql = format!(
            "{change} role_permissions {}",
            if change == "DELETE FROM" {
                "WHERE role = 'accountant' AND object = $1 AND action = $2"
            } else {
                "(role, object, action) VALUES ('accountant', $1, $2)"
            }
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(rbac::table_object(YEAR, "review_cards"))
            .bind(action)
            .execute(&f.api.db)
            .await
            .unwrap();
        rbac::reload(&f.api.db).await.unwrap();
    };
    forbid(rbac::action::DENY_INSERT, "INSERT INTO").await;
    let known = look(&f, &rows).await.unwrap();
    let names = created(&f, &rows).await;
    forbid(rbac::action::DENY_INSERT, "DELETE FROM").await;
    assert_eq!(doubt(&known, rows.source), None);
    assert!(doubt(&known, line).unwrap().contains("review_cards"));
    assert_eq!(names, ["company_directory", "review_bills"]);
}

/// Every line gets an entry of its own. The code may be there only once, which
/// no connection knows.
async fn with_entries(f: &Fixture) {
    let db = &f.api.db;
    crate::table_definition::post_table_definition(
        db,
        td::PostTableDefinitionRequest {
            profile_name: YEAR.into(),
            table_name: "review_entries".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "Code".into(),
                    field_type: "text".into(),
                    unique: true,
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Day".into(),
                    field_type: "date".into(),
                    ..Default::default()
                },
            ],
            row_display_columns: vec!["Code".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let source = json!({"name": "review_documents", "global": true});
    let lines = json!({"name": "review_lines", "global": true});
    let definition = serde_json::from_value(json!({
        "profile": YEAR, "name": "entries", "source": source,
        "groups": [{
            "key": "lines", "main": "entry", "link_back": {"name": "Line"}, "each": {"table": lines, "name": "Document"},
            "targets": [{
                "key": "entry", "table": {"name": "review_entries"}, "can_create": true,
                "pairs": [
                    {"column": {"name": "Code"}, "value": {"kind": {"Source": {"table": lines, "name": "Code"}}}},
                    {"column": {"name": "Day"}, "value": {"kind": {"Source": {"table": source, "name": "Delivered"}}}}
                ]
            }]
        }]
    }))
    .unwrap();
    let mut tx = db.begin().await.unwrap();
    setup::put(&mut tx, definition, "").await.unwrap();
    tx.commit().await.unwrap();
}

/// Only the connections named here stay.
async fn keep_only(f: &Fixture, name: &str) {
    sqlx::query("DELETE FROM table_connections WHERE name <> $1")
        .bind(name)
        .execute(&f.api.db)
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_row_its_table_refuses_is_left_out_of_the_next_try(pool: PgPool) {
    let f = Fixture::new(pool).await;
    with_entries(&f).await;
    keep_only(&f, "entries").await;
    f.insert(YEAR, "review_entries", &[("Code", text("A"))])
        .await;
    let (source, lines) = document(&f, &["A", "B"]).await;
    let rows = open(&f, source, &lines).await;
    let Created::Refused(refusals) = create(&f, &rows, &Refusals::default()).await.unwrap() else {
        panic!()
    };
    assert_eq!(
        refusals
            .rows
            .keys()
            .map(|(_, row)| *row)
            .collect::<Vec<_>>(),
        [lines[0]]
    );
    let Created::Records(records) = create(&f, &rows, &refusals).await.unwrap() else {
        panic!()
    };
    assert_eq!(records.len(), 1);
    let codes = f.records(id_of(&f, "review_entries").await, 9).await;
    assert_eq!(codes.len(), 2);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn nobody_guesses_between_two_connections_or_two_years(pool: PgPool) {
    let f = Fixture::new(pool).await;
    with_entries(&f).await;
    let (source, lines) = document(&f, &["A"]).await;
    let rows = open(&f, source, &lines).await;
    let known = look(&f, &rows).await.unwrap();
    let each = table(&f, "review_lines").await;
    assert!(
        doubt(&known, (each, lines[0]))
            .unwrap()
            .starts_with("Several connections")
    );
    // Each of them can be chosen by hand, with what its connection knows.
    assert_eq!(known[&(each, lines[0])].values.len(), 2);
    assert!(created(&f, &rows).await.is_empty());

    keep_only(&f, "receive").await;
    let years = [(YEAR, "2026-01-01"), (OTHER, "2027-01-01")];
    fixture::years(&f.api.db, &years).await;
    let later = [
        ("Type", text("380")),
        ("Tax", text("123")),
        ("Delivered", Cell::Temporal("2027-02-03".into())),
    ];
    let later = f.insert("global", "review_documents", &later).await;
    let cells = [
        ("Document", link(later)),
        ("Code", text("A")),
        ("Quantity", Cell::Decimal(dec!(1))),
    ];
    let line = f.insert("global", "review_lines", &cells).await;
    let known = look(&f, &open(&f, later, &[line]).await).await.unwrap();
    let reason = doubt(&known, (each, line)).unwrap();
    assert!(
        reason.contains("2027-02-03") && reason.contains(OTHER),
        "{reason}"
    );

    // A document that no connection takes has nothing to be certain about.
    let credit = f.invoice("381", "A").await;
    let rows = open(&f, credit.source, &[credit.answers[0].source_row]).await;
    assert!(look(&f, &rows).await.is_none());
    assert_eq!(
        create(&f, &rows, &Refusals::default())
            .await
            .err()
            .unwrap()
            .code(),
        Code::FailedPrecondition
    );
}

/// The id of a column by its name.
async fn column_of(f: &Fixture, table: i64, name: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2",
    )
    .bind(table)
    .bind(name)
    .fetch_one(&f.api.db)
    .await
    .unwrap()
}

/// The values of the newest record.
async fn newest(f: &Fixture, name: &str) -> (i64, std::collections::HashMap<String, String>) {
    let row = f.records(id_of(f, name).await, 1).await[0].id;
    let written = api::Written {
        table: Some(api::Table {
            name: name.into(),
            ..Default::default()
        }),
        row,
        ..Default::default()
    };
    (row, preset::stored_row(f, &written).await)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_box_waits_until_a_person_told_what_is_in_it(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let each = table(&f, "review_lines").await;
    let boxes = async |codes: &[&str], packed: usize| {
        let (source, lines) = document(&f, codes).await;
        let mut rows = open(&f, source, &lines).await;
        rows.packed.insert((each, lines[packed]));
        (rows, lines)
    };
    let waits = |known: &Rows, line: i64| {
        assert!(
            doubt(known, (each, line))
                .unwrap()
                .contains("nobody has told pieces")
        );
        // One piece is only a suggestion, so the count stays empty too.
        let values = known[&(each, line)].values.values().next().unwrap();
        assert!(!values.contains_key("Quantity") && values["Rate"] == "1.13");
    };
    let (rows, lines) = boxes(&["A", "B"], 0).await;
    let known = look(&f, &rows).await.unwrap();
    waits(&known, lines[0]);
    assert_eq!(doubt(&known, (each, lines[1])), None);
    assert!(
        known[&(each, lines[1])]
            .notice
            .as_ref()
            .unwrap()
            .contains("New goods")
    );
    assert_eq!(
        created(&f, &rows).await,
        [
            "review_firms",
            "review_items",
            "review_cards",
            "review_receipts"
        ]
    );
    // The program remembers the goods it made, but not what nobody chose.
    let (_, memory) = newest(&f, "review_memory").await;
    assert_eq!(memory["Code"], "B");
    assert_eq!(
        memory.get("Pieces").map(String::as_str).unwrap_or_default(),
        ""
    );
    let (rows, lines) = boxes(&["B"], 0).await;
    waits(&look(&f, &rows).await.unwrap(), lines[0]);
    assert!(created(&f, &rows).await.is_empty());

    // A person tells it once, in the review.
    let mut review = f.invoice("380", "B").await;
    review.answers[0].inputs = [("pieces".into(), Cell::Decimal(dec!(96)).to_proto())].into();
    let shown = f.preview(&review).await.unwrap();
    f.allow(&review, &shown).await.unwrap();
    let (rows, lines) = boxes(&["B"], 0).await;
    assert_eq!(
        doubt(&look(&f, &rows).await.unwrap(), (each, lines[0])),
        None
    );
    assert_eq!(
        created(&f, &rows).await,
        ["review_cards", "review_receipts"]
    );
    let (receipt, values) = newest(&f, "review_receipts").await;
    assert_eq!(values["Quantity"], "480");

    // The same is known when both are compared, and otherwise nothing is claimed.
    let receipts = id_of(&f, "review_receipts").await;
    let line = column_of(&f, receipts, "Line").await;
    let measures = [(column_of(&f, each, "Quantity").await, Measure::Quantity)].into();
    let preferences = load_user_table_preferences(&f.api.db, f.actor)
        .await
        .unwrap();
    let person = Person {
        role: "accountant",
        actor: f.actor,
        preferences: &preferences,
    };
    let compare = async |source: (i64, i64), row: i64, record: i64| {
        let linked = LinkedRow {
            row: (each, row),
            links: vec![(line, receipts, record)],
        };
        let mut tx = f.api.db.begin().await.unwrap();
        let packed = [(each, row)].into();
        let found = held(&mut tx, &person, source, &measures, &packed, &[linked]).await;
        found.unwrap().remove(&(each, row))
    };
    let same = compare(rows.source, lines[0], receipt).await.unwrap();
    assert!(same[0].different.is_empty());
    assert!(matches!(same[0].on_source, Number::Count(count) if count == dec!(5)));
    // Its supplier is not known, so nobody can know what was told about the box.
    let cells = [("Type", text("380")), ("Tax", text("999"))];
    let stranger = f.insert("global", "review_documents", &cells).await;
    let cells = [
        ("Document", link(stranger)),
        ("Code", text("B")),
        ("Quantity", Cell::Decimal(dec!(1))),
    ];
    let row = f.insert("global", "review_lines", &cells).await;
    let cells = [("Quantity", Cell::Decimal(dec!(96))), ("Line", link(row))];
    let record = f.insert(YEAR, "review_receipts", &cells).await;
    assert!(
        compare((rows.source.0, stranger), row, record)
            .await
            .is_none()
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_date_outside_every_year_is_left_to_the_person(pool: PgPool) {
    let f = Fixture::new(pool).await;
    fixture::years(&f.api.db, &[(YEAR, "2026-01-01")]).await;
    let cells = [
        ("Type", text("380")),
        ("Tax", text("123")),
        ("Delivered", Cell::Temporal("2027-01-05".into())),
    ];
    let source = f.insert("global", "review_documents", &cells).await;
    let mut lines = Vec::new();
    for code in ["A", "B"] {
        let cells = [
            ("Document", link(source)),
            ("Code", text(code)),
            ("Quantity", Cell::Decimal(dec!(1))),
        ];
        lines.push(f.insert("global", "review_lines", &cells).await);
    }
    let rows = open(&f, source, &lines).await;
    let known = look(&f, &rows).await.unwrap();
    let each = table(&f, "review_lines").await;
    for line in &lines {
        let reason = doubt(&known, (each, *line)).unwrap();
        assert!(
            reason.contains("2027-01-05") && reason.contains("outside this year"),
            "{reason}"
        );
        // By hand it can still be created, with everything that is known.
        assert!(
            !known[&(each, *line)]
                .values
                .values()
                .next()
                .unwrap()
                .is_empty()
        );
    }
    assert!(created(&f, &rows).await.is_empty());

    // As soon as a person links something here, the year is decided.
    f.insert(YEAR, "review_receipts", &[("Line", link(lines[0]))])
        .await;
    let rows = open(&f, source, &lines[1..]).await;
    assert_eq!(
        doubt(&look(&f, &rows).await.unwrap(), (each, lines[1])),
        None
    );
    assert_eq!(created(&f, &rows).await.len(), 4);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn goods_that_may_be_there_already_are_left_to_the_person(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let each = table(&f, "review_lines").await;
    // Entered by hand, so nobody chose it for this supplier yet.
    f.insert(YEAR, "review_items", &[("Label", text("A"))])
        .await;
    let (source, lines) = document(&f, &["A", "B"]).await;
    let rows = open(&f, source, &lines).await;
    let known = look(&f, &rows).await.unwrap();
    assert!(
        doubt(&known, (each, lines[0]))
            .unwrap()
            .contains("there already as A")
    );
    assert_eq!(doubt(&known, (each, lines[1])), None);
    created(&f, &rows).await;

    // The goods are remembered now. Somebody took them on a card without a supplier.
    let (item, _) = newest(&f, "review_items").await;
    let card = f
        .insert(
            YEAR,
            "review_cards",
            &[("Item", link(item)), ("Number", text("77"))],
        )
        .await;
    let delivery = [("Card", link(card)), ("Quantity", Cell::Decimal(dec!(5)))];
    f.insert(YEAR, "review_receipts", &delivery).await;
    let (source, lines) = document(&f, &["B"]).await;
    let rows = open(&f, source, &lines).await;
    let known = look(&f, &rows).await.unwrap();
    assert!(
        doubt(&known, (each, lines[0]))
            .unwrap()
            .contains("review_receipts")
    );
    assert!(created(&f, &rows).await.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_supplier_without_a_number_is_new_only_when_nobody_has_the_name(pool: PgPool) {
    let f = with_companies(pool).await;
    let known = company(&f, "", "").await;
    sqlx::query("UPDATE company_directory SET name = 'Elektro Šťastný, s.r.o.' WHERE id = $1")
        .bind(known)
        .execute(&f.api.db)
        .await
        .unwrap();
    // The connection takes the name of the company from this column.
    let open_bill = async |name: &str| {
        let source = f
            .insert("global", "review_documents", &[("Type", text(name))])
            .await;
        open(&f, source, &[]).await
    };
    // The same name is no proof, so nobody is linked and nobody is created.
    let rows = open_bill("ELEKTRO STASTNY  spol. s r. o.").await;
    let looked = look(&f, &rows).await.unwrap();
    assert!(
        doubt(&looked, rows.source)
            .unwrap()
            .starts_with("Elektro Šťastný, s.r.o. is already")
    );
    assert!(created(&f, &rows).await.is_empty());

    // Nobody of that name is there. The next document finds the new company.
    let rows = open_bill("Elektro Šťastná s.r.o.").await;
    let looked = look(&f, &rows).await.unwrap();
    let new = &looked[&rows.source];
    assert_eq!(new.doubt, None);
    assert!(new.notice.as_ref().unwrap().contains("no number"));
    assert_eq!(
        created(&f, &rows).await,
        ["company_directory", "review_bills"]
    );
    let rows = open_bill("elektro šťastná").await;
    assert!(doubt(&look(&f, &rows).await.unwrap(), rows.source).is_some());
    assert!(created(&f, &rows).await.is_empty());

    // The document tells a number that nobody has. The known company has none of
    // that kind, so nobody can tell whether it is the same one.
    let numbered = async |name: &str| {
        let cells = [("Type", text(name)), ("Tax", text("555"))];
        let source = f.insert("global", "review_documents", &cells).await;
        open(&f, source, &[]).await
    };
    sqlx::query("UPDATE company_directory SET registration_number = '77' WHERE id = $1")
        .bind(known)
        .execute(&f.api.db)
        .await
        .unwrap();
    let rows = numbered("Elektro Šťastný").await;
    let looked = look(&f, &rows).await.unwrap();
    assert!(
        doubt(&looked, rows.source)
            .unwrap()
            .starts_with("Elektro Šťastný, s.r.o. is already")
    );
    assert!(created(&f, &rows).await.is_empty());
    // With another number of the same kind it is somebody else.
    sqlx::query("UPDATE company_directory SET tax_id = '900' WHERE id = $1")
        .bind(known)
        .execute(&f.api.db)
        .await
        .unwrap();
    let new = look(&f, &rows).await.unwrap().remove(&rows.source).unwrap();
    assert!(new.doubt.is_none() && new.notice.is_none());
    assert_eq!(
        created(&f, &rows).await,
        ["company_directory", "review_bills"]
    );
}

/// Creates until no table refuses anything any more. How many rows were refused
/// after each try, and the records.
async fn until_done(f: &Fixture, rows: &OpenRows) -> (Refusals, Vec<usize>, Vec<api::Written>) {
    let mut refusals = Refusals::default();
    let mut refused = Vec::new();
    loop {
        match create(f, rows, &refusals).await.unwrap() {
            Created::Records(records) => return (refusals, refused, records),
            Created::Refused(next) => refusals = next,
        }
        refused.push(refusals.rows.len());
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn only_a_closed_period_is_told_to_all_rows_at_once(pool: PgPool) {
    let f = Fixture::new(pool).await;
    with_entries(&f).await;
    keep_only(&f, "entries").await;
    // Both have the same sentence, and it is about their own value.
    f.insert(YEAR, "review_entries", &[("Code", text("A"))])
        .await;
    let (source, lines) = document(&f, &["A", "A", "B"]).await;
    let rows = open(&f, source, &lines).await;
    let (_, refused, records) = until_done(&f, &rows).await;
    assert_eq!(refused, [1, 2]);
    assert_eq!(records.len(), 1);
    assert_eq!(newest(&f, "review_entries").await.1["Code"], "B");

    // A closed month holds for every row with its date.
    let db = &f.api.db;
    fixture::years(db, &[(YEAR, "2026-01-01")]).await;
    sqlx::query(
        "INSERT INTO periods (schema_id, financial_year_id, period_start, period_end, period_type, status, closed_at, closed_by)
         SELECT schema_id, id, DATE '2026-01-01', DATE '2026-01-31', 'month', 'closed', CURRENT_TIMESTAMP, $2 FROM periods
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND financial_year_id IS NULL",
    )
    .bind(YEAR)
    .bind(f.actor)
    .execute(db)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE table_definitions definition
         SET lifecycle_policy = COALESCE(lifecycle_policy, '{}') || jsonb_build_object('closed_period_date_column', col.physical_name)
         FROM table_definition_columns col
         WHERE definition.id = $1 AND col.table_definition_id = definition.id AND col.display_name = 'Day'",
    )
    .bind(id_of(&f, "review_entries").await)
    .execute(db)
    .await
    .unwrap();
    let january = ("Delivered", Cell::Temporal("2026-01-28".into()));
    let source = f
        .insert(
            "global",
            "review_documents",
            &[("Type", text("380")), january],
        )
        .await;
    let mut lines = Vec::new();
    for code in ["C", "D", "E"] {
        let cells = [("Document", link(source)), ("Code", text(code))];
        lines.push(f.insert("global", "review_lines", &cells).await);
    }
    let rows = open(&f, source, &lines).await;
    let (refusals, refused, records) = until_done(&f, &rows).await;
    assert_eq!(refused, [3]);
    assert!(records.is_empty());
    assert!(
        refusals
            .rows
            .values()
            .all(|reason| reason.contains("2026-01-31 is closed"))
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_address_book_that_shows_its_name_through_a_link_is_searched_too(pool: PgPool) {
    let f = with_companies(pool).await;
    let db = &f.api.db;
    // Every address shows the name and the tax number of its company.
    let shown = |name: &str, source: &str| td::ColumnDefinition {
        name: name.into(),
        linked_value: Some(td::LinkedValueDefinition {
            link_column: "Company".into(),
            source_column: source.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    crate::table_definition::post_table_definition(
        db,
        td::PostTableDefinitionRequest {
            profile_name: YEAR.into(),
            table_name: "review_partners".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "Company".into(),
                    field_type: "link(company_directory)".into(),
                    ..Default::default()
                },
                shown("Title", "name"),
                shown("Tax number", "tax_id"),
            ],
            row_display_columns: vec!["Title".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    fixture::table(
        db,
        YEAR,
        "review_papers",
        &[("Number", "text"), ("Partner", "link(review_partners)")],
    )
    .await;
    let source = json!({"name": "review_documents", "global": true});
    let tax = json!({"kind": {"Source": {"table": source, "name": "Tax"}}});
    let directory = json!({"name": "company_directory"});
    let definition = serde_json::from_value(json!({
        "profile": YEAR, "name": "papers", "source": source,
        "groups": [
            {
                "key": "partner", "main": "partner",
                "targets": [{
                    "key": "partner", "table": {"name": "review_partners"}, "can_create": true,
                    "find": [{"pairs": [{"column": {"name": "Tax number"}, "value": tax}]}],
                    "pairs": [{"column": {"name": "Company"}, "value": {"kind": {"Lookup": {
                        "table": directory, "find": [{"pairs": [{"column": {"name": "tax_id"}, "value": tax}]}]
                    }}}}]
                }]
            },
            {
                "key": "paper", "main": "paper", "link_back": {"name": "Document"},
                "targets": [{
                    "key": "paper", "table": {"name": "review_papers"}, "can_create": true,
                    "pairs": [{"column": {"name": "Partner"}, "value": {"kind": {"Row": "partner"}}}]
                }]
            }
        ]
    }))
    .unwrap();
    let mut tx = db.begin().await.unwrap();
    setup::put(&mut tx, definition, "").await.unwrap();
    tx.commit().await.unwrap();
    keep_only(&f, "papers").await;

    // The address book shows them, so they are written the way a person does it.
    let named = async |name: &str, tax: &str| {
        let cells = [
            ("name", text(name)),
            ("country_code", text("SK")),
            ("tax_id", text(tax)),
        ];
        f.insert(YEAR, "company_directory", &cells).await
    };
    // The directory knows both. Only the one without a number has an address.
    let old = named("Elektro Šťastný, s.r.o.", "").await;
    named("ELEKTRO ŠŤASTNÝ", "555").await;
    f.insert(YEAR, "review_partners", &[("Company", link(old))])
        .await;
    let rows = open(&f, bill(&f, "555").await, &[]).await;
    let looked = look(&f, &rows).await.unwrap();
    let reason = doubt(&looked, rows.source).unwrap();
    assert!(
        reason.starts_with("Elektro Šťastný, s.r.o. is already"),
        "{reason}"
    );
    assert!(created(&f, &rows).await.is_empty());
    // With another number the old one is somebody else. It is changed in place,
    // because an edit makes a new version and the link keeps the one that was picked.
    sqlx::query("UPDATE company_directory SET tax_id = '900' WHERE id = $1")
        .bind(old)
        .execute(db)
        .await
        .unwrap();
    assert_eq!(
        created(&f, &rows).await,
        ["review_partners", "review_papers"]
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_form_neither_takes_a_line_nor_allows_a_review(pool: PgPool) {
    let f = Fixture::new(pool).await;
    fixture::table(&f.api.db, YEAR, "issues", &[("Count", "numeric")]).await;
    let lines = json!({"name": "review_lines", "global": true});
    let def = serde_json::from_value(json!({
        "name": "issue", "profile": YEAR, "form_only": true,
        "source": {"name": "review_documents", "global": true},
        "groups": [{
            "key": "lines", "main": "issue", "link_back": {"name": "Line"},
            "each": {"table": lines, "name": "Document"},
            "targets": [{
                "key": "issue", "table": {"name": "issues"}, "can_create": true,
                "pairs": [{"column": {"name": "Count"},
                           "value": {"kind": {"Source": {"table": lines, "name": "Quantity"}}}}]
            }]
        }]
    })).unwrap();
    let mut tx = f.api.db.begin().await.unwrap();
    let saved = setup::put(&mut tx, def, "").await.unwrap();
    tx.commit().await.unwrap();
    let back = saved.groups[0].link_back.as_ref().unwrap().id;
    let mut request = f.invoice("380", "A").await;
    let line = request.answers[0].source_row;
    let mut rows = open(&f, request.source, &[line]).await;
    rows.form = Some(checklist::Direction::Same);
    let key = (table(&f, "review_lines").await, line);
    let known = look(&f, &rows).await.unwrap();
    assert!(known[&key].certain);
    assert_eq!(known[&key].values[&back]["Count"], "5");
    request.connection = "issue".into();
    assert_eq!(f.preview(&request).await.unwrap_err().code(), Code::FailedPrecondition);

    f.insert(YEAR, "issues", &[("Count", Cell::Decimal(dec!(1))), ("Line", link(line))]).await;
    assert!(created(&f, &rows).await.contains(&"review_receipts".to_owned()));
    assert_eq!(f.records(id_of(&f, "issues").await, 9).await.len(), 1);
    keep_only(&f, "issue").await;
    assert!(matches!(create(&f, &rows, &Refusals::default()).await,
        Err(error) if error.code() == Code::FailedPrecondition));
}
