//! What the form of a new record starts with, and what linked records hold.

use super::*;
use crate::modules::connect_tables::setup;
use crate::tables_data::grpc::load_user_table_preferences;
use common::proto::kompress::table_definition as td;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

/// The id of a table by its name.
async fn table(f: &Fixture, profile: &str, name: &str) -> i64 {
    sqlx::query_scalar("SELECT t.id FROM table_definitions t JOIN schemas s ON s.id = t.schema_id WHERE s.name = $1 AND t.table_name = $2")
        .bind(profile)
        .bind(name)
        .fetch_one(&f.api.db)
        .await
        .unwrap()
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

/// What the forms for these lines of the document start with.
async fn forms(f: &Fixture, source: i64, lines: &[i64]) -> Prefills {
    let documents = table(f, "global", "review_documents").await;
    let each = table(f, "global", "review_lines").await;
    let rows = OpenRows {
        source: (documents, source),
        open: lines.iter().map(|line| (each, *line)).collect(),
        unconfirmed: BTreeSet::new(),
    };
    let preferences = load_user_table_preferences(&f.api.db, f.actor)
        .await
        .unwrap();
    let person = Person {
        role: "accountant",
        preferences: &preferences,
    };
    let mut tx = f.api.db.begin().await.unwrap();
    checklist::prefills(&mut tx, &person, YEAR, &rows)
        .await
        .unwrap()
}

fn values(values: &[(&str, &str)]) -> BTreeMap<String, String> {
    let values = values.iter();
    values.map(|(name, value)| (name.to_string(), value.to_string())).collect()
}

/// A document of this type with a date and one line for each code.
async fn document(f: &Fixture, kind: &str, day: &str, codes: &[&str]) -> (i64, Vec<i64>) {
    let cells = [
        ("Type", text(kind)),
        ("Tax", text("123")),
        ("Delivered", Cell::Temporal(day.into())),
    ];
    let source = f.insert("global", "review_documents", &cells).await;
    let mut lines = Vec::new();
    for code in codes {
        let cells = [
            ("Document", link(source)),
            ("Code", text(code)),
            ("Quantity", Cell::Decimal(dec!(5))),
        ];
        lines.push(f.insert("global", "review_lines", &cells).await);
    }
    (source, lines)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_form_starts_with_what_a_matching_connection_reads(pool: PgPool) {
    let f = Fixture::new(pool).await;
    // The day is in no year of the program, and a person can still create the record here.
    fixture::years(&f.api.db, &[(YEAR, "2026-01-01")]).await;
    let (source, lines) = document(&f, "380", "2027-01-05", &["A", "B"]).await;
    let each = table(&f, "global", "review_lines").await;
    let receipts = table(&f, YEAR, "review_receipts").await;
    let back = column_of(&f, receipts, "Line").await;
    // The card does not exist yet, so nothing is said about it. The second line is not asked for.
    let known = [(back, values(&[("Quantity", "5"), ("Rate", "1.13")]))];
    let known = Prefills::from([((each, lines[0]), known.into())]);
    assert_eq!(forms(&f, source, &lines[..1]).await, known);
    // Looking writes nothing.
    assert!(f.records(receipts, 1).await.is_empty());

    // The conditions of the connection name another type.
    let (credit, lines) = document(&f, "381", "2026-01-05", &["A"]).await;
    assert!(forms(&f, credit, &lines).await.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_record_another_year_took_fills_no_form(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let (source, lines) = document(&f, "380", "2026-01-05", &["A", "B"]).await;
    assert_eq!(forms(&f, source, &lines).await.len(), 2);
    f.insert(OTHER, "review_receipts", &[("Line", link(lines[0]))])
        .await;
    assert!(forms(&f, source, &lines[1..]).await.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn every_connection_that_takes_the_record_fills_its_own_form(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let db = &f.api.db;
    crate::table_definition::post_table_definition(
        db,
        td::PostTableDefinitionRequest {
            profile_name: YEAR.into(),
            table_name: "review_entries".into(),
            columns: vec![td::ColumnDefinition {
                name: "Code".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["Code".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let lines = json!({"name": "review_lines", "global": true});
    let definition = serde_json::from_value(json!({
        "profile": YEAR, "name": "entries", "source": {"name": "review_documents", "global": true},
        "groups": [{
            "key": "lines", "main": "entry", "link_back": {"name": "Line"}, "each": {"table": lines, "name": "Document"},
            "targets": [{
                "key": "entry", "table": {"name": "review_entries"}, "can_create": true,
                "pairs": [{"column": {"name": "Code"}, "value": {"kind": {"Source": {"table": lines, "name": "Code"}}}}]
            }]
        }]
    }))
    .unwrap();
    let mut tx = db.begin().await.unwrap();
    setup::put(&mut tx, definition, "").await.unwrap();
    tx.commit().await.unwrap();

    let each = table(&f, "global", "review_lines").await;
    let entry = column_of(&f, table(&f, YEAR, "review_entries").await, "Line").await;
    let receipt = column_of(&f, table(&f, YEAR, "review_receipts").await, "Line").await;
    let code = (entry, values(&[("Code", "A")]));
    let count = (receipt, values(&[("Quantity", "5"), ("Rate", "1.13")]));
    // Only the entries take a credit note.
    for (kind, known) in [("380", vec![code.clone(), count]), ("381", vec![code])] {
        let (source, lines) = document(&f, kind, "2026-01-05", &["A"]).await;
        let known = Prefills::from([((each, lines[0]), known.into_iter().collect())]);
        assert_eq!(forms(&f, source, &lines).await, known, "{kind}");
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_box_is_compared_by_the_pieces_a_person_told(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let documents = table(&f, "global", "review_documents").await;
    let each = table(&f, "global", "review_lines").await;
    let receipts = table(&f, YEAR, "review_receipts").await;
    // A person tells it once, in the review. The next box is known.
    let mut first = f.invoice("380", "B").await;
    first.answers[0].create.push("item".into());
    first.answers[0].inputs = [("pieces".into(), Cell::Decimal(dec!(96)).to_proto())].into();
    let shown = f.preview(&first).await.unwrap();
    f.allow(&first, &shown).await.unwrap();
    let second = f.invoice("380", "B").await;
    let shown = f.preview(&second).await.unwrap();
    let allowed = f.allow(&second, &shown).await.unwrap();
    let mut written = allowed.rows.iter();
    let receipt = written
        .find(|row| row.table.as_ref().unwrap().id == receipts)
        .unwrap();
    assert_eq!(preset::stored_row(&f, receipt).await["Quantity"], "480");

    let line = column_of(&f, receipts, "Line").await;
    let measures = [(column_of(&f, each, "Quantity").await, Measure::Quantity)].into();
    let preferences = load_user_table_preferences(&f.api.db, f.actor)
        .await
        .unwrap();
    let person = Person {
        role: "accountant",
        preferences: &preferences,
    };
    let compare = async |source: i64, row: i64, record: i64| {
        let linked = LinkedRow {
            row: (each, row),
            links: vec![(line, receipts, record)],
        };
        let mut tx = f.api.db.begin().await.unwrap();
        let packed = [(each, row)].into();
        let found = held(&mut tx, &person, (documents, source), &measures, &packed, &[linked]).await;
        found.unwrap().remove(&(each, row))
    };
    let row = second.answers[0].source_row;
    let same = compare(second.source, row, receipt.row).await.unwrap();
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
    assert!(compare(stranger, row, record).await.is_none());
}
