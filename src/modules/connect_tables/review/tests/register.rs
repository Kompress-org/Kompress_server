//! A company from a register is linked as the register told it.

use super::*;
use crate::modules::connect_tables::setup;
use common::proto::kompress::table_definition as td;
use serde_json::json;

/// The connection `bills` finds the supplier in the company directory by its
/// tax number and makes an unknown one there. The bill links the company.
pub(super) async fn with_companies(pool: PgPool) -> Fixture {
    let f = Fixture::new(pool).await;
    let db = &f.api.db;
    for (profile, modules) in [
        ("global", vec!["company_directory".into()]),
        (
            YEAR,
            vec!["connect_tables".into(), "company_directory".into()],
        ),
    ] {
        crate::capabilities::runtime::configuration::set_configuration(
            db,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName(profile.into())),
                }),
                enabled_modules: modules,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    let company = "link(company_directory)";
    fixture::table(
        db,
        YEAR,
        "review_bills",
        &[("Number", "text"), ("Company", company)],
    )
    .await;
    let source = json!({"name": "review_documents", "global": true});
    let read = |name: &str| json!({"kind": {"Source": {"table": source, "name": name}}});
    let definition = serde_json::from_value(json!({
        "profile": YEAR, "name": "bills", "source": source,
        "groups": [{
            "key": "document", "main": "bill", "link_back": {"name": "Invoice"},
            "targets": [
                {
                    "key": "company", "table": {"name": "company_directory", "global": true}, "can_create": true,
                    "find": [{"pairs": [{"column": {"name": "tax_id"}, "value": read("Tax")}]}],
                    "pairs": [
                        {"column": {"name": "name"}, "value": read("Type")},
                        {"column": {"name": "country_code"}, "value": {"kind": {"Fixed": {"kind": {"Text": "SK"}}}}},
                        {"column": {"name": "tax_id"}, "value": read("Tax")},
                        {"column": {"name": "city"}, "value": read("Type")}
                    ]
                },
                {
                    "key": "bill", "table": {"name": "review_bills"}, "can_create": true,
                    "pairs": [{"column": {"name": "Company"}, "value": {"kind": {"Row": "company"}}}]
                }
            ]
        }]
    }))
    .unwrap();
    let mut tx = db.begin().await.unwrap();
    setup::put(&mut tx, definition, "").await.unwrap();
    tx.commit().await.unwrap();
    f
}

/// Its city is empty in the register. The document brings one.
pub(super) async fn registered(f: &Fixture) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO company_directory (schema_id, source, source_id, name, country_code, tax_id)
         SELECT id, 1, '77', 'Registered', 'SK', '123' FROM schemas WHERE name = 'global' RETURNING id",
    )
    .fetch_one(&f.api.db)
    .await
    .unwrap()
}

pub(super) async fn city(f: &Fixture, company: i64) -> (String, i64) {
    sqlx::query_as("SELECT city, row_revision FROM company_directory WHERE id = $1")
        .bind(company)
        .fetch_one(&f.api.db)
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_company_from_a_register_is_linked_and_never_changed(pool: PgPool) {
    let f = with_companies(pool).await;
    let company = registered(&f).await;
    let review = async || api::ReviewRequest {
        connection: "bills".into(),
        answers: vec![],
        ..f.invoice("380", "A").await
    };
    let first = review().await;
    let shown = f.preview(&first).await.unwrap();
    assert!(shown.complete);
    // The person sees its values, but nothing is offered for a change.
    let linked = target(&shown, "company");
    assert_eq!(linked.row, company);
    let values = linked.cells.iter().map(|cell| {
        assert_eq!(cell.state(), api::CellState::Same);
        assert!(!cell.missing && !cell.accepted && cell.before == cell.after);
        let name = cell.column.as_ref().unwrap().name.as_str();
        (
            name,
            Cell::from_request(cell.after.clone().unwrap(), name)
                .unwrap()
                .to_string(),
        )
    });
    let values = values.collect::<Vec<_>>();
    let known = [
        ("name", "Registered"),
        ("country_code", "SK"),
        ("tax_id", "123"),
        ("city", ""),
    ];
    assert_eq!(values, known.map(|(name, value)| (name, value.to_owned())));
    let written = f.allow(&first, &shown).await.unwrap();
    assert_eq!(city(&f, company).await, (String::new(), 1));
    let bill = written
        .rows
        .iter()
        .find(|row| row.table.as_ref().unwrap().name == "review_bills")
        .unwrap();
    assert_eq!(
        preset::stored_row(&f, bill).await["Company"],
        company.to_string()
    );

    // A company that a person entered still gets what it does not have.
    sqlx::query("UPDATE company_directory SET source = 2, source_id = '' WHERE id = $1")
        .bind(company)
        .execute(&f.api.db)
        .await
        .unwrap();
    let second = review().await;
    let shown = f.preview(&second).await.unwrap();
    let filled = target(&shown, "company")
        .cells
        .iter()
        .filter(|cell| cell.state() == api::CellState::Filled);
    assert_eq!(
        filled
            .map(|cell| cell.column.as_ref().unwrap().name.as_str())
            .collect::<Vec<_>>(),
        ["city"]
    );
    f.allow(&second, &shown).await.unwrap();
    assert_eq!(city(&f, company).await.0, "380");
}
