//! An existing column may start taking its value from a linked table without
//! becoming another column.

use common::proto::kompress::common::CellWrite;
use common::proto::kompress::table_definition::{AddTableColumnsRequest, ColumnDefinition, LinkMode};
use common::proto::kompress::tables_data::GetTableDataVersionRequest;
use server::table_definition::add_table_columns;
use server::tables_data::get_table_data_version_for_timezone;
use tonic::Status;

use super::lifecycle_policy_test::{Fixture, column, copied, projected, text};
use crate::common::{automatic_cell, link_cell, manual_cell, money_cell};

fn overridable(name: &str, link: &str, source: &str) -> ColumnDefinition {
    let mut column = projected(name, link, source, LinkMode::Copied);
    column.linked_value.as_mut().unwrap().overridable = true;
    column
}

async fn add(f: &Fixture, columns: Vec<ColumnDefinition>) -> Result<(), Status> {
    add_table_columns(
        &f.pool,
        AddTableColumnsRequest {
            profile_name: f.profile.clone(),
            table_name: "orders".into(),
            columns,
            ..Default::default()
        },
    )
    .await
    .map(|_| ())
}

async fn identity(f: &Fixture, name: &str) -> (i64, String) {
    sqlx::query_as(
        "SELECT col.id, col.physical_name FROM table_definition_columns col
         JOIN table_definitions t ON t.id = col.table_definition_id
         JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = 'orders' AND col.display_name = $2",
    )
    .bind(&f.profile)
    .bind(name)
    .fetch_one(&*f.pool)
    .await
    .unwrap()
}

fn refused(result: Result<(), Status>, key: &str) {
    let error = result.expect_err("the column must not take the value over");
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        key,
        "{error:?}"
    );
}

#[tokio::test]
#[serial_test::serial(db)]
async fn an_empty_table_can_use_a_live_lookup_for_a_bound_column() {
    let f = Fixture::new().await;
    f.define("customers", vec![column("Name", "text")]).await;
    f.define("orders", vec![column("Number", "text"), column("Buyer", "text")]).await;
    let before = identity(&f, "Buyer").await;
    add(&f, vec![
        column("Customer", "link(customers)"),
        projected("Buyer", "Customer", "Name", LinkMode::Lookup),
    ]).await.unwrap();
    assert_eq!(identity(&f, "Buyer").await, before);
    let id = f.post("customers", vec![("Name", text("A"))]).await.unwrap();
    let order = f.post("orders", vec![
        ("Number", CellWrite::from(text("3"))),
        ("Customer", link_cell(id).into()),
    ]).await.unwrap();
    assert_eq!(f.read("orders", order, "Buyer").await, "A");
    f.put("customers", id, vec![("Name", text("B"))]).await.unwrap();
    assert_eq!(f.read("orders", order, "Buyer").await, "B");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn an_existing_column_takes_its_value_from_a_link_and_stays_the_same_column() {
    let f = Fixture::new().await;
    f.define("customers", vec![column("Name", "text"), column("City", "text")])
        .await;
    f.define(
        "orders",
        vec![column("Number", "text"), column("Buyer name", "text")],
    )
    .await;
    let typed = f
        .post("orders", vec![("Number", text("1")), ("Buyer name", text("Typed"))])
        .await
        .unwrap();
    f.snapshot("orders", typed).await.unwrap();
    let before = identity(&f, "Buyer name").await;

    add(
        &f,
        vec![
            copied("Customer", "customers"),
            overridable("buyer name", "Customer", "Name"),
        ],
    )
    .await
    .unwrap();

    assert_eq!(identity(&f, "Buyer name").await, before);
    assert_eq!(f.read("orders", typed, "Buyer name").await, "Typed");
    let customer = f
        .post("customers", vec![("Name", text("Alfa")), ("City", text("Trnava"))])
        .await
        .unwrap();
    // What was typed before stays until someone asks for the linked value.
    f.put("orders", typed, vec![("Number", text("1a"))]).await.unwrap();
    assert_eq!(f.read("orders", typed, "Buyer name").await, "Typed");

    let linked = vec![
        ("Number", CellWrite::from(text("3"))),
        ("Customer", link_cell(customer).into()),
    ];
    let new = f.post("orders", linked).await.unwrap();
    assert_eq!(f.read("orders", new, "Buyer name").await, "Alfa");
    let manual = manual_cell(text("Beta"));
    f.put("orders", new, vec![("Buyer name", manual)]).await.unwrap();
    assert_eq!(f.read("orders", new, "Buyer name").await, "Beta");
    f.put("orders", new, vec![("Buyer name", automatic_cell())]).await.unwrap();
    assert_eq!(f.read("orders", new, "Buyer name").await, "Alfa");

    // The version saved while the column was typed by hand still shows it.
    let saved = get_table_data_version_for_timezone(
        &f.pool,
        GetTableDataVersionRequest {
            profile_name: f.profile.clone(),
            table_name: "orders".into(),
            id: typed,
            version: 1,
        },
        "UTC",
    )
    .await
    .unwrap();
    assert_eq!(saved.data["Buyer name"], "Typed");

    // A second linked value never replaces the first.
    let again = add(&f, vec![overridable("Buyer name", "Customer", "City")])
        .await
        .unwrap_err();
    assert_eq!(again.code(), tonic::Code::AlreadyExists);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_column_takes_a_linked_value_only_when_both_fit() {
    let f = Fixture::new().await;
    let money = |currency: &str| ColumnDefinition {
        currency: currency.into(),
        ..column("Price", "money")
    };
    f.define("products", vec![column("Name", "text"), money("USD")]).await;
    let number = ColumnDefinition {
        unique: true,
        ..column("Number", "text")
    };
    f.define("orders", vec![number, column("Note", "text"), money("EUR")])
        .await;
    let id = f
        .post(
            "orders",
            vec![("Number", text("1")), ("Price", money_cell("5.00", "EUR"))],
        )
        .await
        .unwrap();
    add(&f, vec![copied("Product", "products")]).await.unwrap();

    for (column, key) in [
        (
            projected("Note", "Product", "Name", LinkMode::Lookup),
            "server-linked-value-existing-mode",
        ),
        (
            projected("Note", "Product", "Name", LinkMode::Copied),
            "server-linked-value-existing-mode",
        ),
        (
            overridable("Price", "Product", "Price"),
            "server-linked-value-existing-currency",
        ),
        (
            overridable("Note", "Product", "Price"),
            "server-linked-value-existing-type",
        ),
        (
            overridable("Number", "Product", "Name"),
            "server-linked-value-existing-settings",
        ),
    ] {
        refused(add(&f, vec![column]).await, key);
    }
    assert_eq!(f.read("orders", id, "Price").await, "5.00");
    add(&f, vec![overridable("Note", "Product", "Name")]).await.unwrap();
}

#[tokio::test]
#[serial_test::serial(db)]
async fn adoption_reports_the_actual_column_and_both_rounding_policies() {
    let f = Fixture::new().await;
    let price = ColumnDefinition { currency: "EUR".into(), ..column("Price", "money") };
    f.define("products", vec![ColumnDefinition {
        rounding: common::money::MoneyRounding::HalfUp.into(),
        ..price.clone()
    }]).await;
    f.define("orders", vec![price, copied("Product", "products")]).await;
    let error = add(&f, vec![overridable("PRICE", "product", "price")]).await.unwrap_err();
    for detail in ["orders", "Price", "none", "half_up"] {
        assert!(error.message().contains(detail), "{error:?}");
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn adoption_preserves_a_document_module_role() {
    use server::documents::{DocumentFormat, DocumentTemplateVersionInput, register_document_template_version};

    let f = Fixture::new().await;
    crate::common::enable_profile_modules(&f.pool, &f.profile, &["documents_text"]).await;
    f.define("customers", vec![column("Name", "text")]).await;
    f.define("orders", vec![column("Buyer", "text"), copied("Customer", "customers")]).await;
    let version = register_document_template_version(&f.pool, DocumentTemplateVersionInput {
        template_name: "order".into(), input_table_name: "orders".into(),
        format: DocumentFormat::PlainText, source_code: "{{buyer}}".into(),
        renderer_version: common::text_template::VERSION.into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    let (id, _) = identity(&f, "Buyer").await;
    sqlx::query(
        "INSERT INTO doc_bindings (schema_id, template_version_id, field_path, ordinal,
             table_definition_id, column_definition_id, module_role)
         SELECT t.schema_id, $1, 'buyer', 0, t.id, c.id, 'accounting:name'
         FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id
         WHERE c.id = $2",
    )
    .bind(version.id).bind(id).execute(&*f.pool).await.unwrap();
    sqlx::query(
        "INSERT INTO active_templates (template_id, applied_template_version_id, template_name, input_table_name,
             root_table_definition_id, schema_id)
         SELECT $1, $2, 'order', 'orders', table_definition_id, schema_id FROM doc_bindings WHERE column_definition_id = $3",
    )
    .bind(version.template_id).bind(version.id).bind(id).execute(&*f.pool).await.unwrap();
    let error = add(&f, vec![overridable("buyer", "Customer", "Name")]).await.unwrap_err();
    for detail in ["orders", "Buyer", "accounting:name"] {
        assert!(error.message().contains(detail), "{error:?}");
    }
    let replacement = register_document_template_version(&f.pool, DocumentTemplateVersionInput {
        template_name: "order".into(), input_table_name: "orders".into(),
        format: DocumentFormat::PlainText, source_code: "New order {{number}}".into(),
        renderer_version: common::text_template::VERSION.into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    sqlx::query("UPDATE active_templates SET applied_template_version_id = $2 WHERE applied_template_version_id = $1")
        .bind(version.id).bind(replacement.id).execute(&*f.pool).await.unwrap();
    add(&f, vec![overridable("buyer", "Customer", "Name")]).await.unwrap();
}

#[tokio::test]
#[serial_test::serial(db)]
async fn adoption_reports_row_currency_as_a_column_setting() {
    use common::proto::kompress::{common::CurrencyFill, table_definition::RowCurrencyDefinition};

    let f = Fixture::new().await;
    f.define("products", vec![ColumnDefinition { currency: "EUR".into(), ..column("Price", "money") }]).await;
    let price = ColumnDefinition {
        row_currency: Some(RowCurrencyDefinition { fill: CurrencyFill::Manual.into(), ..Default::default() }),
        ..column("Price", "money")
    };
    f.define("orders", vec![price, copied("Product", "products")]).await;
    refused(add(&f, vec![overridable("Price", "Product", "Price")]).await, "server-linked-value-existing-settings");
}
