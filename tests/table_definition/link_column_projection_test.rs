use crate::common::{resolve_db_column_name, setup_test_db, test_profile_name};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::komp_ac::tables_data::{GetTableDataRequest, PostTableDataRequest};
use prost_types::{Value, value::Kind};
use rstest::{fixture, rstest};
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::tables_data::{get_table_data, post_table_data};
use sqlx::PgPool;
use std::collections::HashMap;
use tokio::sync::mpsc;

#[fixture]
async fn pool() -> PgPool {
    setup_test_db().await
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        rounding: 0,
        quantity_ledger: false,
        boolean_ledger_operator: 0,
        currency: String::new(),
        required: false,
    }
}

fn row_id(id: i64) -> Value {
    Value { kind: Some(Kind::StringValue(id.to_string())) }
}

#[rstest]
#[tokio::test]
async fn link_projection_is_inferred_stored_and_read_only(#[future] pool: PgPool) {
    let pool = pool.await;
    let profile = test_profile_name(&pool).await;
    let mut credit_limit = column("credit_limit", "money");
    credit_limit.rounding = MoneyRounding::HalfUp.into();
    credit_limit.currency = "USD".into();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            table_name: "customers".into(),
            columns: vec![column("name", "text"), credit_limit],
            indexes: Vec::new(),
            profile_name: profile.clone(),
            row_display_columns: vec!["name".into()],
            accounting_currency: "EUR".into(),
            global: false,
        },
    )
    .await
    .unwrap();

    let customer_name = resolve_db_column_name(&pool, &profile, "customers", "name").await;
    let customer_credit_limit =
        resolve_db_column_name(&pool, &profile, "customers", "credit_limit").await;
    let insert_customer = format!(
        "INSERT INTO \"{}\".customers (\"{}\", \"{}\") VALUES ($1, $2::NUMERIC) RETURNING id",
        profile, customer_name, customer_credit_limit
    );
    let customer_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(insert_customer))
        .bind("Acme")
        .bind("123.45")
        .fetch_one(&pool)
        .await
        .unwrap();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            table_name: "orders".into(),
            columns: vec![
                column("customer", "link(customers)"),
                column("customer_name", "from(customer.name)"),
                column("customer_credit_limit", "from(customer.credit_limit)"),
            ],
            indexes: Vec::new(),
            profile_name: profile.clone(),
            row_display_columns: vec!["customer_name".into()],
            accounting_currency: String::new(),
            global: false,
        },
    )
    .await
    .unwrap();

    let (indexer, _receiver) = mpsc::channel::<IndexCommand>(1);
    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            data: HashMap::from([("customer".into(), row_id(customer_id))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let loaded = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            id: inserted.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(loaded.data.get("customer_name").map(String::as_str), Some("Acme"));
    assert_eq!(
        loaded.data.get("customer_credit_limit").map(String::as_str),
        Some("123.45")
    );
    let money_metadata = sqlx::query_as::<_, (String, String, Option<String>)>(
        r#"SELECT output.field_type, output.rounding, output.currency
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definitions owner ON owner.id = output.table_definition_id
           JOIN schemas profile ON profile.id = owner.schema_id
           WHERE profile.name = $1 AND owner.table_name = 'orders'
             AND output.display_name = 'customer_credit_limit'"#,
    )
    .bind(&profile)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(money_metadata.0.eq_ignore_ascii_case("money"));
    assert_eq!(money_metadata.1, "half_up");
    assert_eq!(money_metadata.2.as_deref(), Some("USD"));

    let missing_target = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "orders".into(),
            data: HashMap::from([("customer".into(), row_id(i64::MAX))]),
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(missing_target.code(), tonic::Code::InvalidArgument);
    assert!(missing_target.message().contains("points to a missing row"));

    let error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile,
            table_name: "orders".into(),
            data: HashMap::from([
                ("customer".into(), row_id(customer_id)),
                ("customer_name".into(), Value { kind: Some(Kind::StringValue("spoofed".into())) }),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("read-only"));
}
