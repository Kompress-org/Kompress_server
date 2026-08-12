use crate::common::{resolve_db_column_name, setup_test_db, test_profile_name};
use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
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
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            table_name: "customers".into(),
            columns: vec![column("name", "text")],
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
    let insert_customer = format!(
        "INSERT INTO \"{}\".customers (\"{}\") VALUES ($1) RETURNING id",
        profile, customer_name
    );
    let customer_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(insert_customer))
        .bind("Acme")
        .fetch_one(&pool)
        .await
        .unwrap();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            table_name: "orders".into(),
            columns: vec![
                column("customer", "link(customers)"),
                column("customer_name", "from(customer.name)"),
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
