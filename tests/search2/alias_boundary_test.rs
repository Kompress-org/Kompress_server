use crate::common::{setup_isolated_db, superadmin_request};
use common::proto::komp_ac::search::{
    SearchOrder, SearchOrderDirection, SearchRequest, searcher_server::Searcher,
};
use common::proto::komp_ac::search2::{
    ColumnFilter, FilterType, Search2Request, search2_server::Search2,
};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, PostTableDefinitionRequest,
};
use server::search::structured::grpc::Search2Service;
use server::table_definition::post_table_definition;
use search::SearcherService;
use std::time::{SystemTime, UNIX_EPOCH};
use tonic::{Code, Request};

fn unique_profile_name() -> String {
    format!(
        "search_alias_{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after unix epoch")
            .as_nanos()
    )
}

#[tokio::test]
#[parallel(db)]
async fn search2_accepts_aliases_and_rejects_real_column_names() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    let table_name = "customers";
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: "EUR".to_string(),
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            columns: vec![ColumnDefinition { required: false,
                quantity_ledger: false,
                rounding: 0,
                name: "customer_name".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }],
            indexes: Vec::new(),
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("test table should be created");

    let physical_name: String = sqlx::query_scalar(
        r#"SELECT column_meta.physical_name
           FROM table_definition_columns column_meta
           JOIN table_definitions table_meta
             ON table_meta.id = column_meta.table_definition_id
           JOIN schemas schema_meta ON schema_meta.id = table_meta.schema_id
           WHERE schema_meta.name = $1
             AND table_meta.table_name = $2
             AND column_meta.display_name = 'customer_name'"#,
    )
    .bind(&profile_name)
    .bind(table_name)
    .fetch_one(&pool)
    .await
    .expect("column mapping should exist");
    let service = Search2Service {
        db_pool: pool.clone(),
    };

    service
        .search_table(superadmin_request(Search2Request {
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            column_filters: vec![ColumnFilter {
                column_name: "customer_name".to_string(),
                filter_type: FilterType::Equals as i32,
                value: "Acme".to_string(),
                value2: None,
            }],
            text_query: None,
            limit: Some(10),
            order_by: Some("customer_name".to_string()),
            order_desc: Some(false),
        }))
        .await
        .expect("aliases should be accepted");

    for request in [
        Search2Request {
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            column_filters: vec![ColumnFilter {
                column_name: physical_name.clone(),
                filter_type: FilterType::Equals as i32,
                value: "Acme".to_string(),
                value2: None,
            }],
            text_query: None,
            limit: Some(10),
            order_by: None,
            order_desc: None,
        },
        Search2Request {
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            column_filters: Vec::new(),
            text_query: None,
            limit: Some(10),
            order_by: Some(physical_name.clone()),
            order_desc: Some(false),
        },
    ] {
        let error = service
            .search_table(superadmin_request(request))
            .await
            .expect_err("real column names must be rejected by the public API");
        assert_eq!(error.code(), Code::InvalidArgument);
    }
}

#[tokio::test]
#[parallel(db)]
async fn registered_search_api_orders_by_alias_and_rejects_a_real_column_name() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    let table_name = "customers";
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: "EUR".to_string(),
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            columns: vec![ColumnDefinition { required: false,
                quantity_ledger: false,
                rounding: 0,
                name: "customer_name".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }],
            indexes: Vec::new(),
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("test table should be created");

    let physical_name: String = sqlx::query_scalar(
        r#"SELECT column_meta.physical_name
           FROM table_definition_columns column_meta
           JOIN table_definitions table_meta
             ON table_meta.id = column_meta.table_definition_id
           JOIN schemas schema_meta ON schema_meta.id = table_meta.schema_id
           WHERE schema_meta.name = $1
             AND table_meta.table_name = $2
             AND column_meta.display_name = 'customer_name'"#,
    )
    .bind(&profile_name)
    .bind(table_name)
    .fetch_one(&pool)
    .await
    .expect("column mapping should exist");
    let service = SearcherService::new(pool);
    let request = |column: String| SearchRequest {
        profile_name: profile_name.clone(),
        table_name: Some(table_name.to_string()),
        free_query: String::new(),
        must: Vec::new(),
        limit: Some(10),
        offset: None,
        order: Some(SearchOrder {
            column,
            direction: SearchOrderDirection::Asc as i32,
        }),
    };

    service
        .search(Request::new(request("customer_name".to_string())))
        .await
        .expect("the public alias should be accepted for ordering");

    let error = service
        .search(Request::new(request(physical_name)))
        .await
        .expect_err("the real column name must not be accepted for ordering");
    assert_eq!(error.code(), Code::InvalidArgument);
}
