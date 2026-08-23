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
use server::search::fulltext::grpc::AuthorizedSearchService;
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
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile_name = unique_profile_name();
    let table_name = "customers";
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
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
async fn search2_casts_public_link_filters_to_the_physical_bigint_type() {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile_name = unique_profile_name();
    for (table_name, columns) in [
        ("adresar", Vec::new()),
        (
            "uctovnictvo",
            vec![ColumnDefinition {
                required: false,
                quantity_ledger: false,
                rounding: 0,
                name: "adresar".to_string(),
                field_type: "link(adresar)".to_string(),
                currency: String::new(),
            }],
        ),
    ] {
        post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                rate_source_id: String::new(),
                foreign_currencies: Vec::new(),
                generated_aliases: Vec::new(),
                global: false,
                accounting_currency: "EUR".to_string(),
                profile_name: profile_name.clone(),
                table_name: table_name.to_string(),
                columns,
                indexes: Vec::new(),
                row_display_columns: Vec::new(),
            },
        )
        .await
        .expect("linked search table should be created");
    }
    let parent_sql = format!(
        r#"INSERT INTO "{profile_name}"."adresar" DEFAULT VALUES RETURNING id"#
    );
    let parent_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(parent_sql))
        .fetch_one(&pool)
        .await
        .expect("parent row should insert");
    let child_sql = format!(
        r#"INSERT INTO "{profile_name}"."uctovnictvo" ("1") VALUES ($1)"#
    );
    sqlx::query(sqlx::AssertSqlSafe(child_sql))
        .bind(parent_id)
        .execute(&pool)
        .await
        .expect("linked row should insert");

    let response = Search2Service {
        db_pool: pool.clone(),
    }
    .search_table(superadmin_request(Search2Request {
        profile_name,
        table_name: "uctovnictvo".to_string(),
        column_filters: vec![ColumnFilter {
            column_name: "adresar".to_string(),
            filter_type: FilterType::Equals as i32,
            value: parent_id.to_string(),
            value2: None,
        }],
        text_query: None,
        limit: Some(10),
        order_by: None,
        order_desc: None,
    }))
    .await
    .expect("public link filter should cast its text transport value");

    assert_eq!(response.get_ref().hits.len(), 1);
    assert_eq!(response.get_ref().total_count, 1);
}

#[tokio::test]
#[parallel(db)]
async fn registered_search_api_orders_by_alias_and_rejects_a_real_column_name() {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile_name = unique_profile_name();
    let table_name = "customers";
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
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
    let service = AuthorizedSearchService::new(pool);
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
        version_scope: 0,
    };

    service
        .search(superadmin_request(request("customer_name".to_string())))
        .await
        .expect("the public alias should be accepted for ordering");

    let error = service
        .search(superadmin_request(request(physical_name)))
        .await
        .expect_err("the real column name must not be accepted for ordering");
    assert_eq!(error.code(), Code::InvalidArgument);
}

#[tokio::test]
#[parallel(db)]
async fn legacy_search_omits_row_and_link_version_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    for (table_name, columns) in [
        (
            "adresar",
            vec![ColumnDefinition {
                required: false,
                quantity_ledger: false,
                rounding: 0,
                name: "name".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }],
        ),
        (
            "uctovnictvo",
            vec![ColumnDefinition {
                required: false,
                quantity_ledger: false,
                rounding: 0,
                name: "adresar".to_string(),
                field_type: "link(adresar)".to_string(),
                currency: String::new(),
            }],
        ),
    ] {
        post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                rate_source_id: String::new(),
                foreign_currencies: Vec::new(),
                generated_aliases: Vec::new(),
                global: false,
                accounting_currency: "EUR".to_string(),
                profile_name: profile_name.clone(),
                table_name: table_name.to_string(),
                columns,
                indexes: Vec::new(),
                row_display_columns: Vec::new(),
            },
        )
        .await
        .expect("linked test table should be created");
    }

    let insert = format!(r#"INSERT INTO "{profile_name}"."uctovnictvo" DEFAULT VALUES"#);
    sqlx::query(sqlx::AssertSqlSafe(insert))
        .execute(&pool)
        .await
        .expect("linked row should be inserted");

    let response = SearcherService::new(pool)
        .search(Request::new(SearchRequest {
            profile_name,
            table_name: Some("uctovnictvo".to_string()),
            free_query: String::new(),
            must: Vec::new(),
            limit: Some(10),
            offset: None,
            order: None,
            version_scope: 0,
        }))
        .await
        .expect("internal version columns must not break legacy search")
        .into_inner();

    assert_eq!(response.hits.len(), 1);
    let content: serde_json::Value =
        serde_json::from_str(&response.hits[0].content_json).expect("hit JSON should parse");
    assert!(content.get("version").is_none());
    assert!(content.get("1_version").is_none());
    assert!(content.get("adresar").is_some());
}
