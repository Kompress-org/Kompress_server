use crate::common::{setup_isolated_db, superadmin_request};
use common::proto::kompress::search::{
    SearchOrder, SearchOrderDirection, SearchRequest, searcher_server::Searcher,
};
use common::proto::kompress::search2::{
    ColumnFilter, FilterType, Search2Request, search2_server::Search2,
};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use rust_decimal::Decimal;
#[cfg(feature = "tantivy")]
use server::search::fulltext::grpc::AuthorizedSearchService;
use server::search::structured::grpc::Search2Service;
use server::search::{SearchIndexOperation, enqueue_search_index_job, synchronize_search_index};
use server::table_definition::post_table_definition;
use std::collections::HashMap;
use tonic::{Code, Request};

fn unique_profile_name() -> String {
    format!("search_alias_{}", jiff::Timestamp::now().as_nanosecond())
}

#[tokio::test]
#[parallel(db)]
async fn grid_reads_live_payment_totals_and_masks_a_waiting_contribution() {
    use crate::common::{link_cell, money_cell};
    use common::proto::kompress::table_script::PostTableScriptRequest;
    use common::proto::kompress::tables_data::{PostTableDataRequest, ValueState};

    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile = unique_profile_name();
    let money = |name: &str| ColumnDefinition {
        name: name.into(), field_type: "money".into(), currency: "EUR".into(), ..Default::default()
    };
    for (table, columns) in [
        ("invoices", vec![money("Gross"), money("Paid")]),
        ("payments", vec![
            ColumnDefinition { name: "Invoice".into(), field_type: "link(invoices)".into(), ..Default::default() },
            money("Amount"),
        ]),
    ] {
        post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: table.into(), columns,
            ..Default::default()
        }).await.unwrap();
    }
    let table_id = sqlx::query_scalar(
        "SELECT t.id FROM active_table_definitions t JOIN schemas s ON t.schema_id = s.id
         WHERE s.name = $1 AND t.table_name = 'invoices'",
    ).bind(&profile).fetch_one(&pool).await.unwrap();
    server::table_script::post_table_script(&pool, PostTableScriptRequest {
        table_definition_id: table_id, target_column: "Paid".into(),
        script: r#"(steel_related_aggregate "sum" "payments" "Amount" "payments")"#.into(),
        ..Default::default()
    }).await.unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    let invoice = server::tables_data::post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(),
        data: common::cell_input::value_writes([("Gross".into(), money_cell("100.00", "EUR"))]),
    }, &sender).await.unwrap();
    let payment = server::tables_data::post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "payments".into(),
        data: common::cell_input::value_writes([
            ("Invoice".into(), link_cell(invoice.inserted_id)), ("Amount".into(), money_cell("42.50", "EUR")),
        ]),
    }, &sender).await.unwrap();
    let service = Search2Service { db_pool: pool.pool().clone() };
    let mut query = Search2Request {
        profile_name: profile.clone(), table_name: "invoices".into(), order_by: Some("Gross".into()),
        ..Default::default()
    };
    let page = service.search_table(superadmin_request(query.clone())).await.unwrap().into_inner();
    let data: serde_json::Value = serde_json::from_str(&page.hits[0].content_json).unwrap();
    assert_eq!(data["Paid"], "42.50");
    assert!(page.hits[0].field_states.is_empty());

    // Simulate an unresolved ledger contribution whose numeric storage still
    // holds the previous amount. Neither the grid nor the live sum can use it.
    sqlx::query(
        "INSERT INTO table_row_waiting
             (table_definition_id, row_id, target_column, reason, source_table, source_id, source_column)
         SELECT t.id, $2, c.physical_name, 'Missing rate', t.table_name, $2, c.physical_name
         FROM active_table_definitions t JOIN schemas s ON t.schema_id = s.id
         JOIN table_definition_columns c ON c.table_definition_id = t.id
         WHERE s.name = $1 AND t.table_name = 'payments' AND c.display_name = 'Amount'",
    ).bind(&profile).bind(payment.inserted_id).execute(&pool).await.unwrap();
    for (table, name) in [("invoices", "Paid"), ("payments", "Amount")] {
        let page = service.search_table(superadmin_request(Search2Request {
            profile_name: profile.clone(), table_name: table.into(), ..Default::default()
        })).await.unwrap().into_inner();
        let hit = &page.hits[0];
        let data: serde_json::Value = serde_json::from_str(&hit.content_json).unwrap();
        assert!(data.get(name).unwrap().is_null());
        assert_eq!(hit.field_states[name].state, ValueState::Waiting as i32);
    }
    let unpaid = server::tables_data::post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "payments".into(),
        data: common::cell_input::value_writes([("Amount".into(), money_cell("5.00", "EUR"))]),
    }, &sender).await.unwrap();
    // One waiting row neither blocks the grid nor disappears from it.
    for order_desc in [false, true] {
        let page = service.search_table(superadmin_request(Search2Request {
            profile_name: profile.clone(), table_name: "payments".into(), order_by: Some("Amount".into()),
            order_desc: Some(order_desc),
            column_filters: vec![ColumnFilter {
                column_name: "Amount".into(), filter_type: FilterType::Equals.into(), value: "5".into(), ..Default::default()
            }],
            ..Default::default()
        })).await.unwrap().into_inner();
        assert_eq!(page.hits.iter().map(|hit| hit.id).collect::<Vec<_>>(), [unpaid.inserted_id, payment.inserted_id]);
    }
    query.order_by = Some("Paid".into());
    assert_eq!(service.search_table(superadmin_request(query.clone())).await.unwrap_err().code(), Code::FailedPrecondition);
    query.order_by = None;
    query.column_filters.push(ColumnFilter {
        column_name: "Paid".into(), filter_type: FilterType::IsNull.into(), ..Default::default()
    });
    assert_eq!(service.search_table(superadmin_request(query)).await.unwrap_err().code(), Code::FailedPrecondition);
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
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            columns: vec![ColumnDefinition {
                link_mode: 0,
                linked_value: None,
                row_currency: None,
                conversion: None,
                exchange_rate: None,
                ledger_postings: Vec::new(),
                child_reference: None,
                accounting: None,
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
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
        db_pool: pool.pool().clone(),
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
                link_mode: 0,
                linked_value: None,
                row_currency: None,
                conversion: None,
                exchange_rate: None,
                ledger_postings: Vec::new(),
                child_reference: None,
                accounting: None,
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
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
                accounting_currency: String::new(),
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
    let parent_sql =
        format!(r#"INSERT INTO "{profile_name}"."adresar" DEFAULT VALUES RETURNING id"#);
    let parent_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(parent_sql))
        .fetch_one(&pool)
        .await
        .expect("parent row should insert");
    let child_sql = format!(r#"INSERT INTO "{profile_name}"."uctovnictvo" ("1") VALUES ($1)"#);
    sqlx::query(sqlx::AssertSqlSafe(child_sql))
        .bind(parent_id)
        .execute(&pool)
        .await
        .expect("linked row should insert");

    let response = Search2Service {
        db_pool: pool.pool().clone(),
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
#[cfg(feature = "tantivy")]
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
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            columns: vec![ColumnDefinition {
                link_mode: 0,
                linked_value: None,
                row_currency: None,
                conversion: None,
                exchange_rate: None,
                ledger_postings: Vec::new(),
                child_reference: None,
                accounting: None,
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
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
    let service = AuthorizedSearchService::new(pool.pool().clone());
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
        linked: Vec::new(),
        children: Vec::new(),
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
#[cfg(feature = "tantivy")]
async fn search_omits_row_and_link_version_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    for (table_name, columns) in [
        (
            "adresar",
            vec![ColumnDefinition {
                link_mode: 0,
                linked_value: None,
                row_currency: None,
                conversion: None,
                exchange_rate: None,
                ledger_postings: Vec::new(),
                child_reference: None,
                accounting: None,
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: 0,
                name: "name".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }],
        ),
        (
            "uctovnictvo",
            vec![ColumnDefinition {
                link_mode: 0,
                linked_value: None,
                row_currency: None,
                conversion: None,
                exchange_rate: None,
                ledger_postings: Vec::new(),
                child_reference: None,
                accounting: None,
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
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
                accounting_currency: String::new(),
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

    let response = AuthorizedSearchService::new(pool.pool().clone())
        .search(superadmin_request(SearchRequest {
            profile_name,
            table_name: Some("uctovnictvo".to_string()),
            free_query: String::new(),
            must: Vec::new(),
            limit: Some(10),
            offset: None,
            order: None,
            version_scope: 0,
            linked: Vec::new(),
            children: Vec::new(),
        }))
        .await
        .expect("internal version columns must not break search")
        .into_inner();

    assert_eq!(response.hits.len(), 1);
    let content: serde_json::Value =
        serde_json::from_str(&response.hits[0].content_json).expect("hit JSON should parse");
    assert!(content.get("version").is_none());
    assert!(content.get("1_version").is_none());
    assert!(content.get("adresar").is_some());
}

#[tokio::test]
#[parallel(db)]
async fn structured_search_filters_text_numeric_date_and_boolean_without_broad_matches() {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile_name = unique_profile_name();
    let table_name = "filter_matrix";
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "label".to_string(),
                    field_type: "text".to_string(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "amount".to_string(),
                    field_type: "numeric".to_string(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "issued_on".to_string(),
                    field_type: "date".to_string(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "settled".to_string(),
                    field_type: "boolean".to_string(),
                    ..Default::default()
                },
            ],
            row_display_columns: vec!["label".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("filter matrix table must be created");
    let mappings = sqlx::query_as::<_, (String, String)>(
        r#"SELECT column_meta.display_name, column_meta.physical_name
           FROM table_definition_columns column_meta
           JOIN table_definitions definition
             ON definition.id = column_meta.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2"#,
    )
    .bind(&profile_name)
    .bind(table_name)
    .fetch_all(&pool)
    .await
    .expect("filter matrix column mappings must load")
    .into_iter()
    .collect::<HashMap<_, _>>();
    let insert = format!(
        r#"INSERT INTO "{profile_name}"."{table_name}"
           ("{}", "{}", "{}", "{}")
           VALUES ($1, $2, $3::DATE, $4) RETURNING id"#,
        mappings["label"], mappings["amount"], mappings["issued_on"], mappings["settled"],
    );
    let rows = [
        ("alpha", Decimal::new(1050, 2), "2027-01-10", true),
        ("alphabet", Decimal::new(2000, 2), "2027-02-15", false),
        ("beta", Decimal::new(3000, 2), "2027-03-20", true),
    ];
    let mut ids = Vec::new();
    for (label, amount, issued_on, settled) in rows {
        ids.push(
            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(insert.clone()))
                .bind(label)
                .bind(amount)
                .bind(issued_on)
                .bind(settled)
                .fetch_one(&pool)
                .await
                .expect("filter matrix row must insert"),
        );
    }
    let service = Search2Service {
        db_pool: pool.pool().clone(),
    };
    let search = |filters: Vec<ColumnFilter>| Search2Request {
        profile_name: profile_name.clone(),
        table_name: table_name.to_string(),
        column_filters: filters,
        text_query: None,
        limit: Some(100),
        order_by: Some("id".to_string()),
        order_desc: Some(false),
    };
    let filter =
        |column: &str, filter_type: FilterType, value: &str, value2: Option<&str>| ColumnFilter {
            column_name: column.to_string(),
            filter_type: filter_type.into(),
            value: value.to_string(),
            value2: value2.map(str::to_string),
        };
    for (filters, expected) in [
        (
            vec![filter("label", FilterType::Contains, "alpha", None)],
            vec![ids[0], ids[1]],
        ),
        (
            vec![filter("amount", FilterType::GreaterThan, "20.00", None)],
            vec![ids[2]],
        ),
        (
            vec![filter(
                "issued_on",
                FilterType::Range,
                "2027-02-01",
                Some("2027-03-01"),
            )],
            vec![ids[1]],
        ),
        (
            vec![filter("settled", FilterType::Equals, "true", None)],
            vec![ids[0], ids[2]],
        ),
        (
            vec![
                filter("label", FilterType::StartsWith, "alpha", None),
                filter("settled", FilterType::Equals, "false", None),
            ],
            vec![ids[1]],
        ),
    ] {
        let response = service
            .search_table(superadmin_request(search(filters)))
            .await
            .expect("supported structured filter must execute")
            .into_inner();
        assert_eq!(
            response.hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(response.total_count as usize, response.hits.len());
    }

    for request in [
        search(vec![ColumnFilter {
            column_name: "amount".to_string(),
            filter_type: 999,
            value: "10".to_string(),
            value2: None,
        }]),
        search(vec![filter(
            "issued_on",
            FilterType::Range,
            "2027-01-01",
            None,
        )]),
    ] {
        let error = service
            .search_table(superadmin_request(request))
            .await
            .expect_err("unsupported filter shape must fail closed");
        assert_eq!(error.code(), Code::InvalidArgument);
    }
}

#[tokio::test]
#[parallel(db)]
async fn structured_search_never_resolves_an_identically_named_table_in_another_profile() {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let first_profile = unique_profile_name();
    let second_profile = unique_profile_name();
    let table_name = "isolated_search_rows";
    for profile_name in [&first_profile, &second_profile] {
        post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                rate_source_id: String::new(),
                global: false,
                accounting_currency: String::new(),
                profile_name: profile_name.clone(),
                table_name: table_name.to_string(),
                columns: vec![ColumnDefinition {
                    name: "secret".to_string(),
                    field_type: "text".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .expect("isolated search table must be created");
        let physical = sqlx::query_scalar::<_, String>(
            r#"SELECT column_meta.physical_name
               FROM table_definition_columns column_meta
               JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
               JOIN schemas profile ON profile.id = definition.schema_id
               WHERE profile.name = $1 AND definition.table_name = $2
                 AND column_meta.display_name = 'secret'"#,
        )
        .bind(profile_name)
        .bind(table_name)
        .fetch_one(&pool)
        .await
        .expect("secret column mapping must load");
        let insert =
            format!(r#"INSERT INTO "{profile_name}"."{table_name}" ("{physical}") VALUES ($1)"#);
        sqlx::query(sqlx::AssertSqlSafe(insert))
            .bind(if profile_name == &first_profile {
                "first-only"
            } else {
                "second-only"
            })
            .execute(&pool)
            .await
            .expect("isolated row must insert");
    }

    let response = Search2Service {
        db_pool: pool.pool().clone(),
    }
    .search_table(superadmin_request(Search2Request {
        profile_name: first_profile,
        table_name: table_name.to_string(),
        column_filters: vec![ColumnFilter {
            column_name: "secret".to_string(),
            filter_type: FilterType::Contains.into(),
            value: "second-only".to_string(),
            value2: None,
        }],
        text_query: None,
        limit: Some(10),
        order_by: None,
        order_desc: None,
    }))
    .await
    .expect("profile-scoped search must execute")
    .into_inner();
    assert!(response.hits.is_empty());
    assert_eq!(response.total_count, 0);
}

#[tokio::test]
#[serial_test::serial]
#[cfg(feature = "tantivy")]
async fn duplicate_outbox_delivery_and_indexer_restart_leave_one_search_document() {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile_name = unique_profile_name();
    let table_name = "outbox_replay_rows";
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            columns: vec![ColumnDefinition {
                name: "body".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            row_display_columns: vec!["body".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("outbox replay table must be created");
    let physical = sqlx::query_scalar::<_, String>(
        r#"SELECT column_meta.physical_name
           FROM table_definition_columns column_meta
           JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2
             AND column_meta.display_name = 'body'"#,
    )
    .bind(&profile_name)
    .bind(table_name)
    .fetch_one(&pool)
    .await
    .expect("body column mapping must load");
    let insert = format!(
        r#"INSERT INTO "{profile_name}"."{table_name}" ("{physical}") VALUES ($1) RETURNING id"#
    );
    let row_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(insert))
        .bind("durable replay sentinel")
        .fetch_one(&pool)
        .await
        .expect("search row must insert");

    let mut tx = pool.begin().await.expect("outbox transaction must start");
    enqueue_search_index_job(
        &mut tx,
        &profile_name,
        table_name,
        row_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .expect("first durable index event must enqueue");
    enqueue_search_index_job(
        &mut tx,
        &profile_name,
        table_name,
        row_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .expect("duplicate durable index event must enqueue");
    tx.commit()
        .await
        .expect("duplicate events must commit together");

    synchronize_search_index(&pool)
        .await
        .expect("first indexer run must consume duplicate delivery");
    synchronize_search_index(&pool)
        .await
        .expect("restart with an empty outbox must be harmless");
    let remaining_jobs = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*)::BIGINT FROM search_index_outbox WHERE profile_name = $1 AND table_name = $2",
    )
    .bind(&profile_name)
    .bind(table_name)
    .fetch_one(&pool)
    .await
    .expect("outbox must be countable");
    assert_eq!(remaining_jobs, 0);

    let response = AuthorizedSearchService::new(pool.pool().clone())
        .search(superadmin_request(SearchRequest {
            profile_name,
            table_name: Some(table_name.to_string()),
            free_query: "durable replay sentinel".to_string(),
            must: Vec::new(),
            limit: Some(10),
            offset: None,
            order: None,
            version_scope: 0,
            linked: Vec::new(),
            children: Vec::new(),
        }))
        .await
        .expect("replayed document must remain searchable")
        .into_inner();
    assert_eq!(response.hits.len(), 1);
    assert_eq!(response.hits[0].id, row_id);
}

#[tokio::test]
#[parallel(db)]
#[cfg(feature = "tantivy")]
async fn filtered_navigation_returns_live_record_and_filtered_bounds() {
    use common::proto::kompress::search::{ColumnConstraint, MatchMode};
    use common::proto::kompress::tables_data::RowNavigationMode;

    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    sqlx::query("INSERT INTO users (id, username, role, timezone, phone_country) VALUES ($1, 'filtered_navigation', 'superadmin', 'UTC', 'SK')")
        .bind(uuid::Uuid::nil()).execute(&pool).await.unwrap();
    let profile = unique_profile_name();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "records".into(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: ["category", "name", "note"]
                .into_iter()
                .map(|name| ColumnDefinition {
                    name: name.into(),
                    field_type: "text".into(),
                    ..Default::default()
                })
                .collect(),
            row_display_columns: vec!["name".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut ids = Vec::new();
    for (category, name) in [
        ("included", "Alpha"),
        ("included", "Beta"),
        ("excluded", "Gamma"),
    ] {
        let id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO "{profile}"."records" ("1", "2", "3") VALUES ($1, $2, 'indexed note') RETURNING id"#
        )))
        .bind(category).bind(name).fetch_one(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        enqueue_search_index_job(
            &mut tx,
            &profile,
            "records",
            id,
            SearchIndexOperation::Upsert,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        ids.push(id);
    }
    synchronize_search_index(&pool).await.unwrap();

    let service = AuthorizedSearchService::new(pool.pool().clone());
    let query = SearchRequest {
        profile_name: profile,
        table_name: Some("records".into()),
        must: vec![ColumnConstraint {
            column: "category".into(),
            query: "included".into(),
            mode: MatchMode::Exact as i32,
        }],
        offset: Some(1),
        order: Some(SearchOrder {
            column: "name".into(),
            direction: SearchOrderDirection::Desc as i32,
        }),
        ..Default::default()
    };
    service
        .get_filtered_row(superadmin_request(query.clone()))
        .await
        .expect("both indexed rows should initially be navigable");
    let profile_name = &query.profile_name;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE "{profile_name}"."records" SET "3" = 'live note' WHERE id = $1"#
    )))
    .bind(ids[0])
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        service
            .get_filtered_row(superadmin_request(query.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let mut tx = pool.begin().await.unwrap();
    enqueue_search_index_job(
        &mut tx,
        &query.profile_name,
        "records",
        ids[0],
        SearchIndexOperation::Upsert,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    synchronize_search_index(&pool).await.unwrap();
    let service = AuthorizedSearchService::new(pool.pool().clone());
    let row = service
        .get_filtered_row(superadmin_request(query.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(row.data.get("id"), Some(&ids[0].to_string()));
    assert_eq!(row.data.get("note").map(String::as_str), Some("live note"));
    assert_eq!(row.row_display_values, ["Alpha"]);
    let navigation = row.navigation.unwrap();
    assert_eq!(navigation.mode, RowNavigationMode::Position as i32);
    assert_eq!((navigation.current, navigation.total), (2, 2));

    use common::proto::kompress::search::{BatchCountRequest, batch_count_result::Outcome};
    let mut zero = query.clone();
    zero.must[0].query = "absent".into();
    let mut invalid = query.clone();
    invalid.table_name = None;
    let batch = BatchCountRequest {
        requests: vec![query.clone(), invalid, zero, query.clone()],
    };
    let results = service
        .batch_count(superadmin_request(batch.clone()))
        .await
        .unwrap()
        .into_inner()
        .results;
    assert_eq!(results.len(), 4);
    assert_eq!(results[0].outcome, Some(Outcome::Count(2)));
    assert!(matches!(results[1].outcome, Some(Outcome::Error(_))));
    assert_eq!(results[2].outcome, Some(Outcome::Count(0)));
    assert_eq!(results[3].outcome, Some(Outcome::Count(2)));
    assert_eq!(
        service
            .batch_count(Request::new(batch))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        service
            .batch_count(superadmin_request(BatchCountRequest {
                requests: vec![query.clone(); 65],
            }))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert!(
        service
            .batch_count(superadmin_request(BatchCountRequest {
                requests: Vec::new()
            }))
            .await
            .unwrap()
            .into_inner()
            .results
            .is_empty()
    );

    let mut missing = query.clone();
    missing.offset = Some(2);
    assert_eq!(
        service
            .get_filtered_row(superadmin_request(missing))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let mut saved_version_query = query.clone();
    saved_version_query.version_scope = common::proto::kompress::search::SearchVersionScope::SavedVersions as i32;
    assert_eq!(
        service
            .get_filtered_row(superadmin_request(saved_version_query))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        service
            .get_filtered_row(Request::new(query))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
}

#[tokio::test]
#[parallel(db)]
#[cfg(feature = "tantivy")]
async fn account_number_search_uses_catalog_column_and_current_alias() {
    use common::proto::kompress::search::{ColumnConstraint, MatchMode};
    use common::proto::kompress::tables_data::PostTableDataRequest;
    use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};

    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile_name = unique_profile_name();
    crate::common::enable_profile_modules(&pool, &profile_name, &["accounting"]).await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "accounts".into(),
            accounting_currency: "EUR".into(),
            rate_source_id: String::new(),
            columns: vec![ColumnDefinition {
                name: "account".into(),
                field_type: "account".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["account".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    let mut ids = Vec::new();
    for path in ["221100", "521199"] {
        let response = server::tables_data::post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "accounts".into(),
                data: common::cell_input::value_writes([(
                    "account".into(),
                    Value {
                        kind: Some(Kind::Text(path.into())),
                    },
                )]),
            },
            &sender,
        )
        .await
        .unwrap();
        ids.push(response.inserted_id);
    }
    synchronize_search_index(&pool).await.unwrap();

    let service = AuthorizedSearchService::new(pool.pool().clone());
    let physical_alias: String = sqlx::query_scalar(
        "SELECT column_meta.physical_name FROM table_definition_columns column_meta
         JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = 'accounts' AND LOWER(column_meta.field_type) = 'account'",
    ).bind(&profile_name).fetch_one(&pool).await.unwrap();
    let mut previous_alias = "account";
    for alias in ["account", "renamed_account", physical_alias.as_str()] {
        if alias != previous_alias {
            crate::common::set_single_column_alias(
                &pool,
                crate::common::SingleColumnAliasChange {
                    profile_name: profile_name.clone(),
                    table_name: "accounts".into(),
                    old_column_name: previous_alias.into(),
                    new_column_name: alias.into(),
                },
            )
            .await
            .unwrap();
            previous_alias = alias;
        }
        let listed = service
            .search(superadmin_request(SearchRequest {
                profile_name: profile_name.clone(),
                table_name: Some("accounts".into()),
                limit: Some(10),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.hits.len(), 2);
        for hit in listed.hits {
            assert!(ids.contains(&hit.id));
            let expected = if hit.id == ids[0] {
                "221100"
            } else {
                "521199"
            };
            let content: serde_json::Value = serde_json::from_str(&hit.content_json).unwrap();
            assert_eq!(content[alias], expected);
            assert_eq!(hit.row_display_columns, [alias]);
            assert_eq!(hit.row_display_values, [expected]);
        }
        for (query, mode, expected) in [
            ("221100", MatchMode::Exact, 1),
            ("211", MatchMode::Fuzzy, 2),
        ] {
            let response = service
                .search(superadmin_request(SearchRequest {
                    profile_name: profile_name.clone(),
                    table_name: Some("accounts".into()),
                    must: vec![ColumnConstraint {
                        column: alias.into(),
                        query: query.into(),
                        mode: mode as i32,
                    }],
                    limit: Some(10),
                    ..Default::default()
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(response.hits.len(), expected);
            if expected == 1 {
                assert_eq!(response.hits[0].id, ids[0]);
                let content: serde_json::Value =
                    serde_json::from_str(&response.hits[0].content_json).unwrap();
                assert_eq!(content[alias], "221100");
            }
        }
    }
    let response = service
        .search(superadmin_request(SearchRequest {
            profile_name,
            table_name: Some("accounts".into()),
            free_query: "221100".into(),
            limit: Some(10),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.hits.len(), 1);
    assert_eq!(response.hits[0].id, ids[0]);
}

#[cfg(feature = "tantivy")]
mod linked_index {
    use super::*;
    use common::proto::kompress::common::{CellValue, LinkValue, cell_value::Kind};
    use common::proto::kompress::search::{ColumnConstraint, LinkedConstraint, MatchMode};
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};
    use common::proto::kompress::tables_data::{
        SaveRowVersionRequest, PostTableDataRequest, PutTableDataRequest,
    };
    use server::db::DatabaseContext;
    use server::search::IndexCommand;
    use server::tables_data::{save_row_version, post_table_data, put_table_data};
    use tokio::sync::mpsc;

    fn column(name: &str, kind: &str) -> ColumnDefinition {
        ColumnDefinition { name: name.into(), field_type: kind.into(), ..Default::default() }
    }

    fn value(text: &str) -> CellValue {
        CellValue { kind: Some(Kind::Text(text.into())) }
    }

    fn link(id: i64) -> CellValue {
        CellValue { kind: Some(Kind::Link(LinkValue { id, version: None })) }
    }

    async fn table(pool: &DatabaseContext, profile: &str, name: &str, columns: Vec<ColumnDefinition>, display: &[&str]) {
        post_table_definition(pool, PostTableDefinitionRequest {
            profile_name: profile.into(), table_name: name.into(), columns,
            row_display_columns: display.iter().map(|name| (*name).into()).collect(),
            ..Default::default()
        }).await.unwrap();
    }

    async fn insert(
        pool: &DatabaseContext, profile: &str, table: &str, data: &[(&str, CellValue)],
        sender: &mpsc::Sender<IndexCommand>,
    ) -> (i64, i64) {
        let row = post_table_data(pool, PostTableDataRequest {
            profile_name: profile.into(), table_name: table.into(),
            data: data.iter().map(|(key, value)| ((*key).into(), value.clone().into())).collect(),
        }, sender).await.unwrap();
        (row.inserted_id, row.row_revision)
    }

    async fn hits(pool: &DatabaseContext, profile: &str, table: Option<&str>, query: &str) -> Vec<(String, i64)> {
        // A fresh service also makes reader reload timing irrelevant to these assertions.
        AuthorizedSearchService::new(pool.pool().clone()).search(superadmin_request(SearchRequest {
            profile_name: profile.into(), table_name: table.map(str::to_string),
            free_query: query.into(), limit: Some(100), ..Default::default()
        })).await.unwrap().into_inner().hits.into_iter().map(|hit| (hit.table_name, hit.id)).collect()
    }

    #[tokio::test]
    #[parallel(db)]
    async fn copied_and_lookup_index_the_shown_label_and_linked_values() {
        let pool = setup_isolated_db().await;
        let _ = server::auth::rbac::init_rbac(&pool).await;
        let profile = unique_profile_name();
        table(&pool, &profile, "customers", vec![column("name", "text"), column("ico", "text"), column("private_note", "text"), column("amount", "numeric"), column("date", "date")], &["name"]).await;
        for (name, mode) in [("copied_invoices", LinkMode::Copied), ("lookup_invoices", LinkMode::Lookup)] {
            let mut customer = column("customer", "link(customers)");
            customer.link_mode = mode as i32;
            table(&pool, &profile, name, vec![customer, ColumnDefinition {
                name: "customer_ico".into(),
                linked_value: Some(LinkedValueDefinition { link_column: "customer".into(), source_column: "ico".into(), mode: mode as i32, ..Default::default() }),
                ..Default::default()
            }, ColumnDefinition {
                name: "customer_amount".into(),
                linked_value: Some(LinkedValueDefinition { link_column: "customer".into(), source_column: "amount".into(), mode: mode as i32, ..Default::default() }),
                ..Default::default()
            }, ColumnDefinition {
                name: "customer_date".into(),
                linked_value: Some(LinkedValueDefinition { link_column: "customer".into(), source_column: "date".into(), mode: mode as i32, ..Default::default() }),
                ..Default::default()
            }], &["customer"]).await;
        }
        let (sender, _receiver) = mpsc::channel(100);
        // Keep the target id distinct from owner ids and ordinary date/revision text.
        sqlx::query("SELECT setval(pg_get_serial_sequence($1, 'id'), 987654320)")
            .bind(format!("\"{profile}\".\"customers\""))
            .execute(&pool).await.unwrap();
        let (customer, revision) = insert(&pool, &profile, "customers", &[("name", value("Oldname")), ("ico", value("ICOalpha")),
            ("amount", CellValue { kind: Some(Kind::Decimal("123.4500".into())) }),
            ("date", CellValue { kind: Some(Kind::Temporal("2026-11-15".into())) })], &sender).await;
        let mut owners = Vec::new();
        for name in ["copied_invoices", "lookup_invoices"] {
            let (id, _) = insert(&pool, &profile, name, &[("customer", link(customer))], &sender).await;
            owners.push((name.to_string(), id));
        }
        synchronize_search_index(&pool).await.unwrap();
        for (name, id) in &owners {
            for query in ["Oldname", "ICOalpha"] {
                assert!(hits(&pool, &profile, Some(name), query).await.contains(&(name.clone(), *id)));
                assert!(hits(&pool, &profile, None, query).await.contains(&(name.clone(), *id)));
            }
            assert!(hits(&pool, &profile, Some(name), &customer.to_string()).await.is_empty());
            for request in [
                SearchRequest { linked: vec![LinkedConstraint { link_column: "customer".into(), query: "Oldname".into() }], ..Default::default() },
                // Child lists, counts and picked links filter by the link's id.
                SearchRequest { must: vec![ColumnConstraint { column: "customer".into(), query: customer.to_string(), mode: MatchMode::Exact as i32 }], ..Default::default() },
                SearchRequest { must: vec![ColumnConstraint { column: "customer_ico".into(), query: "ICOalpha".into(), mode: MatchMode::Exact as i32 }], ..Default::default() },
                // The filter form sends typed text as a fuzzy match, often only part of the value.
                SearchRequest { must: vec![ColumnConstraint { column: "customer_ico".into(), query: "ICOal".into(), mode: MatchMode::Fuzzy as i32 }], ..Default::default() },
                SearchRequest { must: vec![ColumnConstraint { column: "customer".into(), query: "Oldna".into(), mode: MatchMode::Fuzzy as i32 }], ..Default::default() },
                SearchRequest { must: vec![ColumnConstraint { column: "customer_amount".into(), query: "123.4500".into(), mode: MatchMode::Exact as i32 }], ..Default::default() },
                SearchRequest { must: vec![ColumnConstraint { column: "customer_date".into(), query: "2026-11-15".into(), mode: MatchMode::Exact as i32 }], ..Default::default() },
            ] {
                let response = AuthorizedSearchService::new(pool.pool().clone()).search(superadmin_request(SearchRequest {
                    profile_name: profile.clone(), table_name: Some(name.clone()), limit: Some(10), ..request
                })).await.unwrap().into_inner();
                assert_eq!(response.hits.len(), 1);
                assert_eq!(response.hits[0].id, *id);
                assert_eq!(response.hits[0].row_display_values, ["Oldname"]);
            }
        }
        // The COPIED invoice shows this version, so later edits need a new one.
        let saved_version = save_row_version(&pool, SaveRowVersionRequest {
            profile_name: profile.clone(), table_name: "customers".into(), id: customer,
            expected_revision: revision,
        }, uuid::Uuid::nil()).await.unwrap();
        synchronize_search_index(&pool).await.unwrap();
        // Leave sentinel jobs unavailable: any dependent enqueue would advance their generation.
        for (name, id) in &owners {
            sqlx::query("INSERT INTO search_index_outbox (profile_name, table_name, row_id, operation, available_at) VALUES ($1, $2, $3, 'upsert', CURRENT_TIMESTAMP + INTERVAL '1 day')")
                .bind(&profile).bind(name).bind(id).execute(&pool).await.unwrap();
        }
        let updated = put_table_data(&pool, PutTableDataRequest {
            profile_name: profile.clone(), table_name: "customers".into(), id: customer, expected_revision: saved_version.row_revision,
            data: common::cell_input::value_writes([("private_note".into(), value("Unshown"))]),
        }, &sender).await.unwrap();
        synchronize_search_index(&pool).await.unwrap();
        let generations = sqlx::query_scalar::<_, i64>("SELECT generation FROM search_index_outbox WHERE profile_name = $1 AND table_name IN ('copied_invoices', 'lookup_invoices')")
            .bind(&profile).fetch_all(&pool).await.unwrap();
        assert_eq!(generations, [0, 0]);
        sqlx::query("DELETE FROM search_index_outbox WHERE profile_name = $1").bind(&profile).execute(&pool).await.unwrap();
        let lookup_invoice = owners.iter().find(|(name, _)| name == "lookup_invoices").unwrap().1;
        let invoice_row = server::tables_data::get_table_data(&pool,
            common::proto::kompress::tables_data::GetTableDataRequest {
                profile_name: profile.clone(), table_name: "lookup_invoices".into(), id: lookup_invoice,
            }).await.unwrap();
        save_row_version(&pool, SaveRowVersionRequest {
            profile_name: profile.clone(), table_name: "lookup_invoices".into(), id: lookup_invoice,
            expected_revision: invoice_row.data["row_revision"].parse().unwrap(),
        }, uuid::Uuid::nil()).await.unwrap();
        put_table_data(&pool, PutTableDataRequest {
            profile_name: profile.clone(), table_name: "customers".into(), id: customer,
            expected_revision: updated.row_revision,
            data: common::cell_input::value_writes([("name".into(), value("Newname")), ("ico".into(), value("ICObeta"))]),
        }, &sender).await.unwrap();
        synchronize_search_index(&pool).await.unwrap();
        for (name, id) in &owners {
            let (present, absent, ico) = if name == "copied_invoices" { ("Oldname", "Newname", "ICOalpha") } else { ("Newname", "Oldname", "ICObeta") };
            assert_eq!(hits(&pool, &profile, Some(name), present).await, [(name.clone(), *id)]);
            assert!(hits(&pool, &profile, Some(name), absent).await.is_empty());
            assert_eq!(hits(&pool, &profile, Some(name), ico).await, [(name.clone(), *id)]);
            let response = AuthorizedSearchService::new(pool.pool().clone()).search(superadmin_request(SearchRequest {
                profile_name: profile.clone(), table_name: Some(name.clone()),
                linked: vec![LinkedConstraint { link_column: "customer".into(), query: present.into() }],
                ..Default::default()
            })).await.unwrap().into_inner();
            assert_eq!(response.hits.len(), 1);
            // A current hit shows what the row shows now: LOOKUP the new name, COPIED the frozen one.
            assert_eq!(response.hits[0].row_display_values, [present]);
        }
        let customer_id = customer.to_string();
        for (column, query) in [("customer", customer_id.as_str()), ("customer_ico", "ICOalpha"), ("customer_amount", "123.45"), ("customer_date", "2026-11-15")] {
            let saved_version = AuthorizedSearchService::new(pool.pool().clone()).search(superadmin_request(SearchRequest {
                profile_name: profile.clone(), table_name: Some("lookup_invoices".into()),
                version_scope: common::proto::kompress::search::SearchVersionScope::SavedVersions as i32,
                must: vec![ColumnConstraint { column: column.into(), query: query.into(), mode: MatchMode::Exact as i32 }],
                ..Default::default()
            })).await.unwrap().into_inner();
            assert_eq!(saved_version.hits.len(), 1);
            assert_eq!(saved_version.hits[0].id, lookup_invoice);
        }
    }

    #[tokio::test]
    #[parallel(db)]
    async fn switching_between_same_named_rows_still_updates_dependents() {
        let pool = setup_isolated_db().await;
        let _ = server::auth::rbac::init_rbac(&pool).await;
        let profile = unique_profile_name();
        table(&pool, &profile, "customers", vec![column("name", "text"), column("ico", "text")], &["name"]).await;
        table(&pool, &profile, "orders", vec![column("customer", "link(customers)")], &["customer"]).await;
        table(&pool, &profile, "invoices", vec![column("order", "link(orders)"), ColumnDefinition {
            name: "order_customer".into(),
            linked_value: Some(LinkedValueDefinition { link_column: "order".into(), source_column: "customer".into(), ..Default::default() }),
            ..Default::default()
        }, ColumnDefinition {
            name: "customer_ico".into(),
            linked_value: Some(LinkedValueDefinition { link_column: "order_customer".into(), source_column: "ico".into(), ..Default::default() }),
            ..Default::default()
        }], &["order"]).await;
        let (sender, _receiver) = mpsc::channel(100);
        let (first, _) = insert(&pool, &profile, "customers", &[("name", value("Acme")), ("ico", value("Firstico"))], &sender).await;
        let (second, _) = insert(&pool, &profile, "customers", &[("name", value("Acme")), ("ico", value("Secondico"))], &sender).await;
        let (order, revision) = insert(&pool, &profile, "orders", &[("customer", link(first))], &sender).await;
        let (invoice, _) = insert(&pool, &profile, "invoices", &[("order", link(order))], &sender).await;
        synchronize_search_index(&pool).await.unwrap();
        assert_eq!(hits(&pool, &profile, Some("invoices"), "Firstico").await, [("invoices".into(), invoice)]);
        // The order's label stays "Acme"; only the linked id changes.
        put_table_data(&pool, PutTableDataRequest {
            profile_name: profile.clone(), table_name: "orders".into(), id: order,
            expected_revision: revision, data: common::cell_input::value_writes([("customer".into(), link(second))]),
        }, &sender).await.unwrap();
        synchronize_search_index(&pool).await.unwrap();
        assert!(hits(&pool, &profile, Some("invoices"), "Firstico").await.is_empty());
        assert_eq!(hits(&pool, &profile, Some("invoices"), "Secondico").await, [("invoices".into(), invoice)]);
    }

    #[tokio::test]
    #[parallel(db)]
    async fn lookup_label_changes_fan_out_through_country_address_invoice() {
        let pool = setup_isolated_db().await;
        let _ = server::auth::rbac::init_rbac(&pool).await;
        let profile = unique_profile_name();
        table(&pool, &profile, "countries", vec![column("name", "text"), column("code", "text")], &["name"]).await;
        table(&pool, &profile, "addresses", vec![column("country", "link(countries)")], &["country"]).await;
        table(&pool, &profile, "invoices", vec![column("address", "link(addresses)")], &["address"]).await;
        let (sender, _receiver) = mpsc::channel(100);
        let (country, revision) = insert(&pool, &profile, "countries", &[("name", value("Oldland")), ("code", value("Countrycode"))], &sender).await;
        let (address, _) = insert(&pool, &profile, "addresses", &[("country", link(country))], &sender).await;
        let (invoice, _) = insert(&pool, &profile, "invoices", &[("address", link(address))], &sender).await;
        synchronize_search_index(&pool).await.unwrap();
        assert_eq!(hits(&pool, &profile, Some("invoices"), "Oldland").await, [("invoices".into(), invoice)]);
        put_table_data(&pool, PutTableDataRequest {
            profile_name: profile.clone(), table_name: "countries".into(), id: country,
            expected_revision: revision, data: common::cell_input::value_writes([("name".into(), value("Newland"))]),
        }, &sender).await.unwrap();
        synchronize_search_index(&pool).await.unwrap();
        assert!(hits(&pool, &profile, Some("invoices"), "Oldland").await.is_empty());
        assert_eq!(hits(&pool, &profile, Some("invoices"), "Newland").await, [("invoices".into(), invoice)]);
        let table_revision = sqlx::query_scalar::<_, i64>(
            "SELECT definition.row_revision FROM table_definitions definition JOIN schemas owner ON owner.id = definition.schema_id
             WHERE owner.name = $1 AND definition.table_name = 'countries'",
        ).bind(&profile).fetch_one(&pool).await.unwrap();
        server::table_definition::set_row_display_columns(&pool,
            common::proto::kompress::table_definition::SetRowDisplayColumnsRequest {
                profile_name: profile.clone(), table_name: "countries".into(),
                row_display_columns: vec!["code".into()], expected_row_version: table_revision,
            }).await.unwrap();
        synchronize_search_index(&pool).await.unwrap();
        assert!(hits(&pool, &profile, Some("invoices"), "Newland").await.is_empty());
        assert_eq!(hits(&pool, &profile, Some("invoices"), "Countrycode").await, [("invoices".into(), invoice)]);
    }

    #[tokio::test]
    #[parallel(db)]
    async fn saved_version_hits_show_the_labels_they_were_saved_with() {
        use common::proto::kompress::search::SearchVersionScope;
        let pool = setup_isolated_db().await;
        let _ = server::auth::rbac::init_rbac(&pool).await;
        let profile = unique_profile_name();
        table(&pool, &profile, "customers", vec![column("name", "text")], &["name"]).await;
        table(&pool, &profile, "invoices", vec![column("customer", "link(customers)")], &["customer"]).await;
        let (sender, _receiver) = mpsc::channel(100);
        let (customer, customer_revision) = insert(&pool, &profile, "customers", &[("name", value("Oldname"))], &sender).await;
        let (invoice, invoice_revision) = insert(&pool, &profile, "invoices", &[("customer", link(customer))], &sender).await;
        let save_version_request = |table: &str, id: i64, expected_revision: i64| SaveRowVersionRequest {
            profile_name: profile.clone(), table_name: table.into(), id, expected_revision,
        };
        save_row_version(&pool, save_version_request("invoices", invoice, invoice_revision), uuid::Uuid::nil()).await.unwrap();
        let saved_version = save_row_version(&pool, save_version_request("customers", customer, customer_revision), uuid::Uuid::nil()).await.unwrap();
        put_table_data(&pool, PutTableDataRequest {
            profile_name: profile.clone(), table_name: "customers".into(), id: customer,
            expected_revision: saved_version.row_revision, data: common::cell_input::value_writes([("name".into(), value("Newname"))]),
        }, &sender).await.unwrap();
        synchronize_search_index(&pool).await.unwrap();
        for (scope, query, shown) in [
            (SearchVersionScope::SavedVersions, "Oldname", "Oldname"),
            (SearchVersionScope::Current, "Newname", "Newname"),
        ] {
            let response = AuthorizedSearchService::new(pool.pool().clone()).search(superadmin_request(SearchRequest {
                profile_name: profile.clone(), table_name: Some("invoices".into()), free_query: query.into(),
                version_scope: scope as i32, limit: Some(10), ..Default::default()
            })).await.unwrap().into_inner();
            assert_eq!(response.hits.len(), 1, "{query}");
            assert_eq!(response.hits[0].id, invoice);
            // The saved invoice resolves its LOOKUP link at the pinned customer version.
            assert_eq!(response.hits[0].row_display_values, [shown]);
        }
    }
}
