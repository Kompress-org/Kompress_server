use crate::common::setup_isolated_db;
use common::proto::kompress::table_definition::{
    ColumnDefinition, DeleteProfileRequest, DeleteTableRequest, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::PostTableDataRequest;
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::{delete_profile, delete_table, post_table_definition};
use server::tables_data::post_table_data;
use tonic::Code;
use uuid::Uuid;

async fn create_account_catalogue(pool: &DatabaseContext, profile_name: &str) {
    crate::common::enable_profile_modules(pool, profile_name, &["accounting"]).await;
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.to_string(),
            table_name: "chart_of_accounts".to_string(),
            accounting_currency: "EUR".to_string(),
            rate_source_id: String::new(),
            columns: vec![ColumnDefinition {
                name: "account".to_string(),
                field_type: "account".to_string(),
                ..Default::default()
            }],
            row_display_columns: vec!["account".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("account catalogue creation should succeed");
}

async fn account_catalogue_exists(pool: &DatabaseContext, profile_name: &str) -> bool {
    sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM profile_account_definitions account_definition
               JOIN schemas profile ON profile.id = account_definition.schema_id
               WHERE profile.name = $1
           )"#,
    )
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .expect("account catalogue registration should be readable")
}

#[tokio::test]
#[parallel(db)]
async fn deleting_an_empty_account_catalogue_unregisters_it() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("delete_account_{}", Uuid::new_v4().simple());

    create_account_catalogue(&pool, &profile_name).await;

    delete_table(
        &pool,
        DeleteTableRequest {
            expected_removed_navigations: Vec::new(),
            expected_table_revision: server::table_definition::get_table_deletion_plan(
                &pool,
                common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
                    profile_name: profile_name.clone(),
                    table_name: "chart_of_accounts".to_string(),
                },
            ).await.expect("deletion plan should load").table_revision,
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
        },
        false,
    )
    .await
    .expect("empty account catalogue deletion should succeed");

    assert!(!account_catalogue_exists(&pool, &profile_name).await);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name,
            table_name: "replacement_accounts".to_string(),
            columns: vec![ColumnDefinition {
                name: "account".to_string(),
                field_type: "account".to_string(),
                ..Default::default()
            }],
            row_display_columns: vec!["account".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("a replacement account catalogue should be allowed");
}

#[tokio::test]
#[parallel(db)]
async fn deleting_a_nonempty_account_catalogue_is_rejected_without_unregistering_it() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("delete_used_account_{}", Uuid::new_v4().simple());
    create_account_catalogue(&pool, &profile_name).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);

    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
            data: common::cell_input::value_writes([(
                "account".to_string(),
                Value {
                    kind: Some(Kind::Text("100".to_string())),
                },
            )]),
        },
        &indexer_tx,
    )
    .await
    .expect("account row creation should succeed");

    let error = delete_table(
        &pool,
        DeleteTableRequest {
            expected_removed_navigations: Vec::new(),
            expected_table_revision: server::table_definition::get_table_deletion_plan(
                &pool,
                common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
                    profile_name: profile_name.clone(),
                    table_name: "chart_of_accounts".to_string(),
                },
            ).await.expect("deletion plan should load").table_revision,
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
        },
        false,
    )
    .await
    .expect_err("a nonempty account catalogue must not be deleted");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("the table has rows"));
    assert!(account_catalogue_exists(&pool, &profile_name).await);
}

#[tokio::test]
#[parallel(db)]
async fn accounting_dependencies_are_named_and_must_be_deleted_first() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("delete_account_deps_{}", Uuid::new_v4().simple());
    create_account_catalogue(&pool, &profile_name).await;

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "posting_rows".to_string(),
            columns: vec![ColumnDefinition {
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                currency: "EUR".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("accounting table creation should succeed");

    let error = delete_table(
        &pool,
        DeleteTableRequest {
            expected_removed_navigations: Vec::new(),
            expected_table_revision: server::table_definition::get_table_deletion_plan(
                &pool,
                common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
                    profile_name: profile_name.clone(),
                    table_name: "chart_of_accounts".to_string(),
                },
            ).await.expect("deletion plan should load").table_revision,
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
        },
        false,
    )
    .await
    .expect_err("accounting dependencies must block catalogue deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("posting_rows (ACCOUNTING)"));
    assert!(account_catalogue_exists(&pool, &profile_name).await);

    for table_name in ["posting_rows"] {
        delete_table(
            &pool,
            DeleteTableRequest {
                expected_removed_navigations: Vec::new(),
                expected_table_revision: server::table_definition::get_table_deletion_plan(
                    &pool,
                    common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
                        profile_name: profile_name.clone(),
                        table_name: table_name.to_string(),
                    },
                ).await.expect("deletion plan should load").table_revision,
                profile_name: profile_name.clone(),
                table_name: table_name.to_string(),
            },
            false,
        )
        .await
        .expect("empty accounting dependency deletion should succeed");
    }

    delete_table(
        &pool,
        DeleteTableRequest {
            expected_removed_navigations: Vec::new(),
            expected_table_revision: server::table_definition::get_table_deletion_plan(
                &pool,
                common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
                    profile_name: profile_name.clone(),
                    table_name: "chart_of_accounts".to_string(),
                },
            ).await.expect("deletion plan should load").table_revision,
            profile_name,
            table_name: "chart_of_accounts".to_string(),
        },
        false,
    )
    .await
    .expect("catalogue deletion should succeed after its dependencies are deleted");
}

#[tokio::test]
#[parallel(db)]
async fn deleting_a_profile_with_only_empty_user_tables_removes_system_tables_too() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("delete_empty_profile_{}", Uuid::new_v4().simple());
    create_account_catalogue(&pool, &profile_name).await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "empty_orders".to_string(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("empty user table creation should succeed");

    let link_columns = sqlx::query_scalar::<_, i64>(
        r#"SELECT link.column_id
           FROM table_definition_links link
           JOIN table_definitions source
               ON source.id = link.source_table_id
           JOIN schemas profile
               ON profile.id = source.schema_id
           WHERE profile.name = $1"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("profile-owned links must be readable");
    assert!(
        !link_columns.is_empty(),
        "fixture must cover linked system tables"
    );

    let response = delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .expect("profile with only empty user tables should be deletable");

    assert!(response.success);
    assert_eq!(response.tables_deleted, 2);
    let links_remain = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definition_links
               WHERE column_id = ANY($1)
           )"#,
    )
    .bind(&link_columns)
    .fetch_one(&pool)
    .await
    .expect("deleted profile links must be inspectable");
    assert!(!links_remain);
    let profile_exists =
        sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
            .bind(&profile_name)
            .fetch_one(&pool)
            .await
            .expect("profile metadata should be readable");
    assert!(!profile_exists);
}

#[tokio::test]
#[parallel(db)]
async fn profile_deletion_names_user_tables_that_contain_data_and_changes_nothing() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("keep_used_profile_{}", Uuid::new_v4().simple());
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "used_orders".to_string(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("user table creation should succeed");
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "used_orders".to_string(),
            data: common::cell_input::value_writes([(
                "name".to_string(),
                Value {
                    kind: Some(Kind::Text("keep me".to_string())),
                },
            )]),
        },
        &indexer_tx,
    )
    .await
    .expect("user row creation should succeed");

    let error = delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .expect_err("profile data must block deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("used_orders"));
    let profile_exists =
        sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
            .bind(&profile_name)
            .fetch_one(&pool)
            .await
            .expect("profile metadata should be readable");
    assert!(profile_exists);
}

#[tokio::test]
#[parallel(db)]
async fn profile_deletion_is_rejected_when_accounting_periods_exist() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("keep_accounting_profile_{}", Uuid::new_v4().simple());
    create_account_catalogue(&pool, &profile_name).await;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_one(&pool)
        .await
        .expect("profile should exist");
    sqlx::query(
        r#"INSERT INTO periods
           (schema_id, period_start, period_end, period_type)
           VALUES ($1, DATE '2030-01-01', DATE '2030-12-31', 'year')"#,
    )
    .bind(schema_id)
    .execute(&pool)
    .await
    .expect("accounting period creation should succeed");

    let error = delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .expect_err("accounting data must block profile deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("periods"));
    assert!(account_catalogue_exists(&pool, &profile_name).await);
}

#[tokio::test]
#[parallel(db)]
async fn profile_deletion_fails_closed_when_a_managed_system_table_contains_rows() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("keep_system_data_{}", Uuid::new_v4().simple());
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "empty_user_table".to_string(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("profile creation should succeed");
    sqlx::query(
        r#"INSERT INTO quantity_ledger (schema_id, name, quantity_type, unit, added_amount, balance)
           SELECT id, 'manual', 1, 'unit', 1, 1 FROM schemas WHERE name = $1"#,
    )
    .bind(&profile_name)
    .execute(&pool)
    .await
    .expect("managed data fixture should be created");

    let error = delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .expect_err("managed table data must block profile deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("quantity_ledger"));
}

#[tokio::test]
#[parallel(db)]
async fn profile_deletion_is_rejected_when_an_import_contains_staged_user_data() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("keep_staged_import_{}", Uuid::new_v4().simple());
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "empty_user_table".to_string(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("profile creation should succeed");
    sqlx::query(
        r#"INSERT INTO table_data_imports (id, actor_id, profile_name)
           VALUES ($1, $2, $3)"#,
    )
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .bind(&profile_name)
    .execute(&pool)
    .await
    .expect("staged import fixture should be created");

    let error = delete_profile(&pool, DeleteProfileRequest { profile_name })
        .await
        .expect_err("staged import data must block profile deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("import"));
}

async fn deletion_plan(pool: &DatabaseContext, profile: &str, table: &str) -> common::proto::kompress::table_definition::TableDeletionPlan {
    server::table_definition::get_table_deletion_plan(
        pool,
        common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
        },
    ).await.expect("deletion plan should load")
}

async fn create_deletion_fixture(pool: &DatabaseContext, profile: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.to_string(),
            table_name: "goods".to_string(),
            columns: vec![ColumnDefinition {
                name: "Price".to_string(),
                field_type: "numeric".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    ).await.expect("fixture table should be created");
    let id: i64 = sqlx::query_scalar("SELECT d.id FROM table_definitions d JOIN schemas s ON s.id = d.schema_id WHERE s.name = $1 AND d.table_name = 'goods'")
        .bind(profile).fetch_one(pool).await.unwrap();
    sqlx::query("INSERT INTO table_scripts (table_definitions_id, target_table, target_column, target_column_type, script, description, schema_id)
        SELECT d.id, d.table_name, c.physical_name, c.field_type, '1', 'Calculated price', d.schema_id
        FROM table_definitions d JOIN table_definition_columns c ON c.table_definition_id = d.id
        WHERE d.id = $1 AND c.display_name = 'Price'")
        .bind(id).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO table_validation_rules (table_def_id, data_key, config)
        SELECT table_definition_id, physical_name, '{}'::jsonb FROM table_definition_columns
        WHERE table_definition_id = $1 AND display_name = 'Price'
        ON CONFLICT (table_def_id, data_key) DO UPDATE SET config = EXCLUDED.config")
        .bind(id).execute(pool).await.unwrap();
    id
}

#[tokio::test]
#[parallel(db)]
async fn deletion_plan_removes_owned_scripts_and_validation_rules() {
    use common::proto::kompress::table_definition::TableDeletionRemovalKind;
    let pool = setup_isolated_db().await;
    let profile = format!("delete_plan_{}", Uuid::new_v4().simple());
    let id = create_deletion_fixture(&pool, &profile).await;
    let plan = deletion_plan(&pool, &profile, "goods").await;
    assert!(plan.blockers.is_empty(), "{:?}", plan.blockers);
    assert!(plan.removals.iter().any(|r| r.kind == TableDeletionRemovalKind::Script as i32 && r.column == "Price" && r.description == "Calculated price"));
    assert!(plan.removals.iter().any(|r| r.kind == TableDeletionRemovalKind::ValidationRule as i32 && r.column == "Price"));
    delete_table(&pool, DeleteTableRequest {
        expected_removed_navigations: plan.removed_navigations.clone(),
        profile_name: profile,
        table_name: "goods".to_string(),
        expected_table_revision: plan.table_revision,
    }, false).await.expect("owned logic should be removed with the table");
    let counts: (i64, i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM table_scripts WHERE table_definitions_id = $1), (SELECT COUNT(*) FROM table_validation_rules WHERE table_def_id = $1)")
        .bind(id).fetch_one(&pool).await.unwrap();
    assert_eq!(counts, (0, 0));
}

#[tokio::test]
#[parallel(db)]
async fn incoming_link_blocks_deletion_without_removing_owned_logic() {
    use common::proto::kompress::table_definition::TableDeletionBlockerKind;
    let pool = setup_isolated_db().await;
    let profile = format!("delete_link_{}", Uuid::new_v4().simple());
    let id = create_deletion_fixture(&pool, &profile).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: "invoices".to_string(),
        columns: vec![ColumnDefinition {
            name: "Item".to_string(),
            field_type: "link(goods)".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    }).await.unwrap();
    let plan = deletion_plan(&pool, &profile, "goods").await;
    assert!(plan.blockers.iter().any(|b| b.kind == TableDeletionBlockerKind::IncomingLink as i32 && b.table == "invoices" && b.column == "Item" && b.profile_name == profile));
    let error = delete_table(&pool, DeleteTableRequest {
        expected_removed_navigations: plan.removed_navigations.clone(),
        profile_name: profile.clone(),
        table_name: "goods".to_string(),
        expected_table_revision: plan.table_revision,
    }, false).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("invoices"));
    assert!(error.message().contains("Item"));
    let after = deletion_plan(&pool, &profile, "goods").await;
    assert_eq!(after, plan);
    let counts: (i64, i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM table_scripts WHERE table_definitions_id = $1), (SELECT COUNT(*) FROM table_validation_rules WHERE table_def_id = $1)")
        .bind(id).fetch_one(&pool).await.unwrap();
    assert_eq!(counts.0, 1);
    assert!(counts.1 > 0);
}

#[tokio::test]
#[parallel(db)]
async fn stale_deletion_plan_is_refused() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_stale_{}", Uuid::new_v4().simple());
    let id = create_deletion_fixture(&pool, &profile).await;
    let plan = deletion_plan(&pool, &profile, "goods").await;
    sqlx::query("UPDATE table_definitions SET row_revision = row_revision + 1 WHERE id = $1")
        .bind(id).execute(&pool).await.unwrap();
    let error = delete_table(&pool, DeleteTableRequest {
        expected_removed_navigations: plan.removed_navigations.clone(),
        profile_name: profile.clone(),
        table_name: "goods".to_string(),
        expected_table_revision: plan.table_revision,
    }, false).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("changed"));
    let after = deletion_plan(&pool, &profile, "goods").await;
    assert!(after.table_revision > plan.table_revision);
    assert_eq!(after.removals, plan.removals);
}

async fn outgoing_link_fixture(pool: &DatabaseContext, profile: &str) {
    for (name, columns) in [
        ("customers", vec![("Name", "text"), ("Orders", "text")]),
        ("orders", vec![("Customer", "link(customers)")]),
        ("quotes", vec![("Customer", "link(customers)")]),
    ] {
        post_table_definition(pool, PostTableDefinitionRequest {
            profile_name: profile.into(), table_name: name.into(),
            columns: columns.into_iter().map(|(name, kind)| ColumnDefinition {
                name: name.into(), field_type: kind.into(), ..Default::default()
            }).collect(),
            ..Default::default()
        }).await.unwrap();
    }
}

#[tokio::test]
#[parallel(db)]
async fn deleting_a_reader_removes_only_its_reviewed_navigation_and_keeps_source_data() {
    let pool = setup_isolated_db().await;
    let profile = format!("direction_{}", Uuid::new_v4().simple());
    outgoing_link_fixture(&pool, &profile).await;
    let columns = sqlx::query_as::<_, (i64, String)>(
        "SELECT c.id, c.physical_name FROM table_definition_columns c JOIN table_definitions d ON d.id = c.table_definition_id
         JOIN schemas s ON s.id = d.schema_id WHERE s.name = $1 AND d.table_name = 'customers'
         AND c.child_link_column_id IS NULL ORDER BY c.ordinal",
    ).bind(&profile).fetch_all(&pool).await.unwrap();
    assert_eq!(columns.len(), 2);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile}".customers ("{}", "{}") VALUES ('Anna', 'saved')"#,
        columns[0].1, columns[1].1,
    ))).execute(&pool).await.unwrap();
    let plan = deletion_plan(&pool, &profile, "orders").await;
    assert!(plan.blockers.is_empty(), "{:?}", plan.blockers);
    assert_eq!(plan.removed_navigations.len(), 1);
    let nav = &plan.removed_navigations[0];
    assert_eq!(nav.profile_name, profile);
    assert_eq!(nav.table_name, "customers");
    assert_eq!(nav.link_column_name, "Customer");
    assert!(!columns.iter().any(|(id, _)| *id == nav.column_id));
    let sibling = deletion_plan(&pool, &profile, "quotes").await.removed_navigations.remove(0);
    assert_ne!(sibling.column_id, nav.column_id);
    let request = DeleteTableRequest {
        profile_name: profile.clone(), table_name: "orders".into(),
        expected_table_revision: plan.table_revision,
        expected_removed_navigations: plan.removed_navigations.clone(),
    };
    for changed in [Vec::new(), vec![sibling.clone()], vec![nav.clone(), nav.clone()]] {
        let stale = DeleteTableRequest { expected_removed_navigations: changed, ..request.clone() };
        assert_eq!(delete_table(&pool, stale, false).await.unwrap_err().code(), Code::FailedPrecondition);
    }
    sqlx::query("UPDATE table_definitions SET row_revision = row_revision + 1 WHERE id = $1")
        .bind(nav.table_definition_id).execute(&pool).await.unwrap();
    assert_eq!(delete_table(&pool, request.clone(), false).await.unwrap_err().code(), Code::FailedPrecondition);
    let current = deletion_plan(&pool, &profile, "orders").await;
    let revision = current.removed_navigations[0].table_revision;
    delete_table(&pool, DeleteTableRequest {
        expected_removed_navigations: current.removed_navigations, ..request
    }, false).await.unwrap();
    let surviving: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY id",
    ).bind(nav.table_definition_id).fetch_all(&pool).await.unwrap();
    assert_eq!(surviving.len(), 3);
    assert!(columns.iter().all(|(id, _)| surviving.contains(id)));
    assert!(surviving.contains(&sibling.column_id));
    let after: (String, String) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}", "{}" FROM "{profile}".customers"#, columns[0].1, columns[1].1,
    ))).fetch_one(&pool).await.unwrap();
    assert_eq!(after, ("Anna".into(), "saved".into()));
    assert!(deletion_plan(&pool, &profile, "customers").await.table_revision > revision);
}

#[tokio::test]
#[parallel(db)]
async fn deleting_a_reader_cannot_cascade_into_a_reverse_navigation_consumer() {
    let pool = setup_isolated_db().await;
    let profile = format!("reverse_{}", Uuid::new_v4().simple());
    outgoing_link_fixture(&pool, &profile).await;
    let before = deletion_plan(&pool, &profile, "orders").await;
    let nav = before.removed_navigations[0].clone();
    sqlx::query("CREATE TABLE saved_navigation (column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE)")
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO saved_navigation VALUES ($1)").bind(nav.column_id).execute(&pool).await.unwrap();
    let after = deletion_plan(&pool, &profile, "orders").await;
    assert!(after.blockers.iter().any(|blocker| blocker.message.contains(&nav.column_name)));
    assert!(after.removed_navigations.is_empty());
    assert_eq!(delete_table(&pool, DeleteTableRequest {
        profile_name: profile.clone(), table_name: "orders".into(), expected_table_revision: before.table_revision,
        expected_removed_navigations: before.removed_navigations,
    }, false).await.unwrap_err().code(), Code::FailedPrecondition);
    let saved: i64 = sqlx::query_scalar("SELECT column_id FROM saved_navigation").fetch_one(&pool).await.unwrap();
    assert_eq!(saved, nav.column_id);
    assert_eq!(deletion_plan(&pool, &profile, "quotes").await.removed_navigations.len(), 1);
}

#[tokio::test]
#[parallel(db)]
async fn recorded_ledger_contributions_protect_both_empty_endpoints() {
    use common::proto::kompress::table_definition::TableDeletionBlockerKind;
    let pool = setup_isolated_db().await;
    let profile = format!("ledger_{}", Uuid::new_v4().simple());
    outgoing_link_fixture(&pool, &profile).await;
    let plan = deletion_plan(&pool, &profile, "orders").await;
    let nav = &plan.removed_navigations[0];
    // Isolate retained posting activity from the ordinary row and audit guards.
    sqlx::query(
        "INSERT INTO boolean_ledger_contributions
             (source_table_definition_id, source_row_id, posting_column_id, effect_index,
              target_table_definition_id, target_row_id, target_physical_column, value)
         VALUES ($1, 1, $2, 0, $3, 1, 'flag', TRUE)",
    ).bind(nav.link_table_definition_id).bind(nav.link_column_id).bind(nav.table_definition_id)
        .execute(&pool).await.unwrap();
    for table in ["orders", "customers"] {
        let current = deletion_plan(&pool, &profile, table).await;
        assert!(current.blockers.iter().any(|b| b.kind() == TableDeletionBlockerKind::RowHistory));
    }
    let error = delete_table(&pool, DeleteTableRequest {
        profile_name: profile, table_name: "orders".into(), expected_table_revision: plan.table_revision,
        expected_removed_navigations: plan.removed_navigations,
    }, false).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM boolean_ledger_contributions")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(count, 1);
}
