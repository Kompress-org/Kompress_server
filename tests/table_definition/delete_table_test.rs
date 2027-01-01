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
        crate::common::reviewed_deletion(&pool, &profile_name, "chart_of_accounts", false).await,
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
        crate::common::reviewed_deletion(&pool, &profile_name, "chart_of_accounts", false).await,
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
        crate::common::reviewed_deletion(&pool, &profile_name, "chart_of_accounts", false).await,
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
            crate::common::reviewed_deletion(&pool, &profile_name, table_name, false).await,
            false,
        )
        .await
        .expect("empty accounting dependency deletion should succeed");
    }

    delete_table(
        &pool,
        crate::common::reviewed_deletion(&pool, &profile_name, "chart_of_accounts", false).await,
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
    deletion_plan_for(pool, profile, table, false).await
}

async fn deletion_plan_for(
    pool: &DatabaseContext, profile: &str, table: &str, allow_profile_deletion: bool,
) -> common::proto::kompress::table_definition::TableDeletionPlan {
    server::table_definition::get_table_deletion_plan(
        pool,
        common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
        },
        allow_profile_deletion,
    ).await.expect("deletion plan should load")
}

/// What the client sends once the person confirms the plan they see.
fn confirm(plan: &common::proto::kompress::table_definition::TableDeletionPlan, profile: &str) -> DeleteTableRequest {
    use common::domain::{Reviewed, TableId};
    Reviewed::<TableId>::try_from(plan).unwrap().delete_request(profile.to_string(), "goods".to_string())
}

async fn create_notes(pool: &DatabaseContext, profile: &str) {
    post_table_definition(pool, PostTableDefinitionRequest {
        profile_name: profile.to_string(),
        table_name: "notes".to_string(),
        columns: vec![ColumnDefinition { name: "Text".into(), field_type: "text".into(), ..Default::default() }],
        ..Default::default()
    }).await.expect("a second table should be created");
}

async fn profile_exists(pool: &DatabaseContext, profile: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
        .bind(profile).fetch_one(pool).await.unwrap()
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
    delete_table(&pool, confirm(&plan, &profile), false).await.expect("owned logic should be removed with the table");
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
    let error = delete_table(&pool, confirm(&plan, &profile), false).await.unwrap_err();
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
    sqlx::query("INSERT INTO record_version_hooks (table_id, schema_id, revision, manual, buttons, script, bindings)
        SELECT id, schema_id, 1, TRUE, '{}', '1', '{}'::jsonb FROM table_definitions WHERE id = $1")
        .bind(id).execute(&pool).await.unwrap();
    for (change, sql) in [
        ("definition", "UPDATE table_definitions SET row_revision = row_revision + 1 WHERE id = $1"),
        // The description and the table revision stay, so the page looks the same.
        ("script", "UPDATE table_scripts SET script = '2' WHERE table_definitions_id = $1"),
        ("enforcement", "UPDATE table_scripts SET enforcement = 'overridable' WHERE table_definitions_id = $1"),
        ("rule", "UPDATE table_validation_rules SET config = '{\"required\": true}' WHERE table_def_id = $1"),
        ("rule removed", "DELETE FROM table_validation_rules WHERE table_def_id = $1"),
        ("version policy", "UPDATE record_version_hooks SET script = '2', revision = revision + 1 WHERE table_id = $1"),
        ("script removed", "DELETE FROM table_scripts WHERE table_definitions_id = $1"),
    ] {
        let plan = deletion_plan(&pool, &profile, "goods").await;
        assert_eq!(deletion_plan(&pool, &profile, "goods").await, plan, "an unchanged table keeps its plan");
        sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id).execute(&pool).await.unwrap();
        let error = delete_table(&pool, confirm(&plan, &profile), false).await.expect_err(change);
        assert_eq!(error.code(), Code::FailedPrecondition, "{change}");
        assert!(error.message().contains("changed"), "{change}: {}", error.message());
        assert_ne!(deletion_plan(&pool, &profile, "goods").await.review_token, plan.review_token, "{change}");
    }
    let plan = deletion_plan(&pool, &profile, "goods").await;
    delete_table(&pool, confirm(&plan, &profile), false).await.expect("the reviewed state can be deleted");
}

#[tokio::test]
#[parallel(db)]
async fn a_script_added_after_the_review_is_not_deleted_with_the_table() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_added_{}", Uuid::new_v4().simple());
    let id = create_deletion_fixture(&pool, &profile).await;
    sqlx::query("DELETE FROM table_scripts WHERE table_definitions_id = $1").bind(id).execute(&pool).await.unwrap();
    let revision = "SELECT row_revision FROM table_definitions WHERE id = $1";
    let before: i64 = sqlx::query_scalar(revision).bind(id).fetch_one(&pool).await.unwrap();
    let plan = deletion_plan(&pool, &profile, "goods").await;
    server::table_script::post_table_script(&pool, common::proto::kompress::table_script::PostTableScriptRequest {
        table_definition_id: id,
        target_column: "Price".into(),
        script: "(decimal \"1\")".into(),
        enforcement: common::proto::kompress::table_script::ScriptEnforcement::Strict.into(),
        ..Default::default()
    }).await.unwrap();
    let after: i64 = sqlx::query_scalar(revision).bind(id).fetch_one(&pool).await.unwrap();
    assert_eq!(after, before, "the table revision alone cannot tell");
    let error = delete_table(&pool, confirm(&plan, &profile), false).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM table_scripts WHERE table_definitions_id = $1")
        .bind(id).fetch_one(&pool).await.unwrap();
    assert_eq!(kept, 1);
}

#[tokio::test]
#[parallel(db)]
async fn a_recreated_table_is_not_deleted_by_the_plan_of_the_old_one() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_recreated_{}", Uuid::new_v4().simple());
    let first = create_deletion_fixture(&pool, &profile).await;
    let plan = deletion_plan(&pool, &profile, "goods").await;
    assert_eq!(plan.table_id, first);
    delete_table(&pool, confirm(&plan, &profile), false).await.unwrap();
    let second = create_deletion_fixture(&pool, &profile).await;
    assert_ne!(second, first);
    let error = delete_table(&pool, confirm(&plan, &profile), false).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("changed"), "{}", error.message());
    // The new id alone does not make the old review valid either.
    let mut renamed = confirm(&plan, &profile);
    renamed.table_id = second;
    assert_eq!(delete_table(&pool, renamed, false).await.unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(deletion_plan(&pool, &profile, "goods").await.table_id, second);
}

#[tokio::test]
#[parallel(db)]
async fn a_deletion_that_became_the_last_of_its_profile_is_reviewed_again() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_last_{}", Uuid::new_v4().simple());
    create_deletion_fixture(&pool, &profile).await;
    create_notes(&pool, &profile).await;
    let plan = deletion_plan_for(&pool, &profile, "goods", true).await;
    assert!(!plan.deletes_profile);
    let other = crate::common::reviewed_deletion(&pool, &profile, "notes", true).await;
    delete_table(&pool, other, true).await.unwrap();
    let error = delete_table(&pool, confirm(&plan, &profile), true).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(profile_exists(&pool, &profile).await);
    assert!(deletion_plan_for(&pool, &profile, "goods", true).await.deletes_profile);
}

#[tokio::test]
#[parallel(db)]
async fn only_who_may_delete_profiles_loses_the_profile_with_its_last_table() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_roles_{}", Uuid::new_v4().simple());
    let id = create_deletion_fixture(&pool, &profile).await;
    let table_only = deletion_plan_for(&pool, &profile, "goods", false).await;
    let whole_profile = deletion_plan_for(&pool, &profile, "goods", true).await;
    assert!(!table_only.deletes_profile);
    assert!(whole_profile.deletes_profile);
    assert_ne!(table_only.review_token, whole_profile.review_token);
    // A review that did not show the profile cannot take it, nor the other way round.
    for (plan, allowed) in [(&table_only, true), (&whole_profile, false)] {
        let error = delete_table(&pool, confirm(plan, &profile), allowed).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert!(error.message().contains("changed"), "{}", error.message());
    }
    assert_eq!(deletion_plan(&pool, &profile, "goods").await.table_id, id);
    delete_table(&pool, confirm(&table_only, &profile), false).await.unwrap();
    assert!(profile_exists(&pool, &profile).await);

    create_deletion_fixture(&pool, &profile).await;
    let plan = deletion_plan_for(&pool, &profile, "goods", true).await;
    assert!(plan.deletes_profile);
    delete_table(&pool, confirm(&plan, &profile), true).await.unwrap();
    assert!(!profile_exists(&pool, &profile).await);
}

#[tokio::test]
#[parallel(db)]
async fn a_table_added_after_the_review_keeps_the_profile() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_sibling_{}", Uuid::new_v4().simple());
    create_deletion_fixture(&pool, &profile).await;
    let whole_profile = deletion_plan_for(&pool, &profile, "goods", true).await;
    let table_only = deletion_plan_for(&pool, &profile, "goods", false).await;
    create_notes(&pool, &profile).await;
    let error = delete_table(&pool, confirm(&whole_profile, &profile), true).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(!deletion_plan_for(&pool, &profile, "goods", true).await.deletes_profile);
    // The other table changes nothing for somebody whose deletion never takes the profile.
    assert_eq!(deletion_plan_for(&pool, &profile, "goods", false).await, table_only);
    delete_table(&pool, confirm(&table_only, &profile), false).await.unwrap();
    assert!(profile_exists(&pool, &profile).await);
    assert!(!deletion_plan_for(&pool, &profile, "notes", false).await.review_token.is_empty());
}

#[tokio::test]
#[parallel(db)]
async fn a_profile_deletion_waits_for_a_table_being_created_and_then_refuses() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_creating_{}", Uuid::new_v4().simple());
    create_deletion_fixture(&pool, &profile).await;
    let plan = deletion_plan_for(&pool, &profile, "goods", true).await;
    assert!(plan.deletes_profile);
    let mut creation = pool.begin().await.unwrap();
    let creator: i32 = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *creation).await.unwrap();
    sqlx::query("SELECT id FROM schemas WHERE name = $1 FOR UPDATE").bind(&profile).execute(&mut *creation).await.unwrap();
    sqlx::query("INSERT INTO table_definitions (schema_id, table_name, columns, indexes)
        SELECT id, 'notes', '[]'::jsonb, '[]'::jsonb FROM schemas WHERE name = $1")
        .bind(&profile).execute(&mut *creation).await.unwrap();
    let deletion = tokio::spawn({
        let (pool, request) = (pool.clone(), confirm(&plan, &profile));
        async move { delete_table(&pool, request, true).await }
    });
    wait_until_blocked_by(&pool, creator).await;
    creation.commit().await.unwrap();
    let error = deletion.await.unwrap().unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition, "{}", error.message());
    assert!(profile_exists(&pool, &profile).await);
}

#[tokio::test]
#[parallel(db)]
async fn a_neighbour_that_disappears_during_the_deletion_does_not_take_the_profile() {
    let pool = setup_isolated_db().await;
    for reviewed_alone in [true, false] {
        let profile = format!("delete_neighbour_{}", Uuid::new_v4().simple());
        create_deletion_fixture(&pool, &profile).await;
        let alone = deletion_plan_for(&pool, &profile, "goods", true).await;
        create_notes(&pool, &profile).await;
        let accompanied = deletion_plan_for(&pool, &profile, "goods", true).await;
        assert_eq!((alone.deletes_profile, accompanied.deletes_profile), (true, false));
        // The deletion stops at the table itself, when it has already decided
        // whether it needs the profile.
        let mut reader = pool.begin().await.unwrap();
        let reading: i32 = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *reader).await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(r#"LOCK TABLE "{profile}"."goods" IN ACCESS SHARE MODE"#)))
            .execute(&mut *reader).await.unwrap();
        let deletion = tokio::spawn({
            let (pool, request) = (pool.clone(), confirm(if reviewed_alone { &alone } else { &accompanied }, &profile));
            async move { delete_table(&pool, request, true).await }
        });
        wait_until_blocked_by(&pool, reading).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(r#"DROP TABLE "{profile}"."notes""#))).execute(&pool).await.unwrap();
        sqlx::query("DELETE FROM table_definitions d USING schemas s WHERE s.id = d.schema_id AND s.name = $1 AND d.table_name = 'notes'")
            .bind(&profile).execute(&pool).await.unwrap();
        reader.commit().await.unwrap();
        let result = deletion.await.unwrap();
        assert!(profile_exists(&pool, &profile).await);
        if reviewed_alone {
            // Nobody locked the profile, so the review that showed it is out of date.
            assert_eq!(result.unwrap_err().code(), Code::FailedPrecondition);
            assert!(deletion_plan_for(&pool, &profile, "goods", true).await.deletes_profile);
        } else {
            result.expect("only the reviewed table goes");
        }
    }
}

#[tokio::test]
#[parallel(db)]
async fn the_last_global_table_leaves_the_shared_area() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_global_{}", Uuid::new_v4().simple());
    create_notes(&pool, &profile).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: "goods".to_string(),
        columns: vec![ColumnDefinition { name: "Text".into(), field_type: "text".into(), ..Default::default() }],
        global: true,
        ..Default::default()
    }).await.unwrap();
    let global_tables: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM table_definitions d JOIN schemas s ON s.id = d.schema_id WHERE s.name = 'global'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(global_tables, 1);
    for reached_through in [profile.as_str(), "global"] {
        let plan = deletion_plan_for(&pool, reached_through, "goods", true).await;
        assert!(!plan.deletes_profile, "{reached_through}");
        // The role changes nothing where no profile can go.
        assert_eq!(plan, deletion_plan_for(&pool, reached_through, "goods", false).await);
    }
    let plan = deletion_plan_for(&pool, &profile, "goods", true).await;
    delete_table(&pool, confirm(&plan, &profile), true).await.unwrap();
    assert!(profile_exists(&pool, "global").await);
    assert!(profile_exists(&pool, &profile).await);
    let area: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'global')")
        .fetch_one(&pool).await.unwrap();
    assert!(area);
}

#[tokio::test]
#[parallel(db)]
async fn the_plan_follows_the_role_that_asks_for_it() {
    use common::proto::kompress::table_definition::table_definition_server::TableDefinition;
    use common::proto::kompress::table_definition::GetTableDeletionPlanRequest;
    use server::auth::rbac;
    let pool = setup_isolated_db().await;
    let _ = rbac::init_rbac(&pool).await;
    let profile = format!("delete_rpc_{}", Uuid::new_v4().simple());
    create_deletion_fixture(&pool, &profile).await;
    let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
    let as_role = |role: &str| {
        let mut request = crate::common::superadmin_request(GetTableDeletionPlanRequest {
            profile_name: profile.clone(), table_name: "goods".into(),
        });
        request.extensions_mut().get_mut::<server::auth::middleware::AuthenticatedUser>().unwrap().role = role.to_string();
        request
    };
    let admin = service.get_table_deletion_plan(as_role(rbac::ADMIN)).await.unwrap().into_inner();
    let superadmin = service.get_table_deletion_plan(as_role(rbac::SUPERADMIN)).await.unwrap().into_inner();
    assert!(!admin.deletes_profile);
    assert!(superadmin.deletes_profile);
    let error = service.delete_table(crate::common::superadmin_request(confirm(&admin, &profile))).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(profile_exists(&pool, &profile).await);
    service.delete_table(crate::common::superadmin_request(confirm(&superadmin, &profile))).await.unwrap();
    assert!(!profile_exists(&pool, &profile).await);
}

#[tokio::test]
#[parallel(db)]
async fn the_plan_counts_version_policies_without_showing_them() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_policies_{}", Uuid::new_v4().simple());
    let id = create_deletion_fixture(&pool, &profile).await;
    let before = deletion_plan(&pool, &profile, "goods").await;
    assert_eq!(before.version_policy_count, 0);
    sqlx::query("INSERT INTO record_version_hooks (table_id, schema_id, revision, manual, buttons, script, bindings)
        SELECT id, schema_id, 1, TRUE, '{}', 'hidden rule', '{}'::jsonb FROM table_definitions WHERE id = $1")
        .bind(id).execute(&pool).await.unwrap();
    let plan = deletion_plan(&pool, &profile, "goods").await;
    assert_eq!(plan.version_policy_count, 1);
    assert_eq!((&plan.removals, &plan.blockers), (&before.removals, &before.blockers));
    assert!(!format!("{plan:?}").contains("hidden rule"));
    assert_eq!(delete_table(&pool, confirm(&before, &profile), false).await.unwrap_err().code(), Code::FailedPrecondition);
    delete_table(&pool, confirm(&plan, &profile), false).await.unwrap();
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM record_version_hooks WHERE table_id = $1")
        .bind(id).fetch_one(&pool).await.unwrap();
    assert_eq!(left, 0);
}

async fn wait_until_blocked_by(pool: &DatabaseContext, backend: i32) {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                            WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)))",
        ).bind(backend).fetch_one(pool).await.unwrap() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }).await.expect("the deletion should wait for the open transaction");
}

#[tokio::test]
#[parallel(db)]
async fn a_deletion_waits_for_an_open_edit_and_then_refuses() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_waiting_{}", Uuid::new_v4().simple());
    let id = create_deletion_fixture(&pool, &profile).await;
    let plan = deletion_plan(&pool, &profile, "goods").await;
    let mut edit = pool.begin().await.unwrap();
    let editor: i32 = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *edit).await.unwrap();
    sqlx::query("SELECT id FROM table_definitions WHERE id = $1 FOR UPDATE").bind(id).execute(&mut *edit).await.unwrap();
    sqlx::query("UPDATE table_scripts SET script = '3' WHERE table_definitions_id = $1")
        .bind(id).execute(&mut *edit).await.unwrap();
    let deletion = tokio::spawn({
        let (pool, request) = (pool.clone(), confirm(&plan, &profile));
        async move { delete_table(&pool, request, false).await }
    });
    wait_until_blocked_by(&pool, editor).await;
    edit.commit().await.unwrap();
    let error = deletion.await.unwrap().unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition, "{}", error.message());
    assert_eq!(deletion_plan(&pool, &profile, "goods").await.table_id, id);
}

#[tokio::test]
#[parallel(db)]
async fn a_deletion_names_the_table_and_the_review() {
    let pool = setup_isolated_db().await;
    let profile = format!("delete_unreviewed_{}", Uuid::new_v4().simple());
    create_deletion_fixture(&pool, &profile).await;
    let reviewed = confirm(&deletion_plan(&pool, &profile, "goods").await, &profile);
    for request in [
        DeleteTableRequest { table_id: 0, ..reviewed.clone() },
        DeleteTableRequest { review_token: String::new(), ..reviewed.clone() },
    ] {
        assert_eq!(delete_table(&pool, request, false).await.unwrap_err().code(), Code::InvalidArgument);
    }
    let altered = DeleteTableRequest { review_token: "0".repeat(64), ..reviewed };
    assert_eq!(delete_table(&pool, altered, false).await.unwrap_err().code(), Code::FailedPrecondition);
}
