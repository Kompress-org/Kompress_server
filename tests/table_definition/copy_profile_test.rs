use crate::common::{
    provision_accounting, setup_isolated_db, test_profile_name, unique_profile_name,
};
use common::proto::kompress::table_definition::{
    ColumnDefinition, CopyProfileRequest, MoneyRounding, PostTableDefinitionRequest,
};
use server::table_definition::{copy_profile, post_table_definition};
use sqlx::Row;

#[tokio::test]
#[parallel(db)]
async fn copying_an_accounting_table_copies_its_system_infrastructure() {
    let pool = setup_isolated_db().await;
    let source_profile = test_profile_name(&pool).await;
    let target_profile = unique_profile_name();
    let table_name = "accounting_rows";

    provision_accounting(&pool, &source_profile).await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".into(),
            global: false,
            profile_name: source_profile.clone(),
            table_name: table_name.to_string(),
            columns: vec![ColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: 0,
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                required: false,
                unique: false,
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: "EUR".to_string(),
            }],
            row_display_columns: vec!["name".to_string()],
            accounting_currency: "EUR".to_string(),
            ..Default::default()
        },
    )
    .await
    .expect("source accounting table must be created");

    copy_profile(
        &pool,
        CopyProfileRequest {
            source_profile_name: source_profile,
            target_profile_name: target_profile.clone(),
            table_names: vec!["chart_of_accounts".to_string(), table_name.to_string()],
        },
    )
    .await
    .expect("accounting table must be copied");

    let quantity_ledger_exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definitions definition
               JOIN schemas profile ON profile.id = definition.schema_id
               WHERE profile.name = $1
                 AND definition.table_name = 'quantity_ledger'
                 AND definition.table_kind <> 'dynamic'
           )"#,
    )
    .bind(&target_profile)
    .fetch_one(&pool)
    .await
    .expect("target profile metadata must be inspectable");
    assert!(
        quantity_ledger_exists,
        "new target profile must contain a quantity ledger"
    );

    let account_column_exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM information_schema.columns
               WHERE table_schema = $1
                 AND table_name = $2
                 AND column_name = 'account_id'
           )"#,
    )
    .bind(&target_profile)
    .bind(table_name)
    .fetch_one(&pool)
    .await
    .expect("copied columns must be inspectable");
    assert!(
        account_column_exists,
        "copied accounting table must contain account_id"
    );

    let account_foreign_key_target = sqlx::query(
        r#"SELECT target.table_schema, target.table_name
           FROM information_schema.table_constraints constraint_definition
           JOIN information_schema.key_column_usage source
             ON source.constraint_schema = constraint_definition.constraint_schema
            AND source.constraint_name = constraint_definition.constraint_name
           JOIN information_schema.constraint_column_usage target
             ON target.constraint_schema = constraint_definition.constraint_schema
            AND target.constraint_name = constraint_definition.constraint_name
           WHERE constraint_definition.constraint_type = 'FOREIGN KEY'
             AND constraint_definition.table_schema = $1
             AND constraint_definition.table_name = $2
             AND source.column_name = 'account_id'"#,
    )
    .bind(&target_profile)
    .bind(table_name)
    .fetch_one(&pool)
    .await
    .expect("copied account reference must have a foreign key");
    assert_eq!(
        account_foreign_key_target.get::<String, _>("table_schema"),
        "public"
    );
    assert_eq!(
        account_foreign_key_target.get::<String, _>("table_name"),
        "ledger_accounts"
    );

    let account_index_exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM pg_indexes
               WHERE schemaname = $1
                 AND tablename = $2
                 AND indexname = $3
           )"#,
    )
    .bind(&target_profile)
    .bind(table_name)
    .bind(format!("idx_{table_name}_account_id_fk"))
    .fetch_one(&pool)
    .await
    .expect("copied indexes must be inspectable");
    assert!(
        account_index_exists,
        "copied accounting table must have its account index"
    );

    let revision_trigger_exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM information_schema.triggers
               WHERE event_object_schema = $1
                 AND event_object_table = $2
                 AND trigger_name = 'bump_row_revision'
           )"#,
    )
    .bind(&target_profile)
    .bind(table_name)
    .fetch_one(&pool)
    .await
    .expect("copied triggers must be inspectable");
    assert!(
        revision_trigger_exists,
        "copied table must have its revision trigger"
    );

    let accounting_metadata = sqlx::query(
        r#"SELECT
               COUNT(DISTINCT accounting.table_definition_id)::BIGINT AS accounting_definitions,
               COUNT(DISTINCT profile_account.table_definition_id)::BIGINT AS account_definitions,
               COUNT(DISTINCT profile_account.account_column_id)::BIGINT AS account_columns
           FROM schemas profile
           LEFT JOIN table_definitions definition ON definition.schema_id = profile.id
           LEFT JOIN table_accounting_definitions accounting
             ON accounting.table_definition_id = definition.id
           LEFT JOIN profile_account_definitions profile_account
             ON profile_account.schema_id = profile.id
           WHERE profile.name = $1"#,
    )
    .bind(&target_profile)
    .fetch_one(&pool)
    .await
    .expect("copied accounting metadata must be inspectable");
    assert_eq!(
        accounting_metadata.get::<i64, _>("accounting_definitions"),
        1,
        "the copied ACCOUNTING definition must be recreated exactly once"
    );
    assert_eq!(
        accounting_metadata.get::<i64, _>("account_definitions"),
        1,
        "the target profile must have exactly one account catalogue binding"
    );
    assert_eq!(
        accounting_metadata.get::<i64, _>("account_columns"),
        1,
        "the target profile must have exactly one bound account column"
    );

    let bound_account_table = sqlx::query_scalar::<_, String>(
        r#"SELECT definition.table_name
           FROM profile_account_definitions profile_account
           JOIN schemas profile ON profile.id = profile_account.schema_id
           JOIN table_definitions definition
             ON definition.id = profile_account.table_definition_id
           JOIN table_definition_columns account_column
             ON account_column.id = profile_account.account_column_id
            AND account_column.table_definition_id = definition.id
           WHERE profile.name = $1"#,
    )
    .bind(&target_profile)
    .fetch_one(&pool)
    .await
    .expect("the copied account binding must point at a column in the copied account table");
    assert_eq!(bound_account_table, "chart_of_accounts");
}
