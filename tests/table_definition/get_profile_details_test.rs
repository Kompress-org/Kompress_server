use crate::common::setup_isolated_db;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, PostTableDefinitionRequest,
};
use common::proto::komp_ac::table_script::PostTableScriptRequest;
use server::table_definition::handlers::get_profile_details::get_profile_details;
use server::table_definition::handlers::post_table_definition;
use server::table_script::handlers::post_table_script::post_table_script;
use sqlx::PgPool;
use std::time::{SystemTime, UNIX_EPOCH};
use tonic::{Code, Request};

fn unique_profile_name(prefix: &str) -> String {
    format!(
        "{}_{}",
        prefix,
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after unix epoch")
            .as_nanos()
    )
}

async fn create_empty_profile(pool: &PgPool, profile_name: &str) {
    let mut tx = pool.begin().await.expect("failed to start profile transaction");
    let schema_id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO schemas (name) VALUES ($1) RETURNING id",
    )
        .bind(profile_name)
        .fetch_one(&mut *tx)
        .await
        .expect("failed to create empty test profile");
    server::accounting::provision_journal_system_table(&mut tx, schema_id, profile_name)
        .await
        .expect("failed to provision journal system table");
    tx.commit().await.expect("failed to commit test profile");
}

async fn create_table(pool: &PgPool, profile_name: &str, table_name: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            base_currency: String::new(),
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            columns: vec![
                ColumnDefinition {
                    rounding: 0,
                    recompute_on_dependency_change: false,
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                },
                ColumnDefinition {
                    rounding: 0,
                    recompute_on_dependency_change: false,
                    name: "computed".to_string(),
                    field_type: "text".to_string(),
                },
            ],
            indexes: vec!["name".to_string()],
            links: vec![],
            row_display_column: "name".to_string(),
        },
    )
    .await
    .expect("failed to create test table");

    sqlx::query_scalar!(
        r#"
        SELECT td.id
        FROM table_definitions td
        JOIN schemas s ON td.schema_id = s.id
        WHERE s.name = $1 AND td.table_name = $2
        "#,
        profile_name,
        table_name
    )
    .fetch_one(pool)
    .await
    .expect("failed to fetch created table id")
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_returns_tables_and_scripts() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("profile_details");
    let table_id = create_table(&pool, &profile_name, "customers").await;

    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: "computed".to_string(),
            script: r#"(steel_get_column "customers" "name")"#.to_string(),
            description: "Computed value".to_string(),
        },
    )
    .await
    .expect("failed to create script");

    let response = get_profile_details(
        &pool,
        Request::new(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("expected successful profile details response")
    .into_inner();

    assert_eq!(response.profile_name, profile_name);
    assert_eq!(response.tables.len(), 2);

    let table = response
        .tables
        .iter()
        .find(|table| table.name == "customers")
        .expect("customers table must be present");
    assert_eq!(table.name, "customers");
    assert_eq!(table.id, table_id);
    assert_eq!(table.columns.len(), 2);
    assert_eq!(table.columns[0].name, "name");
    assert_eq!(table.columns[1].name, "computed");
    assert_eq!(table.row_display_column, "name");
    assert_eq!(table.scripts.len(), 1);
    assert_eq!(table.scripts[0].target_column, "computed");
    assert_eq!(table.scripts[0].description, "Computed value");
    assert!(!table.scripts[0].script.is_empty());

    let journal_table = response
        .tables
        .iter()
        .find(|table| table.name == "journal_entries")
        .expect("journal system table must be present");
    assert_eq!(journal_table.table_kind, "system");
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_describes_generated_phone_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("phone_column_behavior");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            base_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: "contacts".to_string(),
            columns: vec![ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "work_phone".to_string(),
                field_type: "phone".to_string(),
            }],
            indexes: vec![],
            links: vec![],
            row_display_column: "work_phone".to_string(),
        },
    )
    .await
    .expect("failed to create phone table");

    let response = get_profile_details(
        &pool,
        Request::new(GetProfileDetailsRequest { profile_name }),
    )
    .await
    .expect("expected successful profile details response")
    .into_inner();
    let table = &response.tables[0];

    let phone = &table.column_behaviors["work_phone"];
    assert!(!phone.generated);
    assert!(!phone.read_only);
    assert!(phone.generated_from.is_empty());

    let extension = &table.column_behaviors["work_phone_ext"];
    assert!(extension.generated);
    assert!(!extension.read_only);
    assert_eq!(extension.generated_from, "work_phone");

    for name in [
        "work_phone_type",
        "work_phone_country",
        "work_phone_calling_code",
    ] {
        let behavior = &table.column_behaviors[name];
        assert!(behavior.generated);
        assert!(behavior.read_only);
        assert_eq!(behavior.generated_from, "work_phone");
    }
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_describes_generated_iban_columns() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("iban_column_behavior");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            base_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: "bank_accounts".to_string(),
            columns: vec![ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "account".to_string(),
                field_type: "iban".to_string(),
            }],
            indexes: vec![],
            links: vec![],
            row_display_column: "account".to_string(),
        },
    )
    .await
    .expect("failed to create IBAN table");

    let response = get_profile_details(
        &pool,
        Request::new(GetProfileDetailsRequest { profile_name }),
    )
    .await
    .expect("expected successful profile details response")
    .into_inner();
    let table = &response.tables[0];

    let iban = &table.column_behaviors["account"];
    assert!(!iban.generated);
    assert!(!iban.read_only);
    assert!(iban.generated_from.is_empty());

    for name in [
        "account_country",
        "account_bban",
        "account_bank_identifier",
        "account_branch_identifier",
    ] {
        let behavior = &table.column_behaviors[name];
        assert!(behavior.generated);
        assert!(behavior.read_only);
        assert_eq!(behavior.generated_from, "account");
    }
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_returns_empty_tables_for_existing_profile() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("empty_profile");
    create_empty_profile(&pool, &profile_name).await;

    let response = get_profile_details(
        &pool,
        Request::new(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("expected successful profile details response")
    .into_inner();

    assert_eq!(response.profile_name, profile_name);
    assert_eq!(response.tables.len(), 1);
    assert_eq!(response.tables[0].name, "journal_entries");
    assert_eq!(response.tables[0].table_kind, "system");
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_rejects_missing_profile() {
    let pool = setup_isolated_db().await;

    let err = get_profile_details(
        &pool,
        Request::new(GetProfileDetailsRequest {
            profile_name: "missing_profile".to_string(),
        }),
    )
    .await
    .expect_err("expected missing profile to fail");

    assert_eq!(err.code(), Code::NotFound);
    assert!(err.message().contains("missing_profile"));
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_rejects_blank_profile_name() {
    let pool = setup_isolated_db().await;

    let err = get_profile_details(
        &pool,
        Request::new(GetProfileDetailsRequest {
            profile_name: "   ".to_string(),
        }),
    )
    .await
    .expect_err("expected blank profile to fail");

    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "profile_name cannot have leading or trailing whitespace"
    );
}

#[tokio::test]
#[parallel(db)]
async fn get_profile_details_fails_on_corrupted_columns_metadata() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("broken_profile");
    let table_id = create_table(&pool, &profile_name, "broken_table").await;

    sqlx::query!(
        "UPDATE table_definitions SET columns = $1 WHERE id = $2",
        serde_json::json!({"unexpected": true}),
        table_id
    )
    .execute(&pool)
    .await
    .expect("failed to corrupt columns metadata");

    let err = get_profile_details(
        &pool,
        Request::new(GetProfileDetailsRequest { profile_name }),
    )
    .await
    .expect_err("expected corrupted metadata to fail");

    assert_eq!(err.code(), Code::Internal);
    assert!(err.message().contains("broken_table"));
}
