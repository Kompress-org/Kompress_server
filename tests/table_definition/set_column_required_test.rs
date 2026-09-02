use crate::common::{setup_isolated_db, superadmin_request, unique_profile_name};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, PostTableDefinitionRequest,
    SetColumnRequiredRequest,
};
use common::proto::komp_ac::table_validation::FieldValidation;
use server::table_definition::{
    get_profile_details, post_table_definition, set_column_required,
};
use tonic::Code;

async fn create_table(pool: &sqlx::PgPool, profile_name: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.to_string(),
            table_name: "records".to_string(),
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "code".to_string(),
                    field_type: "text".to_string(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .expect("table should be created");

    sqlx::query_scalar::<_, i64>(
        r#"SELECT column_definition.id
           FROM table_definition_columns column_definition
           JOIN table_definitions definition
             ON definition.id = column_definition.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1
             AND definition.table_name = 'records'
             AND column_definition.display_name = 'code'"#,
    )
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .expect("column id should load")
}

#[tokio::test]
#[parallel(db)]
async fn required_can_change_on_a_populated_table_when_existing_values_are_present() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    let code_id = create_table(&pool, &profile_name).await;

    let insert = format!(
        r#"INSERT INTO "{profile_name}"."records" ("2") VALUES ('First')"#
    );
    sqlx::query(sqlx::AssertSqlSafe(insert))
        .execute(&pool)
        .await
        .expect("a row without a code should be stored");

    let missing = set_column_required(
        &pool,
        SetColumnRequiredRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            column_id: code_id,
            required: true,
            expected_row_version: 1,
        },
    )
    .await
    .expect_err("an existing empty value should prevent enabling required");
    assert_eq!(missing.code(), Code::FailedPrecondition);

    let fill = format!(
        r#"UPDATE "{profile_name}"."records" SET "1" = 'C-1' WHERE deleted = FALSE"#
    );
    sqlx::query(sqlx::AssertSqlSafe(fill))
        .execute(&pool)
        .await
        .expect("the missing value should be fillable");

    let enabled = set_column_required(
        &pool,
        SetColumnRequiredRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            column_id: code_id,
            required: true,
            expected_row_version: 1,
        },
    )
    .await
    .expect("required should be enabled after existing values are present");
    assert!(enabled.required);
    assert_eq!(enabled.row_version, 2);

    let details = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("updated table details should load")
    .into_inner();
    let code = details
        .tables
        .iter()
        .find(|table| table.name == "records")
        .and_then(|table| table.columns.iter().find(|column| column.name == "code"))
        .expect("code column should be present");
    assert!(code.required);

    let validation_json = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT config FROM table_validation_rules WHERE table_def_id = (SELECT id FROM table_definitions WHERE table_name = 'records' AND schema_id = (SELECT id FROM schemas WHERE name = $1)) AND data_key = '1'",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("validation metadata should load");
    let validation: FieldValidation =
        serde_json::from_value(validation_json).expect("validation metadata should parse");
    assert!(validation.required);

    let active_missing = format!(
        r#"UPDATE "{profile_name}"."records" SET "1" = NULL WHERE deleted = FALSE"#
    );
    sqlx::query(sqlx::AssertSqlSafe(active_missing))
        .execute(&pool)
        .await
        .expect_err("an active row should satisfy the database required constraint");

    let deleted_missing = format!(
        r#"UPDATE "{profile_name}"."records" SET deleted = TRUE, "1" = NULL WHERE deleted = FALSE"#
    );
    sqlx::query(sqlx::AssertSqlSafe(deleted_missing))
        .execute(&pool)
        .await
        .expect("a deleted row should be exempt from the database required constraint");

    let disabled = set_column_required(
        &pool,
        SetColumnRequiredRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            column_id: code_id,
            required: false,
            expected_row_version: 2,
        },
    )
    .await
    .expect("required should be removable from a populated table");
    assert!(!disabled.required);
    assert_eq!(disabled.row_version, 3);

    let stale = set_column_required(
        &pool,
        SetColumnRequiredRequest {
            profile_name,
            table_name: "records".to_string(),
            column_id: code_id,
            required: true,
            expected_row_version: 2,
        },
    )
    .await
    .expect_err("a stale required edit should be refused");
    assert_eq!(stale.code(), Code::FailedPrecondition);
}

#[tokio::test]
#[parallel(db)]
async fn required_account_balance_side_can_be_disabled_when_its_constraint_is_missing() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "balances".to_string(),
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            columns: vec![ColumnDefinition {
                name: "side".to_string(),
                field_type: "account_balance_side".to_string(),
                required: true,
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("table should be created");

    let (column_id, physical_name) = sqlx::query_as::<_, (i64, String)>(
        r#"SELECT column_definition.id, column_definition.physical_name
           FROM table_definition_columns column_definition
           JOIN table_definitions definition
             ON definition.id = column_definition.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1
             AND definition.table_name = 'balances'
             AND column_definition.display_name = 'side'"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("column should load");
    let drop_constraint = format!(
        r#"ALTER TABLE "{profile_name}"."balances" DROP CONSTRAINT "required_{physical_name}""#,
    );
    sqlx::query(sqlx::AssertSqlSafe(drop_constraint))
        .execute(&pool)
        .await
        .expect("test should reproduce the missing constraint state");

    let disabled = set_column_required(
        &pool,
        SetColumnRequiredRequest {
            profile_name: profile_name.clone(),
            table_name: "balances".to_string(),
            column_id,
            required: false,
            expected_row_version: 1,
        },
    )
    .await
    .expect("missing required constraint should already satisfy disabling it");
    assert!(!disabled.required);
    assert_eq!(disabled.row_version, 2);

    let details = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("updated table details should load")
    .into_inner();
    let side = details
        .tables
        .iter()
        .find(|table| table.name == "balances")
        .and_then(|table| table.columns.iter().find(|column| column.name == "side"))
        .expect("balance-side column should be present");
    assert!(!side.required);

    let validation_json = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT config FROM table_validation_rules WHERE table_def_id = (SELECT id FROM table_definitions WHERE table_name = 'balances' AND schema_id = (SELECT id FROM schemas WHERE name = $1)) AND data_key = $2",
    )
    .bind(&profile_name)
    .bind(&physical_name)
    .fetch_one(&pool)
    .await
    .expect("validation metadata should load");
    let validation: FieldValidation =
        serde_json::from_value(validation_json).expect("validation metadata should parse");
    assert!(!validation.required);
    assert!(validation.allowed_values.expect("balance-side options should remain").allow_empty);
}
