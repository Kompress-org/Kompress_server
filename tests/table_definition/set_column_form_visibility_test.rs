use crate::common::{setup_isolated_db, superadmin_request, unique_profile_name};
use common::proto::kompress::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, PostTableDefinitionRequest,
    SetColumnFormVisibilityRequest,
};
use server::db::DatabaseContext;
use server::table_definition::{
    get_profile_details, post_table_definition, set_column_form_visibility,
};
use tonic::Code;

async fn create_table(pool: &DatabaseContext, profile_name: &str) -> (i64, i64, i64) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.to_string(),
            table_name: "records".to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                    required: false,
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "required_value".to_string(),
                    field_type: "text".to_string(),
                    required: true,
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "obsolete".to_string(),
                    field_type: "text".to_string(),
                    required: false,
                    ..Default::default()
                },
            ],
            unique_groups: Vec::new(),
            indexes: Vec::new(),
            row_display_columns: vec!["name".to_string()],
        },
    )
    .await
    .expect("table should be created");

    let rows = sqlx::query_as::<_, (i64, String)>(
        r#"SELECT column_definition.id, column_definition.display_name
           FROM table_definition_columns column_definition
           JOIN table_definitions definition
             ON definition.id = column_definition.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = 'records'
           ORDER BY column_definition.ordinal"#,
    )
    .bind(profile_name)
    .fetch_all(pool)
    .await
    .expect("column ids should be readable");
    let id = |name: &str| {
        rows.iter()
            .find(|(_, display_name)| display_name == name)
            .map(|(id, _)| *id)
            .expect("column should exist")
    };
    (id("name"), id("required_value"), id("obsolete"))
}

#[tokio::test]
#[parallel(db)]
async fn visibility_is_versioned_and_reported_without_removing_the_column() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    let (_, _, obsolete_id) = create_table(&pool, &profile_name).await;

    let hidden = set_column_form_visibility(
        &pool,
        SetColumnFormVisibilityRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            column_id: obsolete_id,
            hidden_from_forms: true,
            expected_table_revision: 1,
        },
    )
    .await
    .expect("optional column should be hideable");
    assert_eq!(hidden.table_revision, 2);
    assert!(hidden.hidden_from_forms);

    let details = get_profile_details(
        &pool,
        superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .expect("table details should remain readable")
    .into_inner();
    let table = details
        .tables
        .iter()
        .find(|table| table.name == "records")
        .expect("table should be present");
    assert!(table.columns.iter().any(|column| column.name == "obsolete"));
    assert!(table.column_behaviors["obsolete"].hidden_from_forms);

    let stale = set_column_form_visibility(
        &pool,
        SetColumnFormVisibilityRequest {
            profile_name,
            table_name: "records".to_string(),
            column_id: obsolete_id,
            hidden_from_forms: false,
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("stale visibility edit should be refused");
    assert_eq!(stale.code(), Code::FailedPrecondition);
}

#[tokio::test]
#[parallel(db)]
async fn row_identity_and_required_columns_cannot_be_hidden() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    let (name_id, required_id, _) = create_table(&pool, &profile_name).await;

    let row_identity = set_column_form_visibility(
        &pool,
        SetColumnFormVisibilityRequest {
            profile_name: profile_name.clone(),
            table_name: "records".to_string(),
            column_id: name_id,
            hidden_from_forms: true,
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("row display column should not be hideable");
    assert_eq!(row_identity.code(), Code::FailedPrecondition);

    let required = set_column_form_visibility(
        &pool,
        SetColumnFormVisibilityRequest {
            profile_name,
            table_name: "records".to_string(),
            column_id: required_id,
            hidden_from_forms: true,
            expected_table_revision: 1,
        },
    )
    .await
    .expect_err("required column should not be hideable");
    assert_eq!(required.code(), Code::FailedPrecondition);
}
