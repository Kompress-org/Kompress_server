// tests/tables_data/post/unique_column_test.rs
//! A unique column keeps two active rows from holding the same value. Empty
//! values and deleted rows do not count, and a duplicate names the column.
//! An existing column can become unique while its values are distinct, and
//! stops being unique only while no row holds a value for it.

use crate::common::{setup_isolated_db, unique_profile_name};
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, PostTableDefinitionRequest, SetColumnUniqueRequest,
    SetColumnUniqueResponse,
};
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::table_definition::{get_profile_details, post_table_definition, set_column_unique};
use server::tables_data::{delete_table_data, post_table_data, put_table_data};
use std::collections::HashMap;
use tokio::sync::mpsc;

const UNIQUE_ALIAS: &str = "ico";
const TABLE: &str = "partners";

fn column(name: &str, field_type: &str, unique: bool) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        unique,
        ..Default::default()
    }
}

fn definition(profile_name: &str, columns: Vec<ColumnDefinition>) -> PostTableDefinitionRequest {
    PostTableDefinitionRequest {
        profile_name: profile_name.to_string(),
        table_name: TABLE.to_string(),
        columns,
        ..Default::default()
    }
}

async fn partners() -> (DatabaseContext, String) {
    partners_with(true).await
}

async fn partners_with(unique: bool) -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    post_table_definition(
        &pool,
        definition(
            &profile_name,
            vec![column("name", "text", false), column(UNIQUE_ALIAS, "text", unique)],
        ),
    )
    .await
    .expect("a table with a text column must be created");
    (pool, profile_name)
}

async fn set_unique(
    pool: &DatabaseContext,
    profile_name: &str,
    unique: bool,
) -> Result<SetColumnUniqueResponse, tonic::Status> {
    let details = get_profile_details(
        pool,
        crate::common::superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.to_string(),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let partners = details.tables.iter().find(|table| table.name == TABLE).unwrap();
    set_column_unique(
        pool,
        SetColumnUniqueRequest {
            profile_name: profile_name.to_string(),
            table_name: TABLE.to_string(),
            column_id: partners.column_behaviors[UNIQUE_ALIAS].column_id,
            unique,
            expected_table_revision: partners.table_revision,
        },
    )
    .await
}

fn row(name: &str, ico: Option<&str>) -> HashMap<String, Value> {
    let text = |value: &str| Value {
        kind: Some(Kind::Text(value.to_string())),
    };
    let mut data = HashMap::from([("name".to_string(), text(name))]);
    if let Some(ico) = ico {
        data.insert(UNIQUE_ALIAS.to_string(), text(ico));
    }
    data
}

async fn insert(
    pool: &DatabaseContext,
    profile_name: &str,
    data: HashMap<String, Value>,
) -> Result<i64, tonic::Status> {
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: profile_name.to_string(),
            table_name: TABLE.to_string(),
            data: common::cell_input::value_writes(data),
        },
        &indexer_tx,
    )
    .await
    .map(|response| response.inserted_id)
}

fn assert_duplicate(error: tonic::Status) {
    assert_eq!(error.code(), tonic::Code::AlreadyExists, "{}", error.message());
    assert!(
        error.message().contains(UNIQUE_ALIAS),
        "the caller must be told which column holds the duplicate, got: {}",
        error.message()
    );
}

#[tokio::test]
#[parallel(db)]
async fn a_second_row_with_the_same_value_is_rejected() {
    let (pool, profile_name) = partners().await;
    insert(&pool, &profile_name, row("first", Some("123"))).await.unwrap();

    let error = insert(&pool, &profile_name, row("second", Some("123")))
        .await
        .expect_err("a duplicate value in a unique column must be rejected");
    assert_duplicate(error);
}

#[tokio::test]
#[parallel(db)]
async fn empty_values_do_not_collide() {
    let (pool, profile_name) = partners().await;
    insert(&pool, &profile_name, row("first", None)).await.unwrap();
    insert(&pool, &profile_name, row("second", None))
        .await
        .expect("rows without a value must not count as duplicates");
}

#[tokio::test]
#[parallel(db)]
async fn a_deleted_row_frees_its_value() {
    let (pool, profile_name) = partners().await;
    let first = insert(&pool, &profile_name, row("first", Some("123"))).await.unwrap();
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: TABLE.to_string(),
            record_id: first,
            expected_revision: 1,
        },
        &indexer_tx,
        None,
    )
    .await
    .unwrap();

    insert(&pool, &profile_name, row("second", Some("123")))
        .await
        .expect("a deleted row must not keep its value taken");
}

#[tokio::test]
#[parallel(db)]
async fn updating_a_row_to_a_taken_value_is_rejected() {
    let (pool, profile_name) = partners().await;
    insert(&pool, &profile_name, row("first", Some("123"))).await.unwrap();
    let second = insert(&pool, &profile_name, row("second", Some("456"))).await.unwrap();

    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let error = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: TABLE.to_string(),
            id: second,
            data: common::cell_input::value_writes(row("second", Some("123"))),
            expected_revision: 1,
        },
        &indexer_tx,
    )
    .await
    .expect_err("an update to a value another row holds must be rejected");
    assert_duplicate(error);
}

#[tokio::test]
#[parallel(db)]
async fn a_type_that_does_not_identify_rows_cannot_be_unique() {
    let pool = setup_isolated_db().await;
    let error = post_table_definition(
        &pool,
        definition(&unique_profile_name(), vec![column("done", "boolean", true)]),
    )
    .await
    .expect_err("a boolean column must not be unique");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
#[parallel(db)]
async fn a_unique_column_is_not_also_listed_as_an_index() {
    let pool = setup_isolated_db().await;
    let error = post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            indexes: vec![UNIQUE_ALIAS.to_string()],
            ..definition(&unique_profile_name(), vec![column(UNIQUE_ALIAS, "text", true)])
        },
    )
    .await
    .expect_err("a unique column already has its index");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
#[parallel(db)]
async fn a_column_with_shared_values_cannot_become_unique() {
    let (pool, profile_name) = partners_with(false).await;
    insert(&pool, &profile_name, row("first", Some("123"))).await.unwrap();
    insert(&pool, &profile_name, row("second", Some("123"))).await.unwrap();

    let error = set_unique(&pool, &profile_name, true)
        .await
        .expect_err("rows that already share a value must keep the column from becoming unique");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{}", error.message());
    assert!(error.message().contains(UNIQUE_ALIAS), "{}", error.message());
}

#[tokio::test]
#[parallel(db)]
async fn a_column_with_distinct_values_becomes_unique() {
    let (pool, profile_name) = partners_with(false).await;
    insert(&pool, &profile_name, row("first", Some("123"))).await.unwrap();

    let response = set_unique(&pool, &profile_name, true).await.unwrap();
    assert!(response.unique);

    let error = insert(&pool, &profile_name, row("second", Some("123")))
        .await
        .expect_err("a column made unique must reject a duplicate");
    assert_duplicate(error);
}

#[tokio::test]
#[parallel(db)]
async fn a_unique_column_with_values_can_stop_being_unique() {
    let (pool, profile_name) = partners().await;
    insert(&pool, &profile_name, row("first", Some("123"))).await.unwrap();

    let response = set_unique(&pool, &profile_name, false).await.unwrap();
    assert!(!response.unique);

    insert(&pool, &profile_name, row("second", Some("123")))
        .await
        .expect("a column that is no longer unique must accept a shared value");
}

fn seller_number() -> common::proto::kompress::table_definition::UniqueGroup {
    common::proto::kompress::table_definition::UniqueGroup {
        columns: vec!["name".into(), UNIQUE_ALIAS.into()],
    }
}

#[tokio::test]
#[parallel(db)]
async fn unique_together_tracks_active_rows_renames_and_profile_copies() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    let mut request = definition(&profile_name,
        vec![column("name", "text", false), column(UNIQUE_ALIAS, "text", false)]);
    request.unique_groups = vec![seller_number()];
    post_table_definition(&pool, request).await.unwrap();
    let first = insert(&pool, &profile_name, row("Alice", Some("123"))).await.unwrap();
    insert(&pool, &profile_name, row("Bob", Some("123"))).await.unwrap();
    for _ in 0..2 {
        insert(&pool, &profile_name, row("Alice", None)).await.unwrap();
    }
    let error = insert(&pool, &profile_name, row("Alice", Some("123"))).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::AlreadyExists);
    assert!(error.message().contains("name") && error.message().contains(UNIQUE_ALIAS));
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: TABLE.to_string(),
            record_id: first,
            expected_revision: 1,
        },
        &indexer_tx,
        None,
    )
    .await
    .unwrap();

    insert(&pool, &profile_name, row("Alice", Some("123"))).await.unwrap();
    crate::common::set_single_column_alias(&pool, crate::common::SingleColumnAliasChange {
        profile_name: profile_name.clone(),
        table_name: TABLE.into(),
        old_column_name: "name".into(),
        new_column_name: "seller".into(),
    }).await.unwrap();
    let target = unique_profile_name();
    server::table_definition::copy_profile(&pool, common::proto::kompress::table_definition::CopyProfileRequest {
        source_profile_name: profile_name.clone(),
        target_profile_name: target.clone(),
        table_names: vec![TABLE.into()],
    }).await.unwrap();
    for profile in [profile_name, target] {
        let mut data = row("Cara", Some("456"));
        let seller = data.remove("name").unwrap();
        data.insert("seller".into(), seller);
        insert(&pool, &profile, data.clone()).await.unwrap();
        let error = insert(&pool, &profile, data).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::AlreadyExists);
        assert!(error.message().contains("seller") && error.message().contains(UNIQUE_ALIAS));
    }
}

#[tokio::test]
#[parallel(db)]
async fn unique_together_refuses_existing_collisions_atomically() {
    use common::proto::kompress::table_definition::SetTableUniqueGroupsRequest;
    let (pool, profile_name) = partners_with(false).await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    for _ in 0..2 {
        insert(&pool, &profile_name, row("Alice", Some("123"))).await.unwrap();
    }
    let details = || get_profile_details(&pool, crate::common::superadmin_request(
        GetProfileDetailsRequest { profile_name: profile_name.clone() }));
    let before = details().await.unwrap().into_inner();
    let version = before.tables.iter().find(|table| table.name == TABLE).unwrap().table_revision;
    let request = SetTableUniqueGroupsRequest {
        profile_name: profile_name.clone(), table_name: TABLE.into(),
        expected_table_revision: version, unique_groups: vec![seller_number()],
    };
    let error = server::table_definition::set_table_unique_groups(&pool, request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("name") && error.message().contains(UNIQUE_ALIAS));
    let after = details().await.unwrap().into_inner();
    let table = after.tables.iter().find(|table| table.name == TABLE).unwrap();
    assert_eq!(table.table_revision, version);
    assert!(table.unique_groups.is_empty());
}

#[tokio::test]
#[parallel(db)]
async fn unique_together_survives_a_type_change_and_skips_empty_text() {
    use common::proto::kompress::table_definition::PutTableDefinitionRequest;
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile_name = unique_profile_name();
    let mut request = definition(&profile_name,
        vec![column("name", "text", false), column(UNIQUE_ALIAS, "int", false)]);
    request.unique_groups = vec![seller_number()];
    post_table_definition(&pool, request).await.unwrap();
    let details = || get_profile_details(&pool, crate::common::superadmin_request(
        GetProfileDetailsRequest { profile_name: profile_name.clone() }));
    let before = details().await.unwrap().into_inner();
    let table = before.tables.iter().find(|table| table.name == TABLE).unwrap();
    server::table_definition::put_table_definition(&pool, PutTableDefinitionRequest {
        profile_name: profile_name.clone(), table_name: TABLE.into(), new_table_name: TABLE.into(),
        expected_table_revision: table.table_revision,
        remove_column_ids: vec![table.column_behaviors[UNIQUE_ALIAS].column_id],
        add_columns: vec![column(UNIQUE_ALIAS, "text", false)],
        ..Default::default()
    }).await.unwrap();
    let after = details().await.unwrap().into_inner();
    let table = after.tables.iter().find(|table| table.name == TABLE).unwrap();
    assert_eq!(table.unique_groups, vec![seller_number()]);

    insert(&pool, &profile_name, row("Alice", Some(""))).await.unwrap();
    let second = insert(&pool, &profile_name, row("Alice", Some(""))).await
        .expect("an empty text must not count as a value");
    insert(&pool, &profile_name, row("Alice", Some("123"))).await.unwrap();
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let error = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile_name.clone(), table_name: TABLE.into(), id: second,
        data: common::cell_input::value_writes(row("Alice", Some("123"))), expected_revision: 1,
    }, &indexer_tx).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::AlreadyExists);
    assert!(error.message().contains("name") && error.message().contains(UNIQUE_ALIAS));
}

#[tokio::test]
#[parallel(db)]
async fn unique_together_travels_in_a_blueprint_and_refuses_an_invalid_group() {
    use common::proto::kompress::table_definition::{
        ExportProfileBlueprintRequest, ImportProfileBlueprintRequest, PlanProfileBlueprintImportRequest,
    };
    use server::table_definition::{
        export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
    };
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool).await.unwrap();
    let source = unique_profile_name();
    let mut request = definition(&source,
        vec![column("name", "text", false), column(UNIQUE_ALIAS, "text", false)]);
    request.unique_groups = vec![seller_number()];
    post_table_definition(&pool, request).await.unwrap();
    let blueprint_json = export_profile_blueprint(&pool, ExportProfileBlueprintRequest {
        profile_name: source, table_names: Vec::new(),
    }).await.unwrap().blueprint_json;

    let target = unique_profile_name();
    let plan = |blueprint_json: String| plan_profile_blueprint_import(&pool, PlanProfileBlueprintImportRequest {
        target_profile_name: target.clone(), blueprint_json, keep_existing_tables: Vec::new(),
    });
    let mut invalid: serde_json::Value = serde_json::from_str(&blueprint_json).unwrap();
    invalid["tables"][0]["unique_groups"][0]["columns"] = serde_json::json!(["name"]);
    let error = plan(invalid.to_string()).await.err().expect("a group of one column must be refused");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);

    let accepted = plan(blueprint_json.clone()).await.unwrap();
    assert!(accepted.can_import, "{:?}", accepted.actions);
    import_profile_blueprint(&pool, ImportProfileBlueprintRequest {
        target_profile_name: target.clone(), blueprint_json,
        expected_plan_sha256: accepted.plan_sha256, keep_existing_tables: Vec::new(),
    }, actor).await.unwrap();
    insert(&pool, &target, row("Alice", Some("123"))).await.unwrap();
    let error = insert(&pool, &target, row("Alice", Some("123"))).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::AlreadyExists);
}
