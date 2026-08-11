use std::collections::HashMap;

use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::tables_data::{
    ArchiveGlobalTableDataRequest, GetGlobalTableDataVersionRequest, GetTableDataRequest, GlobalTableUpdateImpactRequest,
    PostTableDataRequest, PutTableDataRequest,
};
use prost_types::{Value, value::Kind};
use server::table_definition::post_table_definition;
use server::tables_data::{
    archive_global_table_data, get_global_table_data_version_for_timezone, get_table_data, global_update_impact, post_table_data,
    put_table_data,
};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::common::{resolve_db_column_name, setup_isolated_db, test_profile_name, unique_profile_name};

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

fn text(value: &str) -> Value {
    Value { kind: Some(Kind::StringValue(value.to_string())) }
}

fn number(value: i64) -> Value {
    Value { kind: Some(Kind::NumberValue(value as f64)) }
}

#[tokio::test]
async fn archive_keeps_existing_reference_versions_and_advances_new_references() {
    let pool = setup_isolated_db().await;
    let first_profile = test_profile_name(&pool).await;
    let second_profile = unique_profile_name();
    let suffix = Uuid::new_v4().simple().to_string();
    let global_table = format!("adresar_{}", &suffix[..8]);
    let local_table = "documents";
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    post_table_definition(&pool, PostTableDefinitionRequest {
        table_name: global_table.clone(),
        columns: vec![column("name", "text"), column("address", "text")],
        row_display_columns: vec!["name".to_string()],
        global: true,
        ..Default::default()
    }).await.unwrap();

    for profile in [&first_profile, &second_profile] {
        post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: local_table.to_string(),
            columns: vec![column("company", &format!("link({global_table})"))],
            accounting_currency: "EUR".to_string(),
            ..Default::default()
        }).await.unwrap();
    }

    let current = post_table_data(&pool, PostTableDataRequest {
        profile_name: first_profile.clone(),
        table_name: global_table.clone(),
        data: HashMap::from([
            ("name".to_string(), text("ACME")),
            ("address".to_string(), text("Old Street")),
        ]),
    }, &indexer_tx).await.unwrap();

    for profile in [&first_profile, &second_profile] {
        post_table_data(&pool, PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: local_table.to_string(),
            data: HashMap::from([("company".to_string(), number(current.inserted_id))]),
        }, &indexer_tx).await.unwrap();
    }

    let impact = global_update_impact(&pool, GlobalTableUpdateImpactRequest {
        profile_name: first_profile.clone(),
        table_name: global_table.clone(),
        id: current.inserted_id,
    }).await.unwrap();
    assert_eq!(impact.affected_profiles, [second_profile.clone()]);

    let refused = put_table_data(&pool, PutTableDataRequest {
        profile_name: first_profile.clone(),
        table_name: global_table.clone(),
        id: current.inserted_id,
        data: HashMap::from([("address".to_string(), text("New Street"))]),
        expected_revision: current.row_revision,
    }, &indexer_tx).await.unwrap_err();
    assert_eq!(
        refused.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
        common::grpc_error::GLOBAL_UPDATE_CONFIRMATION_REASON,
    );

    let archived = archive_global_table_data(&pool, ArchiveGlobalTableDataRequest {
        profile_name: first_profile.clone(),
        table_name: global_table.clone(),
        id: current.inserted_id,
        expected_revision: current.row_revision,
    }, Uuid::nil()).await.unwrap();
    assert_eq!(archived.archived_version, 1);
    assert_eq!(archived.current_version, 2);
    assert_eq!(archived.affected_profiles, [first_profile.clone(), second_profile.clone()]);

    for profile in [&first_profile, &second_profile] {
        let physical = resolve_db_column_name(&pool, profile, local_table, "company").await;
        let stored: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT \"{physical}\" FROM \"{profile}\".\"{local_table}\""
        ))).fetch_one(&pool).await.unwrap();
        assert_eq!(stored, current.inserted_id);
    }

    let stored_versions: Vec<i64> = sqlx::query_scalar(
        "SELECT target_version FROM global_table_link_versions ORDER BY source_table_definition_id",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(stored_versions, [1, 1]);

    let old = get_global_table_data_version_for_timezone(&pool, GetGlobalTableDataVersionRequest {
        profile_name: first_profile.clone(),
        table_name: global_table.clone(),
        id: current.inserted_id,
        version: 1,
    }, "UTC").await.unwrap();
    assert_eq!(old.data["address"], "Old Street");

    let updated = put_table_data(&pool, PutTableDataRequest {
        profile_name: first_profile.clone(),
        table_name: global_table.clone(),
        id: current.inserted_id,
        data: HashMap::from([("address".to_string(), text("New Street"))]),
        expected_revision: archived.row_revision,
    }, &indexer_tx).await.unwrap();
    assert_eq!(updated.row_revision, archived.row_revision + 1);

    let newest = get_table_data(&pool, GetTableDataRequest {
        profile_name: second_profile,
        table_name: global_table,
        id: current.inserted_id,
    }).await.unwrap();
    assert_eq!(newest.data["address"], "New Street");

    post_table_data(&pool, PostTableDataRequest {
        profile_name: first_profile.clone(),
        table_name: local_table.to_string(),
        data: HashMap::from([("company".to_string(), number(current.inserted_id))]),
    }, &indexer_tx).await.unwrap();
    let versions: Vec<i64> = sqlx::query_scalar(
        "SELECT target_version FROM global_table_link_versions ORDER BY source_row_id",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(versions, [1, 1, 2]);
}
