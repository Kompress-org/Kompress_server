use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::tables_data::{
    ArchiveTableDataRequest, DeleteTableDataRequest, GetTableDataVersionRequest,
    GetTableDataRequest, TableUpdateImpactRequest, PostTableDataRequest, PutTableDataRequest,
};
use prost_types::{Value, value::Kind};
use server::table_definition::post_table_definition;
use server::tables_data::{
    archive_table_data, delete_table_data, get_table_data_for_timezone_with_link_access,
    get_table_data_version_for_timezone, get_table_data, table_update_impact, post_table_data,
    put_table_data, put_table_data_confirmed_for_timezone,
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

    let impact = table_update_impact(&pool, TableUpdateImpactRequest {
        profile_name: first_profile.clone(),
        table_name: global_table.clone(),
        id: current.inserted_id,
    }).await.unwrap();
    assert_eq!(impact.affected_profiles, [first_profile.clone(), second_profile.clone()]);

    let refused = put_table_data(&pool, PutTableDataRequest {
        profile_name: first_profile.clone(),
        table_name: global_table.clone(),
        id: current.inserted_id,
        data: HashMap::from([("address".to_string(), text("New Street"))]),
        expected_revision: current.row_revision,
    }, &indexer_tx).await.unwrap_err();
    assert_eq!(
        refused.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
        common::grpc_error::VERSIONED_UPDATE_CONFIRMATION_REASON,
    );

    let late_profile = unique_profile_name();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: late_profile.clone(),
        table_name: local_table.to_string(),
        columns: vec![column("company", &format!("link({global_table})"))],
        accounting_currency: "EUR".to_string(),
        ..Default::default()
    }).await.unwrap();
    post_table_data(&pool, PostTableDataRequest {
        profile_name: late_profile.clone(),
        table_name: local_table.to_string(),
        data: HashMap::from([("company".to_string(), number(current.inserted_id))]),
    }, &indexer_tx).await.unwrap();

    let changed_impact = put_table_data_confirmed_for_timezone(
        &pool,
        PutTableDataRequest {
            profile_name: first_profile.clone(),
            table_name: global_table.clone(),
            id: current.inserted_id,
            data: HashMap::from([("address".to_string(), text("New Street"))]),
            expected_revision: current.row_revision,
        },
        &indexer_tx,
        "UTC",
        None,
        vec![first_profile.clone(), second_profile.clone()],
    ).await.unwrap_err();
    assert_eq!(
        changed_impact.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
        common::grpc_error::VERSIONED_UPDATE_CONFIRMATION_REASON,
    );

    let archived = archive_table_data(&pool, ArchiveTableDataRequest {
        profile_name: first_profile.clone(),
        table_name: global_table.clone(),
        id: current.inserted_id,
        expected_revision: current.row_revision,
    }, Uuid::nil()).await.unwrap();
    assert_eq!(archived.archived_version, 1);
    assert_eq!(archived.current_version, 2);
    let mut expected_profiles = vec![first_profile.clone(), second_profile.clone(), late_profile];
    expected_profiles.sort();
    assert_eq!(archived.affected_profiles, expected_profiles);

    for profile in [&first_profile, &second_profile] {
        let physical = resolve_db_column_name(&pool, profile, local_table, "company").await;
        let stored: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT \"{physical}\" FROM \"{profile}\".\"{local_table}\""
        ))).fetch_one(&pool).await.unwrap();
        assert_eq!(stored, current.inserted_id);
    }

    for profile in [&first_profile, &second_profile] {
        let physical = resolve_db_column_name(&pool, profile, local_table, "company").await;
        let stored_version: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT \"{physical}_version\" FROM \"{profile}\".\"{local_table}\""
        ))).fetch_one(&pool).await.unwrap();
        assert_eq!(stored_version, 1);
    }

    let old = get_table_data_version_for_timezone(&pool, GetTableDataVersionRequest {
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
    let physical = resolve_db_column_name(&pool, &first_profile, local_table, "company").await;
    let versions: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT \"{physical}_version\" FROM \"{first_profile}\".\"{local_table}\" ORDER BY id"
    ))).fetch_all(&pool).await.unwrap();
    assert_eq!(versions, [1, 2]);
}

#[tokio::test]
async fn profile_table_links_are_versioned_and_require_archiving_too() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let companies = format!("companies_{}", &suffix[..8]);
    let documents = format!("documents_{}", &suffix[..8]);
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: companies.clone(),
        columns: vec![column("name", "text"), column("secret", "text")],
        row_display_columns: vec!["name".to_string()],
        accounting_currency: "EUR".to_string(),
        ..Default::default()
    }).await.unwrap();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: documents.clone(),
        columns: vec![
            column("customer", &format!("link({companies})")),
            column("supplier", &format!("link({companies})")),
        ],
        accounting_currency: "EUR".to_string(),
        ..Default::default()
    }).await.unwrap();

    let company = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(),
        table_name: companies.clone(),
        data: HashMap::from([
            ("name".to_string(), text("Old name")),
            ("secret".to_string(), text("Hidden value")),
        ]),
    }, &indexer_tx).await.unwrap();
    let document = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(),
        table_name: documents.clone(),
        data: HashMap::from([
            ("customer".to_string(), number(company.inserted_id)),
            ("supplier".to_string(), number(company.inserted_id)),
        ]),
    }, &indexer_tx).await.unwrap();

    let refused = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(),
        table_name: companies.clone(),
        id: company.inserted_id,
        data: HashMap::from([("name".to_string(), text("New name"))]),
        expected_revision: company.row_revision,
    }, &indexer_tx).await.unwrap_err();
    assert_eq!(
        refused.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
        common::grpc_error::VERSIONED_UPDATE_CONFIRMATION_REASON,
    );

    let archived = archive_table_data(&pool, ArchiveTableDataRequest {
        profile_name: profile.clone(),
        table_name: companies.clone(),
        id: company.inserted_id,
        expected_revision: company.row_revision,
    }, Uuid::nil()).await.unwrap();
    assert_eq!(archived.affected_profiles, [profile.clone()]);
    assert_eq!(archived.current_version, 2);

    let customer = resolve_db_column_name(&pool, &profile, &documents, "customer").await;
    let supplier = resolve_db_column_name(&pool, &profile, &documents, "supplier").await;
    let old_versions: (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"{customer}_version\", \"{supplier}_version\" FROM \"{profile}\".\"{documents}\""
    ))).fetch_one(&pool).await.unwrap();
    assert_eq!(old_versions, (1, 1));

    let updated_company = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(),
        table_name: companies.clone(),
        id: company.inserted_id,
        data: HashMap::from([("name".to_string(), text("New name"))]),
        expected_revision: archived.row_revision,
    }, &indexer_tx).await.unwrap();
    assert_eq!(updated_company.row_revision, archived.row_revision + 1);

    let stored_document = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(),
        table_name: documents.clone(),
        id: document.inserted_id,
    }).await.unwrap();
    for link_name in ["customer", "supplier"] {
        let link = &stored_document.resolved_links[link_name];
        assert_eq!(
            link.status,
            common::proto::komp_ac::tables_data::ResolvedTableLinkStatus::Superseded as i32,
        );
        let saved = link.saved.as_ref().unwrap();
        let newer = link.newer.as_ref().unwrap();
        assert_eq!(saved.version, 1);
        assert_eq!(newer.version, 2);
        assert_eq!(saved.data["name"], "Old name");
        assert_eq!(newer.data["name"], "New name");
        assert_eq!(newer.changed_fields, ["name"]);
    }

    let restricted_document = get_table_data_for_timezone_with_link_access(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            id: document.inserted_id,
        },
        "UTC",
        Some(&HashSet::new()),
    ).await.unwrap();
    let restricted_link = &restricted_document.resolved_links["customer"];
    assert_eq!(
        restricted_link.status,
        common::proto::komp_ac::tables_data::ResolvedTableLinkStatus::Restricted as i32,
    );
    let restricted_saved = restricted_link.saved.as_ref().unwrap();
    assert_eq!(restricted_saved.row_display_columns, ["name"]);
    assert_eq!(restricted_saved.row_display_values, ["Old name"]);
    assert_eq!(restricted_saved.data, HashMap::from([(
        "name".to_string(),
        "Old name".to_string(),
    )]));
    assert!(!restricted_saved.data.contains_key("secret"));
    assert!(restricted_link.newer.is_none());

    let new_document = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(),
        table_name: documents.clone(),
        data: HashMap::from([
            ("customer".to_string(), number(company.inserted_id)),
            ("supplier".to_string(), number(company.inserted_id)),
        ]),
    }, &indexer_tx).await.unwrap();
    let versions: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT \"{customer}_version\" FROM \"{profile}\".\"{documents}\" ORDER BY id"
    ))).fetch_all(&pool).await.unwrap();
    assert_eq!(versions, [1, 2]);

    let current_document = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(),
        table_name: documents.clone(),
        id: new_document.inserted_id,
    }).await.unwrap();
    let current_link = &current_document.resolved_links["customer"];
    assert_eq!(
        current_link.status,
        common::proto::komp_ac::tables_data::ResolvedTableLinkStatus::Current as i32,
    );
    assert_eq!(current_link.saved.as_ref().unwrap().version, 2);
    assert!(current_link.newer.is_none());

    delete_table_data(&pool, DeleteTableDataRequest {
        profile_name: profile.clone(),
        table_name: documents.clone(),
        record_id: new_document.inserted_id,
        expected_revision: new_document.row_revision,
    }, &indexer_tx).await.unwrap();
    delete_table_data(&pool, DeleteTableDataRequest {
        profile_name: profile.clone(),
        table_name: companies.clone(),
        record_id: company.inserted_id,
        expected_revision: updated_company.row_revision,
    }, &indexer_tx).await.unwrap();

    let historical_document = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(),
        table_name: documents.clone(),
        id: document.inserted_id,
    }).await.unwrap();
    let historical_link = &historical_document.resolved_links["customer"];
    assert_eq!(historical_link.saved.as_ref().unwrap().data["name"], "Old name");
    assert_eq!(
        historical_link.status,
        common::proto::komp_ac::tables_data::ResolvedTableLinkStatus::Deleted as i32,
    );
    assert!(historical_link.newer.is_none());

    sqlx::query(
        "DELETE FROM table_row_archives WHERE table_definition_id = (\
             SELECT definition.id FROM table_definitions definition \
             JOIN schemas schema_meta ON schema_meta.id = definition.schema_id \
             WHERE schema_meta.name = $1 AND definition.table_name = $2\
         ) AND source_row_id = $3 AND version_number = 1",
    )
    .bind(&profile)
    .bind(&companies)
    .bind(company.inserted_id)
    .execute(&pool)
    .await
    .unwrap();
    let unavailable_document = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile,
        table_name: documents,
        id: document.inserted_id,
    }).await.unwrap();
    assert_eq!(
        unavailable_document.data["customer"],
        company.inserted_id.to_string(),
    );
    let unavailable_link = &unavailable_document.resolved_links["customer"];
    assert_eq!(
        unavailable_link.status,
        common::proto::komp_ac::tables_data::ResolvedTableLinkStatus::Unavailable as i32,
    );
    assert!(unavailable_link.saved.is_none());
    assert!(unavailable_link.newer.is_none());
}
