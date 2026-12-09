use std::collections::{HashMap, HashSet};

use common::proto::kompress::search::{
    ColumnConstraint, MatchMode, SearchRequest, SearchVersionScope, searcher_server::Searcher,
};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::tables_data::{
    SaveRowVersionRequest, DeleteTableDataRequest, GetTableDataByPositionRequest,
    GetTableDataRequest, GetTableDataVersionRequest, PostTableDataRequest, PutTableDataRequest,
    RowNavigationMode, TableUpdateImpactRequest,
};
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
#[cfg(feature = "tantivy")]
use search::SearcherService;
#[cfg(feature = "tantivy")]
use server::search::fulltext::grpc::AuthorizedSearchService;
use server::search::synchronize_search_index;
use server::table_definition::post_table_definition;
use server::tables_data::{
    save_row_version, delete_table_data, get_table_data, get_table_data_by_position,
    get_table_data_for_timezone_with_link_access, get_table_data_version_for_timezone,
    post_table_data, put_table_data, put_table_data_confirmed_for_timezone, table_update_impact,
};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::common::{
    SingleColumnAliasChange, create_account_fixture, provision_accounting, resolve_db_column_name,
    set_single_column_alias, setup_isolated_db, superadmin_request, test_profile_name,
    unique_profile_name,
};

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

#[tokio::test]
#[cfg(feature = "tantivy")]
async fn tantivy_keeps_saved_versions_replaces_current_data_and_survives_alias_renames() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let table_name = format!(
        "search_versions_{}",
        &Uuid::new_v4().simple().to_string()[..8]
    );
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile.clone(),
            table_name: table_name.clone(),
            columns: vec![column("name", "text")],
            row_display_columns: vec!["name".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: table_name.clone(),
            data: HashMap::from([("name".to_string(), text("Old searchable name"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    synchronize_search_index(&pool).await.unwrap();
    let mut service = SearcherService::new(pool.pool().clone());

    assert_eq!(
        exact_versioned_search(
            &service,
            &profile,
            &table_name,
            "name",
            "Old searchable name",
            SearchVersionScope::Current,
        )
        .await
        .len(),
        1
    );

    let saved_version = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.clone(),
            table_name: table_name.clone(),
            id: inserted.inserted_id,
            expected_revision: inserted.row_revision,
        },
        Uuid::nil(),
    )
    .await
    .unwrap();
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: table_name.clone(),
            id: inserted.inserted_id,
            data: HashMap::from([("name".to_string(), text("New searchable name"))]),
            expected_revision: saved_version.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    synchronize_search_index(&pool).await.unwrap();
    service = SearcherService::new(pool.pool().clone());

    assert!(
        exact_versioned_search(
            &service,
            &profile,
            &table_name,
            "name",
            "Old searchable name",
            SearchVersionScope::Current,
        )
        .await
        .is_empty()
    );
    let old = exact_versioned_search(
        &service,
        &profile,
        &table_name,
        "name",
        "Old searchable name",
        SearchVersionScope::SavedVersions,
    )
    .await;
    assert_eq!(old.len(), 1);
    assert!(old[0].is_saved_version);
    assert_eq!(old[0].version, 1);
    assert_eq!(
        exact_versioned_search(
            &service,
            &profile,
            &table_name,
            "name",
            "New searchable name",
            SearchVersionScope::Current,
        )
        .await
        .len(),
        1
    );

    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: profile.clone(),
            table_name: table_name.clone(),
            old_column_name: "name".to_string(),
            new_column_name: "renamed_name".to_string(),
        },
    )
    .await
    .unwrap();
    let renamed = AuthorizedSearchService::new(pool.pool().clone())
        .search(superadmin_request(SearchRequest {
            profile_name: profile.clone(),
            table_name: Some(table_name.clone()),
            free_query: String::new(),
            must: vec![ColumnConstraint {
                column: "renamed_name".to_string(),
                query: "Old searchable name".to_string(),
                mode: MatchMode::Exact as i32,
            }],
            limit: Some(20),
            offset: None,
            order: None,
            version_scope: SearchVersionScope::SavedVersions as i32,
            linked: Vec::new(),
            children: Vec::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(renamed.hits.len(), 1);
    let content: serde_json::Value = serde_json::from_str(&renamed.hits[0].content_json).unwrap();
    assert_eq!(content["renamed_name"], "Old searchable name");
    assert!(content.get("name").is_none());

    let physical_name = resolve_db_column_name(&pool, &profile, &table_name, "renamed_name").await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE "{profile}"."{table_name}"
           SET "{physical_name}" = 'Newest searchable name',
               row_revision = row_revision + 1
           WHERE id = {}"#,
        inserted.inserted_id,
    )))
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        exact_versioned_search(
            &service,
            &profile,
            &table_name,
            "renamed_name",
            "New searchable name",
            SearchVersionScope::Current,
        )
        .await
        .is_empty(),
        "a stale indexed revision must not return current data"
    );
    let current_count = service
        .count(SearchRequest {
            profile_name: profile.clone(),
            table_name: Some(table_name.clone()),
            free_query: String::new(),
            must: vec![ColumnConstraint {
                column: "renamed_name".to_string(),
                query: "New searchable name".to_string(),
                mode: MatchMode::Exact as i32,
            }],
            limit: None,
            offset: None,
            order: None,
            version_scope: SearchVersionScope::Current as i32,
            linked: Vec::new(),
            children: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        current_count, 0,
        "count must reject a stale indexed revision"
    );

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"DELETE FROM "{profile}"."{table_name}" WHERE id = {}"#,
        inserted.inserted_id,
    )))
    .execute(&pool)
    .await
    .unwrap();
    let deleted_count = service
        .count(SearchRequest {
            profile_name: profile,
            table_name: Some(table_name),
            free_query: String::new(),
            must: vec![ColumnConstraint {
                column: "renamed_name".to_string(),
                query: "New searchable name".to_string(),
                mode: MatchMode::Exact as i32,
            }],
            limit: None,
            offset: None,
            order: None,
            version_scope: SearchVersionScope::Current as i32,
            linked: Vec::new(),
            children: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        deleted_count, 0,
        "count must reject a deleted indexed row"
    );
}

#[tokio::test]
#[cfg(feature = "tantivy")]
async fn current_rows_and_saved_versions_index_the_same_search_terms() {
    use sqlx::Row;

    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let parents = format!("term_parents_{}", &suffix[..8]);
    let rows = format!("term_rows_{}", &suffix[..8]);
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile.clone(),
            table_name: parents.clone(),
            columns: vec![column("label", "text")],
            row_display_columns: vec!["label".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile.clone(),
            table_name: rows.clone(),
            columns: vec![
                column("name", "text"),
                column("code", "text"),
                column("amount", "numeric"),
                money_column("balance"),
                column("active", "boolean"),
                column("registered_at", "instant"),
                column("registered_on", "date"),
                column("parent", &format!("link({parents})")),
            ],
            row_display_columns: vec!["name".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let parent = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: parents.clone(),
            data: HashMap::from([("label".to_string(), text("Parent"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: rows.clone(),
            data: HashMap::from([
                ("name".to_string(), text("Term row")),
                ("code".to_string(), text("Lot 1.10")),
                ("amount".to_string(), crate::common::decimal_cell("10.50")),
                ("balance".to_string(), crate::common::money_cell("25.50", "EUR")),
                ("active".to_string(), boolean(true)),
                ("registered_at".to_string(), crate::common::temporal_cell("2024-01-15T10:30:00")),
                ("registered_on".to_string(), crate::common::temporal_cell("2024-01-15")),
                ("parent".to_string(), crate::common::link_cell(parent.inserted_id)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let row_id = inserted.inserted_id;
    synchronize_search_index(&pool).await.unwrap();

    // Expected spellings are read from PostgreSQL, independently of the indexer.
    let amount_name = resolve_db_column_name(&pool, &profile, &rows, "amount").await;
    let registered_at_name = resolve_db_column_name(&pool, &profile, &rows, "registered_at").await;
    let parent_version_name: String = sqlx::query_scalar(
        "SELECT link.version_column_name FROM table_definition_links link
         JOIN table_definitions definition ON definition.id = link.source_table_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = $2",
    )
    .bind(&profile)
    .bind(&rows)
    .fetch_one(&pool)
    .await
    .unwrap();
    let stored = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{registered_at_name}" AS registered_at, created_at, version,
                  "{parent_version_name}" AS parent_version
           FROM "{profile}"."{rows}" WHERE id = $1"#
    )))
    .bind(row_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let registered_at = stored
        .get::<jiff_sqlx::Timestamp, _>("registered_at")
        .to_jiff()
        .to_string();
    let created_at = stored
        .get::<jiff_sqlx::Timestamp, _>("created_at")
        .to_jiff()
        .to_string();
    let row_version: i64 = stored.get("version");
    let parent_version = stored
        .get::<Option<i64>, _>("parent_version")
        .expect("link version companion should be stored");

    let row_id_text = row_id.to_string();
    let parent_id_text = parent.inserted_id.to_string();
    let indexed_terms = [
        ("id", row_id_text.as_str()),
        ("created_at", created_at.as_str()),
        ("name", "Term row"),
        ("amount", "10.50"),
        ("amount", "10.5"),
        ("amount", "10.500"),
        ("balance", "25.50"),
        ("balance", "25.5"),
        ("active", "true"),
        ("registered_at", registered_at.as_str()),
        ("registered_on", "2024-01-15"),
        ("parent", parent_id_text.as_str()),
    ];
    // Fuzzy constraints by column (a link by the label it shows), then free text with no column.
    let typed_numbers = [
        (Some("amount"), "10.50"),
        (Some("amount"), "10.5"),
        (Some("balance"), "25.50"),
        (Some("parent"), "Parent"),
        (None, "10.50"),
        (None, "Term 10.500"),
        (None, "25.50"),
        (None, "1.10"),
    ];
    let service = SearcherService::new(pool.pool().clone());
    for (column_name, query) in indexed_terms {
        let found = exact_versioned_search(
            &service,
            &profile,
            &rows,
            column_name,
            query,
            SearchVersionScope::Current,
        )
        .await;
        assert_eq!(found.len(), 1, "current {column_name} = {query}");
        assert_eq!(found[0].id, row_id);
    }
    for (column_name, query) in typed_numbers {
        let found = fuzzy_versioned_search(
            &service,
            &profile,
            &rows,
            column_name,
            query,
            SearchVersionScope::Current,
        )
        .await;
        assert_eq!(found.len(), 1, "current fuzzy {column_name:?} ~ {query}");
        assert_eq!(found[0].id, row_id);
    }
    assert_eq!(exact_term_documents(&profile, &amount_name, "10.5"), 1);
    let unindexed_terms = [
        (parent_version_name.as_str(), parent_version.to_string()),
        ("version", row_version.to_string()),
        ("deleted", "false".to_string()),
    ];
    for (physical_name, value) in &unindexed_terms {
        assert_eq!(
            exact_term_documents(&profile, physical_name, value),
            0,
            "{physical_name} must not be searchable on the current row"
        );
    }

    let saved_version = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.clone(),
            table_name: rows.clone(),
            id: row_id,
            expected_revision: inserted.row_revision,
        },
        Uuid::nil(),
    )
    .await
    .unwrap();
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: rows.clone(),
            id: row_id,
            data: HashMap::from([
                ("name".to_string(), text("Replaced row")),
                ("amount".to_string(), crate::common::decimal_cell("20.00")),
            ]),
            expected_revision: saved_version.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    synchronize_search_index(&pool).await.unwrap();
    let service = SearcherService::new(pool.pool().clone());

    for (column_name, query) in indexed_terms {
        let found = exact_versioned_search(
            &service,
            &profile,
            &rows,
            column_name,
            query,
            SearchVersionScope::SavedVersions,
        )
        .await;
        assert_eq!(found.len(), 1, "saved version {column_name} = {query}");
        assert_eq!(found[0].id, row_id);
        assert!(found[0].is_saved_version);
        assert_eq!(found[0].version, saved_version.saved_version);
    }
    for (column_name, query) in typed_numbers {
        let found = fuzzy_versioned_search(
            &service,
            &profile,
            &rows,
            column_name,
            query,
            SearchVersionScope::SavedVersions,
        )
        .await;
        assert_eq!(found.len(), 1, "saved version fuzzy {column_name:?} ~ {query}");
        assert!(found[0].is_saved_version);
    }
    for (column_name, query) in [(Some("amount"), "20.00"), (None, "20.00")] {
        let found = fuzzy_versioned_search(
            &service,
            &profile,
            &rows,
            column_name,
            query,
            SearchVersionScope::Current,
        )
        .await;
        assert_eq!(found.len(), 1, "current fuzzy {column_name:?} ~ {query}");
        assert!(!found[0].is_saved_version);
    }
    for (query, expected) in [("20", 1), ("20.00", 1), ("10.5", 0)] {
        let found = exact_versioned_search(
            &service,
            &profile,
            &rows,
            "amount",
            query,
            SearchVersionScope::Current,
        )
        .await;
        assert_eq!(found.len(), expected, "current amount = {query}");
    }
    for (physical_name, value) in &unindexed_terms {
        assert_eq!(
            exact_term_documents(&profile, physical_name, value),
            0,
            "{physical_name} must not be searchable on any version"
        );
    }
}

/// Fuzzy search on one column, or free text over the table when no column is
/// given.
#[cfg(feature = "tantivy")]
async fn fuzzy_versioned_search(
    service: &SearcherService,
    profile_name: &str,
    table_name: &str,
    column_name: Option<&str>,
    query: &str,
    version_scope: SearchVersionScope,
) -> Vec<search::FoundRow> {
    let (free_query, must) = match column_name {
        Some(column) => (
            String::new(),
            vec![ColumnConstraint {
                column: column.to_string(),
                query: query.to_string(),
                mode: MatchMode::Fuzzy as i32,
            }],
        ),
        None => (query.to_string(), Vec::new()),
    };
    service
        .find(SearchRequest {
            profile_name: profile_name.to_string(),
            table_name: Some(table_name.to_string()),
            free_query,
            must,
            limit: Some(20),
            offset: None,
            order: None,
            version_scope: version_scope as i32,
            linked: Vec::new(),
            children: Vec::new(),
        })
        .await
        .expect("fuzzy versioned search should succeed")
}

/// Counts documents holding `value` under `physical_name` in the exact-search
/// field, read straight from the profile's Tantivy index.
#[cfg(feature = "tantivy")]
fn exact_term_documents(profile_name: &str, physical_name: &str, value: &str) -> u64 {
    let path =
        common::search::search_index_path(&common::search::search_index_root(), profile_name);
    let index = tantivy::Index::open_in_dir(path).expect("profile index should open");
    let fields = common::search::SchemaFields::from(&index.schema())
        .expect("profile index schema should match");
    let term = common::search::json_path_term(
        fields.data_exact,
        &common::search::normalize_column_name(physical_name),
        &common::search::normalize_exact(value),
    );
    index
        .reader()
        .expect("profile index reader should open")
        .searcher()
        .doc_freq(&term)
        .expect("term lookup should succeed")
}

#[tokio::test]
#[cfg(feature = "tantivy")]
async fn tantivy_paginates_after_rejecting_stale_revisions() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let table_name = format!("search_page_{}", &Uuid::new_v4().simple().to_string()[..8]);
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile.clone(),
            table_name: table_name.clone(),
            columns: vec![column("name", "text")],
            row_display_columns: vec!["name".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let mut ids = Vec::new();
    for _ in 0..10 {
        let inserted = post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: table_name.clone(),
                data: HashMap::from([("name".to_string(), text("shared search value"))]),
            },
            &indexer_tx,
        )
        .await
        .unwrap();
        ids.push(inserted.inserted_id);
    }
    synchronize_search_index(&pool).await.unwrap();

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE "{profile}"."{table_name}"
           SET row_revision = row_revision + 1
           WHERE id = ANY($1)"#,
    )))
    .bind(&ids[..8])
    .execute(&pool)
    .await
    .unwrap();

    let service = SearcherService::new(pool.pool().clone());
    let response = service
        .find(SearchRequest {
            profile_name: profile,
            table_name: Some(table_name),
            free_query: String::new(),
            must: vec![ColumnConstraint {
                column: "name".to_string(),
                query: "shared search value".to_string(),
                mode: MatchMode::Exact as i32,
            }],
            limit: Some(2),
            offset: Some(0),
            order: None,
            version_scope: SearchVersionScope::Current as i32,
            linked: Vec::new(),
            children: Vec::new(),
        })
        .await
        .unwrap();

    assert_eq!(response.len(), 2);
    assert_eq!(
        response
            .iter()
            .map(|hit| hit.id)
            .collect::<HashSet<_>>(),
        ids[8..].iter().copied().collect::<HashSet<_>>(),
    );
}

#[tokio::test]
#[cfg(feature = "tantivy")]
async fn tantivy_constraints_cover_accounting_and_link_columns() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let addresses = format!("search_addresses_{}", &suffix[..8]);
    let entries = format!("search_entries_{}", &suffix[..8]);
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    provision_accounting(&pool, &profile).await;
    crate::common::configure_accounting_dates_fixture(&pool, &profile, "2026-01-01", "2026-12-31")
        .await;

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".into(),
            profile_name: profile.clone(),
            table_name: addresses.clone(),
            columns: vec![column("name", "text")],
            accounting_currency: "EUR".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".into(),
            profile_name: profile.clone(),
            table_name: entries.clone(),
            columns: vec![
                ColumnDefinition {
                    name: "accounting".to_string(),
                    field_type: "accounting".to_string(),
                    currency: "EUR".to_string(),
                    ..Default::default()
                },
                column("adresar", &format!("link({addresses})")),
                column("quantity", "int"),
                column("ratio", "numeric"),
            ],
            accounting_currency: "EUR".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: profile.clone(),
            account: "501100".to_string(),
            denomination_currency: "EUR".to_string(),
        },
    )
    .await
    .unwrap();
    let address = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: addresses,
            data: HashMap::from([("name".to_string(), text("Diag Parent"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let entry = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: entries.clone(),
            data: HashMap::from([
                ("name".to_string(), text("TWO-001")),
                ("tax_point_date".to_string(), crate::common::temporal_cell("2026-08-13")),
                ("account".to_string(), text("501100")),
                ("debit".to_string(), crate::common::money_cell("10.00", "EUR")),
                ("adresar".to_string(), crate::common::link_cell(address.inserted_id)),
                ("quantity".to_string(), number(7)),
                ("ratio".to_string(), crate::common::decimal_cell("10.50")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    synchronize_search_index(&pool).await.unwrap();
    let service = SearcherService::new(pool.pool().clone());

    for (alias, value) in [
        ("account", "501100".to_string()),
        ("adresar", address.inserted_id.to_string()),
        ("debit", "10.00".to_string()),
        ("name", "TWO-001".to_string()),
        ("id", entry.inserted_id.to_string()),
        ("quantity", "007".to_string()),
        ("ratio", "10.500".to_string()),
    ] {
        assert_eq!(
            exact_versioned_search(
                &service,
                &profile,
                &entries,
                alias,
                &value,
                SearchVersionScope::Current,
            )
            .await
            .len(),
            1,
            "accounting constraint {alias} should match"
        );
    }
    let count = service
        .count(SearchRequest {
            profile_name: profile,
            table_name: Some(entries),
            free_query: String::new(),
            must: vec![ColumnConstraint {
                column: "adresar".to_string(),
                query: address.inserted_id.to_string(),
                mode: MatchMode::Exact as i32,
            }],
            limit: None,
            offset: None,
            order: None,
            version_scope: SearchVersionScope::Current as i32,
            linked: Vec::new(),
            children: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn account_links_resolve_by_internal_id_after_exposing_the_account_path() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let table_name = format!(
        "account_links_{}",
        &Uuid::new_v4().simple().to_string()[..8]
    );
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    provision_accounting(&pool, &profile).await;
    crate::common::configure_accounting_dates_fixture(&pool, &profile, "2026-01-01", "2026-12-31")
        .await;

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".into(),
            profile_name: profile.clone(),
            table_name: table_name.clone(),
            columns: vec![ColumnDefinition {
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                currency: "EUR".to_string(),
                ..Default::default()
            }],
            accounting_currency: "EUR".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    for account_path in ["013", "13"] {
        let account = create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: profile.clone(),
                account: account_path.to_string(),
                denomination_currency: "EUR".to_string(),
            },
        )
        .await
        .unwrap();
        let entry = post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: table_name.clone(),
                data: HashMap::from([
                    ("name".to_string(), text(account_path)),
                    ("tax_point_date".to_string(), crate::common::temporal_cell("2026-08-13")),
                    ("account".to_string(), text(account_path)),
                    ("debit".to_string(), crate::common::money_cell("10.00", "EUR")),
                ]),
            },
            &indexer_tx,
        )
        .await
        .unwrap();

        let loaded = get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile.clone(),
                table_name: table_name.clone(),
                id: entry.inserted_id,
            },
        )
        .await
        .unwrap();
        assert_eq!(loaded.data["account"], account_path);
        let resolved = &loaded.resolved_links["account"];
        assert_eq!(resolved.id, account.id);
        assert_eq!(
            resolved.status,
            common::proto::kompress::tables_data::ResolvedTableLinkStatus::Current as i32,
        );
        assert_eq!(
            resolved.saved.as_ref().unwrap().data["account"],
            account_path
        );
    }
}

fn money_column(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: "money".to_string(),
        currency: "EUR".to_string(),
        ..Default::default()
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn boolean(value: bool) -> Value {
    Value {
        kind: Some(Kind::Boolean(value)),
    }
}

fn number(value: i64) -> Value {
    Value {
        kind: Some(Kind::Integer(value)),
    }
}

#[cfg(feature = "tantivy")]
async fn exact_versioned_search(
    service: &SearcherService,
    profile_name: &str,
    table_name: &str,
    column_name: &str,
    query: &str,
    version_scope: SearchVersionScope,
) -> Vec<search::FoundRow> {
    service
        .find(SearchRequest {
            profile_name: profile_name.to_string(),
            table_name: Some(table_name.to_string()),
            free_query: String::new(),
            must: vec![ColumnConstraint {
                column: column_name.to_string(),
                query: query.to_string(),
                mode: MatchMode::Exact as i32,
            }],
            limit: Some(20),
            offset: None,
            order: None,
            version_scope: version_scope as i32,
            linked: Vec::new(),
            children: Vec::new(),
        })
        .await
        .expect("versioned search should succeed")
}

#[tokio::test]
async fn saving_a_version_keeps_existing_reference_versions_and_advances_new_references() {
    let pool = setup_isolated_db().await;
    let first_profile = test_profile_name(&pool).await;
    let second_profile = unique_profile_name();
    let suffix = Uuid::new_v4().simple().to_string();
    let global_table = format!("adresar_{}", &suffix[..8]);
    let local_table = "documents";
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            table_name: global_table.clone(),
            columns: vec![column("name", "text"), column("address", "text")],
            row_display_columns: vec!["name".to_string()],
            global: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    for profile in [&first_profile, &second_profile] {
        post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                rate_source_id: if profile == &second_profile {
                    "ecb".to_string()
                } else {
                    String::new()
                },
                profile_name: profile.clone(),
                table_name: local_table.to_string(),
                columns: vec![ColumnDefinition { link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32, ..column("company", &format!("link({global_table})")) }],
                accounting_currency: String::new(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    let current = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: first_profile.clone(),
            table_name: global_table.clone(),
            data: HashMap::from([
                ("name".to_string(), text("ACME")),
                ("address".to_string(), text("Old Street")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    let mut referencing_documents = Vec::new();
    for profile in [&first_profile, &second_profile] {
        let document = post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: local_table.to_string(),
                data: HashMap::from([("company".to_string(), crate::common::link_cell(current.inserted_id))]),
            },
            &indexer_tx,
        )
        .await
        .unwrap();
        referencing_documents.push((profile.clone(), document.inserted_id));
    }

    let impact = table_update_impact(
        &pool,
        TableUpdateImpactRequest {
            profile_name: first_profile.clone(),
            table_name: global_table.clone(),
            id: current.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        impact.affected_profiles,
        [first_profile.clone(), second_profile.clone()]
    );

    let refused = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: first_profile.clone(),
            table_name: global_table.clone(),
            id: current.inserted_id,
            data: HashMap::from([("name".to_string(), text("New name"))]),
            expected_revision: current.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap_err();
    assert_eq!(
        refused
            .metadata()
            .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .unwrap(),
        common::grpc_error::VERSIONED_UPDATE_CONFIRMATION_REASON,
    );

    let late_profile = unique_profile_name();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: late_profile.clone(),
            table_name: local_table.to_string(),
            columns: vec![ColumnDefinition { link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32, ..column("company", &format!("link({global_table})")) }],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let late_document = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: late_profile.clone(),
            table_name: local_table.to_string(),
            data: HashMap::from([("company".to_string(), crate::common::link_cell(current.inserted_id))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    referencing_documents.push((late_profile.clone(), late_document.inserted_id));

    let changed_impact = put_table_data_confirmed_for_timezone(
        &pool,
        PutTableDataRequest {
            profile_name: first_profile.clone(),
            table_name: global_table.clone(),
            id: current.inserted_id,
            data: HashMap::from([("name".to_string(), text("New name"))]),
            expected_revision: current.row_revision,
        },
        &indexer_tx,
        "UTC",
        None,
        vec![first_profile.clone(), second_profile.clone()],
    )
    .await
    .unwrap_err();
    assert_eq!(
        changed_impact
            .metadata()
            .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .unwrap(),
        common::grpc_error::VERSIONED_UPDATE_CONFIRMATION_REASON,
    );

    let saved_version = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: first_profile.clone(),
            table_name: global_table.clone(),
            id: current.inserted_id,
            expected_revision: current.row_revision,
        },
        Uuid::nil(),
    )
    .await
    .unwrap();
    assert_eq!(saved_version.saved_version, 1);
    assert_eq!(saved_version.current_version, 2);
    let mut expected_profiles = vec![
        first_profile.clone(),
        second_profile.clone(),
        late_profile.clone(),
    ];
    expected_profiles.sort();
    assert_eq!(saved_version.affected_profiles, expected_profiles);

    for profile in [&first_profile, &second_profile] {
        let physical = resolve_db_column_name(&pool, profile, local_table, "company").await;
        let stored: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT \"{physical}\" FROM \"{profile}\".\"{local_table}\""
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, current.inserted_id);
    }

    for profile in [&first_profile, &second_profile] {
        let physical = resolve_db_column_name(&pool, profile, local_table, "company").await;
        let stored_version: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT \"{physical}_version\" FROM \"{profile}\".\"{local_table}\""
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored_version, 1);
    }

    let old = get_table_data_version_for_timezone(
        &pool,
        GetTableDataVersionRequest {
            profile_name: first_profile.clone(),
            table_name: global_table.clone(),
            id: current.inserted_id,
            version: 1,
        },
        "UTC",
    )
    .await
    .unwrap();
    assert_eq!(old.data["address"], "Old Street");

    let updated = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: first_profile.clone(),
            table_name: global_table.clone(),
            id: current.inserted_id,
            data: HashMap::from([("address".to_string(), text("New Street"))]),
            expected_revision: saved_version.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(updated.row_revision, saved_version.row_revision + 1);

    let newest = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: second_profile.clone(),
            table_name: global_table.clone(),
            id: current.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(newest.data["address"], "New Street");

    for (profile, document_id) in referencing_documents {
        let historical_reference = get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile,
                table_name: local_table.to_string(),
                id: document_id,
            },
        )
        .await
        .unwrap();
        let company_link = &historical_reference.resolved_links["company"];
        assert_eq!(
            company_link.status,
            common::proto::kompress::tables_data::ResolvedTableLinkStatus::Superseded as i32,
        );
        assert_eq!(company_link.saved.as_ref().unwrap().version, 1);
        assert_eq!(
            company_link.saved.as_ref().unwrap().data["address"],
            "Old Street"
        );
        assert_eq!(company_link.newer.as_ref().unwrap().version, 2);
        assert_eq!(
            company_link.newer.as_ref().unwrap().data["address"],
            "New Street"
        );
    }

    let new_document = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: first_profile.clone(),
            table_name: local_table.to_string(),
            data: HashMap::from([("company".to_string(), crate::common::link_cell(current.inserted_id))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let physical = resolve_db_column_name(&pool, &first_profile, local_table, "company").await;
    let versions: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT \"{physical}_version\" FROM \"{first_profile}\".\"{local_table}\" ORDER BY id"
    )))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(versions, [1, 2]);

    let current_reference = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: first_profile,
            table_name: local_table.to_string(),
            id: new_document.inserted_id,
        },
    )
    .await
    .unwrap();
    let current_link = &current_reference.resolved_links["company"];
    assert_eq!(
        current_link.status,
        common::proto::kompress::tables_data::ResolvedTableLinkStatus::Current as i32,
    );
    assert_eq!(current_link.saved.as_ref().unwrap().version, 2);
    assert!(current_link.newer.is_none());
}

#[tokio::test]
async fn profile_table_links_are_versioned_and_require_saving_versions_too() {
    let pool = setup_isolated_db().await;
    let pool = server::db::DatabaseContext::new(pool.pool().clone());
    let profile = test_profile_name(&pool).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let companies = format!("companies_{}", &suffix[..8]);
    let documents = format!("documents_{}", &suffix[..8]);
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile.clone(),
            table_name: companies.clone(),
            columns: vec![
                column("name", "text"),
                column("ico", "text"),
                column("secret", "text"),
            ],
            row_display_columns: vec!["name".to_string(), "ico".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile.clone(),
            table_name: documents.clone(),
            columns: vec![
                ColumnDefinition { link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32, ..column("customer", &format!("link({companies})")) },
                ColumnDefinition { link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32, ..column("supplier", &format!("link({companies})")) },
            ],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let company = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            data: HashMap::from([
                ("name".to_string(), text("Old name")),
                ("ico".to_string(), text("12345678")),
                ("secret".to_string(), text("Hidden value")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let document = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            data: HashMap::from([
                ("customer".to_string(), crate::common::link_cell(company.inserted_id)),
                ("supplier".to_string(), crate::common::link_cell(company.inserted_id)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    let refused = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            id: company.inserted_id,
            data: HashMap::from([("name".to_string(), text("New name"))]),
            expected_revision: company.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap_err();
    assert_eq!(
        refused
            .metadata()
            .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .unwrap(),
        common::grpc_error::VERSIONED_UPDATE_CONFIRMATION_REASON,
    );

    let saved_version = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            id: company.inserted_id,
            expected_revision: company.row_revision,
        },
        Uuid::nil(),
    )
    .await
    .unwrap();
    assert_eq!(saved_version.affected_profiles, [profile.clone()]);
    assert_eq!(saved_version.current_version, 2);

    let customer = resolve_db_column_name(&pool, &profile, &documents, "customer").await;
    let supplier = resolve_db_column_name(&pool, &profile, &documents, "supplier").await;
    let old_versions: (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"{customer}_version\", \"{supplier}_version\" FROM \"{profile}\".\"{documents}\""
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(old_versions, (1, 1));

    let updated_company = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            id: company.inserted_id,
            data: HashMap::from([("name".to_string(), text("New name"))]),
            expected_revision: saved_version.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(updated_company.row_revision, saved_version.row_revision + 1);

    let stored_document = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            id: document.inserted_id,
        },
    )
    .await
    .unwrap();
    for link_name in ["customer", "supplier"] {
        let link = &stored_document.resolved_links[link_name];
        assert_eq!(
            link.status,
            common::proto::kompress::tables_data::ResolvedTableLinkStatus::Superseded as i32,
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
    )
    .await
    .unwrap();
    let restricted_link = &restricted_document.resolved_links["customer"];
    assert_eq!(
        restricted_link.status,
        common::proto::kompress::tables_data::ResolvedTableLinkStatus::Restricted as i32,
    );
    let restricted_saved = restricted_link.saved.as_ref().unwrap();
    assert_eq!(restricted_saved.row_display_columns, ["name", "ico"]);
    assert_eq!(
        restricted_saved.row_display_values,
        ["Old name", "12345678"]
    );
    assert_eq!(
        restricted_saved.data,
        HashMap::from([
            ("name".to_string(), "Old name".to_string()),
            ("ico".to_string(), "12345678".to_string()),
        ])
    );
    assert!(!restricted_saved.data.contains_key("secret"));
    assert!(restricted_link.newer.is_none());

    let table_revision = sqlx::query_scalar::<_, i64>(
        "SELECT definition.row_revision FROM table_definitions definition \
         JOIN schemas schema_meta ON schema_meta.id = definition.schema_id \
         WHERE schema_meta.name = $1 AND definition.table_name = $2",
    )
    .bind(&profile)
    .bind(&companies)
    .fetch_one(&pool)
    .await
    .unwrap();
    server::table_definition::set_row_display_columns(
        &pool,
        common::proto::kompress::table_definition::SetRowDisplayColumnsRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            row_display_columns: vec!["ico".to_string()],
            expected_row_version: table_revision,
        },
    )
    .await
    .unwrap();
    let refreshed_document = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            id: document.inserted_id,
        },
    )
    .await
    .unwrap();
    for link_name in ["customer", "supplier"] {
        let saved = refreshed_document.resolved_links[link_name]
            .saved
            .as_ref()
            .unwrap();
        assert_eq!(saved.row_display_columns, ["ico"]);
        assert_eq!(saved.row_display_values, ["12345678"]);
        assert_eq!(saved.data["name"], "Old name");
    }

    let new_document = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            data: HashMap::from([
                ("customer".to_string(), crate::common::link_cell(company.inserted_id)),
                ("supplier".to_string(), crate::common::link_cell(company.inserted_id)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let versions: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT \"{customer}_version\" FROM \"{profile}\".\"{documents}\" ORDER BY id"
    )))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(versions, [1, 2]);

    let current_document = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            id: new_document.inserted_id,
        },
    )
    .await
    .unwrap();
    let current_link = &current_document.resolved_links["customer"];
    assert_eq!(
        current_link.status,
        common::proto::kompress::tables_data::ResolvedTableLinkStatus::Current as i32,
    );
    assert_eq!(current_link.saved.as_ref().unwrap().version, 2);
    assert!(current_link.newer.is_none());

    let delete_request = DeleteTableDataRequest {
        profile_name: profile.clone(),
        table_name: companies.clone(),
        record_id: company.inserted_id,
        expected_revision: updated_company.row_revision,
    };
    let delete_error = delete_table_data(&pool, delete_request, &indexer_tx, None)
        .await
        .unwrap_err();
    assert_eq!(delete_error.code(), tonic::Code::FailedPrecondition);

    let saved_current = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            id: company.inserted_id,
            expected_revision: updated_company.row_revision,
        },
        Uuid::nil(),
    )
    .await
    .unwrap();
    assert_eq!(saved_current.saved_version, 2);
    assert_eq!(saved_current.current_version, 3);

    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            record_id: company.inserted_id,
            expected_revision: saved_current.row_revision,
        },
        &indexer_tx,
        None,
    )
    .await
    .unwrap();

    let historical_document = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            id: document.inserted_id,
        },
    )
    .await
    .unwrap();
    let historical_link = &historical_document.resolved_links["customer"];
    assert_eq!(
        historical_link.saved.as_ref().unwrap().data["name"],
        "Old name"
    );
    assert_eq!(
        historical_link.status,
        common::proto::kompress::tables_data::ResolvedTableLinkStatus::Deleted as i32,
    );
    assert!(historical_link.newer.is_none());

    let current_version_document = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            id: new_document.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        current_version_document.data["customer"],
        company.inserted_id.to_string(),
    );
    let deleted_current_link = &current_version_document.resolved_links["customer"];
    assert_eq!(
        deleted_current_link.status,
        common::proto::kompress::tables_data::ResolvedTableLinkStatus::Deleted as i32,
    );
    let deleted_current_version = deleted_current_link.saved.as_ref().unwrap();
    assert_eq!(deleted_current_version.version, 2);
    assert_eq!(deleted_current_version.data["name"], "New name");
    assert!(deleted_current_link.newer.is_none());

    // Saved versions are immutable for every writer; only the table owner can
    // simulate a lost version by lifting the trigger inside one transaction.
    let mut lost_version = pool.pool().begin().await.unwrap();
    sqlx::query("ALTER TABLE table_row_versions DISABLE TRIGGER table_row_versions_immutable")
        .execute(&mut *lost_version)
        .await
        .unwrap();
    sqlx::query(
        "DELETE FROM table_row_versions WHERE table_definition_id = (\
             SELECT definition.id FROM table_definitions definition \
             JOIN schemas schema_meta ON schema_meta.id = definition.schema_id \
             WHERE schema_meta.name = $1 AND definition.table_name = $2\
         ) AND source_row_id = $3 AND version_number = 1",
    )
    .bind(&profile)
    .bind(&companies)
    .bind(company.inserted_id)
    .execute(&mut *lost_version)
    .await
    .unwrap();
    sqlx::query("ALTER TABLE table_row_versions ENABLE TRIGGER table_row_versions_immutable")
        .execute(&mut *lost_version)
        .await
        .unwrap();
    lost_version.commit().await.unwrap();
    let unavailable_document = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile,
            table_name: documents,
            id: document.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        unavailable_document.data["customer"],
        company.inserted_id.to_string(),
    );
    let unavailable_link = &unavailable_document.resolved_links["customer"];
    assert_eq!(
        unavailable_link.status,
        common::proto::kompress::tables_data::ResolvedTableLinkStatus::Unavailable as i32,
    );
    assert!(unavailable_link.saved.is_none());
    assert!(unavailable_link.newer.is_none());
}

#[tokio::test]
async fn batched_links_preserve_typed_values_across_targets_and_position_reads() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let companies = format!("typed_companies_{}", &suffix[..8]);
    let products = format!("typed_products_{}", &suffix[..8]);
    let documents = format!("typed_documents_{}", &suffix[..8]);
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile.clone(),
            table_name: companies.clone(),
            columns: vec![
                column("name", "text"),
                column("credit_limit", "numeric"),
                money_column("balance"),
                column("active", "boolean"),
                column("registered_at", "instant"),
                column("registered_on", "date"),
            ],
            row_display_columns: vec!["name".to_string(), "credit_limit".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile.clone(),
            table_name: products.clone(),
            columns: vec![column("sku", "text")],
            row_display_columns: vec!["sku".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            profile_name: profile.clone(),
            table_name: documents.clone(),
            columns: vec![
                ColumnDefinition { link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32, ..column("company", &format!("link({companies})")) },
                column("product", &format!("link({products})")),
            ],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let company = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            data: HashMap::from([
                ("name".to_string(), text("Old company")),
                ("credit_limit".to_string(), crate::common::decimal_cell("1234.5000")),
                ("balance".to_string(), crate::common::money_cell("25.50", "EUR")),
                ("active".to_string(), boolean(true)),
                ("registered_at".to_string(), crate::common::temporal_cell("2024-01-15T10:30:00")),
                ("registered_on".to_string(), crate::common::temporal_cell("2024-01-15")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let product = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: products.clone(),
            data: HashMap::from([("sku".to_string(), text("SKU-1"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let document = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            data: HashMap::from([
                ("company".to_string(), crate::common::link_cell(company.inserted_id)),
                ("product".to_string(), crate::common::link_cell(product.inserted_id)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    let saved_version = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            id: company.inserted_id,
            expected_revision: company.row_revision,
        },
        Uuid::nil(),
    )
    .await
    .unwrap();
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            id: company.inserted_id,
            data: HashMap::from([
                ("name".to_string(), text("New company")),
                ("credit_limit".to_string(), crate::common::decimal_cell("9876.2500")),
                ("balance".to_string(), crate::common::money_cell("30.75", "EUR")),
                ("active".to_string(), boolean(false)),
                ("registered_at".to_string(), crate::common::temporal_cell("2025-02-16T11:45:00")),
                ("registered_on".to_string(), crate::common::temporal_cell("2025-02-16")),
            ]),
            expected_revision: saved_version.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    let by_id = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            id: document.inserted_id,
        },
    )
    .await
    .unwrap();
    let mut by_position = get_table_data_by_position(
        &pool,
        GetTableDataByPositionRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            position: 1,
            record_id: 0,
            navigation_mode: RowNavigationMode::Position as i32,
        },
    )
    .await
    .unwrap();
    by_position.navigation = None;
    assert_eq!(by_position, by_id);

    let saved_company = get_table_data_version_for_timezone(
        &pool,
        GetTableDataVersionRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            id: company.inserted_id,
            version: 1,
        },
        "UTC",
    )
    .await
    .unwrap();
    let current_company = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            id: company.inserted_id,
        },
    )
    .await
    .unwrap();
    let company_link = &by_id.resolved_links["company"];
    assert_eq!(
        company_link.status,
        common::proto::kompress::tables_data::ResolvedTableLinkStatus::Superseded as i32,
    );
    let saved = company_link.saved.as_ref().unwrap();
    let newer = company_link.newer.as_ref().unwrap();
    assert_eq!(saved.data, saved_company.data);
    assert_eq!(saved.row_display_columns, saved_company.row_display_columns);
    assert_eq!(saved.row_display_values, saved_company.row_display_values);
    assert_eq!(newer.data, current_company.data);
    assert_eq!(newer.row_display_values, current_company.row_display_values);
    assert_eq!(
        newer.changed_fields.iter().cloned().collect::<HashSet<_>>(),
        HashSet::from([
            "active".to_string(),
            "balance".to_string(),
            "credit_limit".to_string(),
            "name".to_string(),
            "registered_at".to_string(),
            "registered_on".to_string(),
        ]),
    );

    let product_link = &by_id.resolved_links["product"];
    assert_eq!(
        product_link.status,
        common::proto::kompress::tables_data::ResolvedTableLinkStatus::Current as i32,
    );
    assert_eq!(product_link.saved.as_ref().unwrap().data["sku"], "SKU-1");
    assert!(product_link.newer.is_none());

    let document_without_product = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            data: HashMap::from([("company".to_string(), crate::common::link_cell(company.inserted_id))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let nullable = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile,
            table_name: documents,
            id: document_without_product.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(nullable.data["product"], "");
    assert!(!nullable.resolved_links.contains_key("product"));
    assert_eq!(
        nullable.resolved_links["company"].status,
        common::proto::kompress::tables_data::ResolvedTableLinkStatus::Current as i32,
    );
}
