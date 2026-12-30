use common::cell_input::value_writes;
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use common::proto::kompress::table_definition::{
    ColumnDefinition, LinkMode, LinkedValueDefinition, PostTableDefinitionRequest,
};
use common::proto::kompress::table_script::PostTableScriptRequest;
use common::proto::kompress::tables_data::{
    GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::table_definition::post_table_definition;
use server::table_script::post_table_script;
use server::tables_data::{get_table_data, post_table_data, put_table_data};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::common::{link_cell, setup_isolated_db, test_profile_name};

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

async fn define(
    pool: &DatabaseContext,
    profile: &str,
    table: &str,
    columns: Vec<ColumnDefinition>,
) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
            columns,
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

async fn table_id(pool: &DatabaseContext, profile: &str, table: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition \
         JOIN schemas schema_meta ON schema_meta.id = definition.schema_id \
         WHERE schema_meta.name = $1 AND definition.table_name = $2",
    )
    .bind(profile)
    .bind(table)
    .fetch_one(pool)
    .await
    .unwrap()
}

fn assert_immutable(result: Result<sqlx::postgres::PgQueryResult, sqlx::Error>) {
    let error = result.expect_err("saved row versions must be immutable");
    assert_eq!(
        error
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("55000")
    );
}

#[tokio::test]
#[serial_test::serial(db)]
async fn named_versions_reject_update_delete_and_truncate() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let companies = format!("companies_{}", &Uuid::new_v4().simple().to_string()[..8]);
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);
    define(&pool, &profile, &companies, vec![column("name", "text")]).await;
    let company = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            data: value_writes([("name".to_string(), text("Acme"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    super::lifecycle_policy_test::save_named(
        &pool, &profile, &companies, company.inserted_id, company.row_revision,
    ).await.unwrap();

    assert_immutable(
        sqlx::query("UPDATE record_versions SET name = '' WHERE row_id = $1")
            .bind(company.inserted_id)
            .execute(&pool)
            .await,
    );
    assert_immutable(
        sqlx::query("DELETE FROM record_versions WHERE row_id = $1")
            .bind(company.inserted_id)
            .execute(&pool)
            .await,
    );
    assert_immutable(
        sqlx::query("TRUNCATE record_versions, record_version_contexts, record_version_tables_map, record_table_versions, record_version_members, record_version_copies")
            .execute(&pool)
            .await,
    );
    for statement in [
        "UPDATE record_states SET content = '{}'::jsonb",
        "DELETE FROM record_paths",
        "DELETE FROM record_version_contexts",
        "DELETE FROM record_version_tables_map",
        "DELETE FROM record_table_versions",
        "DELETE FROM record_version_members",
        "UPDATE record_version_copies SET row_revision = 0",
        "DELETE FROM record_version_copies",
        "TRUNCATE record_version_copies",
        "DELETE FROM record_version_evidence",
    ] {
        assert_immutable(sqlx::query(sqlx::AssertSqlSafe(statement)).execute(&pool).await);
    }
    let kept: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM record_versions WHERE row_id = $1")
            .bind(company.inserted_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(kept, 1);
}

#[tokio::test]
async fn lookup_projection_reads_empty_once_its_target_is_deleted() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let companies = format!("companies_{}", &suffix[..8]);
    let orders = format!("orders_{}", &suffix[..8]);
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);
    define(&pool, &profile, &companies, vec![column("name", "text")]).await;
    define(
        &pool,
        &profile,
        &orders,
        vec![
            column("company", &format!("link({companies})")),
            ColumnDefinition {
                name: "company_name".into(),
                linked_value: Some(LinkedValueDefinition {
                    link_column: "company".into(),
                    source_column: "name".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
    )
    .await;
    let company = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            data: value_writes([("name".to_string(), text("Acme"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let order = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: orders.clone(),
            data: value_writes([("company".to_string(), link_cell(company.inserted_id))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let read = || {
        get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile.clone(),
                table_name: orders.clone(),
                id: order.inserted_id,
            },
        )
    };
    assert_eq!(read().await.unwrap().data["company_name"], "Acme");

    // The public API refuses to delete a row a LOOKUP link uses, and the database
    // refuses a write that does not refresh its readers. Even with both bypassed,
    // the live value must not stay readable.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL session_replication_role = replica").execute(&mut *tx).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{profile}\".\"{companies}\" SET deleted = TRUE WHERE id = $1"
    )))
    .bind(company.inserted_id)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(read().await.unwrap().data["company_name"], "");
}

#[tokio::test]
async fn scripts_read_accepted_link_values_without_a_saved_source_version() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let companies = format!("companies_{}", &suffix[..8]);
    let documents = format!("documents_{}", &suffix[..8]);
    let (indexer_tx, _indexer_rx) = mpsc::channel(32);
    define(&pool, &profile, &companies, vec![column("name", "text")]).await;
    define(
        &pool,
        &profile,
        &documents,
        vec![
            ColumnDefinition {
                link_mode: LinkMode::Copied as i32,
                ..column("customer", &format!("link({companies})"))
            },
            column("customer_name", "text"),
            column("note", "text"),
        ],
    )
    .await;
    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id(&pool, &profile, &documents).await,
            target_column: "customer_name".into(),
            script: r#"(steel_get_column "customer" "name")"#.into(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap();

    let company = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            data: value_writes([("name".to_string(), text("Old name"))]),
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
            data: value_writes([
                ("customer".to_string(), link_cell(company.inserted_id)),
                ("customer_name".to_string(), text("Old name")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: companies.clone(),
            id: company.inserted_id,
            data: value_writes([("name".to_string(), text("New name"))]),
            expected_revision: company.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    let read_document = || {
        get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile.clone(),
                table_name: documents.clone(),
                id: document.inserted_id,
            },
        )
    };
    let revision: i64 = read_document().await.unwrap().data["row_revision"]
        .parse()
        .unwrap();

    // Recalculating the document reads the customer it saved, not the newer one.
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: documents.clone(),
            id: document.inserted_id,
            data: value_writes([("note".to_string(), text("recalculate"))]),
            expected_revision: revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(
        read_document().await.unwrap().data["customer_name"],
        "Old name"
    );

    // Simulate lost evidence. The editor must mark the copy unavailable and
    // the next recalculation must fail instead of substituting "New name".
    sqlx::query("DELETE FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = $2")
        .bind(table_id(&pool, &profile, &documents).await).bind(document.inserted_id)
        .execute(&*pool).await.unwrap();
    let row = read_document().await.unwrap();
    assert!(row.resolved_links["customer"].saved.is_none());
    let refused = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(), table_name: documents.clone(), id: document.inserted_id,
            data: value_writes([("note".to_string(), text("missing copy"))]),
            expected_revision: row.data["row_revision"].parse().unwrap(),
        },
        &indexer_tx,
    ).await;
    assert!(refused.is_err());
    assert_eq!(read_document().await.unwrap().data["customer_name"], "Old name");
}
