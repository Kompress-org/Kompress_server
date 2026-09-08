use common::proto::komp_ac::{
    search2, table_definition as td, table_structure, tables_data as data,
};
use data::tables_data_server::TablesData;
use search2::search2_server::Search2;
use server::auth::{jwt::Claims, rbac};
use server::catalog::{registration, table_spec::*};
use server::db::DatabaseContext;
use server::table_definition::grpc::TableDefinitionService;
use server::tables_data::grpc::TablesDataService;
use sqlx::PgPool;
use std::collections::HashMap;
use td::table_definition_server::TableDefinition;
use tonic::{Code, Request};
use uuid::Uuid;

fn request<T>(actor: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

async fn setup(pool: &PgPool) -> (DatabaseContext, Uuid) {
    server::db::migrate(pool).await.unwrap();
    match rbac::init_rbac(pool).await {
        Ok(()) => {}
        Err(server::auth::error::AuthError::ConfigError(message))
            if message == "RBAC already initialized" =>
        {
            rbac::reload(pool).await.unwrap()
        }
        Err(error) => panic!("{error}"),
    }
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(pool)
        .await
        .unwrap();
    let db = DatabaseContext::uncached(pool.clone());
    for profile in ["first", "second"] {
        server::table_definition::post_table_definition(
            &db,
            td::PostTableDefinitionRequest {
                profile_name: profile.into(),
                table_name: "notes".into(),
                columns: vec![td::ColumnDefinition {
                    name: "Note".into(),
                    field_type: "text".into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["Note".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        set_modules(&db, actor, profile, &["documents_text"])
            .await
            .unwrap();
    }
    (db, actor)
}

async fn set_modules(
    db: &DatabaseContext,
    actor: Uuid,
    profile: &str,
    modules: &[&str],
) -> Result<(), tonic::Status> {
    TableDefinitionService::new(db.clone())
        .set_module_configuration(request(
            actor,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName(profile.into())),
                }),
                enabled_modules: modules.iter().map(|module| module.to_string()).collect(),
            },
        ))
        .await
        .map(|_| ())
}

fn declaration() -> TableSpec {
    TableSpec {
        name: "registered_notes".into(),
        storage: StorageSpec {
            schema: "public".into(),
            relation: "migrated_records".into(),
            columns: vec![
                ColumnSpec {
                    physical_name: "title".into(),
                    display_name: "Document label".into(),
                    column_type: ColumnType::Text,
                    required: true,
                },
                ColumnSpec {
                    physical_name: "number".into(),
                    display_name: "title".into(),
                    column_type: ColumnType::Integer,
                    required: true,
                },
            ],
            row_scope: RowScope::Profile {
                column: "schema_id".into(),
            },
            deletion: DeletionPolicy::None,
            history: HistoryPolicy::CurrentOnly,
            navigation: NavigationPolicy::Direct,
            created_at: None,
        },
        row_display_columns: vec!["Document label".into()],
    }
}

async fn attach(db: &DatabaseContext, profile: &str, spec: &TableSpec) -> i64 {
    let schema_id = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(profile)
        .fetch_one(db)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    let id = registration::register(&mut tx, "documents_text", schema_id, profile, spec)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    id
}

fn text(value: &str) -> prost_types::Value {
    prost_types::Value {
        kind: Some(prost_types::value::Kind::StringValue(value.into())),
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn migrated_storage_uses_ordinary_grants_and_scopes_every_read(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE migrated_records (id BIGINT PRIMARY KEY, schema_id BIGINT NOT NULL, title TEXT NOT NULL, number INTEGER NOT NULL, hidden_output BYTEA NOT NULL)")
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO migrated_records SELECT sample.id, profile.id, sample.title, sample.number, decode('abcdef', 'hex')
        FROM (VALUES (1::BIGINT, 'first', 'Allowed A', 41), (2, 'second', 'Private B', 42), (9, 'first', 'Allowed C', 43)) sample(id, profile, title, number)
        JOIN schemas profile ON profile.name = sample.profile")
        .execute(&pool).await.unwrap();
    let first_id = attach(&db, "first", &declaration()).await;
    let second_id = attach(&db, "second", &declaration()).await;
    assert_ne!(first_id, second_id);
    let reader: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('reader', 'accountant', 'SK') RETURNING id")
        .fetch_one(&pool).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:first/registered_notes', 'read'), ('accountant', 'data:first/registered_notes', 'insert'), ('accountant', 'data:first/links', 'read')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer.clone(),
    };
    let read = |profile: &str, id| data::GetTableDataRequest {
        profile_name: profile.into(),
        table_name: "registered_notes".into(),
        id,
    };
    let own = rows
        .get_table_data(request(reader, read("first", 1)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(own.data["Document label"], "Allowed A");
    assert_eq!(own.data["title"], "41");
    assert_eq!(own.row_version, 1);
    assert!(!own.data.contains_key("hidden_output"));
    assert!(!own.data.contains_key("schema_id"));
    assert_eq!(
        rows.get_table_data_version(request(
            reader,
            data::GetTableDataVersionRequest {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
                id: 1,
                version: 2,
            }
        ))
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    assert_eq!(
        rows.get_table_data(request(reader, read("first", 2)))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        rows.get_table_data(request(reader, read("second", 2)))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        rows.get_table_data(request(admin, read("first", 2)))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        rows.get_table_data_count(request(
            reader,
            data::GetTableDataCountRequest {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
            }
        ))
        .await
        .unwrap()
        .into_inner()
        .count,
        2
    );
    let last = rows
        .get_last_table_data(request(
            reader,
            data::GetLastTableDataRequest {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
                navigation_mode: data::RowNavigationMode::Position as i32,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(last.last_id, 9);
    assert_eq!(last.navigation.unwrap().total, 2);
    let ranked = rows
        .get_table_data_by_position(request(
            reader,
            data::GetTableDataByPositionRequest {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
                record_id: 9,
                navigation_mode: data::RowNavigationMode::Position as i32,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ranked.navigation.unwrap().current, 2);
    assert_eq!(
        rows.get_table_data_by_position(request(
            reader,
            data::GetTableDataByPositionRequest {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
                record_id: 4,
                navigation_mode: data::RowNavigationMode::Position as i32,
                ..Default::default()
            }
        ))
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    let adjacent = rows
        .get_adjacent_table_data(request(
            reader,
            data::GetAdjacentTableDataRequest {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
                anchor_id: 1,
                direction: data::RowIdDirection::Next as i32,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(adjacent.row.unwrap().data["id"], "9");

    let catalog = TableDefinitionService::new(db.clone())
        .get_table_catalog(request(
            reader,
            td::GetTableCatalogRequest {
                profile_name: Some("first".into()),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(catalog.tables.len(), 1);
    assert_eq!(
        catalog.tables[0].table_kind,
        td::ManagedTableKind::System as i32
    );
    assert!(!catalog.tables[0].global);
    let structure = server::table_structure::get_table_structure(
        &pool,
        table_structure::GetTableStructureRequest {
            profile_name: "first".into(),
            table_names: vec!["registered_notes".into()],
        },
    )
    .await
    .unwrap();
    let columns = &structure.table_structures["registered_notes"].columns;
    assert!(columns.iter().any(|column| column.name == "Document label"));
    assert!(
        columns
            .iter()
            .all(|column| column.name != "hidden_output" && column.name != "schema_id")
    );

    let search = server::search::structured::grpc::Search2Service {
        db_pool: pool.clone(),
    };
    let results = search
        .search_table(request(
            reader,
            search2::Search2Request {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(results.total_count, 2);
    assert!(
        results
            .hits
            .iter()
            .all(|hit| !hit.content_json.contains("hidden_output")
                && !hit.content_json.contains("Private B"))
    );
    let results = search
        .search_table(request(
            reader,
            search2::Search2Request {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
                column_filters: vec![search2::ColumnFilter {
                    column_name: "title".into(),
                    filter_type: search2::FilterType::Equals as i32,
                    value: "41".into(),
                    value2: None,
                }],
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(results.hits.len(), 1);
    assert_eq!(results.hits[0].id, 1);
    assert!(
        search
            .search_table(request(
                reader,
                search2::Search2Request {
                    profile_name: "first".into(),
                    table_name: "registered_notes".into(),
                    order_by: Some("hidden_output".into()),
                    ..Default::default()
                }
            ))
            .await
            .is_err()
    );

    assert_eq!(
        rows.post_table_data(request(
            reader,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
                data: HashMap::new(),
            }
        ))
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "first".into(),
            table_name: "links".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "reference".into(),
                    field_type: "link(registered_notes)".into(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Copied label".into(),
                    field_type: "text".into(),
                    ..Default::default()
                },
            ],
            row_display_columns: vec!["reference".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let links_id = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = (SELECT id FROM schemas WHERE name = 'first') AND table_name = 'links'")
        .fetch_one(&pool).await.unwrap();
    server::table_script::post_table_script(
        &pool,
        common::proto::komp_ac::table_script::PostTableScriptRequest {
            table_definition_id: links_id,
            target_column: "Copied label".into(),
            script: r#"(steel_get_column "reference" "Document label")"#.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut narrowed = declaration();
    narrowed
        .storage
        .columns
        .retain(|column| column.physical_name != "title");
    narrowed.row_display_columns = vec!["title".into()];
    let schema_id = sqlx::query_scalar("SELECT schema_id FROM table_definitions WHERE id = $1")
        .bind(first_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    assert_eq!(
        registration::register(&mut tx, "documents_text", schema_id, "first", &narrowed)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    tx.rollback().await.unwrap();
    let linked = server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "links".into(),
            data: HashMap::from([("reference".into(), text("Allowed A"))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    assert!(
        server::tables_data::post_table_data(
            &db,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: "links".into(),
                data: HashMap::from([("reference".into(), text("2"))]),
            },
            &indexer
        )
        .await
        .is_err()
    );
    let linked = rows
        .get_table_data(request(
            reader,
            data::GetTableDataRequest {
                profile_name: "first".into(),
                table_name: "links".into(),
                id: linked.inserted_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        linked.resolved_links["reference"]
            .saved
            .as_ref()
            .unwrap()
            .data["Document label"],
        "Allowed A"
    );
    assert_eq!(linked.data["Copied label"], "Allowed A");
    assert_eq!(
        set_modules(&db, admin, "first", &[])
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );

    let mut tx = db.begin().await.unwrap();
    assert!(
        server::tables_data::changes::record(
            &mut tx,
            "first",
            "registered_notes",
            2,
            server::tables_data::changes::RowChange::Upsert
        )
        .await
        .is_err()
    );
    tx.rollback().await.unwrap();
    let jobs: Vec<i64> = sqlx::query_scalar("SELECT row_id FROM search_index_outbox WHERE profile_name = 'first' AND table_name = 'registered_notes' ORDER BY row_id")
        .fetch_all(&pool).await.unwrap();
    assert_eq!(jobs, vec![1, 9]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn registration_reconciles_metadata_without_ddl_and_rejects_invalid_storage(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE migrated_records (id BIGINT PRIMARY KEY, schema_id BIGINT NOT NULL, title TEXT NOT NULL, number INTEGER NOT NULL, private_data BYTEA)")
        .execute(&pool).await.unwrap();
    let relation_oid: i64 = sqlx::query_scalar("SELECT 'migrated_records'::regclass::OID::BIGINT")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut spec = declaration();
    let id = attach(&db, "first", &spec).await;
    let columns: Vec<(String, i64)> = sqlx::query_as("SELECT physical_name, id FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY physical_name")
        .bind(id).fetch_all(&pool).await.unwrap();
    assert_eq!(attach(&db, "first", &spec).await, id);
    spec.storage.columns[0].display_name = "Label".into();
    spec.storage.columns.reverse();
    spec.row_display_columns = vec!["Label".into()];
    assert_eq!(attach(&db, "first", &spec).await, id);
    let retained: Vec<(String, i64)> = sqlx::query_as("SELECT physical_name, id FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY physical_name")
        .bind(id).fetch_all(&pool).await.unwrap();
    assert_eq!(retained, columns);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT 'migrated_records'::regclass::OID::BIGINT")
            .fetch_one(&pool)
            .await
            .unwrap(),
        relation_oid
    );
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    for invalid in [
        {
            let mut spec = spec.clone();
            spec.storage.columns[0].column_type = ColumnType::Boolean;
            spec
        },
        {
            let mut spec = spec.clone();
            spec.storage.columns[1].display_name = "title".into();
            spec
        },
        {
            let mut spec = spec.clone();
            spec.storage.relation = "missing_relation".into();
            spec
        },
        {
            let mut spec = spec.clone();
            spec.storage.row_scope = RowScope::Profile {
                column: "missing_owner".into(),
            };
            spec
        },
    ] {
        let mut tx = db.begin().await.unwrap();
        assert!(
            registration::register(&mut tx, "documents_text", schema_id, "first", &invalid)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
    }
    sqlx::query("CREATE TABLE wrong_ids (id INTEGER PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let mut wrong_ids = spec.clone();
    wrong_ids.name = "wrong_ids".into();
    wrong_ids.storage.relation = "wrong_ids".into();
    wrong_ids.storage.columns.clear();
    wrong_ids.row_display_columns.clear();
    let mut tx = db.begin().await.unwrap();
    assert_eq!(
        registration::register(&mut tx, "documents_text", schema_id, "first", &wrong_ids)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    tx.rollback().await.unwrap();
    set_modules(&db, admin, "first", &[]).await.unwrap();
    assert!(
        server::catalog::table_source::load(&pool, id)
            .await
            .is_err()
    );
    set_modules(&db, admin, "first", &["documents_text"])
        .await
        .unwrap();
    assert_eq!(attach(&db, "first", &spec).await, id);
}
