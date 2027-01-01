#[path = "common/mod.rs"]
mod test_support;

use common::cell_input::value_writes;
use common::proto::kompress::{
    search2, table_definition as td, table_structure, tables_data as data,
};
use data::tables_data_server::TablesData;
use search2::search2_server::Search2;
use server::auth::{jwt::Claims, rbac};
use server::catalog::module_tables::exposure::ExposedTable;
use server::catalog::module_tables::{registration, table_spec::*};
use server::db::DatabaseContext;
use server::table_definition::grpc::TableDefinitionService;
use server::tables_data::grpc::TablesDataService;
use sqlx::PgPool;
use std::collections::HashMap;
use td::table_definition_server::TableDefinition;
use tonic::{Code, Request};
use uuid::Uuid;

#[path = "module_table_registration/companies.rs"]
mod companies;
#[path = "module_table_registration/module_system.rs"]
mod module_system;
#[path = "module_table_registration/profile_isolation.rs"]
mod profile_isolation;
#[path = "module_table_registration/support.rs"]
mod support;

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
        set_modules(&db, actor, profile, &["documents"])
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
                data_access_updates: Vec::new(),
                accounting_currency: String::new(),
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
                    column_type: ColumnType::Text,
                    not_null: true,
                },
                ColumnSpec {
                    physical_name: "number".into(),
                    column_type: ColumnType::Integer,
                    not_null: true,
                },
            ],
            row_scope: RowScope::Profile {
                column: "schema_id".into(),
            },
            row_writes: RowWritePolicy::Module,
            links: Vec::new(),
            projections: Vec::new(),
            deletion: DeletionPolicy::None,
            revision_policy: RevisionPolicy::Constant,
            navigation: NavigationPolicy::Direct,
            created_at: None,
        },
        defaults: TableDefaults {
            columns: vec![
                ColumnDefaults {
                    physical_name: "title".into(),
                    display_name: "Document label".into(),
                    required: true,
                    logical_type: None,
                    hidden_from_forms: false,
                },
                ColumnDefaults {
                    physical_name: "number".into(),
                    display_name: "title".into(),
                    required: true,
                    logical_type: None,
                    hidden_from_forms: false,
                },
            ],
            row_display_columns: vec!["title".into()],
        },
    }
}

async fn attach(db: &DatabaseContext, profile: &str, spec: &TableSpec) -> i64 {
    let schema_id = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(profile)
        .fetch_one(db)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    let id = registration::register(&mut tx, "documents", schema_id, profile, spec)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    id
}

async fn attach_exposed(db: &DatabaseContext, profile: &str, table: &ExposedTable) -> i64 {
    let schema_id = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(profile)
        .fetch_one(db)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    let id = registration::register_exposed(&mut tx, "documents", schema_id, profile, table)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    id
}

fn text(value: &str) -> common::proto::kompress::common::CellValue {
    common::proto::kompress::common::CellValue {
        kind: Some(common::proto::kompress::common::cell_value::Kind::Text(value.into())),
    }
}

async fn enable_versions(rows: &TablesDataService, admin: Uuid, profile: &str, table: &str) {
    rows.set_record_version_policy(request(admin, data::SetRecordVersionPolicyRequest {
        profile_name: profile.into(),
        table_name: table.into(),
        manual: true,
        ..Default::default()
    })).await.unwrap();
}

fn version_request(profile: &str, table: &str, id: i64, revision: i64) -> data::CreateRecordVersionRequest {
    data::CreateRecordVersionRequest {
        profile_name: profile.into(),
        table_name: table.into(),
        id,
        expected_revision: revision,
        version_review_token: String::new(),
        name: "Reviewed".into(),
        operation_id: Uuid::new_v4().to_string(),
    }
}

async fn reviewed_version(
    db: &DatabaseContext, profile: &str, table: &str, id: i64, revision: i64,
) -> data::CreateRecordVersionRequest {
    let mut request = version_request(profile, table, id, revision);
    request.version_review_token = server::tables_data::get_table_data(db, data::GetTableDataRequest {
        profile_name: profile.into(), table_name: table.into(), id,
    }).await.unwrap().version_review_token;
    request
}

async fn lifecycle_writer(pool: &PgPool) -> Uuid {
    sqlx::query(
        "INSERT INTO roles (name, kind, built_in) VALUES ('lifecycle_writer', 'data', FALSE)",
    )
    .execute(pool)
    .await
    .unwrap();
    let actor = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('lifecycle_writer', 'lifecycle_writer', 'SK') RETURNING id")
        .fetch_one(pool).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('lifecycle_writer', 'data:first/*', 'read'), ('lifecycle_writer', 'data:first/*', 'update'), ('lifecycle_writer', 'data:first/*', 'delete')")
        .execute(pool).await.unwrap();
    rbac::reload(pool).await.unwrap();
    actor
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn smallint_storage_registers_and_reads_boundaries_and_nulls(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE smallint_records (id BIGINT PRIMARY KEY, schema_id BIGINT NOT NULL, quantity_type SMALLINT NOT NULL, optional_count SMALLINT)")
        .execute(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO smallint_records SELECT sample.id, profile.id, sample.quantity_type, sample.optional_count
         FROM (VALUES (1::BIGINT, 'first', -32768, NULL::INTEGER), (2, 'first', 0, -32768),
                      (3, 'first', 32767, 32767), (4, 'second', 1, 1)) sample(id, profile, quantity_type, optional_count)
         JOIN schemas profile ON profile.name = sample.profile",
    ).execute(&pool).await.unwrap();
    let exposure = ExposedTable::shared("smallint_records")
        .alias("quantity_type", "Quantity type")
        .alias("optional_count", "Optional count");
    let table_id = attach_exposed(&db, "first", &exposure).await;
    let source = server::catalog::shared::table_source::load(&db, table_id)
        .await
        .unwrap();
    let storage = source.storage.as_ref().unwrap();
    assert!(
        storage
            .columns
            .iter()
            .all(|column| column.column_type == ColumnType::SmallInt)
    );
    let read_sql = format!(
        "SELECT quantity_type, optional_count FROM {} source ORDER BY id",
        source.read_sql()
    );
    let values: Vec<(i32, Option<i32>)> = sqlx::query_as(sqlx::AssertSqlSafe(read_sql))
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(
        values,
        vec![(-32768, None), (0, Some(-32768)), (32767, Some(32767))]
    );
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let rows = TablesDataService {
        db_pool: db,
        indexer_tx: indexer,
    };
    for (id, expected) in [(1, "-32768"), (2, "0"), (3, "32767")] {
        let row = rows
            .get_table_data(request(
                admin,
                data::GetTableDataRequest {
                    profile_name: "first".into(),
                    table_name: "smallint_records".into(),
                    id,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(row.data["Quantity type"], expected);
        assert!(!row.data.contains_key("quantity_type"));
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
    let exposure = ExposedTable::shared("migrated_records")
        .named("registered_notes")
        .columns(["title", "number"])
        .alias("title", "Document label")
        .alias("number", "title")
        .display_by("title");
    let first_id = attach_exposed(&db, "first", &exposure).await;
    let second_id = attach_exposed(&db, "second", &exposure).await;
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
    assert_eq!(own.data["row_revision"], "1");
    assert!(!own.data.contains_key("hidden_output"));
    assert!(!own.data.contains_key("schema_id"));
    assert_eq!(
        rows.get_record_version(request(
            reader,
            data::GetRecordVersionRequest {
                profile_name: "first".into(),
                table_name: "registered_notes".into(),
                id: 1,
                version_id: 2,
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
    assert_ne!(
        catalog.tables[0].table_kind,
        td::ManagedTableKind::Dynamic as i32
    );
    assert!(!catalog.tables[0].global);
    assert!(matches!(
        &catalog.tables[0].group,
        Some(td::profile_tree_response::table::Group::Module(module)) if module.id == "documents"
    ));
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

    let mut insert = request(
        reader,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "registered_notes".into(),
            data: HashMap::new(),
        },
    );
    insert.metadata_mut().insert(
        "idempotency-key",
        Uuid::new_v4().to_string().parse().unwrap(),
    );
    insert.metadata_mut().insert(
        "operation-created-at",
        jiff::Timestamp::now().to_string().parse().unwrap(),
    );
    assert_eq!(
        rows.post_table_data(insert).await.unwrap_err().code(),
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
                    link_mode: td::LinkMode::Copied as i32,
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
        common::proto::kompress::table_script::PostTableScriptRequest {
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
    narrowed
        .defaults
        .columns
        .retain(|column| column.physical_name != "title");
    narrowed.defaults.row_display_columns = vec!["number".into()];
    let schema_id = sqlx::query_scalar("SELECT schema_id FROM table_definitions WHERE id = $1")
        .bind(first_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    assert_eq!(
        registration::register(&mut tx, "documents", schema_id, "first", &narrowed)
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
            data: value_writes([
                ("reference".into(), text("Allowed A")),
                ("Copied label".into(), text("Allowed A")),
            ]),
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
                data: value_writes([
                    ("reference".into(), crate::test_support::link_cell(2)),
                    ("Copied label".into(), text("Private B")),
                ]),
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
            .effective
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
async fn registration_reconciles_metadata_without_changing_columns_and_rejects_invalid_storage(
    pool: PgPool,
) {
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
    spec.defaults.columns[0].display_name = "Label".into();
    spec.storage.columns.reverse();
    spec.defaults.row_display_columns = vec!["title".into()];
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
            spec.defaults.columns[0].display_name = "title".into();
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
            registration::register(&mut tx, "documents", schema_id, "first", &invalid)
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
    wrong_ids.defaults.columns.clear();
    wrong_ids.defaults.row_display_columns.clear();
    let mut tx = db.begin().await.unwrap();
    assert_eq!(
        registration::register(&mut tx, "documents", schema_id, "first", &wrong_ids)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    tx.rollback().await.unwrap();
    set_modules(&db, admin, "first", &[]).await.unwrap();
    assert!(
        server::catalog::shared::table_source::load(&pool, id)
            .await
            .is_err()
    );
    set_modules(&db, admin, "first", &["documents"])
        .await
        .unwrap();
    assert_eq!(attach(&db, "first", &spec).await, id);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn registration_column_removal_cleans_validation_and_preserves_physical_identity(
    pool: PgPool,
) {
    let (db, _admin) = setup(&pool).await;
    sqlx::query(
        "CREATE TABLE first.registration_columns (id BIGSERIAL PRIMARY KEY, title TEXT NOT NULL, note TEXT)",
    ).execute(&pool).await.unwrap();
    let exposure = ExposedTable::profile("registration_columns")
        .catalog_managed()
        .alias("title", "note")
        .alias("note", "Old note")
        .display_by("title");
    let table_id = attach_exposed(&db, "first", &exposure).await;
    let title_id: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = 'title'",
    ).bind(table_id).fetch_one(&pool).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    server::tables_data::post_table_data(
        &pool,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "registration_columns".into(),
            data: value_writes([
                ("note".into(), text("Before")),
                ("Old note".into(), text("Keep stored data")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();

    let narrowed = ExposedTable::profile("registration_columns")
        .catalog_managed()
        .columns(["title"])
        .alias("title", "note")
        .display_by("title");
    assert_eq!(attach_exposed(&db, "first", &narrowed).await, table_id);
    let columns: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1",
    ).bind(table_id).fetch_all(&pool).await.unwrap();
    assert_eq!(columns, vec![(title_id, "title".into(), "note".into())]);
    let rules: Vec<String> = sqlx::query_scalar(
        "SELECT data_key FROM table_validation_rules WHERE table_def_id = $1 ORDER BY data_key",
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rules, ["title"]);
    let row = server::tables_data::post_table_data(
        &pool,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "registration_columns".into(),
            data: value_writes([("note".into(), text("After"))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let title: String =
        sqlx::query_scalar("SELECT title FROM first.registration_columns WHERE id = $1")
            .bind(row.inserted_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(title, "After");
    let note: String =
        sqlx::query_scalar("SELECT note FROM first.registration_columns WHERE title = 'Before'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(note, "Keep stored data");

    assert_eq!(attach_exposed(&db, "first", &exposure).await, table_id);
    let validations = server::table_validation::runtime::load_runtime_validations(&pool, table_id)
        .await
        .unwrap();
    assert!(validations.contains_key("title"));
    let rule_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM table_validation_rules WHERE table_def_id = $1")
            .bind(table_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(rule_count, 2);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn registration_column_nullability_reconciles_validation_without_losing_custom_rules(
    pool: PgPool,
) {
    use common::proto::kompress::table_validation::AllowedValues;
    use server::table_validation::config::{default_field_validation, serialize_field_validation};

    let (db, _admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE first.registration_required (id BIGSERIAL PRIMARY KEY, value TEXT, marker TEXT)")
        .execute(&pool).await.unwrap();
    let exposure = |alias: &str| {
        ExposedTable::profile("registration_required")
            .catalog_managed()
            .alias("value", alias)
            .display_by("value")
    };
    let table_id = attach_exposed(&db, "first", &exposure("Initial value")).await;
    let mut validation = default_field_validation("value".into(), &common::field_type::FieldType::Text, false);
    validation.allowed_values = Some(AllowedValues {
        values: vec!["allowed".into()],
        allow_empty: true,
        case_insensitive: true,
    });
    sqlx::query("UPDATE table_validation_rules SET config = $2 WHERE table_def_id = $1 AND data_key = 'value'")
        .bind(table_id).bind(serialize_field_validation(&validation).unwrap()).execute(&pool).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    for (required, sql) in [
        (
            true,
            "ALTER TABLE first.registration_required ALTER COLUMN value SET NOT NULL",
        ),
        (
            false,
            "ALTER TABLE first.registration_required ALTER COLUMN value DROP NOT NULL",
        ),
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
        assert_eq!(
            attach_exposed(&db, "first", &exposure("Renamed value")).await,
            table_id
        );
        validation.required = required;
        let config: serde_json::Value = sqlx::query_scalar(
            "SELECT config FROM table_validation_rules WHERE table_def_id = $1 AND data_key = 'value'",
        ).bind(table_id).fetch_one(&pool).await.unwrap();
        assert_eq!(config, serialize_field_validation(&validation).unwrap());
        let columns: serde_json::Value =
            sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1")
                .bind(table_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let columns: Vec<td::ColumnDefinition> = serde_json::from_value(columns).unwrap();
        assert_eq!(columns[0].required, required);
        assert_eq!(columns[0].name, "Initial value");

        let missing = server::tables_data::post_table_data(
            &pool,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: "registration_required".into(),
                data: value_writes([("marker".into(), text("Missing value"))]),
            },
            &indexer,
        )
        .await;
        if required {
            let error = missing.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument);
            assert!(error.message().contains("required"));
        } else {
            missing.unwrap();
        }
        let invalid = server::tables_data::post_table_data(
            &pool,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: "registration_required".into(),
                data: value_writes([("Initial value".into(), text("forbidden"))]),
            },
            &indexer,
        )
        .await
        .unwrap_err();
        assert_eq!(invalid.code(), Code::InvalidArgument);
        server::tables_data::post_table_data(
            &pool,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: "registration_required".into(),
                data: value_writes([("Initial value".into(), text("allowed"))]),
            },
            &indexer,
        )
        .await
        .unwrap();
        assert_eq!(
            attach_exposed(&db, "first", &exposure("Renamed value")).await,
            table_id
        );
        let unchanged: serde_json::Value = sqlx::query_scalar(
            "SELECT config FROM table_validation_rules WHERE table_def_id = $1 AND data_key = 'value'",
        ).bind(table_id).fetch_one(&pool).await.unwrap();
        assert_eq!(unchanged, config);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn registration_column_validation_conflicts_roll_back_all_metadata(pool: PgPool) {
    let (db, _admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE first.registration_locked (id BIGSERIAL PRIMARY KEY, first_value TEXT, locked_value TEXT)")
        .execute(&pool).await.unwrap();
    let exposure = ExposedTable::profile("registration_locked").catalog_managed();
    let table_id = attach_exposed(&db, "first", &exposure).await;
    sqlx::query("UPDATE table_validation_rules SET locked = TRUE WHERE table_def_id = $1 AND data_key = 'locked_value'")
        .bind(table_id).execute(&pool).await.unwrap();
    let before: (serde_json::Value, serde_json::Value) = sqlx::query_as(
        "SELECT definition.columns, binding.storage FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id WHERE definition.id = $1",
    ).bind(table_id).fetch_one(&pool).await.unwrap();
    let rules_before: Vec<(String, serde_json::Value, bool)> = sqlx::query_as(
        "SELECT data_key, config, locked FROM table_validation_rules WHERE table_def_id = $1 ORDER BY data_key",
    ).bind(table_id).fetch_all(&pool).await.unwrap();
    sqlx::query("ALTER TABLE first.registration_locked ALTER COLUMN first_value SET NOT NULL, ALTER COLUMN locked_value SET NOT NULL")
        .execute(&pool).await.unwrap();
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    let error =
        registration::register_exposed(&mut tx, "documents", schema_id, "first", &exposure)
            .await
            .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("locked"));
    tx.rollback().await.unwrap();
    let after: (serde_json::Value, serde_json::Value) = sqlx::query_as(
        "SELECT definition.columns, binding.storage FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id WHERE definition.id = $1",
    ).bind(table_id).fetch_one(&pool).await.unwrap();
    assert_eq!(after, before);
    let rules_after: Vec<(String, serde_json::Value, bool)> = sqlx::query_as(
        "SELECT data_key, config, locked FROM table_validation_rules WHERE table_def_id = $1 ORDER BY data_key",
    ).bind(table_id).fetch_all(&pool).await.unwrap();
    assert_eq!(rules_after, rules_before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn full_exposure_discovers_storage_and_reconciles_migrated_columns(pool: PgPool) {
    let (db, _admin) = setup(&pool).await;
    sqlx::query(
        "CREATE TABLE first.exposed_reports (
            id BIGINT PRIMARY KEY, title TEXT NOT NULL, year INTEGER,
            tag UUID, details JSONB NOT NULL, flag BOOLEAN NOT NULL,
            calculated INTEGER GENERATED ALWAYS AS (year + 1) STORED,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            deleted BOOLEAN NOT NULL DEFAULT FALSE,
            row_revision BIGINT NOT NULL DEFAULT 4
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO first.exposed_reports (id, title, year, details, flag)
         VALUES (1, 'First report', 2026, '{\"status\":\"ready\"}', TRUE)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let exposure = ExposedTable::profile("exposed_reports")
        .alias("title", "Report title")
        .display_by("title");
    let id = attach_exposed(&db, "first", &exposure).await;
    let source = server::catalog::shared::table_source::load(&pool, id)
        .await
        .unwrap();
    let storage = source.storage.as_ref().unwrap();
    assert_eq!(
        storage
            .columns
            .iter()
            .map(|column| {
                (
                    column.physical_name.as_str(),
                    column.column_type,
                    column.not_null,
                )
            })
            .collect::<Vec<_>>(),
        vec![
            ("title", ColumnType::Text, true),
            ("year", ColumnType::Integer, false),
            ("tag", ColumnType::Uuid, false),
            ("details", ColumnType::Json, true),
            ("flag", ColumnType::Boolean, true),
            ("calculated", ColumnType::Integer, false),
        ]
    );
    let defaults: serde_json::Value = sqlx::query_scalar(
        "SELECT defaults FROM table_storage_bindings WHERE table_definition_id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(defaults["columns"][0]["display_name"], "Report title");
    assert_eq!(storage.deletion, DeletionPolicy::SoftDelete);
    assert_eq!(storage.revision_policy, RevisionPolicy::Constant);
    let row = sqlx::query_as::<_, (String, i32, i64, String)>(sqlx::AssertSqlSafe(format!(
        "SELECT title, calculated, row_revision, details FROM {} visible_rows WHERE id = 1",
        source.read_sql(),
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.0, "First report");
    assert_eq!(row.1, 2027);
    assert_eq!(row.2, 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&row.3).unwrap(),
        serde_json::json!({"status": "ready"})
    );
    let title_id: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = 'title'",
    ).bind(id).fetch_one(&pool).await.unwrap();

    sqlx::query("ALTER TABLE first.exposed_reports ADD COLUMN note TEXT")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(attach_exposed(&db, "first", &exposure).await, id);
    let source = server::catalog::shared::table_source::load(&pool, id)
        .await
        .unwrap();
    assert_eq!(
        source
            .storage
            .as_ref()
            .unwrap()
            .columns
            .last()
            .unwrap()
            .physical_name,
        "note"
    );
    let retained_id: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = 'title'",
    ).bind(id).fetch_one(&pool).await.unwrap();
    assert_eq!(retained_id, title_id);
    let queued: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM search_index_outbox
         WHERE profile_name = 'first' AND table_name = 'exposed_reports' AND row_id = 1 AND operation = 'upsert')",
    ).fetch_one(&pool).await.unwrap();
    assert!(queued);

    sqlx::query("ALTER TABLE first.exposed_reports ADD COLUMN private_output BYTEA")
        .execute(&pool)
        .await
        .unwrap();
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    let error =
        registration::register_exposed(&mut tx, "documents", schema_id, "first", &exposure)
            .await
            .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("private_output"));
    assert!(error.message().contains("bytea"));
    tx.rollback().await.unwrap();
    assert_eq!(
        attach_exposed(&db, "first", &exposure.columns(["title", "year"])).await,
        id
    );
    let source = server::catalog::shared::table_source::load(&pool, id)
        .await
        .unwrap();
    assert_eq!(source.storage.unwrap().columns.len(), 2);

    let document_id: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = 'doc_runs' AND deleted = FALSE",
    ).bind(schema_id).fetch_one(&pool).await.unwrap();
    let document = server::catalog::shared::table_source::load(&pool, document_id)
        .await
        .unwrap();
    let columns = document.storage.unwrap().columns;
    assert!(
        columns
            .iter()
            .find(|column| column.physical_name == "updated_at")
            .unwrap()
            .not_null
    );
    assert!(
        !columns
            .iter()
            .find(|column| column.physical_name == "created_by")
            .unwrap()
            .not_null
    );

    sqlx::query("ALTER TABLE doc_runs ADD COLUMN public_note TEXT")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE doc_snapshots ADD COLUMN private_note TEXT")
        .execute(&pool)
        .await
        .unwrap();
    server::db::migrate(&pool).await.unwrap();
    let document = server::catalog::shared::table_source::load(&pool, document_id)
        .await
        .unwrap();
    assert!(
        document
            .storage
            .unwrap()
            .columns
            .iter()
            .all(|column| column.physical_name != "public_note")
    );
    let snapshot_id: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = 'doc_snapshots' AND deleted = FALSE",
    ).bind(schema_id).fetch_one(&pool).await.unwrap();
    let snapshots = server::catalog::shared::table_source::load(&pool, snapshot_id)
        .await
        .unwrap();
    assert!(snapshots.storage.unwrap().columns.iter().all(|column| {
        !["data", "source_records", "private_note"].contains(&column.physical_name.as_str())
    }));
}

async fn tracked_jobs(pool: &PgPool) -> Vec<(String, i64, String, i64)> {
    sqlx::query_as("SELECT profile_name, row_id, operation, generation FROM search_index_outbox WHERE table_name = 'tracked_reports' ORDER BY profile_name, row_id")
        .fetch_all(pool).await.unwrap()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn data_menu_concurrent_devices_cannot_overwrite_a_newer_layout(pool: PgPool) {
    let (db, actor) = setup(&pool).await;
    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(8);
    let rows = TablesDataService { db_pool: db, indexer_tx };
    let get = |profile: &str| request(actor, data::GetDataMenuRequest {
        profile_name: profile.into(),
        table_name: "notes".into(),
    });
    let put = |expected_revision, layout| request(actor, data::PutDataMenuRequest {
        profile_name: "first".into(),
        table_name: "notes".into(),
        expected_revision,
        layout,
    });
    let layout = data::DataMenuLayout {
        order: vec![data::DataMenuField { column: "Note".into(), link_column: String::new() }],
        hidden: vec![],
    };
    let (a, b) = tokio::join!(
        rows.put_data_menu(put(0, Some(layout.clone()))),
        rows.put_data_menu(put(0, Some(layout.clone()))),
    );
    let (ok, stale) = if a.is_ok() { (a, b) } else { (b, a) };
    assert_eq!(ok.unwrap().into_inner().revision, 1);
    assert_eq!(stale.unwrap_err().code(), Code::Aborted);
    assert_eq!(rows.get_data_menu(get("first")).await.unwrap().into_inner().layout, Some(layout.clone()));
    assert_eq!(rows.get_data_menu(get("second")).await.unwrap().into_inner(), data::DataMenuState::default());

    let reset = rows.put_data_menu(put(1, None)).await.unwrap().into_inner();
    assert_eq!(reset, data::DataMenuState { revision: 2, layout: None });
    let stale = rows.put_data_menu(put(1, Some(layout))).await.unwrap_err();
    assert_eq!(stale.code(), Code::Aborted);
    assert_eq!(rows.get_data_menu(get("first")).await.unwrap().into_inner(), reset);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn record_changes_follow_committed_managed_and_exposed_writes(pool: PgPool) {
    let (db, _) = setup(&pool).await;
    let notes: i64 = sqlx::query_scalar(
        "SELECT t.id FROM active_table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = 'first' AND t.table_name = 'notes'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query("CREATE TABLE public.live_reports (id BIGINT PRIMARY KEY, owner_id BIGINT NOT NULL, title TEXT)")
        .execute(&pool).await.unwrap();
    let reports = ExposedTable::shared("live_reports").scope_by_profile("owner_id");
    attach_exposed(&db, "first", &reports).await;
    let second = attach_exposed(&db, "second", &reports).await;

    let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await.unwrap();
    listener.listen("kompress_record_change").await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO first.notes (id) VALUES (9)").execute(&mut *tx).await.unwrap();
    tx.rollback().await.unwrap();

    sqlx::query("INSERT INTO first.notes (id) VALUES (1)").execute(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL kompress.bulk_import = 'on'").execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO first.notes (id) VALUES (2), (3)").execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    sqlx::query("UPDATE first.notes SET deleted = TRUE WHERE id = 2").execute(&pool).await.unwrap();
    sqlx::query("DELETE FROM first.notes WHERE id = 3").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO public.live_reports SELECT 4, id, 'private' FROM schemas WHERE name = 'second'")
        .execute(&pool).await.unwrap();

    // A final write fences the stream without a timing-dependent "no message" check.
    sqlx::query("UPDATE first.notes SET freeze_state = 'frozen' WHERE id = 1")
        .execute(&pool).await.unwrap();
    for expected in [
        format!("{notes}:1"),
        format!("{notes}:0"),
        format!("{notes}:2"),
        format!("{notes}:3"),
        format!("{second}:4"),
        format!("{notes}:1"),
    ] {
        let notice = tokio::time::timeout(std::time::Duration::from_secs(3), listener.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(notice.payload(), expected);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn exposed_writes_automatically_track_search_and_profile_moves(pool: PgPool) {
    let (db, _) = setup(&pool).await;
    sqlx::query("CREATE TABLE public.search_tracked_rows (id BIGINT PRIMARY KEY, owner_id BIGINT NOT NULL, title TEXT NOT NULL, deleted BOOLEAN NOT NULL DEFAULT FALSE)")
        .execute(&pool).await.unwrap();
    let exposure = ExposedTable::shared("search_tracked_rows")
        .named("tracked_reports")
        .scope_by_profile("owner_id")
        .alias("title", "Report label");
    let first_id = attach_exposed(&db, "first", &exposure).await;
    attach_exposed(&db, "second", &exposure).await;
    assert_eq!(attach_exposed(&db, "first", &exposure).await, first_id);
    sqlx::query("INSERT INTO public.search_tracked_rows (id, owner_id, title) SELECT 1, id, 'initial' FROM schemas WHERE name = 'first'")
        .execute(&pool).await.unwrap();
    assert_eq!(
        tracked_jobs(&pool).await,
        vec![("first".into(), 1, "upsert".into(), 0)]
    );

    let mut tx = pool.begin().await.unwrap();
    sqlx::query("UPDATE public.search_tracked_rows SET title = 'rolled back'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(tracked_jobs(&pool).await[0].3, 0);
    sqlx::query("UPDATE public.search_tracked_rows SET title = 'updated'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(tracked_jobs(&pool).await[0].3, 1);

    sqlx::query("UPDATE public.search_tracked_rows SET owner_id = (SELECT id FROM schemas WHERE name = 'second')")
        .execute(&pool).await.unwrap();
    assert_eq!(
        tracked_jobs(&pool).await,
        vec![
            ("first".into(), 1, "delete".into(), 2),
            ("second".into(), 1, "upsert".into(), 0),
        ]
    );
    sqlx::query("DELETE FROM search_index_outbox WHERE table_name = 'tracked_reports'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE public.search_tracked_rows SET id = 2")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        tracked_jobs(&pool).await,
        vec![
            ("second".into(), 1, "delete".into(), 0),
            ("second".into(), 2, "upsert".into(), 0),
        ]
    );
    sqlx::query("UPDATE public.search_tracked_rows SET deleted = TRUE")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        tracked_jobs(&pool).await[1],
        ("second".into(), 2, "upsert".into(), 1)
    );
    sqlx::query("UPDATE public.search_tracked_rows SET deleted = FALSE")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(tracked_jobs(&pool).await[1].3, 2);
    sqlx::query("DELETE FROM public.search_tracked_rows")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        tracked_jobs(&pool).await[1],
        ("second".into(), 2, "delete".into(), 3)
    );

    sqlx::query("DELETE FROM search_index_outbox WHERE table_name = 'tracked_reports'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO public.search_tracked_rows (id, owner_id, title) SELECT id, id, name FROM schemas WHERE name IN ('first', 'second')")
        .execute(&pool).await.unwrap();
    let before = tracked_jobs(&pool).await;
    assert_eq!(before.len(), 2);
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("TRUNCATE public.search_tracked_rows")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(tracked_jobs(&pool).await, before);
    sqlx::query("TRUNCATE public.search_tracked_rows")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        tracked_jobs(&pool)
            .await
            .iter()
            .all(|(_, _, operation, generation)| operation == "delete" && *generation == 1)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn exposed_search_tracks_profile_tables_and_respects_registration_lifecycle(pool: PgPool) {
    let (db, _) = setup(&pool).await;
    sqlx::query("CREATE TABLE first.search_tracked_rows (id BIGINT PRIMARY KEY, title TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO first.search_tracked_rows VALUES (1, 'before registration')")
        .execute(&pool)
        .await
        .unwrap();
    assert!(tracked_jobs(&pool).await.is_empty());
    let exposure = ExposedTable::profile("search_tracked_rows").named("tracked_reports");
    let table_id = attach_exposed(&db, "first", &exposure).await;
    assert_eq!(tracked_jobs(&pool).await.len(), 1);
    sqlx::query("DELETE FROM search_index_outbox WHERE table_name = 'tracked_reports'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE first.search_tracked_rows SET title = 'after registration'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        tracked_jobs(&pool).await,
        vec![("first".into(), 1, "upsert".into(), 0)]
    );

    sqlx::query("UPDATE table_definitions SET deleted = TRUE WHERE id = $1")
        .bind(table_id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE first.search_tracked_rows SET title = 'inactive'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(tracked_jobs(&pool).await[0].3, 0);
    attach_exposed(&db, "first", &exposure).await;
    sqlx::query("DELETE FROM search_index_outbox WHERE table_name = 'tracked_reports'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE first.search_tracked_rows SET title = 'active again'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        tracked_jobs(&pool).await,
        vec![("first".into(), 1, "upsert".into(), 0)]
    );

    sqlx::query("DROP TRIGGER track_exposed_search_rows ON first.search_tracked_rows")
        .execute(&pool)
        .await
        .unwrap();
    attach_exposed(&db, "first", &exposure).await;
    sqlx::query("DELETE FROM search_index_outbox WHERE table_name = 'tracked_reports'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE first.search_tracked_rows SET title = 'tracking repaired'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        tracked_jobs(&pool).await,
        vec![("first".into(), 1, "upsert".into(), 0)]
    );

    sqlx::query("UPDATE table_definitions SET is_global = TRUE WHERE id = $1")
        .bind(table_id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE first.search_tracked_rows SET title = 'globally visible'")
        .execute(&pool)
        .await
        .unwrap();
    let jobs = tracked_jobs(&pool).await;
    assert!(jobs.iter().any(|(profile, _, _, _)| profile == "first"));
    assert!(jobs.iter().any(|(profile, _, _, _)| profile == "second"));
    assert!(jobs.iter().all(|(profile, _, _, _)| profile != "global"));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn migrated_lifecycle_keeps_named_versions_and_copies_independent_of_edits_and_deletion(
    pool: PgPool,
) {
    let (db, admin) = setup(&pool).await;
    let writer = lifecycle_writer(&pool).await;
    sqlx::query("CREATE TABLE public.lifecycle_records (id BIGINT PRIMARY KEY, owner_id BIGINT NOT NULL, title TEXT NOT NULL, number INTEGER NOT NULL, details JSONB, private_data BYTEA)")
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO public.lifecycle_records SELECT sample.id, profile.id, sample.title, 7, '{\"status\":\"original\"}'::JSONB, decode('abcdef', 'hex') FROM (VALUES (1::BIGINT, 'first', 'Original'), (2, 'second', 'Private')) sample(id, profile, title) JOIN schemas profile ON profile.name = sample.profile")
        .execute(&pool).await.unwrap();
    let exposure = ExposedTable::shared("lifecycle_records")
        .named("reports")
        .scope_by_profile("owner_id")
        .columns(["title", "number", "details"])
        .alias("title", "number")
        .alias("number", "Report number")
        .display_by("title")
        .soft_delete()
        .managed_revisions();
    let table_id = attach_exposed(&db, "first", &exposure).await;
    attach_exposed(&db, "second", &exposure).await;
    assert_eq!(attach_exposed(&db, "first", &exposure).await, table_id);
    let lifecycle: (bool, i64, bool) = sqlx::query_as("SELECT deleted, row_revision, created_at IS NOT NULL FROM public.lifecycle_records WHERE id = 1")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(lifecycle, (false, 1, true));
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer,
    };
    enable_versions(&rows, admin, "first", "reports").await;
    let delete = |profile: &str, id, revision| data::DeleteTableDataRequest {
        profile_name: profile.into(),
        table_name: "reports".into(),
        record_id: id,
        expected_revision: revision,
    };
    assert_eq!(
        rows.create_record_version(request(writer, version_request("first", "reports", 2, 1)))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        rows.delete_table_data(request(writer, delete("first", 2, 1)))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "first".into(),
            table_name: "report_links".into(),
            columns: vec![td::ColumnDefinition {
                name: "Report".into(),
                field_type: "link(reports)".into(),
                link_mode: td::LinkMode::Copied as i32,
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let linked = server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "report_links".into(),
            data: value_writes([("Report".into(), text("Original"))]),
        },
        &rows.indexer_tx,
    )
    .await
    .unwrap();
    let create = reviewed_version(&db, "first", "reports", 1, 1).await;
    let result = rows.create_record_version(request(writer, create.clone())).await.unwrap().into_inner();
    assert_eq!(result.number, 1);
    assert_eq!(result.name, "Reviewed");
    let retry = rows.create_record_version(request(writer, create)).await.unwrap().into_inner();
    assert_eq!(retry, result);
    let (source_revision, actor): (i64, Uuid) = sqlx::query_as(
        "SELECT source_revision, actor FROM record_versions WHERE table_id = $1 AND row_id = 1",
    ).bind(table_id).fetch_one(&pool).await.unwrap();
    assert_eq!(actor, writer);
    assert_eq!(source_revision, 1);

    sqlx::query("UPDATE public.lifecycle_records SET title = 'Updated', details = '{\"status\":\"updated\"}' WHERE id = 1")
        .execute(&pool).await.unwrap();
    let current = rows
        .get_table_data(request(
            admin,
            data::GetTableDataRequest {
                profile_name: "first".into(),
                table_name: "reports".into(),
                id: 1,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(current.data["number"], "Updated");
    assert_eq!(current.data["row_revision"], "2");
    let saved = rows
        .get_record_version(request(
            admin,
            data::GetRecordVersionRequest {
                profile_name: "first".into(),
                table_name: "reports".into(),
                id: 1,
                version_id: result.version_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let root = &saved.members[0];
    assert_eq!((root.table_id, root.row_id, root.record_revision), (table_id, 1, 1));
    let field = |name: &str| root.fields.iter().find(|f| f.name == name).unwrap().value.as_ref().unwrap();
    assert_eq!(field("number"), &text("Original"));
    assert_eq!(field("Report number").kind, Some(common::proto::kompress::common::cell_value::Kind::Integer(7)));
    let Some(common::proto::kompress::common::cell_value::Kind::Text(details)) = &field("details").kind else {
        panic!("Missing report details");
    };
    assert_eq!(serde_json::from_str::<serde_json::Value>(details).unwrap()["status"], "original");
    assert!(root.fields.iter().all(|f| !matches!(f.name.as_str(), "private_data" | "owner_id")));
    assert_eq!(
        rows.create_record_version(request(writer, version_request("first", "reports", 1, 1)))
            .await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        rows.delete_table_data(request(writer, delete("first", 1, 1)))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    rows.delete_table_data(request(writer, delete("first", 1, 2)))
        .await
        .unwrap();
    assert_eq!(
        rows.get_table_data(request(
            admin,
            data::GetTableDataRequest {
                profile_name: "first".into(),
                table_name: "reports".into(),
                id: 1,
            }
        ))
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    let saved = rows
        .get_record_version(request(
            admin,
            data::GetRecordVersionRequest {
                profile_name: "first".into(),
                table_name: "reports".into(),
                id: 1,
                version_id: result.version_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(&saved.members[0], root);
    let lifecycle: (bool, i64) = sqlx::query_as(
        "SELECT deleted, row_revision FROM public.lifecycle_records WHERE id = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(lifecycle, (true, 3));
    let operation: String = sqlx::query_scalar("SELECT operation FROM search_index_outbox WHERE profile_name = 'first' AND table_name = 'reports' AND row_id = 1")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(operation, "upsert");
    let blocked = server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "reports".into(),
            ..Default::default()
        },
        &rows.indexer_tx,
    )
    .await
    .unwrap_err();
    assert_eq!(blocked.code(), Code::FailedPrecondition);
    assert!(blocked.message().contains("dedicated backend APIs"));
    let linked = rows
        .get_table_data(request(
            admin,
            data::GetTableDataRequest {
                profile_name: "first".into(),
                table_name: "report_links".into(),
                id: linked.inserted_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        linked.resolved_links["Report"].effective.as_ref().unwrap().data["number"],
        "Original"
    );
    let renamed = ExposedTable::shared("lifecycle_records")
        .named("reports")
        .scope_by_profile("owner_id")
        .columns(["title", "number", "details"])
        .alias("title", "Renamed label")
        .alias("number", "Report number")
        .display_by("title")
        .soft_delete()
        .managed_revisions();
    assert_eq!(attach_exposed(&db, "first", &renamed).await, table_id);
    let saved = rows
        .get_record_version(request(
            admin,
            data::GetRecordVersionRequest {
                profile_name: "first".into(),
                table_name: "reports".into(),
                id: 1,
                version_id: result.version_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(&saved.members[0], root);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn migrated_lifecycle_opt_ins_are_independent_and_require_ordinary_permissions(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    let writer = lifecycle_writer(&pool).await;
    for name in ["plain", "soft", "history"] {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TABLE first.{name} (id BIGINT PRIMARY KEY, title TEXT, deleted BOOLEAN NOT NULL DEFAULT FALSE)")))
            .execute(&pool).await.unwrap();
        let table = ExposedTable::profile(name);
        let table = match name {
            "soft" => table.soft_delete(),
            "history" => table.managed_revisions(),
            _ => table,
        };
        attach_exposed(&db, "first", &table).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO first.{name} (id, title) VALUES (1, 'example')"
        )))
        .execute(&pool)
        .await
        .unwrap();
    }
    let reader: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('lifecycle_reader', 'accountant', 'SK') RETURNING id")
        .fetch_one(&pool).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:first/soft', 'read'), ('accountant', 'data:first/history', 'read')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer,
    };
    let delete = |name: &str| data::DeleteTableDataRequest {
        profile_name: "first".into(),
        table_name: name.into(),
        record_id: 1,
        expected_revision: 1,
    };
    enable_versions(&rows, admin, "first", "history").await;
    let save_version_request = |name: &str| version_request("first", name, 1, 1);
    assert_eq!(
        rows.delete_table_data(request(admin, delete("soft")))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        rows.create_record_version(request(admin, save_version_request("history")))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        rows.delete_table_data(request(writer, delete("plain")))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        rows.create_record_version(request(writer, save_version_request("plain")))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        rows.create_record_version(request(writer, save_version_request("soft")))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        rows.delete_table_data(request(writer, delete("history")))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        rows.delete_table_data(request(reader, delete("soft")))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        rows.create_record_version(request(reader, save_version_request("history")))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:first/soft', 'delete'), ('accountant', 'data:first/history', 'update')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    rows.delete_table_data(request(reader, delete("soft")))
        .await
        .unwrap();
    let deleted: (bool, i64) =
        sqlx::query_as("SELECT deleted, row_revision FROM first.soft WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(deleted, (true, 2));
    rows.create_record_version(request(reader, reviewed_version(&db, "first", "history", 1, 1).await))
        .await
        .unwrap();
    let stored_actor: Uuid =
        sqlx::query_scalar("SELECT actor FROM record_versions LIMIT 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stored_actor, reader);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn migrated_lifecycle_rejects_incompatible_storage_without_partial_provisioning(
    pool: PgPool,
) {
    let (db, _) = setup(&pool).await;
    sqlx::query("CREATE TABLE first.invalid_lifecycle (id BIGINT PRIMARY KEY, title TEXT, row_revision TEXT)").execute(&pool).await.unwrap();
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    let error = registration::register_exposed(
        &mut tx,
        "documents",
        schema_id,
        "first",
        &ExposedTable::profile("invalid_lifecycle")
            .soft_delete()
            .managed_revisions(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("row_revision"));
    tx.rollback().await.unwrap();
    let added: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'first' AND table_name = 'invalid_lifecycle' AND column_name IN ('deleted', 'created_at'))")
        .fetch_one(&pool).await.unwrap();
    assert!(!added);
    sqlx::query("ALTER TABLE first.invalid_lifecycle DROP COLUMN row_revision")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "ALTER TABLE first.invalid_lifecycle ADD COLUMN row_revision BIGINT NOT NULL DEFAULT 1",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("CREATE TRIGGER bump_row_revision AFTER UPDATE ON first.invalid_lifecycle FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision()")
        .execute(&pool).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    let error = registration::register_exposed(
        &mut tx,
        "documents",
        schema_id,
        "first",
        &ExposedTable::profile("invalid_lifecycle").soft_delete(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(
        error
            .message()
            .contains("conflicts with managed revision tracking")
    );
    tx.rollback().await.unwrap();
}

async fn managed_shared_catalog(db: &DatabaseContext) -> (i64, i64) {
    sqlx::raw_sql(
        "CREATE TABLE public.catalog_targets (id BIGSERIAL PRIMARY KEY, profile_id BIGINT NOT NULL, label TEXT NOT NULL);
         CREATE TABLE public.catalog_entries (
             id BIGSERIAL PRIMARY KEY, profile_id BIGINT NOT NULL, input TEXT NOT NULL,
             computed TEXT NOT NULL, target_id BIGINT NOT NULL, target_version BIGINT NOT NULL,
             details JSONB, token UUID
         )",
    ).execute(db.pool()).await.unwrap();
    let target = ExposedTable::shared("catalog_targets")
        .scope_by_profile("profile_id")
        .named("targets")
        .catalog_managed()
        .alias("label", "Target label")
        .display_by("label");
    let entries = managed_entries_exposure("computed");
    attach_exposed(db, "first", &target).await;
    attach_exposed(db, "second", &target).await;
    let first = attach_exposed(db, "first", &entries).await;
    let second = attach_exposed(db, "second", &entries).await;
    assert_eq!(attach_exposed(db, "first", &entries).await, first);
    (first, second)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn catalog_feature_reporting_matches_table_rpc_guards(pool: PgPool) {
    use td::CatalogFeature as Feature;
    let (db, admin) = setup(&pool).await;
    sqlx::raw_sql(
        "CREATE TABLE first.feature_managed (id BIGSERIAL PRIMARY KEY, value TEXT);
         CREATE TABLE first.feature_readonly (id BIGSERIAL PRIMARY KEY, value TEXT)",
    )
    .execute(&pool)
    .await
    .unwrap();
    attach_exposed(
        &db,
        "first",
        &ExposedTable::profile("feature_managed")
            .catalog_managed()
            .alias("value", "Value"),
    )
    .await;
    attach_exposed(
        &db,
        "first",
        &ExposedTable::profile("feature_readonly").alias("value", "Value"),
    )
    .await;
    let details = server::table_definition::get_profile_details(
        &pool,
        request(
            admin,
            td::GetProfileDetailsRequest {
                profile_name: "first".into(),
            },
        ),
    )
    .await
    .unwrap()
    .into_inner();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    for (name, writable, structure) in [
        ("notes", true, true),
        ("feature_managed", true, false),
        ("feature_readonly", false, false),
    ] {
        let detail = details
            .tables
            .iter()
            .find(|table| table.name == name)
            .unwrap();
        let has = |feature: Feature| detail.catalog_features.contains(&(feature as i32));
        assert_eq!(has(Feature::WriteRows), writable);
        assert_eq!(has(Feature::ColumnRequired), writable);
        assert_eq!(has(Feature::RowDisplayColumns), writable);
        assert_eq!(has(Feature::Validation), writable);
        assert_eq!(has(Feature::Scripts), writable);
        assert_eq!(has(Feature::Indexes), structure);
        assert_eq!(has(Feature::AddColumns), structure);
        assert_eq!(has(Feature::ReplaceDefinition), structure);
        assert_eq!(has(Feature::DeleteTable), structure);
        assert_eq!(has(Feature::ResetModuleDefaults), name != "notes");
        assert!(has(Feature::ColumnPresentation));
        assert!(has(Feature::ColumnOptionAliases));

        let indexes = server::table_definition::set_table_indexes(
            &db,
            td::SetTableIndexesRequest {
                profile_name: "first".into(),
                table_name: name.into(),
                indexes: Vec::new(),
                expected_table_revision: detail.table_revision,
            },
        )
        .await;
        assert_eq!(indexes.is_ok(), has(Feature::Indexes));
        if let Err(error) = indexes {
            assert_eq!(error.code(), Code::FailedPrecondition);
        }
        let current: i64 =
            sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
                .bind(detail.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let display = server::table_definition::set_row_display_columns(
            &db,
            td::SetRowDisplayColumnsRequest {
                profile_name: "first".into(),
                table_name: name.into(),
                row_display_columns: Vec::new(),
                expected_table_revision: current,
            },
        )
        .await;
        assert_eq!(display.is_ok(), has(Feature::RowDisplayColumns));
        if let Err(error) = display {
            assert_eq!(error.code(), Code::FailedPrecondition);
        }
        let rows = server::tables_data::post_table_data(
            &pool,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: name.into(),
                data: value_writes([(
                    if name == "notes" { "Note" } else { "Value" }.into(),
                    text("present"),
                )]),
            },
            &indexer,
        )
        .await;
        assert_eq!(rows.is_ok(), has(Feature::WriteRows));
        if let Err(error) = rows {
            assert_eq!(error.code(), Code::FailedPrecondition);
        }
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn global_module_alias_swaps_survive_startup(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    let table_name = "rate_imports";
    let table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = 'global' AND definition.table_name = $1",
    ).bind(table_name).fetch_one(&pool).await.unwrap();
    let columns = module_reset_columns(&pool, table_id).await;
    let source_id = columns
        .iter()
        .find(|column| column.1 == "source_id")
        .unwrap()
        .0;
    let registration_alias = format!("__registration_{source_id}");
    let row_id: i64 = sqlx::query_scalar(
        "INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
         VALUES ('alias-test', '2026-09-11', '2026-09-11', 'test-endpoint') RETURNING id",
    ).fetch_one(&pool).await.unwrap();
    let service = TableDefinitionService::new(db.clone());
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer,
    };
    for swapped in [false, true] {
        let source_alias = if swapped {
            registration_alias.as_str()
        } else {
            "Account"
        };
        let endpoint_alias = if swapped {
            "Account"
        } else {
            registration_alias.as_str()
        };
        let mut expected = columns.clone();
        for (_, physical, alias) in &mut expected {
            match physical.as_str() {
                "source_id" => *alias = source_alias.into(),
                "endpoint" => *alias = endpoint_alias.into(),
                _ => {}
            }
        }
        service
            .set_column_presentation(request(
                admin,
                td::SetColumnPresentationRequest {
                    profile_name: "global".into(),
                    table_name: table_name.into(),
                    expected_table_revision: module_reset_revision(&pool, table_id).await,
                    columns: expected
                        .iter()
                        .rev()
                        .map(|(id, _, alias)| td::ColumnPresentation {
                            column_id: *id,
                            alias: alias.clone(),
                        })
                        .collect(),
                },
            ))
            .await
            .unwrap();
        assert_eq!(
            module_reset_columns(&pool, table_id).await,
            expected.iter().rev().cloned().collect::<Vec<_>>()
        );
        for _ in 0..2 {
            server::db::migrate(&pool).await.unwrap();
            assert_eq!(module_reset_columns(&pool, table_id).await, expected);
            let read = rows
                .get_table_data(request(
                    admin,
                    data::GetTableDataRequest {
                        profile_name: "global".into(),
                        table_name: table_name.into(),
                        id: row_id,
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(read.data[source_alias], "alias-test");
            assert_eq!(read.data[endpoint_alias], "test-endpoint");
            assert!(!read.data.contains_key("source_id"));
            assert!(!read.data.contains_key("endpoint"));
        }
    }
    let columns = module_reset_columns(&pool, table_id).await;
    let before = module_reset_snapshot(&pool, table_id).await;
    for (column_id, alias, code) in [
        (
            source_id,
            "\u{1}KOMPRESS_PRESENTATION_1",
            Code::InvalidArgument,
        ),
        (source_id, "ACCOUNT🙂", Code::AlreadyExists),
        (i64::MAX, "Unknown", Code::InvalidArgument),
    ] {
        let error = service
            .set_column_presentation(request(
                admin,
                td::SetColumnPresentationRequest {
                    profile_name: "global".into(),
                    table_name: table_name.into(),
                    expected_table_revision: module_reset_revision(&pool, table_id).await,
                    columns: columns
                        .iter()
                        .map(|(id, _, saved)| {
                            if *id == source_id {
                                td::ColumnPresentation {
                                    column_id,
                                    alias: alias.into(),
                                }
                            } else {
                                td::ColumnPresentation {
                                    column_id: *id,
                                    alias: saved.clone(),
                                }
                            }
                        })
                        .collect(),
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), code);
        assert_eq!(module_reset_snapshot(&pool, table_id).await, before);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn readonly_module_labels_survive_registration_and_can_be_reset_without_enabling_writes(
    pool: PgPool,
) {
    let (db, admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE public.readonly_labels (id BIGSERIAL PRIMARY KEY, schema_id BIGINT NOT NULL, title TEXT, number TEXT)")
        .execute(&pool).await.unwrap();
    let exposure = ExposedTable::shared("readonly_labels")
        .alias("title", "Customer")
        .alias("number", "title")
        .display_by("title");
    let mut connection = pool.acquire().await.unwrap();
    let mut spec = exposure
        .resolve(&mut connection, "first", "public")
        .await
        .unwrap();
    drop(connection);
    let first = attach(&db, "first", &spec).await;
    let second = attach(&db, "second", &spec).await;
    let row_id: i64 = sqlx::query_scalar(
        "INSERT INTO public.readonly_labels (schema_id, title, number)
         SELECT id, 'Alice', '42' FROM schemas WHERE name = 'first' RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let columns = module_reset_columns(&pool, first).await;
    let title_id = columns.iter().find(|column| column.1 == "title").unwrap().0;
    let number_id = columns
        .iter()
        .find(|column| column.1 == "number")
        .unwrap()
        .0;
    let service = TableDefinitionService::new(db.clone());
    service
        .set_column_presentation(request(
            admin,
            td::SetColumnPresentationRequest {
                profile_name: "first".into(),
                table_name: spec.name.clone(),
                expected_table_revision: module_reset_revision(&pool, first).await,
                columns: columns
                    .iter()
                    .map(|(id, physical, alias)| td::ColumnPresentation {
                        column_id: *id,
                        alias: if physical == "title" {
                            "Client".into()
                        } else {
                            alias.clone()
                        },
                    })
                    .collect(),
            },
        ))
        .await
        .unwrap();
    let second_before = module_reset_snapshot(&pool, second).await;
    for _ in 0..2 {
        assert_eq!(attach(&db, "first", &spec).await, first);
        let aliases = module_reset_columns(&pool, first).await;
        assert!(
            aliases
                .iter()
                .any(|column| column.0 == title_id && column.2 == "Client")
        );
        assert!(
            aliases
                .iter()
                .any(|column| column.1 == "number" && column.2 == "title")
        );
    }
    assert_eq!(module_reset_snapshot(&pool, second).await, second_before);
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer.clone(),
    };
    let read = rows
        .get_table_data(request(
            admin,
            data::GetTableDataRequest {
                profile_name: "first".into(),
                table_name: spec.name.clone(),
                id: row_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(read.data["Client"], "Alice");
    assert_eq!(read.data["title"], "42");
    assert_eq!(
        server::tables_data::post_table_data(
            &pool,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: spec.name.clone(),
                data: value_writes([("Client".into(), text("Bob"))]),
            },
            &indexer
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );

    let reset = td::ResetModuleDefaultsRequest {
        profile_name: "first".into(),
        table_name: spec.name.clone(),
        column_alias_ids: vec![title_id],
        expected_table_revision: module_reset_revision(&pool, first).await,
        ..Default::default()
    };
    let before = module_reset_snapshot(&pool, first).await;
    for invalid in [
        td::ResetModuleDefaultsRequest {
            column_required_ids: vec![title_id],
            ..reset.clone()
        },
        td::ResetModuleDefaultsRequest {
            reset_row_display_columns: true,
            ..reset.clone()
        },
    ] {
        assert_eq!(
            service
                .reset_module_defaults(request(admin, invalid))
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
        assert_eq!(module_reset_snapshot(&pool, first).await, before);
    }
    for column in &mut spec.defaults.columns {
        column.display_name = if column.physical_name == "title" {
            "Buyer".into()
        } else {
            "Account label".into()
        };
    }
    attach(&db, "first", &spec).await;
    attach(&db, "second", &spec).await;
    assert!(
        module_reset_columns(&pool, first)
            .await
            .iter()
            .any(|column| column.2 == "Client")
    );
    assert!(
        module_reset_columns(&pool, first)
            .await
            .iter()
            .any(|column| column.2 == "title")
    );
    assert!(
        module_reset_columns(&pool, second)
            .await
            .iter()
            .any(|column| column.2 == "Customer")
    );
    let mut conflicting = spec.clone();
    conflicting
        .defaults
        .columns
        .iter_mut()
        .find(|column| column.physical_name == "number")
        .unwrap()
        .display_name = "CLIENT".into();
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let before = module_reset_columns(&pool, first).await;
    let mut tx = db.begin().await.unwrap();
    registration::register(&mut tx, "documents", schema_id, "first", &conflicting)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(module_reset_columns(&pool, first).await, before);
    let failed_reset = td::ResetModuleDefaultsRequest {
        column_alias_ids: vec![number_id],
        expected_table_revision: module_reset_revision(&pool, first).await,
        ..reset.clone()
    };
    let snapshot = module_reset_snapshot(&pool, first).await;
    assert!(
        service
            .reset_module_defaults(request(admin, failed_reset))
            .await
            .is_err()
    );
    assert_eq!(module_reset_snapshot(&pool, first).await, snapshot);
    let reset = td::ResetModuleDefaultsRequest {
        expected_table_revision: module_reset_revision(&pool, first).await,
        ..reset
    };
    service
        .reset_module_defaults(request(admin, reset))
        .await
        .unwrap();
    assert!(
        module_reset_columns(&pool, first)
            .await
            .iter()
            .any(|column| column.2 == "Buyer")
    );
    service
        .reset_module_defaults(request(
            admin,
            td::ResetModuleDefaultsRequest {
                profile_name: "first".into(),
                table_name: spec.name.clone(),
                column_alias_ids: vec![number_id],
                expected_table_revision: module_reset_revision(&pool, first).await,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    assert!(
        module_reset_columns(&pool, first)
            .await
            .iter()
            .any(|column| column.0 == number_id && column.2 == "CLIENT")
    );
    spec.defaults
        .columns
        .iter_mut()
        .find(|column| column.physical_name == "title")
        .unwrap()
        .display_name = "Latest buyer".into();
    attach(&db, "first", &spec).await;
    assert!(
        module_reset_columns(&pool, first)
            .await
            .iter()
            .any(|column| column.2 == "Buyer")
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn new_module_columns_allocate_stable_aliases_and_public_rows_resolve_them_once(
    pool: PgPool,
) {
    let (db, _admin) = setup(&pool).await;
    sqlx::query(
        "CREATE TABLE first.alias_allocation (id BIGSERIAL PRIMARY KEY, title TEXT, number TEXT)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let initial = ExposedTable::profile("alias_allocation")
        .catalog_managed()
        .alias("title", "Company")
        .alias("number", "Contact")
        .display_by("title");
    let table_id = attach_exposed(&db, "first", &initial).await;
    let columns = module_reset_columns(&pool, table_id).await;
    server::table_definition::set_column_presentation(
        &db,
        td::SetColumnPresentationRequest {
            profile_name: "first".into(),
            table_name: initial.name().into(),
            expected_table_revision: module_reset_revision(&pool, table_id).await,
            columns: columns
                .iter()
                .map(|(id, physical, alias)| td::ColumnPresentation {
                    column_id: *id,
                    alias: if physical == "title" {
                        "number".into()
                    } else {
                        alias.clone()
                    },
                })
                .collect(),
        },
    )
    .await
    .unwrap();
    sqlx::query("ALTER TABLE first.alias_allocation ADD COLUMN new_name TEXT, ADD COLUMN reserved_name TEXT")
        .execute(&pool).await.unwrap();
    let expanded = initial
        .clone()
        .alias("new_name", "NUMBER🙂")
        .alias("reserved_name", "number (2)");
    attach_exposed(&db, "first", &expanded).await;
    let after = module_reset_columns(&pool, table_id).await;
    for (physical, alias) in [
        ("title", "number"),
        ("number", "Contact"),
        ("new_name", "NUMBER🙂 (3)"),
        ("reserved_name", "number (2)"),
    ] {
        assert!(
            after
                .iter()
                .any(|column| column.1 == physical && column.2 == alias),
            "{after:?}"
        );
    }
    for (id, physical, _) in &columns {
        assert!(
            after
                .iter()
                .any(|column| column.0 == *id && column.1 == *physical)
        );
    }
    let revision = module_reset_revision(&pool, table_id).await;
    for _ in 0..2 {
        attach_exposed(&db, "first", &expanded).await;
    }
    assert_eq!(module_reset_columns(&pool, table_id).await, after);
    assert_eq!(module_reset_revision(&pool, table_id).await, revision);
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    for input in [
        HashMap::from([("title".into(), text("Unknown alias"))]),
        HashMap::from([("new_name".into(), text("Physical name"))]),
        HashMap::from([
            ("number".into(), text("First")),
            ("NUMBER🙂".into(), text("Duplicate")),
        ]),
    ] {
        let error = server::tables_data::post_table_data(
            &db,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: initial.name().into(),
                data: value_writes(input),
            },
            &indexer,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
    }
    let inserted = server::tables_data::post_table_data(
        &db,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: initial.name().into(),
            data: value_writes([
                ("NUMBER".into(), text("Company value")),
                ("Contact".into(), text("Contact value")),
                ("number (3)".into(), text("New value")),
                ("number (2)".into(), text("Reserved value")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let stored: (String, String, String, String) = sqlx::query_as(
        "SELECT title, number, new_name, reserved_name FROM first.alias_allocation WHERE id = $1",
    )
    .bind(inserted.inserted_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        (
            "Company value".into(),
            "Contact value".into(),
            "New value".into(),
            "Reserved value".into()
        )
    );
}

async fn module_reset_fixture(pool: &PgPool) -> (DatabaseContext, Uuid, TableSpec, i64, i64) {
    let (db, admin) = setup(pool).await;
    sqlx::query("CREATE TABLE public.reset_rows (id BIGSERIAL PRIMARY KEY, schema_id BIGINT NOT NULL, value TEXT, other TEXT)")
        .execute(pool).await.unwrap();
    let exposure = ExposedTable::shared("reset_rows")
        .catalog_managed()
        .scope_by_profile("schema_id")
        .alias("value", "Value label")
        .alias("other", "value")
        .display_by("other");
    let mut connection = pool.acquire().await.unwrap();
    let mut spec = exposure
        .resolve(&mut connection, "first", "public")
        .await
        .unwrap();
    drop(connection);
    spec.defaults
        .columns
        .iter_mut()
        .find(|column| column.physical_name == "value")
        .unwrap()
        .required = true;
    let first = attach(&db, "first", &spec).await;
    let second = attach(&db, "second", &spec).await;
    (db, admin, spec, first, second)
}

async fn module_reset_revision(pool: &PgPool, table_id: i64) -> i64 {
    sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
        .bind(table_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn module_reset_columns(pool: &PgPool, table_id: i64) -> Vec<(i64, String, String)> {
    sqlx::query_as(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    ).bind(table_id).fetch_all(pool).await.unwrap()
}

async fn module_reset_snapshot(pool: &PgPool, table_id: i64) -> serde_json::Value {
    sqlx::query_scalar(
        "SELECT jsonb_build_object(
             'table', to_jsonb(definition),
             'columns', (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.id) FROM table_definition_columns c WHERE c.table_definition_id = definition.id),
             'validation', (SELECT jsonb_agg(to_jsonb(v) ORDER BY v.data_key) FROM table_validation_rules v WHERE v.table_def_id = definition.id),
             'history', (SELECT count(*) FROM alias_change_history h WHERE h.table_definition_id = definition.id))
         FROM table_definitions definition WHERE definition.id = $1",
    ).bind(table_id).fetch_one(pool).await.unwrap()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn module_reset_defaults_accepts_builtin_table_names(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    for profile in ["first", "second"] {
        set_modules(
            &db,
            admin,
            profile,
            &["documents", "accounting", "exchange_rates"],
        )
        .await
        .unwrap();
    }
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let service = TableDefinitionService::new(db.clone());
    for (table_name, module, physical) in [
        ("ledger_accounts", "accounting", "number"),
        ("conversions", "exchange_rates", "original_amount"),
    ] {
        let table_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name IN ('first', 'second') AND definition.table_name = $1 ORDER BY profile.name",
        ).bind(table_name).fetch_all(&pool).await.unwrap();
        assert_eq!(table_ids.len(), 2);
        let table_id = table_ids[0];
        let other_profile = module_reset_snapshot(&pool, table_ids[1]).await;
        let columns = module_reset_columns(&pool, table_id).await;
        let column_id = columns
            .iter()
            .find(|column| column.1 == physical)
            .unwrap()
            .0;
        let (storage, defaults): (serde_json::Value, serde_json::Value) = sqlx::query_as(
            "SELECT storage, defaults FROM table_storage_bindings WHERE table_definition_id = $1",
        )
        .bind(table_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let mut spec = TableSpec {
            name: table_name.into(),
            storage: serde_json::from_value(storage).unwrap(),
            defaults: serde_json::from_value(defaults).unwrap(),
        };
        spec.defaults
            .columns
            .iter_mut()
            .find(|column| column.physical_name == physical)
            .unwrap()
            .display_name = "Updated default".into();
        let mut tx = db.begin().await.unwrap();
        registration::register(&mut tx, module, schema_id, "first", &spec)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(module_reset_columns(&pool, table_id).await, columns);
        let mut reset = td::ResetModuleDefaultsRequest {
            profile_name: "first".into(),
            table_name: table_name.into(),
            column_alias_ids: vec![column_id],
            expected_table_revision: module_reset_revision(&pool, table_id).await,
            ..Default::default()
        };
        let response = service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap()
            .into_inner();
        assert!(response.success && response.table_revision > reset.expected_table_revision);
        let mut expected = columns;
        expected
            .iter_mut()
            .find(|column| column.0 == column_id)
            .unwrap()
            .2 = "Updated default".into();
        assert_eq!(module_reset_columns(&pool, table_id).await, expected);
        assert_eq!(
            module_reset_snapshot(&pool, table_ids[1]).await,
            other_profile
        );
        reset.expected_table_revision = response.table_revision;
        let repeated = service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(repeated.table_revision, response.table_revision);
        let before = module_reset_snapshot(&pool, table_id).await;
        for invalid in [
            td::ResetModuleDefaultsRequest {
                column_required_ids: vec![column_id],
                ..reset.clone()
            },
            td::ResetModuleDefaultsRequest {
                reset_row_display_columns: true,
                ..reset.clone()
            },
        ] {
            assert_eq!(
                service
                    .reset_module_defaults(request(admin, invalid))
                    .await
                    .unwrap_err()
                    .code(),
                Code::FailedPrecondition
            );
            assert_eq!(module_reset_snapshot(&pool, table_id).await, before);
        }
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn module_reset_defaults_applies_aliases_once_and_clears_other_selected_overrides(
    pool: PgPool,
) {
    let (db, admin, mut spec, first, second) = module_reset_fixture(&pool).await;
    let columns = module_reset_columns(&pool, first).await;
    let value_id = columns.iter().find(|column| column.1 == "value").unwrap().0;
    let other_id = columns.iter().find(|column| column.1 == "other").unwrap().0;
    server::table_definition::set_column_presentation(
        &db,
        td::SetColumnPresentationRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            expected_table_revision: module_reset_revision(&pool, first).await,
            columns: columns
                .iter()
                .rev()
                .map(|(id, physical, _)| td::ColumnPresentation {
                    column_id: *id,
                    alias: format!("Custom {physical}"),
                })
                .collect(),
        },
    )
    .await
    .unwrap();
    for column_id in [value_id, other_id] {
        server::table_definition::set_column_required(
            &db,
            td::SetColumnRequiredRequest {
                profile_name: "first".into(),
                table_name: spec.name.clone(),
                column_id,
                required: false,
                expected_table_revision: module_reset_revision(&pool, first).await,
            },
        )
        .await
        .unwrap();
    }
    server::table_definition::set_row_display_columns(
        &db,
        td::SetRowDisplayColumnsRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            row_display_columns: vec!["Custom value".into()],
            expected_table_revision: module_reset_revision(&pool, first).await,
        },
    )
    .await
    .unwrap();
    let other_profile = module_reset_snapshot(&pool, second).await;
    let revision = module_reset_revision(&pool, first).await;
    let mut reset = td::ResetModuleDefaultsRequest {
        profile_name: "first".into(),
        table_name: spec.name.clone(),
        column_alias_ids: vec![value_id],
        column_required_ids: vec![value_id],
        reset_row_display_columns: true,
        expected_table_revision: revision,
    };
    let service = TableDefinitionService::new(db.clone());
    let response = service
        .reset_module_defaults(request(admin, reset.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(response.success && response.table_revision > revision);
    assert_eq!(module_reset_snapshot(&pool, second).await, other_profile);
    let saved: Vec<(String, String, Option<bool>)> = sqlx::query_as(
        "SELECT physical_name, display_name, module_required_override
         FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    )
    .bind(first)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        saved,
        vec![
            ("other".into(), "Custom other".into(), Some(false)),
            ("value".into(), "Value label".into(), None),
        ]
    );
    let (labels, display_override): (Vec<String>, Option<Vec<String>>) = sqlx::query_as(
        "SELECT row_display_columns, module_row_display_columns_override FROM table_definitions WHERE id = $1",
    ).bind(first).fetch_one(&pool).await.unwrap();
    assert_eq!(labels, ["Custom other"]);
    assert_eq!(display_override, None);
    let (required, actor): (bool, Option<Uuid>) = sqlx::query_as(
        "SELECT (v.config->>'required')::boolean,
                (SELECT changed_by_user_id FROM alias_change_history WHERE table_definition_id = $1 AND new_alias = 'Value label' LIMIT 1)
         FROM table_validation_rules v WHERE v.table_def_id = $1 AND v.data_key = 'value'",
    ).bind(first).fetch_one(&pool).await.unwrap();
    assert!(required);
    assert_eq!(actor, Some(admin));
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    reset.expected_table_revision = response.table_revision;
    let no_op = service
        .reset_module_defaults(request(admin, reset.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(no_op.table_revision, response.table_revision);
    let pinned = server::table_definition::set_column_required(
        &db,
        td::SetColumnRequiredRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            column_id: value_id,
            required: true,
            expected_table_revision: no_op.table_revision,
        },
    )
    .await
    .unwrap();
    reset.expected_table_revision = pinned.table_revision;
    let unpinned = service
        .reset_module_defaults(request(admin, reset))
        .await
        .unwrap()
        .into_inner();
    assert!(unpinned.table_revision > pinned.table_revision);

    for column in &mut spec.defaults.columns {
        column.display_name = format!("Latest {}", column.physical_name);
        column.required = column.physical_name == "other";
    }
    spec.defaults.row_display_columns = vec!["value".into()];
    attach(&db, "first", &spec).await;
    attach(&db, "second", &spec).await;
    let details = server::table_definition::get_profile_details(
        &pool,
        request(
            admin,
            td::GetProfileDetailsRequest {
                profile_name: "first".into(),
            },
        ),
    )
    .await
    .unwrap()
    .into_inner();
    let detail = details
        .tables
        .iter()
        .find(|table| table.id == first)
        .unwrap();
    assert!(
        detail
            .catalog_features
            .contains(&(td::CatalogFeature::ResetModuleDefaults as i32))
    );
    assert_eq!(detail.row_display_columns, ["Value label"]);
    assert!(
        detail
            .columns
            .iter()
            .any(|column| column.name == "Value label" && !column.required)
    );
    assert!(
        detail
            .columns
            .iter()
            .any(|column| column.name == "Custom other" && !column.required)
    );
    let other_columns = module_reset_columns(&pool, second).await;
    assert!(other_columns.iter().any(|column| column.2 == "value"));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn module_reset_defaults_rolls_back_aliases_when_required_defaults_are_invalid(pool: PgPool) {
    let (db, admin, spec, first, _) = module_reset_fixture(&pool).await;
    let columns = module_reset_columns(&pool, first).await;
    let value_id = columns.iter().find(|column| column.1 == "value").unwrap().0;
    server::table_definition::set_column_required(
        &db,
        td::SetColumnRequiredRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            column_id: value_id,
            required: false,
            expected_table_revision: module_reset_revision(&pool, first).await,
        },
    )
    .await
    .unwrap();
    server::table_definition::set_column_presentation(
        &db,
        td::SetColumnPresentationRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            expected_table_revision: module_reset_revision(&pool, first).await,
            columns: columns
                .iter()
                .map(|(id, physical, alias)| td::ColumnPresentation {
                    column_id: *id,
                    alias: if physical == "value" {
                        "Custom value".into()
                    } else {
                        alias.clone()
                    },
                })
                .collect(),
        },
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO public.reset_rows (schema_id, value, other) SELECT id, NULL, 'label' FROM schemas WHERE name = 'first'")
        .execute(&pool).await.unwrap();
    let service = TableDefinitionService::new(db.clone());
    let reset = td::ResetModuleDefaultsRequest {
        profile_name: "first".into(),
        table_name: spec.name.clone(),
        column_alias_ids: vec![value_id],
        column_required_ids: vec![value_id],
        expected_table_revision: module_reset_revision(&pool, first).await,
        ..Default::default()
    };
    let before = module_reset_snapshot(&pool, first).await;
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(module_reset_snapshot(&pool, first).await, before);
    sqlx::query("UPDATE public.reset_rows SET value = 'present'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE table_validation_rules SET locked = TRUE WHERE table_def_id = $1 AND data_key = 'value'")
        .bind(first).execute(&pool).await.unwrap();
    let before = module_reset_snapshot(&pool, first).await;
    let mut reset = reset;
    reset.expected_table_revision = module_reset_revision(&pool, first).await;
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(module_reset_snapshot(&pool, first).await, before);
    sqlx::query("UPDATE table_validation_rules SET locked = FALSE WHERE table_def_id = $1 AND data_key = 'value'")
        .bind(first).execute(&pool).await.unwrap();
    server::table_definition::set_column_form_visibility(
        &db,
        td::SetColumnFormVisibilityRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            column_id: value_id,
            hidden_from_forms: true,
            expected_table_revision: module_reset_revision(&pool, first).await,
        },
    )
    .await
    .unwrap();
    reset.expected_table_revision = module_reset_revision(&pool, first).await;
    let before = module_reset_snapshot(&pool, first).await;
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(module_reset_snapshot(&pool, first).await, before);
    server::table_definition::set_row_display_columns(
        &db,
        td::SetRowDisplayColumnsRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            row_display_columns: Vec::new(),
            expected_table_revision: module_reset_revision(&pool, first).await,
        },
    )
    .await
    .unwrap();
    let other_id = columns.iter().find(|column| column.1 == "other").unwrap().0;
    server::table_definition::set_column_form_visibility(
        &db,
        td::SetColumnFormVisibilityRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            column_id: other_id,
            hidden_from_forms: true,
            expected_table_revision: module_reset_revision(&pool, first).await,
        },
    )
    .await
    .unwrap();
    reset.column_required_ids.clear();
    reset.reset_row_display_columns = true;
    reset.expected_table_revision = module_reset_revision(&pool, first).await;
    let before = module_reset_snapshot(&pool, first).await;
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(module_reset_snapshot(&pool, first).await, before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn module_reset_defaults_rejects_alias_conflicts_unknown_columns_and_unsupported_tables(
    pool: PgPool,
) {
    let (db, admin, spec, first, second) = module_reset_fixture(&pool).await;
    let columns = module_reset_columns(&pool, first).await;
    let value_id = columns.iter().find(|column| column.1 == "value").unwrap().0;
    let other_id = columns.iter().find(|column| column.1 == "other").unwrap().0;
    server::table_definition::set_column_presentation(
        &db,
        td::SetColumnPresentationRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            expected_table_revision: module_reset_revision(&pool, first).await,
            columns: columns
                .iter()
                .map(|(id, physical, _)| td::ColumnPresentation {
                    column_id: *id,
                    alias: if physical == "value" {
                        "Custom value".into()
                    } else {
                        "VALUE LABEL".into()
                    },
                })
                .collect(),
        },
    )
    .await
    .unwrap();
    let service = TableDefinitionService::new(db.clone());
    let mut reset = td::ResetModuleDefaultsRequest {
        profile_name: "first".into(),
        table_name: spec.name.clone(),
        column_alias_ids: vec![value_id],
        expected_table_revision: module_reset_revision(&pool, first).await,
        ..Default::default()
    };
    let before = module_reset_snapshot(&pool, first).await;
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );
    assert_eq!(module_reset_snapshot(&pool, first).await, before);
    reset.column_alias_ids = vec![module_reset_columns(&pool, second).await[0].0];
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(module_reset_snapshot(&pool, first).await, before);
    reset.column_alias_ids = vec![i64::MAX];
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(module_reset_snapshot(&pool, first).await, before);
    reset.column_alias_ids = vec![value_id, other_id];
    service
        .reset_module_defaults(request(admin, reset.clone()))
        .await
        .unwrap();
    let restored = module_reset_columns(&pool, first).await;
    assert!(
        restored
            .iter()
            .any(|column| column.1 == "value" && column.2 == "Value label")
    );
    assert!(
        restored
            .iter()
            .any(|column| column.1 == "other" && column.2 == "value")
    );
    assert_eq!(
        service
            .reset_module_defaults(Request::new(reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let reader = lifecycle_writer(&pool).await;
    assert_eq!(
        service
            .reset_module_defaults(request(reader, reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    reset.table_name = "notes".into();
    reset.column_alias_ids.clear();
    reset.reset_row_display_columns = true;
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    attach_exposed(
        &db,
        "first",
        &ExposedTable::shared("reset_rows")
            .scope_by_profile("schema_id")
            .named("readonly_reset"),
    )
    .await;
    reset.table_name = "readonly_reset".into();
    assert_eq!(
        service
            .reset_module_defaults(request(admin, reset))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
}

fn managed_entries_exposure(input_alias: &str) -> ExposedTable {
    ExposedTable::shared("catalog_entries")
        .scope_by_profile("profile_id")
        .named("entries")
        .catalog_managed()
        .alias("input", input_alias)
        .alias("computed", "Result")
        .alias("target_id", "Reference")
        .alias("projected", "Linked label")
        .alias("details", "Payload")
        .alias("token", "Token")
        .link("target_id", "targets", "target_version")
        .projection("projected", "target_id", "label", ColumnType::Text)
        .display_by("input")
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn module_configuration_preserves_aliases_while_other_defaults_follow_updates(pool: PgPool) {
    let (db, _admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE public.configuration_rows (id BIGSERIAL PRIMARY KEY, schema_id BIGINT NOT NULL, value TEXT, other TEXT)")
        .execute(&pool).await.unwrap();
    let exposure = ExposedTable::shared("configuration_rows")
        .catalog_managed()
        .alias("value", "Value label")
        .alias("other", "Other label")
        .display_by("value");
    let mut connection = pool.acquire().await.unwrap();
    let mut spec = exposure
        .resolve(&mut connection, "first", "public")
        .await
        .unwrap();
    drop(connection);
    let first = attach(&db, "first", &spec).await;
    let second = attach(&db, "second", &spec).await;
    let columns: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    ).bind(first).fetch_all(&pool).await.unwrap();
    let revision: i64 =
        sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
            .bind(first)
            .fetch_one(&pool)
            .await
            .unwrap();
    let required = server::table_definition::set_column_required(
        &db,
        td::SetColumnRequiredRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            column_id: columns[0].0,
            required: false,
            expected_table_revision: revision,
        },
    )
    .await
    .unwrap();
    assert!(required.table_revision > revision);
    let display = server::table_definition::set_row_display_columns(
        &db,
        td::SetRowDisplayColumnsRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            row_display_columns: vec!["value label".into()],
            expected_table_revision: required.table_revision,
        },
    )
    .await
    .unwrap();
    assert_eq!(display.row_display_columns, ["Value label"]);
    assert!(display.table_revision > required.table_revision);
    server::table_definition::set_column_presentation(
        &db,
        td::SetColumnPresentationRequest {
            profile_name: "first".into(),
            table_name: spec.name.clone(),
            expected_table_revision: display.table_revision,
            columns: columns
                .iter()
                .map(|(id, physical, alias)| td::ColumnPresentation {
                    column_id: *id,
                    alias: if physical == "value" {
                        "Custom label".into()
                    } else {
                        alias.clone()
                    },
                })
                .collect(),
        },
    )
    .await
    .unwrap();
    spec.defaults.columns[0].display_name = "New value".into();
    spec.defaults.columns[0].required = true;
    spec.defaults.columns[1].display_name = "New other".into();
    spec.defaults.row_display_columns = vec!["other".into()];
    assert_eq!(attach(&db, "first", &spec).await, first);
    assert_eq!(attach(&db, "second", &spec).await, second);
    for (table_id, alias, required, label) in [
        (first, "Custom label", false, "Custom label"),
        (second, "Value label", true, "Other label"),
    ] {
        let (columns, labels, storage, defaults): (serde_json::Value, Vec<String>, serde_json::Value, serde_json::Value) = sqlx::query_as(
            "SELECT definition.columns, definition.row_display_columns, binding.storage, binding.defaults
             FROM table_definitions definition JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
             WHERE definition.id = $1",
        ).bind(table_id).fetch_one(&pool).await.unwrap();
        let columns: Vec<td::ColumnDefinition> = serde_json::from_value(columns).unwrap();
        assert_eq!(columns[0].name, alias);
        assert_eq!(columns[0].required, required);
        assert_eq!(columns[1].name, "Other label");
        assert_eq!(labels, [label]);
        assert_eq!(storage, serde_json::to_value(&spec.storage).unwrap());
        assert_eq!(defaults, serde_json::to_value(&spec.defaults).unwrap());
        let config: serde_json::Value = sqlx::query_scalar("SELECT config FROM table_validation_rules WHERE table_def_id = $1 AND data_key = 'value'")
            .bind(table_id).fetch_one(&pool).await.unwrap();
        assert_eq!(config["required"], required);
    }
    for (not_null, sql) in [
        (
            true,
            "ALTER TABLE public.configuration_rows ALTER COLUMN value SET NOT NULL",
        ),
        (
            false,
            "ALTER TABLE public.configuration_rows ALTER COLUMN value DROP NOT NULL",
        ),
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
        spec.storage.columns[0].not_null = not_null;
        attach(&db, "first", &spec).await;
        let (columns, saved): (serde_json::Value, Option<bool>) = sqlx::query_as(
            "SELECT definition.columns, column_meta.module_required_override FROM table_definitions definition
             JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
             WHERE definition.id = $1 AND column_meta.physical_name = 'value'",
        ).bind(first).fetch_one(&pool).await.unwrap();
        let columns: Vec<td::ColumnDefinition> = serde_json::from_value(columns).unwrap();
        assert_eq!(columns[0].required, not_null);
        assert_eq!(saved, Some(false));
        let config: serde_json::Value = sqlx::query_scalar("SELECT config FROM table_validation_rules WHERE table_def_id = $1 AND data_key = 'value'")
            .bind(first).fetch_one(&pool).await.unwrap();
        assert_eq!(config["required"], not_null);
    }
    spec.defaults.columns[1].display_name = "CUSTOM LABEL".into();
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    registration::register(&mut tx, "documents", schema_id, "first", &spec)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let defaults: serde_json::Value = sqlx::query_scalar(
        "SELECT defaults FROM table_storage_bindings WHERE table_definition_id = $1",
    )
    .bind(first)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(defaults, serde_json::to_value(&spec.defaults).unwrap());
    let retained: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, physical_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    ).bind(first).fetch_all(&pool).await.unwrap();
    assert_eq!(
        retained,
        columns
            .into_iter()
            .map(|(id, physical, _)| (id, physical))
            .collect::<Vec<_>>()
    );
}

fn managed_row(result: &str, reference: i64) -> HashMap<String, common::proto::kompress::common::CellValue> {
    HashMap::from([
        ("computed".into(), text("Input")),
        ("Result".into(), text(result)),
        ("Reference".into(), server::catalog::shared::cell::Cell::Link { id: reference, revision: None }.to_proto()),
    ])
}

async fn assert_required_configuration(
    pool: &PgPool,
    table_id: i64,
    physical: &str,
    required: bool,
    saved: Option<bool>,
) {
    let (alias, columns, config, overridden): (String, serde_json::Value, serde_json::Value, Option<bool>) = sqlx::query_as(
        "SELECT column_meta.display_name, definition.columns, validation.config, column_meta.module_required_override
         FROM table_definitions definition JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
         JOIN table_validation_rules validation ON validation.table_def_id = definition.id AND validation.data_key = column_meta.physical_name
         WHERE definition.id = $1 AND column_meta.physical_name = $2",
    ).bind(table_id).bind(physical).fetch_one(pool).await.unwrap();
    let columns: Vec<td::ColumnDefinition> = serde_json::from_value(columns).unwrap();
    assert_eq!(
        columns
            .iter()
            .find(|column| column.name == alias)
            .unwrap()
            .required,
        required
    );
    assert_eq!(config["required"], required);
    assert_eq!(overridden, saved);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn module_configuration_validation_apis_keep_requirements_and_overrides_in_sync(
    pool: PgPool,
) {
    use common::proto::kompress::table_validation::{
        self as validation, table_validation_service_server::TableValidationService,
    };
    let (db, admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE public.validation_choices (id BIGSERIAL PRIMARY KEY, schema_id BIGINT NOT NULL, value TEXT, other TEXT)")
        .execute(&pool).await.unwrap();
    let exposure = ExposedTable::shared("validation_choices")
        .catalog_managed()
        .alias("value", "Other label")
        .alias("other", "value");
    let first = attach_exposed(&db, "first", &exposure).await;
    let second = attach_exposed(&db, "second", &exposure).await;
    let service = server::table_validation::grpc::TableValidationSvc { db: db.clone() };
    let patch = |alias: &str, required, paths: &[&str]| validation::UpdateFieldValidationRequest {
        profile_name: "first".into(),
        table_name: "validation_choices".into(),
        data_key: alias.into(),
        validation: Some(validation::FieldValidation {
            required,
            ..Default::default()
        }),
        update_mask: Some(prost_types::FieldMask {
            paths: paths.iter().map(|path| (*path).into()).collect(),
        }),
    };
    service
        .update_field_validation(request(admin, patch("Other label", true, &["required"])))
        .await
        .unwrap();
    assert_required_configuration(&pool, first, "value", true, Some(true)).await;
    assert_required_configuration(&pool, second, "value", false, None).await;
    service
        .update_field_validation(request(admin, patch("Other label", false, &["mask"])))
        .await
        .unwrap();
    assert_required_configuration(&pool, first, "value", true, Some(true)).await;
    service
        .update_field_validation(request(admin, patch("value", true, &["mask"])))
        .await
        .unwrap();
    assert_required_configuration(&pool, first, "other", false, None).await;
    service
        .update_field_validation(request(admin, patch("value", false, &["required"])))
        .await
        .unwrap();
    assert_required_configuration(&pool, first, "other", false, Some(false)).await;
    assert!(
        service
            .update_field_validation(request(admin, patch("other", true, &["required"])))
            .await
            .is_err()
    );

    service
        .upsert_validation_set(request(
            admin,
            validation::UpsertValidationSetRequest {
                profile_name: "first".into(),
                set: Some(validation::ValidationSetDefinition {
                    name: "Required choice".into(),
                    rule_items: vec![validation::ValidationSetRuleItem {
                        source: Some(
                            validation::validation_set_rule_item::Source::InlineValidation(
                                validation::FieldValidation {
                                    required: true,
                                    ..Default::default()
                                },
                            ),
                        ),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            },
        ))
        .await
        .unwrap();
    service
        .apply_validation_set(request(
            admin,
            validation::ApplyValidationSetRequest {
                profile_name: "first".into(),
                table_name: "validation_choices".into(),
                data_key: "value".into(),
                set_name: "Required choice".into(),
            },
        ))
        .await
        .unwrap();
    assert_required_configuration(&pool, first, "other", true, Some(true)).await;
    service
        .replace_table_validation(request(
            admin,
            validation::ReplaceTableValidationRequest {
                profile_name: "first".into(),
                table_name: "validation_choices".into(),
                fields: vec![validation::FieldValidation {
                    data_key: "Other label".into(),
                    required: true,
                    ..Default::default()
                }],
            },
        ))
        .await
        .unwrap();
    let missing: bool = sqlx::query_scalar("SELECT NOT EXISTS (SELECT 1 FROM table_validation_rules WHERE table_def_id = $1 AND data_key = 'other')")
        .bind(first).fetch_one(&pool).await.unwrap();
    assert!(missing);
    let (column_id, revision): (i64, i64) = sqlx::query_as(
        "SELECT column_meta.id, definition.row_revision FROM table_definitions definition
         JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
         WHERE definition.id = $1 AND column_meta.physical_name = 'other'",
    ).bind(first).fetch_one(&pool).await.unwrap();
    server::table_definition::set_column_required(
        &db,
        td::SetColumnRequiredRequest {
            profile_name: "first".into(),
            table_name: "validation_choices".into(),
            column_id,
            required: false,
            expected_table_revision: revision,
        },
    )
    .await
    .unwrap();
    assert_required_configuration(&pool, first, "other", false, Some(false)).await;
    attach_exposed(&db, "first", &exposure).await;
    assert_required_configuration(&pool, first, "value", true, Some(true)).await;
    assert_required_configuration(&pool, first, "other", false, Some(false)).await;

    let mut connection = pool.acquire().await.unwrap();
    let mut spec = exposure
        .resolve(&mut connection, "first", "public")
        .await
        .unwrap();
    drop(connection);
    spec.defaults.columns[0].display_name = "Renamed default".into();
    spec.defaults.columns[1].required = true;
    attach(&db, "first", &spec).await;
    attach(&db, "second", &spec).await;
    assert_required_configuration(&pool, first, "value", true, Some(true)).await;
    assert_required_configuration(&pool, first, "other", false, Some(false)).await;
    assert_required_configuration(&pool, second, "value", false, None).await;
    assert_required_configuration(&pool, second, "other", true, None).await;

    let concurrent = server::table_validation::grpc::TableValidationSvc {
        db: DatabaseContext::uncached(pool.clone()),
    };
    let (required, unrelated) = tokio::join!(
        service.update_field_validation(request(admin, patch("value", true, &["required"]))),
        concurrent.update_field_validation(request(admin, patch("value", false, &["mask"]))),
    );
    required.unwrap();
    unrelated.unwrap();
    assert_required_configuration(&pool, first, "other", true, Some(true)).await;

    service
        .lock_field_validation(request(
            admin,
            validation::LockFieldValidationRequest {
                profile_name: "first".into(),
                table_name: "validation_choices".into(),
                data_key: "Other label".into(),
            },
        ))
        .await
        .unwrap();
    assert!(
        service
            .update_field_validation(request(admin, patch("Other label", false, &["required"])))
            .await
            .is_err()
    );
    assert_required_configuration(&pool, first, "value", true, Some(true)).await;
    attach(&db, "first", &spec).await;
    assert_required_configuration(&pool, first, "value", true, Some(true)).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn module_configuration_requirement_changes_validate_profile_rows_and_roll_back(
    pool: PgPool,
) {
    use common::proto::kompress::table_validation::{
        self as validation, table_validation_service_server::TableValidationService,
    };
    let (db, admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE public.requirement_checks (id BIGSERIAL PRIMARY KEY, schema_id BIGINT NOT NULL, value TEXT, other TEXT, fixed TEXT NOT NULL)")
        .execute(&pool).await.unwrap();
    let exposure = ExposedTable::shared("requirement_checks").catalog_managed();
    let first = attach_exposed(&db, "first", &exposure).await;
    let second = attach_exposed(&db, "second", &exposure).await;
    sqlx::query("INSERT INTO public.requirement_checks (schema_id, value, other, fixed) SELECT id, CASE WHEN name = 'first' THEN '' ELSE 'Present' END, NULL, 'Fixed' FROM schemas WHERE name IN ('first', 'second')")
        .execute(&pool).await.unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let mut spec = exposure
        .resolve(&mut connection, "first", "public")
        .await
        .unwrap();
    drop(connection);
    spec.defaults.columns[0].required = true;
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let before: (serde_json::Value, i64) =
        sqlx::query_as("SELECT columns, row_revision FROM table_definitions WHERE id = $1")
            .bind(first)
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut tx = db.begin().await.unwrap();
    let error = registration::register(&mut tx, "documents", schema_id, "first", &spec)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("active row"));
    tx.rollback().await.unwrap();
    let after: (serde_json::Value, i64) =
        sqlx::query_as("SELECT columns, row_revision FROM table_definitions WHERE id = $1")
            .bind(first)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(before, after);
    attach(&db, "second", &spec).await;
    assert_required_configuration(&pool, second, "value", true, None).await;
    assert_required_configuration(&pool, first, "value", false, None).await;

    let service = server::table_validation::grpc::TableValidationSvc { db: db.clone() };
    let update = |alias: &str, required| validation::UpdateFieldValidationRequest {
        profile_name: "first".into(),
        table_name: "requirement_checks".into(),
        data_key: alias.into(),
        validation: Some(validation::FieldValidation {
            required,
            ..Default::default()
        }),
        update_mask: Some(prost_types::FieldMask {
            paths: [
                "limits",
                "pattern",
                "allowed_values",
                "external_validation_enabled",
                "mask",
                "required",
                "locked",
            ]
            .into_iter()
            .map(String::from)
            .collect(),
        }),
    };
    assert!(
        service
            .update_field_validation(request(admin, update("value", true)))
            .await
            .is_err()
    );
    assert!(
        service
            .update_field_validation(request(admin, update("fixed", false)))
            .await
            .is_err()
    );
    assert_required_configuration(&pool, first, "value", false, None).await;
    assert_required_configuration(&pool, first, "fixed", true, None).await;

    let (column_id, revision): (i64, i64) = sqlx::query_as(
        "SELECT column_meta.id, definition.row_revision FROM table_definitions definition
         JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
         WHERE definition.id = $1 AND column_meta.physical_name = 'other'",
    ).bind(first).fetch_one(&pool).await.unwrap();
    server::table_definition::set_column_form_visibility(
        &db,
        td::SetColumnFormVisibilityRequest {
            profile_name: "first".into(),
            table_name: "requirement_checks".into(),
            column_id,
            hidden_from_forms: true,
            expected_table_revision: revision,
        },
    )
    .await
    .unwrap();
    assert!(
        service
            .update_field_validation(request(admin, update("other", true)))
            .await
            .is_err()
    );
    for required in [false, true] {
        let mut hidden = spec.clone();
        hidden.defaults.columns[0].required = false;
        hidden.defaults.columns[1].required = required;
        hidden.defaults.row_display_columns = vec!["other".into()];
        let mut tx = db.begin().await.unwrap();
        let error = registration::register(&mut tx, "documents", schema_id, "first", &hidden)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert!(error.message().contains("hidden"));
        tx.rollback().await.unwrap();
    }
    assert!(
        service
            .replace_table_validation(request(
                admin,
                validation::ReplaceTableValidationRequest {
                    profile_name: "first".into(),
                    table_name: "requirement_checks".into(),
                    fields: vec![
                        validation::FieldValidation {
                            data_key: "value".into(),
                            required: false,
                            ..Default::default()
                        },
                        validation::FieldValidation {
                            data_key: "fixed".into(),
                            required: false,
                            ..Default::default()
                        },
                    ],
                }
            ))
            .await
            .is_err()
    );
    assert_required_configuration(&pool, first, "value", false, None).await;
    assert_required_configuration(&pool, first, "fixed", true, None).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn module_configuration_same_required_value_records_an_override_without_rechecking_rows(
    pool: PgPool,
) {
    let (db, _admin) = setup(&pool).await;
    sqlx::query(
        "CREATE TABLE first.same_requirement (id BIGSERIAL PRIMARY KEY, value TEXT NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let exposure = ExposedTable::profile("same_requirement").catalog_managed();
    let table_id = attach_exposed(&db, "first", &exposure).await;
    sqlx::query("INSERT INTO first.same_requirement (value) VALUES ('')")
        .execute(&pool)
        .await
        .unwrap();
    let (column_id, revision): (i64, i64) = sqlx::query_as(
        "SELECT column_meta.id, definition.row_revision FROM table_definitions definition
         JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id WHERE definition.id = $1",
    ).bind(table_id).fetch_one(&pool).await.unwrap();
    let response = server::table_definition::set_column_required(
        &db,
        td::SetColumnRequiredRequest {
            profile_name: "first".into(),
            table_name: "same_requirement".into(),
            column_id,
            required: true,
            expected_table_revision: revision,
        },
    )
    .await
    .unwrap();
    assert_eq!(response.table_revision, revision + 1);
    assert_required_configuration(&pool, table_id, "value", true, Some(true)).await;
    let unchanged = server::table_definition::set_column_required(
        &db,
        td::SetColumnRequiredRequest {
            profile_name: "first".into(),
            table_name: "same_requirement".into(),
            column_id,
            required: true,
            expected_table_revision: response.table_revision,
        },
    )
    .await
    .unwrap();
    assert_eq!(unchanged.table_revision, response.table_revision);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn module_configuration_owner_transfer_clears_retired_overrides_once(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    sqlx::query("CREATE TABLE first.owner_choices (id BIGSERIAL PRIMARY KEY, value TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    let exposure = ExposedTable::profile("owner_choices")
        .catalog_managed()
        .alias("value", "Original");
    let table_id = attach_exposed(&db, "first", &exposure).await;
    let column_id = module_reset_columns(&pool, table_id).await[0].0;
    server::table_definition::set_column_presentation(
        &db,
        td::SetColumnPresentationRequest {
            profile_name: "first".into(),
            table_name: exposure.name().into(),
            expected_table_revision: module_reset_revision(&pool, table_id).await,
            columns: vec![td::ColumnPresentation {
                column_id,
                alias: "Custom".into(),
            }],
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE table_definition_columns SET module_required_override = TRUE WHERE table_definition_id = $1")
        .bind(table_id).execute(&pool).await.unwrap();
    sqlx::query("UPDATE table_definitions SET module_row_display_columns_override = ARRAY['value'] WHERE id = $1")
        .bind(table_id).execute(&pool).await.unwrap();
    attach_exposed(&db, "first", &exposure).await;
    assert_required_configuration(&pool, table_id, "value", true, Some(true)).await;
    set_modules(&db, admin, "first", &["documents"])
        .await
        .unwrap();
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut retained_revision = None;
    for _ in 0..2 {
        let mut tx = db.begin().await.unwrap();
        assert_eq!(
            registration::register_exposed(
                &mut tx,
                "documents",
                schema_id,
                "first",
                &exposure
            )
            .await
            .unwrap(),
            table_id
        );
        tx.commit().await.unwrap();
        assert_required_configuration(&pool, table_id, "value", false, None).await;
        let (alias, display, saved_display, revision): (String, Vec<String>, Option<Vec<String>>, i64) = sqlx::query_as(
            "SELECT column_meta.display_name, definition.row_display_columns,
                    definition.module_row_display_columns_override, definition.row_revision
             FROM table_definitions definition JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
             WHERE definition.id = $1",
        ).bind(table_id).fetch_one(&pool).await.unwrap();
        assert_eq!(alias, "Original");
        assert!(display.is_empty());
        assert_eq!(saved_display, None);
        if let Some(previous) = retained_revision {
            assert_eq!(revision, previous);
        }
        retained_revision = Some(revision);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn shared_catalog_writes_use_only_the_owning_profiles_processing(pool: PgPool) {
    use common::proto::kompress::table_validation::{
        FieldValidation, UpdateFieldValidationRequest,
        table_validation_service_server::TableValidationService,
    };
    let (db, admin) = setup(&pool).await;
    let writer = lifecycle_writer(&pool).await;
    let (first_table, second_table) = managed_shared_catalog(&db).await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer.clone(),
    };
    let mut targets = Vec::new();
    for profile in ["first", "second"] {
        targets.push(
            server::tables_data::post_table_data(
                &pool,
                data::PostTableDataRequest {
                    profile_name: profile.into(),
                    table_name: "targets".into(),
                    data: value_writes([("Target label".into(), text("Same label"))]),
                },
                &indexer,
            )
            .await
            .unwrap()
            .inserted_id,
        );
    }
    let mut inserted = Vec::new();
    for (profile, table_id, target) in [
        ("first", first_table, targets[0]),
        ("second", second_table, targets[1]),
    ] {
        server::table_script::post_table_script(
            &pool,
            common::proto::kompress::table_script::PostTableScriptRequest {
                table_definition_id: table_id,
                target_column: "Result".into(),
                script: format!("(begin \"{profile}\")"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut values = managed_row(profile, target);
        values.insert("Payload".into(), text(r#"{"profile":"value"}"#));
        values.insert("Token".into(), text("0d4b862c-2fe4-4273-a252-b76198de7515"));
        inserted.push(
            server::tables_data::post_table_data(
                &pool,
                data::PostTableDataRequest {
                    profile_name: profile.into(),
                    table_name: "entries".into(),
                    data: value_writes(values),
                },
                &indexer,
            )
            .await
            .unwrap(),
        );
    }
    let first_source = server::catalog::shared::table_source::load(&pool, first_table).await.unwrap().read_sql();
    let second_source = server::catalog::shared::table_source::load(&pool, second_table).await.unwrap().read_sql();
    let stored: Vec<(String, String, String, i64, String, serde_json::Value, Uuid)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT entry.profile_name, entry.input, entry.computed, entry.target_id, entry.projected, entry.details::JSONB, entry.token::UUID
         FROM (SELECT 'first'::TEXT AS profile_name, scoped.* FROM {first_source} scoped
               UNION ALL SELECT 'second'::TEXT AS profile_name, scoped.* FROM {second_source} scoped) entry
         ORDER BY entry.profile_name",
    ))).fetch_all(&pool).await.unwrap();
    assert_eq!(stored.len(), 2);
    for (index, profile) in ["first", "second"].iter().enumerate() {
        assert_eq!(stored[index].0, *profile);
        assert_eq!(stored[index].1, "Input");
        assert_eq!(stored[index].2, *profile);
        assert_eq!(stored[index].3, targets[index]);
        assert_eq!(stored[index].4, "Same label");
        assert_eq!(stored[index].5, serde_json::json!({"profile": "value"}));
    }
    let descriptor = server::table_structure::get_table_import_descriptor(
        &pool,
        table_structure::GetTableImportDescriptorRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
        },
    )
    .await
    .unwrap();
    assert!(
        descriptor
            .fields
            .iter()
            .any(|field| field.name == "computed" && field.writable)
    );
    assert!(
        descriptor
            .fields
            .iter()
            .any(|field| field.name == "Linked label" && !field.writable)
    );
    assert!(!descriptor.fields.iter().any(|field| matches!(
        field.name.as_str(),
        "profile_id" | "target_version" | "input"
    )));
    server::table_validation::grpc::TableValidationSvc { db: db.clone() }
        .update_field_validation(request(
            admin,
            UpdateFieldValidationRequest {
                profile_name: "second".into(),
                table_name: "entries".into(),
                data_key: "Token".into(),
                validation: Some(FieldValidation {
                    required: true,
                    ..Default::default()
                }),
                update_mask: Some(prost_types::FieldMask {
                    paths: [
                        "limits",
                        "pattern",
                        "allowed_values",
                        "external_validation_enabled",
                        "mask",
                        "required",
                        "locked",
                    ]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                }),
            },
        ))
        .await
        .unwrap();
    let invalid = server::tables_data::post_table_data(
        &pool,
        data::PostTableDataRequest {
            profile_name: "second".into(),
            table_name: "entries".into(),
            data: value_writes(managed_row("second", targets[1])),
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(invalid.code(), Code::InvalidArgument);
    server::tables_data::post_table_data(
        &pool,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
            data: value_writes(managed_row("first", targets[0])),
        },
        &indexer,
    )
    .await
    .unwrap();
    for extra in [
        "profile_id",
        "input",
        "unknown",
        "target_version",
        "Linked label",
    ] {
        let mut values = managed_row("first", targets[0]);
        values.insert(extra.into(), text("123"));
        assert_eq!(
            server::tables_data::post_table_data(
                &pool,
                data::PostTableDataRequest {
                    profile_name: "first".into(),
                    table_name: "entries".into(),
                    data: value_writes(values),
                },
                &indexer
            )
            .await
            .unwrap_err()
            .code(),
            Code::InvalidArgument
        );
    }
    for (column, value) in [("Payload", "not-json"), ("Token", "not-a-uuid")] {
        let mut values = managed_row("first", targets[0]);
        values.insert(column.into(), text(value));
        assert_eq!(
            server::tables_data::post_table_data(
                &pool,
                data::PostTableDataRequest {
                    profile_name: "first".into(),
                    table_name: "entries".into(),
                    data: value_writes(values),
                },
                &indexer
            )
            .await
            .unwrap_err()
            .code(),
            Code::InvalidArgument
        );
    }
    let mut duplicate = managed_row("first", targets[0]);
    duplicate.insert("COMPUTED".into(), text("duplicate"));
    assert_eq!(
        server::tables_data::post_table_data(
            &pool,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                data: value_writes(duplicate),
            },
            &indexer
        )
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert!(
        server::tables_data::post_table_data(
            &pool,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                data: value_writes(managed_row("second", targets[0])),
            },
            &indexer
        )
        .await
        .is_err()
    );
    assert_eq!(
        server::tables_data::post_table_data(
            &pool,
            data::PostTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                data: value_writes(managed_row("first", targets[1])),
            },
            &indexer
        )
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        server::tables_data::put_table_data(
            &pool,
            data::PutTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                id: inserted[1].inserted_id,
                expected_revision: inserted[1].record_revision,
                data: value_writes([("computed".into(), text("foreign"))]),
            },
            &indexer
        )
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    let updated = server::tables_data::put_table_data(
        &pool,
        data::PutTableDataRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
            id: inserted[0].inserted_id,
            expected_revision: inserted[0].record_revision,
            data: value_writes([
                ("computed".into(), text("Changed")),
                ("Payload".into(), text(r#"{"updated":true}"#)),
                (
                    "Token".into(),
                    common::proto::kompress::common::CellValue {
                        kind: Some(common::proto::kompress::common::cell_value::Kind::Empty(common::proto::kompress::common::Empty {})),
                    },
                ),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let first_values: (String, String, serde_json::Value, Option<Uuid>) = sqlx::query_as(
        "SELECT input, computed, details, token FROM public.catalog_entries WHERE id = $1",
    )
    .bind(inserted[0].inserted_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        first_values,
        (
            "Changed".into(),
            "first".into(),
            serde_json::json!({"updated": true}),
            None
        )
    );
    assert!(updated.record_revision > inserted[0].record_revision);
    assert_eq!(
        rows.get_table_data(request(
            admin,
            data::GetTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                id: inserted[1].inserted_id,
            }
        ))
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    assert_eq!(
        rows.delete_table_data(request(
            writer,
            data::DeleteTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                record_id: inserted[1].inserted_id,
                expected_revision: inserted[1].record_revision,
            }
        ))
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    enable_versions(&rows, admin, "first", "entries").await;
    let foreign = version_request("first", "entries", inserted[1].inserted_id, inserted[1].record_revision);
    assert_eq!(
        rows.create_record_version(request(writer, foreign)).await.unwrap_err().code(),
        Code::NotFound
    );
    let local = reviewed_version(&db, "first", "entries", inserted[0].inserted_id, updated.record_revision).await;
    let saved = rows.create_record_version(request(writer, local)).await.unwrap().into_inner();
    let snapshot = rows.get_record_version(request(writer, data::GetRecordVersionRequest {
        profile_name: "first".into(),
        table_name: "entries".into(),
        id: inserted[0].inserted_id,
        version_id: saved.version_id,
    })).await.unwrap().into_inner();
    let root = &snapshot.members[0];
    assert_eq!(root.table_id, first_table);
    assert_eq!(root.record_revision, updated.record_revision);
    assert!(root.fields.iter().all(|f| !matches!(f.name.as_str(), "profile_id" | "target_version")));
    assert!(snapshot.members.iter().any(|member| member.table_name == "targets" && member.row_id == targets[0]));
    rows.delete_table_data(request(
        writer,
        data::DeleteTableDataRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
            record_id: inserted[0].inserted_id,
            expected_revision: updated.record_revision,
        },
    ))
    .await
    .unwrap();
    let second_state: (String, i64, bool) = sqlx::query_as(
        "SELECT input, row_revision, deleted FROM public.catalog_entries WHERE id = $1",
    )
    .bind(inserted[1].inserted_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(second_state, ("Input".into(), 1, false));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn shared_catalog_imports_resolve_aliases_once_and_keep_links_in_the_destination_profile(
    pool: PgPool,
) {
    let (db, admin) = setup(&pool).await;
    let (first_table, _) = managed_shared_catalog(&db).await;
    assert_eq!(
        attach_exposed(&db, "first", &managed_entries_exposure("Renamed input")).await,
        first_table
    );
    let columns = module_reset_columns(&pool, first_table).await;
    server::table_definition::set_column_presentation(
        &db,
        td::SetColumnPresentationRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
            expected_table_revision: module_reset_revision(&pool, first_table).await,
            columns: columns
                .iter()
                .map(|(id, physical, alias)| td::ColumnPresentation {
                    column_id: *id,
                    alias: if physical == "input" {
                        "Renamed input".into()
                    } else {
                        alias.clone()
                    },
                })
                .collect(),
        },
    )
    .await
    .unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer.clone(),
    };
    let mut targets = Vec::new();
    for profile in ["first", "second"] {
        targets.push(
            server::tables_data::post_table_data(
                &pool,
                data::PostTableDataRequest {
                    profile_name: profile.into(),
                    table_name: "targets".into(),
                    data: value_writes([("Target label".into(), text(profile))]),
                },
                &indexer,
            )
            .await
            .unwrap(),
        );
    }
    server::table_script::post_table_script(
        &pool,
        common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: first_table,
            target_column: "Result".into(),
            script: r#"(steel_get_column "Reference" "Target label")"#.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let descriptor = server::table_structure::get_table_import_descriptor(
        &pool,
        table_structure::GetTableImportDescriptorRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
        },
    )
    .await
    .unwrap();
    let imported = |reference: i64| data::TableDataImportRow {
        data: value_writes([
            ("Renamed input".into(), text("Imported")),
            ("Result".into(), text("first")),
            ("Reference".into(), server::catalog::shared::cell::Cell::Link { id: reference, revision: None }.to_proto()),
        ]),
        reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
        link_matches: Vec::new(),
    };
    let invalid_id = rows
        .begin_table_data_import(request(
            admin,
            data::BeginTableDataImportRequest {
                profile_name: "first".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .import_id;
    rows.stage_table_data_import(request(
        admin,
        data::StageTableDataImportRequest {
            import_id: invalid_id.clone(),
            table_name: "entries".into(),
            table_id: descriptor.table_id,
            expected_import_revision: descriptor.import_revision,
            rows: vec![
                imported(targets[0].inserted_id),
                imported(targets[1].inserted_id),
            ],
        },
    ))
    .await
    .unwrap();
    let invalid_import = rows
        .commit_table_data_import(request(
            admin,
            data::CommitTableDataImportRequest {
                import_id: invalid_id,
            },
        ))
        .await
        .expect_err("cross-profile reference must reject the import");
    assert_ne!(invalid_import.code(), Code::PermissionDenied);
    assert_eq!(
        invalid_import
            .metadata()
            .get(common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY)
            .and_then(|value| value.to_str().ok()),
        Some("1")
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM public.catalog_entries")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let import_id = rows
        .begin_table_data_import(request(
            admin,
            data::BeginTableDataImportRequest {
                profile_name: "first".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .import_id;
    rows.stage_table_data_import(request(
        admin,
        data::StageTableDataImportRequest {
            import_id: import_id.clone(),
            table_name: "entries".into(),
            table_id: descriptor.table_id,
            expected_import_revision: descriptor.import_revision,
            rows: vec![imported(targets[0].inserted_id)],
        },
    ))
    .await
    .unwrap();
    let payload: Vec<u8> = sqlx::query_scalar(
        "SELECT row_payload FROM table_data_import_staged_rows WHERE import_id = $1",
    )
    .bind(Uuid::parse_str(&import_id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    let staged = <data::TableDataImportRow as prost::Message>::decode(
        payload.strip_prefix(b"physical-columns-v3\0").unwrap(),
    )
    .unwrap();
    assert_eq!(staged.data["input"], text("Imported").into());
    assert_eq!(staged.data["computed"], text("first").into());
    assert!(!staged.data.contains_key("Renamed input"));
    assert!(!staged.data.contains_key("profile_id"));
    rows.commit_table_data_import(request(
        admin,
        data::CommitTableDataImportRequest { import_id },
    ))
    .await
    .unwrap();
    let first_source = server::catalog::shared::table_source::load(&pool, first_table).await.unwrap().read_sql();
    let stored: (i64, String, String, String, String, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT entry.id, profile.name, entry.input, entry.computed, entry.projected, entry.target_version
         FROM {first_source} entry JOIN schemas profile ON profile.name = 'first'",
    ))).fetch_one(&pool).await.unwrap();
    assert_eq!(stored.1, "first");
    assert_eq!(stored.2, "Imported");
    assert_eq!(stored.3, "first");
    assert_eq!(stored.4, "first");
    assert_eq!(stored.5, 1);
    server::tables_data::put_table_data(
        &pool,
        data::PutTableDataRequest {
            profile_name: "first".into(),
            table_name: "targets".into(),
            id: targets[0].inserted_id,
            expected_revision: targets[0].record_revision,
            data: value_writes([("Target label".into(), text("Changed"))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let imported = rows.get_table_data(request(
        admin,
        data::GetTableDataRequest {
            profile_name: "first".into(), table_name: "entries".into(), id: stored.0,
        },
    )).await.unwrap().into_inner();
    assert_eq!(imported.data["Linked label"], "first");
    let accepted = imported.resolved_links["Reference"].accepted.as_ref().unwrap();
    assert_eq!(accepted.data["Target label"], "first");
    assert!(
        rows.get_table_data(request(
            admin,
            data::GetTableDataRequest {
                profile_name: "second".into(),
                table_name: "entries".into(),
                id: stored.0,
            }
        ))
        .await
        .is_err()
    );
    server::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "first".into(),
            table_name: "entry_references".into(),
            columns: vec![td::ColumnDefinition {
                name: "Reference".into(),
                field_type: "link(targets)".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let reference = server::tables_data::post_table_data(
        &pool,
        data::PostTableDataRequest {
            profile_name: "first".into(),
            table_name: "entry_references".into(),
            data: value_writes([(
                "Reference".into(),
                crate::test_support::link_cell(targets[0].inserted_id),
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    server::table_definition::add_table_columns(
        &db,
        td::AddTableColumnsRequest {
            profile_name: "first".into(),
            table_name: "entry_references".into(),
            columns: vec![td::ColumnDefinition {
                name: "Stored label".into(),
                linked_value: Some(td::LinkedValueDefinition {
                    link_column: "Reference".into(),
                    source_column: "Target label".into(),
                    ..Default::default()
                }),
                row_currency: None,
                ledger_postings: Vec::new(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let backfilled = rows
        .get_table_data(request(
            admin,
            data::GetTableDataRequest {
                profile_name: "first".into(),
                table_name: "entry_references".into(),
                id: reference.inserted_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(backfilled.data["Stored label"], "Changed");
    let queued: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT profile_name FROM search_index_outbox WHERE table_name = 'entries' AND row_id = $1",
    ).bind(stored.0).fetch_all(&pool).await.unwrap();
    assert_eq!(queued, ["first"]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn shared_catalog_profile_settings_survive_registration_and_use_scoped_data_checks(
    pool: PgPool,
) {
    let (db, admin) = setup(&pool).await;
    let (first_table, second_table) = managed_shared_catalog(&db).await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let target = server::tables_data::post_table_data(
        &pool,
        data::PostTableDataRequest {
            profile_name: "second".into(),
            table_name: "targets".into(),
            data: value_writes([("Target label".into(), text("Second"))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    server::tables_data::post_table_data(
        &pool,
        data::PostTableDataRequest {
            profile_name: "second".into(),
            table_name: "entries".into(),
            data: value_writes(managed_row("no script", target.inserted_id)),
        },
        &indexer,
    )
    .await
    .unwrap();
    for (profile, populated) in [("first", false), ("second", true)] {
        let details = server::table_definition::get_profile_details(
            &pool,
            request(
                admin,
                td::GetProfileDetailsRequest {
                    profile_name: profile.into(),
                },
            ),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(
            details
                .tables
                .iter()
                .find(|table| table.name == "entries")
                .unwrap()
                .has_data,
            populated
        );
    }
    let columns: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT id, physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    ).bind(first_table).fetch_all(&pool).await.unwrap();
    let token_id = columns
        .iter()
        .find(|(_, physical, _)| physical == "token")
        .unwrap()
        .0;
    let payload_id = columns
        .iter()
        .find(|(_, physical, _)| physical == "details")
        .unwrap()
        .0;
    let revision: i64 =
        sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
            .bind(first_table)
            .fetch_one(&pool)
            .await
            .unwrap();
    let required = server::table_definition::set_column_required(
        &db,
        td::SetColumnRequiredRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
            column_id: token_id,
            required: true,
            expected_table_revision: revision,
        },
    )
    .await
    .unwrap();
    let hidden = server::table_definition::set_column_form_visibility(
        &db,
        td::SetColumnFormVisibilityRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
            column_id: payload_id,
            hidden_from_forms: true,
            expected_table_revision: required.table_revision,
        },
    )
    .await
    .unwrap();
    let display = server::table_definition::set_row_display_columns(
        &db,
        td::SetRowDisplayColumnsRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
            row_display_columns: vec!["Result".into()],
            expected_table_revision: hidden.table_revision,
        },
    )
    .await
    .unwrap();
    server::table_definition::set_column_presentation(
        &db,
        td::SetColumnPresentationRequest {
            profile_name: "first".into(),
            table_name: "entries".into(),
            expected_table_revision: display.table_revision,
            columns: columns
                .iter()
                .map(|(id, physical, alias)| td::ColumnPresentation {
                    column_id: *id,
                    alias: if physical == "input" {
                        "Custom input".into()
                    } else {
                        alias.clone()
                    },
                })
                .collect(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        attach_exposed(&db, "first", &managed_entries_exposure("computed")).await,
        first_table
    );
    let first = server::table_definition::get_profile_details(
        &pool,
        request(
            admin,
            td::GetProfileDetailsRequest {
                profile_name: "first".into(),
            },
        ),
    )
    .await
    .unwrap()
    .into_inner();
    let first = first
        .tables
        .iter()
        .find(|table| table.name == "entries")
        .unwrap();
    assert_eq!(first.row_display_columns, ["Result"]);
    assert!(
        first
            .columns
            .iter()
            .any(|column| column.name == "Token" && column.required)
    );
    assert!(
        first
            .columns
            .iter()
            .any(|column| column.name == "Custom input")
    );
    let hidden: bool =
        sqlx::query_scalar("SELECT hidden_from_forms FROM table_definition_columns WHERE id = $1")
            .bind(payload_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(hidden);
    let second_required: serde_json::Value = sqlx::query_scalar(
        "SELECT config FROM table_validation_rules WHERE table_def_id = $1 AND data_key = 'token'",
    )
    .bind(second_table)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(second_required["required"], false);
    let second_schema: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'second'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        registration::register_exposed(
            &mut tx,
            "documents",
            second_schema,
            "second",
            &ExposedTable::shared("catalog_entries")
                .scope_by_profile("profile_id")
                .named("entries")
                .catalog_managed(),
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    tx.rollback().await.unwrap();
    let retained: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM table_definition_links WHERE source_table_id = $1",
    )
    .bind(second_table)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(retained, 1);
    let second_token: (i64, i64) = sqlx::query_as(
        "SELECT column_meta.id, definition.row_revision FROM table_definition_columns column_meta
         JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
         WHERE definition.id = $1 AND column_meta.physical_name = 'token'",
    )
    .bind(second_table)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        server::table_definition::set_column_required(
            &db,
            td::SetColumnRequiredRequest {
                profile_name: "second".into(),
                table_name: "entries".into(),
                column_id: second_token.0,
                required: true,
                expected_table_revision: second_token.1,
            }
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn document_catalog_library_is_global_read_only_and_permission_controlled(pool: PgPool) {
    let (db, admin) = setup(&pool).await;
    set_modules(&db, admin, "second", &["documents"])
        .await
        .unwrap();
    let catalogs: Vec<(i64, String)> = sqlx::query_as(
        "SELECT definition.id, definition.table_name FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = 'global' AND definition.is_global = TRUE
           AND definition.table_name IN ('doc_templates', 'doc_versions')
           AND definition.deleted = FALSE ORDER BY definition.table_name",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(catalogs.len(), 2);
    for profile in ["first", "second"] {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
             WHERE profile.name = $1 AND definition.deleted = FALSE
               AND binding.owner_module = 'documents'",
        )
        .bind(profile)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(count, 4);
    }
    let registered_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.deleted = FALSE AND binding.owner_module = 'documents'",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(registered_ids.len(), 10);
    for id in registered_ids {
        assert_eq!(
            server::catalog::shared::system_table::reject_system_table_rows_by_id(&pool, id)
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
        let source = server::catalog::shared::table_source::load(&pool, id)
            .await
            .unwrap();
        let storage = source.storage.unwrap();
        assert_eq!(storage.row_writes, RowWritePolicy::Module);
        assert!(storage.columns.iter().all(|column| {
            ![
                "data",
                "source_records",
                "source_code",
                "template_source",
                "output",
            ]
            .contains(&column.physical_name.as_str())
        }));
    }
    let template_id: i64 = sqlx::query_scalar(
        "INSERT INTO doc_templates (template_name, format, input_table_name)
         VALUES ('Catalog template', 'plain_text', 'invoice') RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let version_id: i64 = sqlx::query_scalar(
        "INSERT INTO doc_versions
            (template_id, version, source_code, source_sha256, renderer_version)
         VALUES ($1, 7, 'Private template source', repeat('a', 64), 'plain-text-v1') RETURNING id",
    )
    .bind(template_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let reader: Uuid = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country)
         VALUES ('library_reader', 'accountant', 'SK') RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:first/*', 'read')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let (indexer_tx, _receiver) = tokio::sync::mpsc::channel(8);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx,
    };
    let read = |profile: &str, table: &str, id| data::GetTableDataRequest {
        profile_name: profile.into(),
        table_name: table.into(),
        id,
    };
    for profile in ["global", "first"] {
        assert_eq!(
            rows.get_table_data(request(
                reader,
                read(profile, "doc_templates", template_id)
            ))
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied
        );
    }
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action)
         VALUES ('accountant', 'data:global/doc_templates', 'read'),
                ('accountant', 'data:global/doc_versions', 'read'),
                ('accountant', 'data:global/doc_templates', 'insert')",
    )
    .execute(&pool)
    .await
    .unwrap();
    rbac::reload(&pool).await.unwrap();
    for profile in ["global", "first", "second"] {
        let template = rows
            .get_table_data(request(
                reader,
                read(profile, "doc_templates", template_id),
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(template.data["template_name"], "Catalog template");
        let version = rows
            .get_table_data(request(
                reader,
                read(profile, "doc_versions", version_id),
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(version.data["version_number"], "7");
        assert_eq!(version.data["row_revision"], "1");
        assert!(!version.data.contains_key("source_code"));
    }
    let mut insert = request(
        reader,
        data::PostTableDataRequest {
            profile_name: "global".into(),
            table_name: "doc_templates".into(),
            data: HashMap::new(),
        },
    );
    insert.metadata_mut().insert(
        "idempotency-key",
        Uuid::new_v4().to_string().parse().unwrap(),
    );
    insert.metadata_mut().insert(
        "operation-created-at",
        jiff::Timestamp::now().to_string().parse().unwrap(),
    );
    assert_eq!(
        rows.post_table_data(insert).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    let structure = server::table_structure::get_table_structure(
        &pool,
        table_structure::GetTableStructureRequest {
            profile_name: "global".into(),
            table_names: vec!["doc_versions".into()],
        },
    )
    .await
    .unwrap();
    assert!(
        structure.table_structures["doc_versions"]
            .columns
            .iter()
            .all(|column| column.name != "source_code")
    );
    let queued: Vec<String> = sqlx::query_scalar(
        "SELECT profile_name FROM search_index_outbox
         WHERE table_name = 'doc_versions' AND row_id = $1 AND operation = 'upsert'
         ORDER BY profile_name",
    )
    .bind(version_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(queued, vec!["first", "second"]);
    for profile in ["first", "second"] {
        set_modules(&db, admin, profile, &[]).await.unwrap();
    }
    server::db::migrate(&pool).await.unwrap();
    let retained: Vec<(i64, String)> = sqlx::query_as(
        "SELECT definition.id, definition.table_name FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = 'global' AND definition.is_global = TRUE
           AND definition.table_name IN ('doc_templates', 'doc_versions')
           AND definition.deleted = FALSE ORDER BY definition.table_name",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(retained, catalogs);
    sqlx::query(
        "DELETE FROM role_permissions WHERE role = 'accountant' AND object LIKE 'data:global/%'",
    )
    .execute(&pool)
    .await
    .unwrap();
    rbac::reload(&pool).await.unwrap();
    assert_eq!(
        rows.get_table_data(request(
            reader,
            read("global", "doc_templates", template_id)
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn accounting_saves_generate_shared_profile_scoped_catalog_rows(pool: PgPool) {
    use common::proto::kompress::accounting::{
        AccountingPeriodType, CloseAccountingPeriodRequest, CloseJournalRequest,
        ConfigureAccountingPeriodRequest,
    };
    let (db, admin) = setup(&pool).await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel(128);
    let mut journals = Vec::new();
    let mut periods = Vec::new();
    let mut first_entries = Vec::new();
    for (profile, amount) in [("first", "12.50"), ("second", "31.25")] {
        let configuration = TableDefinitionService::new(db.clone())
            .set_module_configuration(request(
                admin,
                td::SetModuleConfigurationRequest {
                    data_access_updates: Vec::new(),
                    scope: Some(td::ModuleScope {
                        target: Some(td::module_scope::Target::ProfileName(profile.into())),
                    }),
                    enabled_modules: vec!["documents".into(), "accounting".into()],
                    accounting_currency: "EUR".into(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(configuration.accounting_currency, "EUR");
        periods.push(
            server::modules::accounting::configure_accounting_period(
                &db,
                ConfigureAccountingPeriodRequest {
                    profile_name: profile.into(),
                    period_start: "2026-01-01".into(),
                    period_type: AccountingPeriodType::Year.into(),
                    previous_period_id: None,
                    period_end: String::new(),
                },
            )
            .await
            .unwrap(),
        );
        server::table_definition::post_table_definition(
            &db,
            td::PostTableDefinitionRequest {
                profile_name: profile.into(),
                table_name: "chart".into(),
                accounting_currency: "EUR".into(),
                columns: vec![td::ColumnDefinition {
                    name: "Code".into(),
                    field_type: "ACCOUNT".into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["Code".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        for code in ["311", "604"] {
            server::tables_data::post_table_data(
                &db,
                data::PostTableDataRequest {
                    profile_name: profile.into(),
                    table_name: "chart".into(),
                    data: value_writes([("Code".into(), text(code))]),
                },
                &indexer,
            )
            .await
            .unwrap();
        }
        server::table_definition::post_table_definition(
            &db,
            td::PostTableDefinitionRequest {
                profile_name: profile.into(),
                table_name: "entries".into(),
                accounting_currency: "EUR".into(),
                columns: vec![td::ColumnDefinition {
                    name: "accounting".into(),
                    field_type: "ACCOUNTING".into(),
                    currency: "EUR".into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["name".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        for (account, side) in [("311", "debit"), ("604", "credit")] {
            let inserted = server::tables_data::post_table_data(
                &db,
                data::PostTableDataRequest {
                    profile_name: profile.into(),
                    table_name: "entries".into(),
                    data: value_writes([
                        ("name".into(), text("SAME")),
                        ("tax_point_date".into(), server::catalog::shared::cell::Cell::Temporal("2026-08-12".into()).to_proto()),
                        ("account".into(), text(account)),
                        (side.into(), crate::test_support::money_cell(amount, "EUR")),
                    ]),
                },
                &indexer,
            )
            .await
            .unwrap();
            if profile == "first" {
                first_entries.push((inserted.inserted_id, inserted.record_revision, side));
            }
        }
        let journal: (i64, String, String) = sqlx::query_as(
            "SELECT journal.id, journal.total_debit::TEXT, journal.total_credit::TEXT
             FROM journal_books journal JOIN schemas profile ON profile.id = journal.schema_id
             WHERE profile.name = $1 AND journal.journal_name = 'SAME'",
        )
        .bind(profile)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            journal.1.parse::<rust_decimal::Decimal>().unwrap(),
            amount.parse::<rust_decimal::Decimal>().unwrap()
        );
        assert_eq!(journal.1, journal.2);
        journals.push(journal.0);
        let account_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM ledger_accounts account
             JOIN schemas profile ON profile.id = account.schema_id WHERE profile.name = $1",
        )
        .bind(profile)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(account_count, 2);
        let registered: Vec<(i64, String)> = sqlx::query_as(
            "SELECT definition.id, definition.table_name FROM table_definitions definition
             JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND binding.owner_module = 'accounting' AND definition.deleted = FALSE",
        ).bind(profile).fetch_all(&pool).await.unwrap();
        assert_eq!(registered.len(), 17);
        for (id, table) in registered {
            let source = server::catalog::shared::table_source::load(&pool, id)
                .await
                .unwrap();
            let storage = source.storage.unwrap();
            assert_eq!(storage.schema, "public");
            assert_eq!(storage.relation, table);
            assert_eq!(
                storage.row_scope,
                RowScope::Profile {
                    column: "schema_id".into()
                }
            );
            let expected_writes = if matches!(
                table.as_str(),
                "fx_rules"
                    | "pl_rules"
                    | "transfer_settings"
                    | "closing_accounts"
                    | "rounding_accounts"
                    | "rounding_rules"
            ) {
                RowWritePolicy::Catalog
            } else {
                RowWritePolicy::Module
            };
            assert_eq!(storage.row_writes, expected_writes);
        }
        let user_tables: Vec<String> = sqlx::query_scalar(
            "SELECT definition.table_name FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
             WHERE profile.name = $1 AND definition.table_name IN ('chart', 'entries', 'fx_rules')
               AND binding.table_definition_id IS NULL ORDER BY definition.table_name",
        ).bind(profile).fetch_all(&pool).await.unwrap();
        assert_eq!(user_tables, vec!["chart", "entries"]);
        let no_profile_storage: bool = sqlx::query_scalar(
            "SELECT to_regclass(quote_ident($1) || '.journal_books') IS NULL
                AND to_regclass(quote_ident($1) || '.journal_lines') IS NULL
                AND to_regclass(quote_ident($1) || '.ledger_accounts') IS NULL
                AND to_regclass(quote_ident($1) || '.fx_rules') IS NULL",
        )
        .bind(profile)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(no_profile_storage);
    }
    assert_ne!(journals[0], journals[1]);
    for (id, revision, side) in first_entries {
        server::tables_data::put_table_data(
            &db,
            data::PutTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                id,
                expected_revision: revision,
                data: value_writes([(side.into(), crate::test_support::money_cell("15.00", "EUR"))]),
            },
            &indexer,
        )
        .await
        .unwrap();
    }
    let totals: Vec<(String, rust_decimal::Decimal, rust_decimal::Decimal)> = sqlx::query_as(
        "SELECT profile.name, journal.total_debit, journal.total_credit FROM journal_books journal
         JOIN schemas profile ON profile.id = journal.schema_id ORDER BY profile.name",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        totals,
        vec![
            (
                "first".into(),
                rust_decimal::Decimal::new(1500, 2),
                rust_decimal::Decimal::new(1500, 2)
            ),
            (
                "second".into(),
                rust_decimal::Decimal::new(3125, 2),
                rust_decimal::Decimal::new(3125, 2)
            ),
        ]
    );
    let same_account_ids: Vec<i64> =
        sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE number = '311' ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(same_account_ids.len(), 2);
    assert_ne!(same_account_ids[0], same_account_ids[1]);
    let reader: Uuid = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ('book_reader', 'accountant', 'SK') RETURNING id",
    ).fetch_one(&pool).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:first/journal_books', 'read')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:first/entries', 'read')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let search = server::search::structured::grpc::Search2Service {
        db_pool: pool.clone(),
    };
    let account_search = |profile: &str| search2::Search2Request {
        profile_name: profile.into(),
        table_name: "ledger_accounts".into(),
        ..Default::default()
    };
    assert_eq!(
        search
            .search_table(request(reader, account_search("first")))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:first/ledger_accounts', 'read')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    assert_eq!(
        search
            .search_table(request(reader, account_search("first")))
            .await
            .unwrap()
            .into_inner()
            .total_count,
        2
    );
    assert_eq!(
        search
            .search_table(request(reader, account_search("second")))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer.clone(),
    };
    let read = |profile: &str, id| data::GetTableDataRequest {
        profile_name: profile.into(),
        table_name: "journal_books".into(),
        id,
    };
    assert_eq!(
        rows.get_table_data(request(reader, read("first", journals[0])))
            .await
            .unwrap()
            .into_inner()
            .data["journal_name"],
        "SAME"
    );
    assert_eq!(
        rows.get_table_data(request(reader, read("second", journals[1])))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        rows.get_table_data(request(admin, read("first", journals[1])))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        server::modules::accounting::close_journal(
            &db,
            CloseJournalRequest {
                profile_name: "first".into(),
                journal_id: journals[1],
            },
            admin
        )
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    let still_open: bool =
        sqlx::query_scalar("SELECT closed_at IS NULL FROM journal_books WHERE id = $1")
            .bind(journals[1])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(still_open);
    for ((profile, journal), period) in ["first", "second"].into_iter().zip(journals).zip(periods) {
        server::modules::accounting::close_journal(
            &db,
            CloseJournalRequest {
                profile_name: profile.into(),
                journal_id: journal,
            },
            admin,
        )
        .await
        .unwrap();
        test_support::close_balance_only_fixture(
            &db,
            CloseAccountingPeriodRequest {
                period_id: period.id,
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
        let snapshot: (i64, i64) = sqlx::query_as(
            "SELECT id, schema_id FROM period_balances WHERE period_id = $1 ORDER BY id LIMIT 1",
        ).bind(period.id).fetch_one(&pool).await.unwrap();
        let owner: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
            .bind(profile)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(snapshot.1, owner);
        let read_snapshot = |profile: &str| data::GetTableDataRequest {
            profile_name: profile.into(),
            table_name: "period_balances".into(),
            id: snapshot.0,
        };
        let balance = rows
            .get_table_data(request(admin, read_snapshot(profile)))
            .await
            .unwrap()
            .into_inner();
        assert!(balance.data.contains_key("account_number"));
        assert!(balance.data.contains_key("closing_balance"));
        assert!(!balance.data.contains_key("schema_id"));
        let other = if profile == "first" {
            "second"
        } else {
            "first"
        };
        assert_eq!(
            rows.get_table_data(request(admin, read_snapshot(other)))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
    }
    for table in [
        "ledger_accounts",
        "journal_books",
        "journal_lines",
        "period_balances",
    ] {
        assert_eq!(
            server::tables_data::post_table_data(
                &db,
                data::PostTableDataRequest {
                    profile_name: "first".into(),
                    table_name: table.into(),
                    data: HashMap::new(),
                },
                &indexer
            )
            .await
            .unwrap_err()
            .code(),
            Code::FailedPrecondition
        );
    }
    let internal_catalogs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM table_definitions WHERE table_name IN
         ('profile_account_definitions', 'table_accounting_definitions')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(internal_catalogs, 0);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn exchange_rate_catalogs_scope_conversions_and_expose_global_rates(pool: PgPool) {
    use common::proto::kompress::exchange_rates::ListConversionEvidenceRequest;
    use server::currency_conversion::{
        self, ConversionContext, ConversionPurpose, ConversionRequest, ConversionTarget,
        RecordReference,
    };
    let (db, admin) = setup(&pool).await;
    let initial: (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE definition.is_global), count(*) FILTER (WHERE NOT definition.is_global)
         FROM table_definitions definition JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE binding.owner_module = 'exchange_rates' AND definition.deleted = FALSE",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(initial, (2, 0));
    let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer.clone(),
    };
    let mut recorded = Vec::new();
    let mut targets = Vec::new();
    for (profile, amount) in [("first", "12.34567"), ("second", "98.76543")] {
        set_modules(&db, admin, profile, &["documents", "exchange_rates"])
            .await
            .unwrap();
        sqlx::query("UPDATE schemas SET accounting_currency = 'EUR' WHERE name = $1")
            .bind(profile)
            .execute(&pool)
            .await
            .unwrap();
        let input = server::tables_data::post_table_data(
            &db,
            data::PostTableDataRequest {
                profile_name: profile.into(),
                table_name: "notes".into(),
                data: value_writes([("Note".into(), text("Invoice"))]),
            },
            &indexer,
        )
        .await
        .unwrap();
        let (table_id, physical): (i64, String) = sqlx::query_as(
            "SELECT definition.id, column_meta.physical_name FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
             WHERE profile.name = $1 AND definition.table_name = 'notes' AND column_meta.display_name = 'Note'",
        ).bind(profile).fetch_one(&pool).await.unwrap();
        let target = RecordReference {
            table_definition_id: table_id,
            record_id: input.inserted_id,
            row_revision: input.record_revision,
            column_physical_name: physical,
        };
        let mut tx = db.begin().await.unwrap();
        let receipt = currency_conversion::convert(
            &mut tx,
            &ConversionRequest {
                profile_name: profile.into(),
                original: server::column_types::IsoMoney::from_decimal(
                    amount.parse().unwrap(),
                    rusty_money::iso::EUR,
                ),
                target_currency: rusty_money::iso::EUR,
                basis_date: "2026-09-09".parse().unwrap(),
                rounding: td::MoneyRounding::None,
                purpose: ConversionPurpose::Posting,
                options: None,
            },
            ConversionContext {
                actor: admin,
                target: ConversionTarget::Record(target.clone()),
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let stored: (i64, i64, rust_decimal::Decimal, Uuid) = sqlx::query_as(
            "SELECT schema_id, metadata_id, converted_amount, selected_by_user_id FROM conversions WHERE id = $1",
        ).bind(receipt.evidence_id).fetch_one(&pool).await.unwrap();
        assert_eq!(stored.2, amount.parse::<rust_decimal::Decimal>().unwrap());
        assert_eq!(stored.3, admin);
        let metadata_owner: i64 =
            sqlx::query_scalar("SELECT schema_id FROM rate_evidence WHERE id = $1")
                .bind(stored.1)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(metadata_owner, stored.0);
        let source =
            server::catalog::shared::table_source::load(&pool, receipt.table_definition_id)
                .await
                .unwrap();
        let storage = source.storage.unwrap();
        assert_eq!(storage.schema, "public");
        assert_eq!(
            storage.row_scope,
            RowScope::Profile {
                column: "schema_id".into()
            }
        );
        assert_eq!(storage.row_writes, RowWritePolicy::Module);
        assert_eq!(
            storage.links[0].target_table,
            "rate_evidence"
        );
        let absent: bool = sqlx::query_scalar(
            "SELECT to_regclass(quote_ident($1) || '.conversions') IS NULL
                AND to_regclass(quote_ident($1) || '.rate_evidence') IS NULL",
        )
        .bind(profile)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(absent);
        let history = server::modules::exchange_rates::list_conversion_evidence(
            &pool,
            ListConversionEvidenceRequest {
                profile_name: profile.into(),
                table_name: "notes".into(),
                record_id: input.inserted_id,
                column_name: "Note".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(history.evidence.len(), 1);
        assert_eq!(history.evidence[0].evidence_id, receipt.evidence_id);
        let jobs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM search_index_outbox WHERE profile_name = $1
             AND table_name IN ('conversions', 'rate_evidence')",
        )
        .bind(profile)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(jobs, 2);
        recorded.push((receipt.evidence_id, stored.1));
        targets.push(target);
    }
    assert_ne!(recorded[0].0, recorded[1].0);
    let read = |profile: &str, table: &str, id| data::GetTableDataRequest {
        profile_name: profile.into(),
        table_name: table.into(),
        id,
    };
    let reader: Uuid = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ('rate_reader', 'accountant', 'SK') RETURNING id",
    ).fetch_one(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES
         ('accountant', 'data:first/conversions', 'read'),
         ('accountant', 'data:first/rate_evidence', 'read')",
    )
    .execute(&pool)
    .await
    .unwrap();
    rbac::reload(&pool).await.unwrap();
    let first = rows
        .get_table_data(request(
            reader,
            read("first", "conversions", recorded[0].0),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.data["converted_amount"], "12.34567");
    assert!(!first.data.contains_key("schema_id"));
    assert!(!first.data.contains_key("metadata_id_version"));
    assert_eq!(
        first.resolved_links["metadata_id"]
            .effective
            .as_ref()
            .unwrap()
            .data["module_id"],
        "exchange_rates"
    );
    assert_eq!(
        rows.get_table_data(request(
            reader,
            read("second", "conversions", recorded[1].0)
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    for (table, foreign_id) in [
        ("conversions", recorded[1].0),
        ("rate_evidence", recorded[1].1),
    ] {
        assert_eq!(
            rows.get_table_data(request(admin, read("first", table, foreign_id)))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
    }
    let search = server::search::structured::grpc::Search2Service {
        db_pool: pool.clone(),
    };
    let found = search
        .search_table(request(
            reader,
            search2::Search2Request {
                profile_name: "first".into(),
                table_name: "conversions".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(found.total_count, 1);
    assert_eq!(found.hits[0].id, recorded[0].0);
    let conversion_request = ConversionRequest {
        profile_name: "first".into(),
        original: server::column_types::IsoMoney::from_decimal(
            rust_decimal::Decimal::ONE,
            rusty_money::iso::EUR,
        ),
        target_currency: rusty_money::iso::EUR,
        basis_date: "2026-09-09".parse().unwrap(),
        rounding: td::MoneyRounding::None,
        purpose: ConversionPurpose::Posting,
        options: None,
    };
    let mut tx = db.begin().await.unwrap();
    assert_eq!(
        currency_conversion::convert(
            &mut tx,
            &conversion_request,
            ConversionContext {
                actor: admin,
                target: ConversionTarget::Record(targets[1].clone()),
            }
        )
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    tx.rollback().await.unwrap();
    let mut tx = db.begin().await.unwrap();
    currency_conversion::convert(
        &mut tx,
        &conversion_request,
        ConversionContext {
            actor: admin,
            target: ConversionTarget::Record(targets[0].clone()),
        },
    )
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM conversions), (SELECT count(*) FROM rate_evidence)",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(counts, (2, 2));
    assert_eq!(
        set_modules(&db, admin, "first", &["documents"])
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );

    let batch: i64 = sqlx::query_scalar(
        "INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint, source_payload)
         VALUES ('ecb', '2026-09-08', '2026-09-08', 'fixture', decode('616263', 'hex')) RETURNING id",
    ).fetch_one(&pool).await.unwrap();
    let observation: i64 = sqlx::query_scalar(
        "INSERT INTO official_rates (source_id, rate_date, accounting_currency,
            accounting_units, foreign_currency, foreign_units, source_record_key, source_payload_hash,
            observation_hash, import_batch_id)
         VALUES ('ecb', '2026-09-08', 'EUR', 1, 'USD', 1.12567, 'fixture', repeat('a', 64), repeat('b', 64), $1)
         RETURNING id",
    ).bind(batch).fetch_one(&pool).await.unwrap();
    assert_eq!(
        rows.get_table_data(request(
            reader,
            read("global", "official_rates", observation)
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES
         ('accountant', 'data:global/official_rates', 'read'),
         ('accountant', 'data:global/rate_imports', 'read')",
    )
    .execute(&pool)
    .await
    .unwrap();
    rbac::reload(&pool).await.unwrap();
    let official = rows
        .get_table_data(request(
            reader,
            read("global", "official_rates", observation),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(official.data["foreign_units"], "1.12567");
    let imported = rows
        .get_table_data(request(
            reader,
            read("global", "rate_imports", batch),
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!imported.data.contains_key("source_payload"));
    assert_eq!(imported.data["status"], "running");
    sqlx::query("UPDATE rate_imports SET status = 'succeeded', completed_at = CURRENT_TIMESTAMP WHERE id = $1")
        .bind(batch).execute(&pool).await.unwrap();
    let imported = rows
        .get_table_data(request(
            reader,
            read("global", "rate_imports", batch),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(imported.data["status"], "succeeded");
    for (profile, table) in [
        ("first", "conversions"),
        ("first", "rate_evidence"),
        ("global", "official_rates"),
        ("global", "rate_imports"),
    ] {
        assert_eq!(
            server::tables_data::post_table_data(
                &db,
                data::PostTableDataRequest {
                    profile_name: profile.into(),
                    table_name: table.into(),
                    data: HashMap::new(),
                },
                &indexer
            )
            .await
            .unwrap_err()
            .code(),
            Code::FailedPrecondition
        );
    }
    let ids_before: Vec<i64> = sqlx::query_scalar("SELECT table_definition_id FROM table_storage_bindings WHERE owner_module = 'exchange_rates' ORDER BY table_definition_id")
        .fetch_all(&pool).await.unwrap();
    server::db::migrate(&pool).await.unwrap();
    let ids_after: Vec<i64> = sqlx::query_scalar("SELECT table_definition_id FROM table_storage_bindings WHERE owner_module = 'exchange_rates' ORDER BY table_definition_id")
        .fetch_all(&pool).await.unwrap();
    assert_eq!(ids_after, ids_before);
    assert_eq!(ids_after.len(), 10);
    let internal: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM table_definitions WHERE table_name = 'exchange_rate_coverage'",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(internal, 0);
    let sources: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM table_definitions WHERE table_name = 'rate_sources' AND deleted = FALSE",
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(sources, 2);
}
