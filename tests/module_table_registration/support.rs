use super::*;

pub(super) async fn profile_snapshot(db: &DatabaseContext, profile: &str) -> serde_json::Value {
    sqlx::query_scalar(
        "SELECT jsonb_build_object(
             'profile', to_jsonb(p),
             'modules', (SELECT jsonb_agg(to_jsonb(m) ORDER BY module_id) FROM profile_modules m WHERE scope_name = p.name),
             'tables', (SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM table_definitions t WHERE schema_id = p.id),
             'columns', (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.id) FROM table_definition_columns c
                 JOIN table_definitions t ON t.id = c.table_definition_id WHERE t.schema_id = p.id),
             'bindings', (SELECT jsonb_agg(to_jsonb(b) ORDER BY b.table_definition_id) FROM table_storage_bindings b
                 JOIN table_definitions t ON t.id = b.table_definition_id WHERE t.schema_id = p.id),
             'validations', (SELECT jsonb_agg(to_jsonb(v) ORDER BY v.table_def_id, v.data_key) FROM table_validation_rules v
                 JOIN table_definitions t ON t.id = v.table_def_id WHERE t.schema_id = p.id),
             'scripts', (SELECT jsonb_agg(to_jsonb(s) ORDER BY s.id) FROM table_scripts s WHERE s.schema_id = p.id),
             'links', (SELECT jsonb_agg(to_jsonb(l) ORDER BY l.column_id) FROM table_definition_links l
                 JOIN table_definitions t ON t.id = l.source_table_id WHERE t.schema_id = p.id),
             'saved_versions', (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.table_id, a.row_id, a.number)
                 FROM record_versions a WHERE a.schema_id = p.id),
             'accepted_links', (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.table_definition_id, a.row_id)
                 FROM table_row_link_positions a JOIN table_definitions t ON t.id = a.table_definition_id WHERE t.schema_id = p.id),
             'documents', (SELECT jsonb_agg(to_jsonb(d) ORDER BY d.id) FROM doc_runs d WHERE d.schema_id = p.id),
             'outbox', (SELECT jsonb_agg(to_jsonb(o) ORDER BY o.id) FROM search_index_outbox o WHERE o.profile_name = p.name)
         ) FROM schemas p WHERE p.name = $1",
    ).bind(profile).fetch_one(db).await.unwrap()
}

pub(super) async fn configuration(
    db: &DatabaseContext,
    actor: Uuid,
    profile: &str,
) -> td::ModuleConfiguration {
    TableDefinitionService::new(db.clone())
        .get_module_configuration(request(
            actor,
            td::GetModuleConfigurationRequest {
                scope: module_scope(profile),
            },
        ))
        .await
        .unwrap()
        .into_inner()
}

pub(super) fn module_scope(profile: &str) -> Option<td::ModuleScope> {
    Some(td::ModuleScope {
        target: Some(if profile == "global" {
            td::module_scope::Target::Defaults(common::proto::kompress::common::Empty {})
        } else {
            td::module_scope::Target::ProfileName(profile.into())
        }),
    })
}

pub(super) async fn configure(
    db: &DatabaseContext,
    actor: Uuid,
    profile: &str,
    modules: &[&str],
) -> Result<td::ModuleConfiguration, tonic::Status> {
    TableDefinitionService::new(db.clone())
        .set_module_configuration(request(
            actor,
            td::SetModuleConfigurationRequest {
                data_access_updates: Vec::new(),
                scope: module_scope(profile),
                enabled_modules: modules.iter().map(|name| (*name).into()).collect(),
                accounting_currency: String::new(),
            },
        ))
        .await
        .map(tonic::Response::into_inner)
}

pub(super) async fn data_writer(pool: &PgPool, profiles: &[&str]) -> Uuid {
    sqlx::query(
        "INSERT INTO roles (name, kind, built_in) VALUES ('isolation_writer', 'data', FALSE)",
    )
    .execute(pool)
    .await
    .unwrap();
    let actor = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('isolation_writer', 'isolation_writer', 'SK') RETURNING id")
        .fetch_one(pool).await.unwrap();
    for profile in profiles {
        sqlx::query(
            "INSERT INTO role_permissions (role, object, action)
             SELECT 'isolation_writer', $1, action FROM unnest(ARRAY['read', 'update', 'delete']) action",
        ).bind(format!("data:{profile}/*")).execute(pool).await.unwrap();
    }
    rbac::reload(pool).await.unwrap();
    actor
}

pub(super) struct Fixture {
    pub db: DatabaseContext,
    pub admin: Uuid,
    pub writer: Uuid,
    pub rows: TablesDataService,
    pub table_ids: [i64; 2],
    _receiver: tokio::sync::mpsc::Receiver<server::search::IndexCommand>,
}

impl Fixture {
    pub async fn new(pool: &PgPool) -> Self {
        let (db, admin) = setup(pool).await;
        let (first, second) = managed_shared_catalog(&db).await;
        let writer = data_writer(pool, &["first", "second"]).await;
        let db = DatabaseContext::new(pool.clone());
        let (indexer, receiver) = tokio::sync::mpsc::channel(256);
        let rows = TablesDataService {
            db_pool: db.clone(),
            indexer_tx: indexer,
        };
        Self {
            db,
            admin,
            writer,
            rows,
            table_ids: [first, second],
            _receiver: receiver,
        }
    }

    pub async fn target(&self, profile: &str, label: &str) -> data::PostTableDataResponse {
        self.insert(
            profile,
            "targets",
            HashMap::from([("Target label".into(), text(label))]),
        )
        .await
        .unwrap()
    }

    pub async fn entry(
        &self,
        profile: &str,
        target: i64,
        value: &str,
    ) -> data::PostTableDataResponse {
        let mut values = managed_row(value, target);
        values.insert("computed".into(), text(value));
        self.insert(profile, "entries", values).await.unwrap()
    }

    pub async fn insert(
        &self,
        profile: &str,
        table: &str,
        values: HashMap<String, common::proto::kompress::common::CellValue>,
    ) -> Result<data::PostTableDataResponse, tonic::Status> {
        server::tables_data::post_table_data(
            &self.db,
            data::PostTableDataRequest {
                profile_name: profile.into(),
                table_name: table.into(),
                data: common::cell_input::value_writes(values),
            },
            &self.rows.indexer_tx,
        )
        .await
    }

    pub async fn get(
        &self,
        profile: &str,
        table: &str,
        id: i64,
    ) -> Result<data::GetTableDataResponse, tonic::Status> {
        self.rows
            .get_table_data(request(
                self.admin,
                data::GetTableDataRequest {
                    profile_name: profile.into(),
                    table_name: table.into(),
                    id,
                },
            ))
            .await
            .map(tonic::Response::into_inner)
    }

    pub async fn count(&self, profile: &str, table: &str) -> i64 {
        self.rows
            .get_table_data_count(request(
                self.admin,
                data::GetTableDataCountRequest {
                    profile_name: profile.into(),
                    table_name: table.into(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .count
    }

    pub async fn snapshot(&self, profile: &str) -> serde_json::Value {
        let rows: serde_json::Value = sqlx::query_scalar(
            "SELECT jsonb_build_object(
                 'targets', (SELECT jsonb_agg(to_jsonb(t) ORDER BY t.id) FROM catalog_targets t WHERE t.profile_id = p.id),
                 'entries', (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.id) FROM catalog_entries e WHERE e.profile_id = p.id)
             ) FROM schemas p WHERE p.name = $1",
        ).bind(profile).fetch_one(&self.db).await.unwrap();
        serde_json::json!({"metadata": profile_snapshot(&self.db, profile).await, "rows": rows})
    }

    pub async fn rename_input(&self, profile: &str, table_id: i64, alias: &str) {
        let columns = module_reset_columns(self.db.pool(), table_id).await;
        server::table_definition::set_column_presentation(
            &self.db,
            td::SetColumnPresentationRequest {
                profile_name: profile.into(),
                table_name: "entries".into(),
                expected_table_revision: module_reset_revision(self.db.pool(), table_id).await,
                columns: columns
                    .into_iter()
                    .map(|(column_id, physical, current)| td::ColumnPresentation {
                        column_id,
                        alias: if physical == "input" {
                            alias.into()
                        } else {
                            current
                        },
                    })
                    .collect(),
            },
        )
        .await
        .unwrap();
    }

    pub async fn begin_import(&self, actor: Uuid, profile: &str) -> String {
        self.rows
            .begin_table_data_import(request(
                actor,
                data::BeginTableDataImportRequest {
                    profile_name: profile.into(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .import_id
    }

    pub async fn stage(
        &self,
        actor: Uuid,
        import_id: &str,
        profile: &str,
        table: &str,
        rows: Vec<data::TableDataImportRow>,
    ) -> Result<data::StageTableDataImportResponse, tonic::Status> {
        let descriptor = server::table_structure::get_table_import_descriptor(
            &self.db,
            table_structure::GetTableImportDescriptorRequest {
                profile_name: profile.into(),
                table_name: table.into(),
            },
        )
        .await
        .unwrap();
        self.rows
            .stage_table_data_import(request(
                actor,
                data::StageTableDataImportRequest {
                    import_id: import_id.into(),
                    table_name: table.into(),
                    table_id: descriptor.table_id,
                    expected_import_revision: descriptor.import_revision,
                    rows,
                },
            ))
            .await
            .map(tonic::Response::into_inner)
    }

    pub async fn abort(&self, actor: Uuid, import_id: &str) {
        assert!(
            self.rows
                .abort_table_data_import(request(
                    actor,
                    data::AbortTableDataImportRequest {
                        import_id: import_id.into(),
                    }
                ))
                .await
                .unwrap()
                .into_inner()
                .success
        );
    }
}
