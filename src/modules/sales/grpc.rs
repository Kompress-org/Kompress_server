use super::{model, storage};
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use common::proto::komp_ac::sales::{self as api, sales_server::Sales};
use sqlx::Row;
use tonic::{Request, Response, Status};

pub struct SalesService {
    pub db_pool: DatabaseContext,
}

impl SalesService {
    async fn setup(&self, profile: &str, role: &str) -> Result<api::Setup, Status> {
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema =
            crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, profile).await?;
        let enabled = crate::capabilities::runtime::for_profile_on(&mut tx, profile)
            .await?
            .contains(super::ID);
        let mut setup = api::Setup {
            enabled,
            ..Default::default()
        };
        if !enabled {
            return Ok(setup);
        }
        let tables: Vec<(i64, String)> = sqlx::query_as(
            "SELECT t.id, t.table_name FROM table_definitions t
             LEFT JOIN table_storage_bindings b ON b.table_definition_id = t.id
             WHERE t.schema_id = $1 AND t.deleted = FALSE AND t.table_kind = 'dynamic' AND b.table_definition_id IS NULL ORDER BY t.table_name")
            .bind(schema).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        for (id, name) in tables {
            match rbac::authorize_catalogue_on(&mut tx, role, id, action::READ).await {
                Ok(()) => {}
                Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
                Err(error) => return Err(error),
            }
            let columns = sqlx::query(
                "SELECT c.id, c.display_name, c.field_type, c.currency, l.linked_table_id, v.config,
                        EXISTS (SELECT 1 FROM table_scripts script WHERE script.table_definitions_id = c.table_definition_id AND script.target_column = c.physical_name) AS calculated
                 FROM table_definition_columns c LEFT JOIN table_definition_links l ON l.column_id = c.id
                 LEFT JOIN table_validation_rules v ON v.table_def_id = c.table_definition_id AND v.data_key = c.physical_name
                 WHERE c.table_definition_id = $1 ORDER BY c.ordinal")
                .bind(id).fetch_all(&mut *tx).await.map_err(crate::error::internal)?
                .into_iter().map(|row| Ok(api::Column {
                    id: row.try_get::<i64, _>("id").map_err(crate::error::internal)?.to_string(),
                    name: row.try_get("display_name").map_err(crate::error::internal)?,
                    field_type: row.try_get("field_type").map_err(crate::error::internal)?,
                    linked_table_id: row.try_get::<Option<i64>, _>("linked_table_id").map_err(crate::error::internal)?.map(|id| id.to_string()).unwrap_or_default(),
                    required: row.try_get::<Option<serde_json::Value>, _>("config").map_err(crate::error::internal)?
                        .map(|config| crate::table_validation::config::deserialize_field_validation(String::new(), config))
                        .transpose().map_err(crate::error::internal)?.is_some_and(|validation| validation.required),
                    calculated: row.try_get("calculated").map_err(crate::error::internal)?,
                    currency: row.try_get::<Option<String>, _>("currency").map_err(crate::error::internal)?.unwrap_or_default(),
                })).collect::<Result<Vec<_>, Status>>()?;
            setup.tables.push(api::Table {
                id: id.to_string(),
                name,
                columns,
            });
        }
        let visible_columns: std::collections::HashSet<&str> = setup
            .tables
            .iter()
            .flat_map(|table| table.columns.iter().map(|column| column.id.as_str()))
            .collect();
        setup.bindings = storage::bindings(&mut tx, profile)
            .await?
            .into_iter()
            .filter(|binding| {
                setup
                    .tables
                    .iter()
                    .any(|table| table.id == binding.table_id)
            })
            .map(|mut binding| {
                binding
                    .line_link_column_ids
                    .retain(|id| visible_columns.contains(id.as_str()));
                binding
            })
            .collect();
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(setup)
    }
}

#[tonic::async_trait]
impl Sales for SalesService {
    async fn get_setup(
        &self,
        request: Request<api::SetupRequest>,
    ) -> Result<Response<api::Setup>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(
            self.setup(&request.get_ref().profile_name, &role).await?,
        ))
    }
    async fn save_binding(
        &self,
        request: Request<api::SaveBindingRequest>,
    ) -> Result<Response<api::Binding>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let binding = input.binding.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-f0bdc15e2b40")
        })?;
        let table = model::id(&binding.table_id)?;
        let _schema_change =
            crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db_pool).await;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = storage::scope(&mut tx, &input.profile_name).await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('sales_bindings', $1))")
            .bind(schema)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(&mut tx, &role, table, action::READ).await?;
        for link in &binding.line_link_column_ids {
            let (line_table, _, _) = storage::column(&mut tx, model::id(link)?).await?;
            rbac::authorize_catalogue_on(&mut tx, &role, line_table, action::READ).await?;
        }
        storage::validate_binding(&mut tx, &input.profile_name, schema, &binding).await?;
        let saved = storage::save(&mut tx, &input.profile_name, &binding).await?;
        _schema_change
            .commit(tx)
            .await
            .map_err(crate::error::internal)?;
        Ok(Response::new(saved))
    }
    async fn remove_binding(
        &self,
        request: Request<api::RemoveBindingRequest>,
    ) -> Result<Response<api::Setup>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let table = model::id(&input.table_id)?;
        {
            let _schema_change =
                crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db_pool).await;
            let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
            let schema = storage::scope(&mut tx, &input.profile_name).await?;
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('sales_bindings', $1))")
                .bind(schema)
                .execute(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
            rbac::authorize_catalogue_on(&mut tx, &role, table, action::READ).await?;
            let source = storage::ordinary(&mut tx, schema, table).await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
                source.physical_relation()
            )))
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
            let result = sqlx::query(storage::sql(
                &input.profile_name,
                "DELETE FROM {sales}sales_bindings WHERE table_id = $1 AND revision = $2",
            ))
            .bind(table)
            .bind(model::id(&input.expected_revision)?)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
            if result.rows_affected() != 1 {
                return Err(crate::i18n::status(
                    tonic::Code::Aborted,
                    "server-9b50eedc6bbc",
                ));
            }
            _schema_change
                .commit(tx)
                .await
                .map_err(crate::error::internal)?;
        }
        Ok(Response::new(self.setup(&input.profile_name, &role).await?))
    }
}
