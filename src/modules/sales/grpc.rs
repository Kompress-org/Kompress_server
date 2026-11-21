use super::{storage, tables};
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
        let table_ids = tables.iter().map(|table| table.0).collect::<Vec<_>>();
        let mut requirements_by_table = crate::table_script::derived::display_requirements_on(&mut tx, &table_ids).await?;
        for (id, name) in tables {
            match rbac::authorize_catalogue_on(&mut tx, role, id, action::READ).await {
                Ok(()) => {}
                Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
                Err(error) => return Err(error),
            }
            let requirements = requirements_by_table.remove(&id).unwrap_or_default();
            let columns = sqlx::query(
                "SELECT c.id, c.display_name, c.field_type, c.currency, l.linked_table_id,
                        EXISTS (SELECT 1 FROM table_scripts script WHERE script.table_definitions_id = c.table_definition_id AND script.target_column = c.physical_name) AS calculated
                 FROM table_definition_columns c LEFT JOIN table_definition_links l ON l.column_id = c.id
                 WHERE c.table_definition_id = $1 AND c.child_link_column_id IS NULL ORDER BY c.ordinal")
                .bind(id).fetch_all(&mut *tx).await.map_err(crate::error::internal)?
                .into_iter().map(|row| Ok(api::Column {
                    id: row.try_get::<i64, _>("id").map_err(crate::error::internal)?.to_string(),
                    name: row.try_get("display_name").map_err(crate::error::internal)?,
                    field_type: crate::table_definition::models::read_field_type(&row, "field_type")
                        .map_err(crate::error::internal)?.to_string(),
                    linked_table_id: row.try_get::<Option<i64>, _>("linked_table_id").map_err(crate::error::internal)?.map(|id| id.to_string()).unwrap_or_default(),
                    required: requirements.contains_key(&row.try_get::<String, _>("display_name").map_err(crate::error::internal)?),
                    required_by: requirements.get(&row.try_get::<String, _>("display_name").map_err(crate::error::internal)?).cloned().unwrap_or_default(),
                    calculated: row.try_get("calculated").map_err(crate::error::internal)?,
                    currency: row.try_get::<Option<String>, _>("currency").map_err(crate::error::internal)?.unwrap_or_default(),
                })).collect::<Result<Vec<_>, Status>>()?;
            setup.tables.push(api::Table {
                id: id.to_string(),
                name,
                columns,
            });
        }
        let config: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, table_name FROM table_definitions WHERE schema_id = $1 AND table_name = ANY($2) AND deleted = FALSE ORDER BY id")
            .bind(schema).bind(tables::ALL).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        for (id, name) in config {
            match rbac::authorize_catalogue_read_on(&mut tx, role, id).await {
                Ok(()) => setup.configuration_tables.push(name),
                Err(error) if error.code() == tonic::Code::PermissionDenied => {}
                Err(error) => return Err(error),
            }
        }
        let visible_columns: std::collections::HashSet<&str> = setup
            .tables
            .iter()
            .flat_map(|table| table.columns.iter().map(|column| column.id.as_str()))
            .collect();
        for binding in storage::bindings(&mut tx, schema).await? {
            let table_id = binding.table_id.to_string();
            if !setup.tables.iter().any(|table| table.id == table_id) {
                continue;
            }
            setup.bindings.push(api::Binding {
                table_id,
                state_column_id: binding.state_column_id.to_string(),
                customer_column_id: binding.customer_column_id.to_string(),
                total_column_id: binding.total_column_id.to_string(),
                kind: binding.kind as i32,
                line_link_column_ids: binding
                    .line_link_column_ids
                    .iter()
                    .map(i64::to_string)
                    .filter(|id| visible_columns.contains(id.as_str()))
                    .collect(),
            });
        }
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
}
