use super::{storage, tables};
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use common::field_type::FieldType;
use common::proto::komp_ac::sales::{self as api, sales_server::Sales};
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
        let tables = sqlx::query!(
            r#"SELECT t.id AS "id!", t.table_name AS "table_name!" FROM active_table_definitions t
             LEFT JOIN table_storage_bindings b ON b.table_definition_id = t.id
             WHERE t.schema_id = $1 AND t.table_kind = 'dynamic' AND b.table_definition_id IS NULL ORDER BY t.table_name"#,
            schema)
            .fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        let table_ids = tables.iter().map(|table| table.id).collect::<Vec<_>>();
        let mut requirements_by_table = crate::table_script::derived::display_requirements_on(&mut tx, &table_ids).await?;
        for table in tables {
            let id = table.id;
            match rbac::authorize_catalogue_on(&mut tx, role, id, action::READ).await {
                Ok(()) => {}
                Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
                Err(error) => return Err(error),
            }
            let requirements = requirements_by_table.remove(&id).unwrap_or_default();
            let columns = sqlx::query!(
                r#"SELECT c.id, c.display_name, c.field_type, c.currency, l.linked_table_id AS "linked_table_id?",
                        EXISTS (SELECT 1 FROM table_scripts script WHERE script.table_definitions_id = c.table_definition_id AND script.target_column = c.physical_name) AS "calculated!"
                 FROM table_definition_columns c LEFT JOIN table_definition_links l ON l.column_id = c.id
                 WHERE c.table_definition_id = $1 AND c.child_link_column_id IS NULL ORDER BY c.ordinal"#,
                id)
                .fetch_all(&mut *tx).await.map_err(crate::error::internal)?
                .into_iter().map(|row| {
                    let field_type = FieldType::parse(&row.field_type)
                        .map_err(|error| crate::error::internal(sqlx::Error::ColumnDecode {
                            index: "field_type".to_string(),
                            source: Box::new(error),
                        }))?;
                    Ok(api::Column {
                        id: row.id.to_string(),
                        required: requirements.contains_key(&row.display_name),
                        required_by: requirements.get(&row.display_name).cloned().unwrap_or_default(),
                        name: row.display_name,
                        field_type: field_type.to_string(),
                        linked_table_id: row.linked_table_id.map(|id| id.to_string()).unwrap_or_default(),
                        calculated: row.calculated,
                        currency: row.currency.unwrap_or_default(),
                    })
                }).collect::<Result<Vec<_>, Status>>()?;
            setup.tables.push(api::Table {
                id: id.to_string(),
                name: table.table_name,
                columns,
            });
        }
        let config = sqlx::query!(
            r#"SELECT id AS "id!", table_name AS "table_name!" FROM active_table_definitions
               WHERE schema_id = $1 AND table_name = ANY($2::text[]) ORDER BY id"#,
            schema, tables::ALL as &[&str])
            .fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        for table in config {
            match rbac::authorize_catalogue_read_on(&mut tx, role, table.id).await {
                Ok(()) => setup.configuration_tables.push(table.table_name),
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
