use common::proto::komp_ac::{eshop::{self as api, eshop_server::Eshop}, table_definition::{ColumnDefinition, PostTableDefinitionRequest}};
use crate::{auth::rbac::{self, action}, db::DatabaseContext, search::IndexCommand};
use sqlx::Row;
use tonic::{Request, Response, Status};
use tokio::sync::mpsc;
use super::{mapping::Mapping, model::{self, Manifest}, storage, sync, transport::Shop};

pub struct EshopService { pub db_pool: DatabaseContext, pub indexer_tx: mpsc::Sender<IndexCommand> }

impl EshopService {
    async fn workspace(&self, profile: &str, role: &str) -> Result<api::Workspace, Status> {
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, profile).await?;
        let enabled = crate::capabilities::runtime::for_profile_on(&mut tx, profile).await?.contains(super::ID);
        tx.commit().await.map_err(crate::error::internal)?;
        let mut result = api::Workspace { enabled, revision: "0".into(), cursor: "0".into(), ..Default::default() };
        if !enabled { return Ok(result); }
        let rows = sqlx::query("SELECT id, table_name FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE ORDER BY table_name")
            .bind(schema).fetch_all(&self.db_pool).await.map_err(crate::error::internal)?;
        for row in rows {
            let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
            let mut connection = self.db_pool.acquire().await.map_err(crate::error::internal)?;
            match rbac::authorize_catalogue_on(&mut connection, role, id, action::READ).await {
                Ok(()) => (), Err(e) if e.code() == tonic::Code::PermissionDenied => continue, Err(e) => return Err(e),
            }
            drop(connection);
            let columns = sqlx::query("SELECT c.id, c.display_name, c.field_type, c.currency, l.linked_table_id FROM table_definition_columns c
                LEFT JOIN table_definition_links l ON l.column_id = c.id WHERE c.table_definition_id = $1 ORDER BY c.ordinal")
                .bind(id).fetch_all(&self.db_pool).await.map_err(crate::error::internal)?.into_iter().map(|c| Ok(api::Column {
                    id: c.try_get::<i64, _>("id").map_err(crate::error::internal)?.to_string(),
                    name: c.try_get("display_name").map_err(crate::error::internal)?, field_type: c.try_get("field_type").map_err(crate::error::internal)?,
                    currency: c.try_get::<Option<String>, _>("currency").map_err(crate::error::internal)?.unwrap_or_default(),
                    linked_table_id: c.try_get::<Option<i64>, _>("linked_table_id").map_err(crate::error::internal)?.map(|v| v.to_string()).unwrap_or_default(),
                })).collect::<Result<Vec<_>, Status>>()?;
            result.tables.push(api::Table { id: id.to_string(), name: row.try_get("table_name").map_err(crate::error::internal)?, columns });
        }
        if let Some(connection) = sqlx::query("SELECT endpoint, instance_id, cursor, row_revision, manifest FROM eshop_connections WHERE schema_id = $1")
            .bind(schema).fetch_optional(&self.db_pool).await.map_err(crate::error::internal)? {
            result.endpoint = connection.try_get("endpoint").map_err(crate::error::internal)?;
            result.instance_id = connection.try_get("instance_id").map_err(crate::error::internal)?;
            result.cursor = connection.try_get::<i64, _>("cursor").map_err(crate::error::internal)?.to_string();
            result.revision = connection.try_get::<i64, _>("row_revision").map_err(crate::error::internal)?.to_string();
            result.credential_configured = true;
            let manifest: Manifest = serde_json::from_value(connection.try_get("manifest").map_err(crate::error::internal)?).map_err(crate::error::internal)?;
            result.resources = manifest.resources.into_iter().map(|r| api::Resource { name: r.name, keys: r.keys, create: r.create, delete: r.delete,
                fields: r.fields.into_iter().map(|f| api::Field { name: f.name, nullable: f.nullable, required_on_create: f.required_on_create,
                    writable: f.writable, reference: f.reference.unwrap_or_default(), kind: match f.kind {
                        model::FieldKind::Text => api::FieldKind::Text, model::FieldKind::Integer => api::FieldKind::Integer,
                        model::FieldKind::Boolean => api::FieldKind::Boolean, model::FieldKind::Timestamp => api::FieldKind::Timestamp,
                    } as i32 }).collect() }).collect();
        }
        result.bindings = storage::bindings(&self.db_pool, schema).await?.into_iter().filter(|b| result.tables.iter().any(|t| t.id == b.table_id)).collect();
        let conflicts = sqlx::query("SELECT i.id, i.resource, i.shop_key, i.shop_revision, i.explanation, b.table_id, r.row_id
            FROM eshop_inbox i LEFT JOIN eshop_bindings b ON b.schema_id = i.schema_id AND b.resource = i.resource
            LEFT JOIN eshop_records r ON r.schema_id = i.schema_id AND r.resource = i.resource AND r.shop_key = i.shop_key
            WHERE i.schema_id = $1 AND i.state <> 'applied' AND i.explanation IS NOT NULL ORDER BY i.shop_revision LIMIT 200")
            .bind(schema).fetch_all(&self.db_pool).await.map_err(crate::error::internal)?;
        for row in conflicts {
            let table_id = row.try_get::<Option<i64>, _>("table_id").map_err(crate::error::internal)?.map(|v| v.to_string()).unwrap_or_default();
            if !table_id.is_empty() && !result.tables.iter().any(|t| t.id == table_id) { continue; }
            result.conflicts.push(api::Conflict { id: row.try_get::<i64, _>("id").map_err(crate::error::internal)?.to_string(),
                resource: row.try_get("resource").map_err(crate::error::internal)?, shop_key: row.try_get("shop_key").map_err(crate::error::internal)?, table_id,
                row_id: row.try_get::<Option<i64>, _>("row_id").map_err(crate::error::internal)?.map(|v| v.to_string()).unwrap_or_default(),
                explanation: row.try_get("explanation").map_err(crate::error::internal)?, shop_revision: row.try_get::<i64, _>("shop_revision").map_err(crate::error::internal)?.to_string() });
        }
        let records = sqlx::query("SELECT resource, shop_key, table_id, row_id, shop_revision, baseline FROM eshop_records WHERE schema_id = $1 AND resource = 'orders' AND row_id IS NOT NULL ORDER BY id DESC LIMIT 200")
            .bind(schema).fetch_all(&self.db_pool).await.map_err(crate::error::internal)?;
        for row in records {
            let table_id = row.try_get::<i64, _>("table_id").map_err(crate::error::internal)?.to_string();
            if !result.tables.iter().any(|t| t.id == table_id) { continue; }
            let data: serde_json::Value = row.try_get::<Option<serde_json::Value>, _>("baseline").map_err(crate::error::internal)?.unwrap_or_default();
            result.records.push(api::LinkedRecord { resource: row.try_get("resource").map_err(crate::error::internal)?,
                shop_key: row.try_get("shop_key").map_err(crate::error::internal)?, table_id,
                row_id: row.try_get::<i64, _>("row_id").map_err(crate::error::internal)?.to_string(),
                shop_revision: row.try_get::<i64, _>("shop_revision").map_err(crate::error::internal)?.to_string(),
                label: data["order_number"].as_str().or_else(|| data["name"].as_str()).unwrap_or_default().into(),
                status: data["status"].as_str().unwrap_or_default().into(), shipment_state: data["shipment_state"].as_str().unwrap_or_default().into() });
        }
        Ok(result)
    }

    async fn result(&self, profile: &str, role: &str, received: i32, published: i32, has_more: bool) -> Result<Response<api::SyncResult>, Status> {
        Ok(Response::new(api::SyncResult { received, published, has_more, workspace: Some(self.workspace(profile, role).await?) }))
    }
}

#[tonic::async_trait]
impl Eshop for EshopService {
    async fn get_workspace(&self, request: Request<api::WorkspaceRequest>) -> Result<Response<api::Workspace>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(self.workspace(&request.get_ref().profile_name, &role).await?))
    }

    async fn configure_connection(&self, request: Request<api::ConnectRequest>) -> Result<Response<api::Workspace>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let schema = storage::scope(&self.db_pool, &input.profile_name).await?;
        let _lock = sync::lock(&self.db_pool, schema).await?;
        let shop = Shop::new(&input.endpoint, input.token.clone())?;
        let manifest: Manifest = shop.get("manifest", &[]).await?;
        if manifest.protocol != 1 || manifest.instance_id.is_empty() || manifest.resources.len() > 100 {
            return Err(Status::failed_precondition("Unsupported shop protocol"));
        }
        let mut shop_lock = self.db_pool.begin().await.map_err(crate::error::internal)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 486735))")
            .bind(&manifest.instance_id).execute(&mut *shop_lock).await.map_err(crate::error::internal)?;
        let linked: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM eshop_connections WHERE instance_id = $1 AND schema_id <> $2)")
            .bind(&manifest.instance_id).bind(schema).fetch_one(&mut *shop_lock).await.map_err(crate::error::internal)?;
        if linked { return Err(Status::failed_precondition("This shop is already managed by another ERP profile")); }
        let current = sqlx::query("SELECT instance_id, row_revision FROM eshop_connections WHERE schema_id = $1")
            .bind(schema).fetch_optional(&self.db_pool).await.map_err(crate::error::internal)?;
        let expected = model::number(&input.expected_revision)?;
        if let Some(current) = current {
            if current.try_get::<i64, _>("row_revision").map_err(crate::error::internal)? != expected { return Err(Status::aborted("Connection changed; reload")); }
            if current.try_get::<String, _>("instance_id").map_err(crate::error::internal)? != manifest.instance_id {
                return Err(Status::failed_precondition("This profile is already linked to a different shop database"));
            }
            sqlx::query("UPDATE eshop_connections SET endpoint = $2, token = $3, manifest = $4, row_revision = row_revision + 1 WHERE schema_id = $1")
                .bind(schema).bind(&input.endpoint).bind(&input.token).bind(serde_json::to_value(&manifest).map_err(crate::error::internal)?)
                .execute(&self.db_pool).await.map_err(crate::error::internal)?;
        } else {
            if expected != 0 { return Err(Status::aborted("Connection changed; reload")); }
            sqlx::query("INSERT INTO eshop_connections (schema_id, endpoint, token, instance_id, manifest) VALUES ($1, $2, $3, $4, $5)")
                .bind(schema).bind(&input.endpoint).bind(&input.token).bind(&manifest.instance_id).bind(serde_json::to_value(&manifest).map_err(crate::error::internal)?)
                .execute(&self.db_pool).await.map_err(crate::error::internal)?;
        }
        shop_lock.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(self.workspace(&input.profile_name, &role).await?))
    }

    async fn save_binding(&self, request: Request<api::SaveBindingRequest>) -> Result<Response<api::Workspace>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let _lock = sync::lock(&self.db_pool, connection.schema).await?;
        let binding = input.binding.ok_or_else(|| Status::invalid_argument("Missing eshop binding"))?;
        let resource = connection.manifest.resources.iter().find(|r| r.name == binding.resource).ok_or_else(|| Status::invalid_argument("Unknown shop resource"))?;
        let mut permissions = self.db_pool.acquire().await.map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(&mut permissions, &role, model::number(&binding.table_id)?, action::READ).await?;
        drop(permissions);
        Mapping::load(&self.db_pool, connection.schema, resource, binding.clone()).await?;
        let existing = storage::bindings(&self.db_pool, connection.schema).await?.into_iter().find(|b| b.resource == binding.resource);
        if existing.as_ref().is_some_and(|b| b.table_id != binding.table_id || b.fields != binding.fields) {
            let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM eshop_records WHERE schema_id = $1 AND resource = $2)")
                .bind(connection.schema).bind(&binding.resource).fetch_one(&self.db_pool).await.map_err(crate::error::internal)?;
            if used { return Err(Status::failed_precondition("A synchronized binding cannot be remapped without reconciling its existing records")); }
        }
        storage::save_binding(&self.db_pool, connection.schema, &binding).await?;
        Ok(Response::new(self.workspace(&input.profile_name, &role).await?))
    }

    async fn create_tables(&self, request: Request<api::WorkspaceRequest>) -> Result<Response<api::Workspace>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let profile = request.into_inner().profile_name;
        let connection = storage::connection(&self.db_pool, &profile).await?;
        let _lock = sync::lock(&self.db_pool, connection.schema).await?;
        let mut bindings = storage::bindings(&self.db_pool, connection.schema).await?;
        for resource in &connection.manifest.resources {
            if bindings.iter().any(|b| b.resource == resource.name) { continue; }
            let table_name = format!("shop_{}", resource.name);
            let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE)")
                .bind(connection.schema).bind(&table_name).fetch_one(&self.db_pool).await.map_err(crate::error::internal)?;
            if exists { return Err(Status::already_exists(format!("{table_name} already exists; bind it explicitly"))); }
            let mut conversions = std::collections::HashMap::new();
            let mut columns = Vec::new();
            for field in &resource.fields {
                let mut conversion = api::Conversion::Direct;
                let mut currency = String::new();
                let field_type = if field.name.ends_with("_cents") {
                    conversion = api::Conversion::EurCents; currency = "EUR".into(); "money".into()
                } else if let Some(target) = field.reference.as_ref().filter(|target| **target != resource.name) {
                    let binding = bindings.iter().find(|b| &b.resource == target).ok_or_else(|| Status::failed_precondition(format!("Create or bind {target} first")))?;
                    let target_name = crate::catalog::shared::table_source::load(&self.db_pool, model::number(&binding.table_id)?).await?.relation;
                    conversion = api::Conversion::RecordLink;
                    format!("link({target_name})")
                } else {
                    match field.kind { model::FieldKind::Text => "text", model::FieldKind::Integer => "bigint", model::FieldKind::Boolean => "boolean", model::FieldKind::Timestamp => "instant(6)" }.into()
                };
                conversions.insert(field.name.clone(), conversion);
                columns.push(ColumnDefinition { name: format!("shop_{}", field.name), field_type, currency, ..Default::default() });
            }
            crate::table_definition::operations::post_table_definition::post_table_definition(&self.db_pool, PostTableDefinitionRequest {
                table_name: table_name.clone(), profile_name: profile.clone(), columns, ..Default::default()
            }).await?;
            let table: i64 = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE")
                .bind(connection.schema).bind(&table_name).fetch_one(&self.db_pool).await.map_err(crate::error::internal)?;
            let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(&self.db_pool, table, &[]).await.map_err(crate::error::internal)?;
            let binding = api::Binding { resource: resource.name.clone(), table_id: table.to_string(), revision: "0".into(),
                fields: resource.fields.iter().map(|field| Ok(api::FieldBinding { field: field.name.clone(),
                    column_id: columns.iter().find(|c| c.display_name == format!("shop_{}", field.name)).ok_or_else(|| Status::data_loss("Created table is missing a column"))?.id.to_string(),
                    conversion: conversions[&field.name] as i32 })).collect::<Result<Vec<_>, Status>>()? };
            storage::save_binding(&self.db_pool, connection.schema, &binding).await?;
            bindings.push(binding);
        }
        Ok(Response::new(self.workspace(&profile, &role).await?))
    }

    async fn synchronize(&self, request: Request<api::WorkspaceRequest>) -> Result<Response<api::SyncResult>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let profile = request.into_inner().profile_name;
        let connection = storage::connection(&self.db_pool, &profile).await?;
        let _lock = sync::lock(&self.db_pool, connection.schema).await?;
        let recovered = sync::recover(&self.db_pool, &profile, &role, &connection).await?;
        let (received, more) = sync::receive(&self.db_pool, &profile, &role, actor, &self.indexer_tx, &connection).await?;
        self.result(&profile, &role, received, recovered, more).await
    }

    async fn publish(&self, request: Request<api::PublishRequest>) -> Result<Response<api::SyncResult>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let _lock = sync::lock(&self.db_pool, connection.schema).await?;
        let recovered = sync::recover(&self.db_pool, &input.profile_name, &role, &connection).await?;
        let (received, more) = sync::receive(&self.db_pool, &input.profile_name, &role, actor, &self.indexer_tx, &connection).await?;
        if more { return self.result(&input.profile_name, &role, received, 0, true).await; }
        let published = sync::publish(&self.db_pool, &input.profile_name, &role, &connection, &input.resource, &input.row_ids, false).await?;
        self.result(&input.profile_name, &role, received, published + recovered, input.row_ids.is_empty() && published == 200).await
    }

    async fn resolve(&self, request: Request<api::ResolveRequest>) -> Result<Response<api::SyncResult>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let resolution = api::Resolution::try_from(input.resolution).map_err(|_| Status::invalid_argument("Unknown resolution"))?;
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let _lock = sync::lock(&self.db_pool, connection.schema).await?;
        let row = sqlx::query("SELECT payload, shop_revision FROM eshop_inbox WHERE schema_id = $1 AND id = $2 AND state <> 'applied'")
            .bind(connection.schema).bind(model::number(&input.conflict_id)?).fetch_optional(&self.db_pool).await.map_err(crate::error::internal)?
            .ok_or_else(|| Status::not_found("Pending shop change not found"))?;
        if row.try_get::<i64, _>("shop_revision").map_err(crate::error::internal)? != model::number(&input.expected_shop_revision)? { return Err(Status::aborted("Pending change is stale")); }
        let change: model::Change = serde_json::from_value(row.try_get("payload").map_err(crate::error::internal)?).map_err(crate::error::internal)?;
        let binding = storage::binding(&self.db_pool, connection.schema, &change.resource).await?;
        let mut permissions = self.db_pool.acquire().await.map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(&mut permissions, &role, model::number(&binding.table_id)?, action::UPDATE).await?;
        drop(permissions);
        match resolution {
            api::Resolution::UseShop if change.data.is_some() => sync::apply_event(&self.db_pool, &input.profile_name, &role, actor, &self.indexer_tx, &connection,
                model::number(&input.conflict_id)?, &change, true).await?,
            api::Resolution::UseShop | api::Resolution::UseErp => {
                let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
                sqlx::query("UPDATE eshop_records SET shop_revision = $4, baseline = $5, erp_revision = CASE WHEN $6 THEN NULL ELSE erp_revision END WHERE schema_id = $1 AND resource = $2 AND shop_key = $3")
                    .bind(connection.schema).bind(&change.resource).bind(&change.key).bind(model::number(&change.revision)?)
                    .bind(serde_json::to_value(&change.data).map_err(crate::error::internal)?).bind(resolution == api::Resolution::UseErp).execute(&mut *tx).await.map_err(crate::error::internal)?;
                sqlx::query("UPDATE eshop_inbox SET state = 'applied', explanation = NULL WHERE id = $1")
                    .bind(model::number(&input.conflict_id)?).execute(&mut *tx).await.map_err(crate::error::internal)?;
                tx.commit().await.map_err(crate::error::internal)?;
            },
            api::Resolution::Unspecified => return Err(Status::invalid_argument("Choose a resolution")),
        }
        self.result(&input.profile_name, &role, 1, 0, false).await
    }

    async fn upload_image(&self, request: Request<api::UploadImageRequest>) -> Result<Response<api::UploadImageResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let binding = storage::binding(&self.db_pool, connection.schema, "product_images").await?;
        let mut permissions = self.db_pool.acquire().await.map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(&mut permissions, &role, model::number(&binding.table_id)?, action::UPDATE).await?;
        drop(permissions);
        let response = connection.shop.image(input.data).await?;
        Ok(Response::new(api::UploadImageResponse { filename: response["filename"].as_str().ok_or_else(|| Status::data_loss("Shop omitted image filename"))?.into(),
            url: response["url"].as_str().ok_or_else(|| Status::data_loss("Shop omitted image URL"))?.into() }))
    }

    async fn order_action(&self, request: Request<api::OrderActionRequest>) -> Result<Response<api::SyncResult>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let binding = storage::binding(&self.db_pool, connection.schema, "orders").await?;
        let mut permissions = self.db_pool.acquire().await.map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(&mut permissions, &role, model::number(&binding.table_id)?, action::UPDATE).await?;
        drop(permissions);
        let operation = match api::OrderOperation::try_from(input.operation).map_err(|_| Status::invalid_argument("Unknown order operation"))? {
            api::OrderOperation::MarkPaid => "paid", api::OrderOperation::MarkShipped => "shipped",
            api::OrderOperation::MarkDelivered => "delivered", api::OrderOperation::Cancel => "cancelled", api::OrderOperation::Dispatch => "dispatch",
            api::OrderOperation::Unspecified => return Err(Status::invalid_argument("Choose an order operation")),
        };
        let _lock = sync::lock(&self.db_pool, connection.schema).await?;
        let pending = sqlx::query("SELECT id, operation, payload FROM eshop_actions WHERE schema_id = $1 AND shop_key = $2 AND state = 'pending'")
            .bind(connection.schema).bind(&input.shop_key).fetch_optional(&self.db_pool).await.map_err(crate::error::internal)?;
        let (id, payload) = if let Some(pending) = pending {
            if pending.try_get::<String, _>("operation").map_err(crate::error::internal)? != operation {
                return Err(Status::failed_precondition("Retry the pending order action before choosing another action"));
            }
            (pending.try_get::<i64, _>("id").map_err(crate::error::internal)?, pending.try_get::<serde_json::Value, _>("payload").map_err(crate::error::internal)?)
        } else {
            let request_id = uuid::Uuid::parse_str(&input.request_id).map_err(|_| Status::invalid_argument("Invalid order request ID"))?;
            let payload = serde_json::json!({ "instance_id": connection.manifest.instance_id, "request_id": request_id,
                "key": input.shop_key, "expected_revision": input.expected_revision, "operation": operation });
            let id: i64 = sqlx::query_scalar("INSERT INTO eshop_actions (schema_id, shop_key, request_id, operation, payload) VALUES ($1, $2, $3, $4, $5) RETURNING id")
                .bind(connection.schema).bind(&input.shop_key).bind(request_id).bind(operation).bind(&payload)
                .fetch_one(&self.db_pool).await.map_err(crate::error::internal)?;
            (id, payload)
        };
        let result: serde_json::Value = match connection.shop.post("orders", &payload).await {
            Ok(result) => result,
            Err(error) => {
                if error.code() == tonic::Code::InvalidArgument {
                    sqlx::query("UPDATE eshop_actions SET state = 'rejected' WHERE id = $1")
                        .bind(id).execute(&self.db_pool).await.map_err(crate::error::internal)?;
                }
                return Err(error);
            },
        };
        if result["outcome"] == "conflict" {
            sqlx::query("UPDATE eshop_actions SET state = 'conflict' WHERE id = $1").bind(id).execute(&self.db_pool).await.map_err(crate::error::internal)?;
            return Err(Status::aborted("Order changed; synchronize it before retrying"));
        }
        if result["outcome"] != "applied" { return Err(Status::data_loss("Unexpected order action result")); }
        sqlx::query("UPDATE eshop_actions SET state = 'applied' WHERE id = $1").bind(id).execute(&self.db_pool).await.map_err(crate::error::internal)?;
        self.result(&input.profile_name, &role, 0, 1, false).await
    }
}
