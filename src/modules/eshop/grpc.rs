use std::sync::Arc;

use super::{
    model::{self, Conversion, FieldBinding, Manifest},
    storage, sync,
    transport::{Reply, Shop},
    worker::SyncWorker,
};
use crate::{
    auth::rbac::{self, action},
    db::DatabaseContext,
    search::IndexCommand,
};
use common::proto::kompress::eshop::{self as api, eshop_server::Eshop};
use common::field_type::{FieldPrecision, FieldType};
use crate::table_definition::models::{ColumnDeclaration, TableDefinitionRequest};
use crate::table_definition::operations::post_table_definition::create_table_definition;
use reqwest::Method;
use sqlx::Row;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use uuid::Uuid;

/// Stock movements travel as ordinary records. In the ERP, a script on the
/// movements table turns each one into an entry of the variants' stock ledger.
const MOVEMENTS: &str = "stock_movements";
const STOCK_LEDGER: &str = "stock";
const POSTED: &str = "posted";
const STOCK_SCRIPT_DESCRIPTION: &str =
    "Posts each shop stock movement to the variant's stock ledger";

/// The starter script: add or subtract the movement's quantity on its variant.
fn movement_script(table: &str) -> String {
    let delta = format!(r#"(steel_get_column "{table}" "shop_delta")"#);
    format!(
        r#"(if (>= {delta} 0) (quantity-add "shop_variant_id" "{STOCK_LEDGER}" {delta}) (quantity-subtract "shop_variant_id" "{STOCK_LEDGER}" (abs {delta})))"#
    )
}

/// Create an ERP table for every unbound shop resource and bind it field by
/// field. Variants get a `stock` quantity ledger, and the stock movements table
/// a script that posts each movement to it.
pub(super) async fn starter_tables(
    db: &DatabaseContext,
    profile: &str,
    connection: &storage::Connection,
) -> Result<(), Status> {
    let profile = profile.to_string();
    let mut bindings = storage::bindings(db, connection.schema).await?;
    for resource in &connection.manifest.resources {
        if bindings.iter().any(|b| b.resource == resource.name) {
            continue;
        }
        let table_name = format!("shop_{}", resource.name);
        let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM active_table_definitions WHERE schema_id = $1 AND table_name = $2)")
                .bind(connection.schema).bind(&table_name).fetch_one(db).await.map_err(crate::error::internal)?;
        if exists {
            return Err(crate::i18n::status_args(
                tonic::Code::AlreadyExists,
                "server-template-0d7cef707413",
                &[("v0", format!("{}", table_name))],
            ));
        }
        let mut conversions = std::collections::HashMap::new();
        let mut columns = Vec::new();
        for field in &resource.fields {
            let mut conversion = Conversion::Direct;
            let mut currency = String::new();
            let field_type = if resource.name == MOVEMENTS && field.name == "delta" {
                // Scripts calculate with int columns, not bigint.
                FieldType::Int
            } else if field.name.ends_with("_cents") {
                conversion = Conversion::Cents;
                currency = connection.currency.iso_alpha_code.into();
                FieldType::Money
            } else if let Some(target) = field
                .reference
                .as_ref()
                .filter(|target| **target != resource.name)
            {
                let binding = bindings
                    .iter()
                    .find(|b| &b.resource == target)
                    .ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::FailedPrecondition,
                            "server-template-d5a53d1cff35",
                            &[("v0", format!("{}", target))],
                        )
                    })?;
                let target_name = crate::catalog::shared::table_source::load(db, binding.table_id)
                    .await?
                    .relation;
                conversion = Conversion::RecordLink;
                FieldType::Link(target_name)
            } else {
                match field.kind {
                    model::FieldKind::Text => FieldType::Text,
                    model::FieldKind::Integer => FieldType::BigInt,
                    model::FieldKind::Boolean => FieldType::Boolean,
                    model::FieldKind::Timestamp => FieldType::Instant(
                        FieldPrecision::new(6)
                            .ok_or_else(|| crate::error::internal("Invalid timestamp precision"))?,
                    ),
                }
            };
            conversions.insert(field.name.clone(), conversion);
            columns.push(ColumnDeclaration {
                currency,
                ..ColumnDeclaration::new(format!("shop_{}", field.name), field_type)
            });
        }
        // The ERP's own stock: a quantity ledger fed by the movements table's
        // script. `shop_stock` beside it is the shop's balance, for comparison.
        if resource.name == "product_variants" {
            columns.push(ColumnDeclaration {
                quantity_ledger: true,
                ..ColumnDeclaration::new(STOCK_LEDGER, FieldType::Int)
            });
        }
        if resource.name == MOVEMENTS {
            columns.push(ColumnDeclaration::new(POSTED, FieldType::Int));
        }
        let definition = TableDefinitionRequest {
            table_name: table_name.clone(),
            profile_name: profile.clone(),
            columns,
            ..Default::default()
        };
        create_table_definition(db, definition).await?;
        let table: i64 = crate::catalog::repo::tables::id_in_schema(
            db.pool(),
            connection.schema,
            &table_name,
        )
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::internal)?;
        let columns =
            crate::catalog::shared::column_mapping::load_table_column_mappings(db, table, &[])
                .await
                .map_err(crate::error::internal)?;
        let fields = resource
            .fields
            .iter()
            .map(|field| {
                Ok(FieldBinding {
                    field: field.name.clone(),
                    column_id: columns
                        .iter()
                        .find(|c| c.display_name == format!("shop_{}", field.name))
                        .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-d201e2d31f69"))?
                        .id,
                    conversion: conversions[&field.name],
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let mut tx = db.begin().await.map_err(crate::error::internal)?;
        storage::insert_binding(&mut tx, connection.schema, &resource.name, table, &fields)
            .await?;
        tx.commit().await.map_err(crate::error::internal)?;
        if resource.name == MOVEMENTS {
            crate::table_script::post_table_script(
                db,
                common::proto::kompress::table_script::PostTableScriptRequest {
                    table_definition_id: table,
                    target_column: POSTED.into(),
                    script: movement_script(&table_name),
                    description: STOCK_SCRIPT_DESCRIPTION.into(),
                    enforcement: Default::default(),
                    display_equation: String::new(),
                },
            )
            .await?;
        }
        bindings = storage::bindings(db, connection.schema).await?;
    }
    Ok(())
}

/// Receive at most this many feed pages per call; the caller repeats on has_more.
const PAGES_PER_CALL: usize = 10;

pub struct EshopService {
    pub db_pool: DatabaseContext,
    pub indexer_tx: mpsc::Sender<IndexCommand>,
    pub worker: Arc<SyncWorker>,
}

impl EshopService {
    async fn workspace(&self, profile: &str, role: &str) -> Result<api::Workspace, Status> {
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema =
            crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, profile).await?;
        let enabled = crate::capabilities::runtime::for_profile_on(&mut tx, profile)
            .await?
            .contains(super::ID);
        tx.commit().await.map_err(crate::error::internal)?;
        let mut result = api::Workspace {
            enabled,
            revision: "0".into(),
            cursor: "0.0".into(),
            ..Default::default()
        };
        if !enabled {
            return Ok(result);
        }
        let rows = crate::catalog::repo::tables::list_in_schema(self.db_pool.pool(), schema)
            .await
            .map_err(crate::error::internal)?;
        for row in rows {
            let id = row.id;
            let mut connection = self
                .db_pool
                .acquire()
                .await
                .map_err(crate::error::internal)?;
            match rbac::authorize_catalogue_on(&mut connection, role, id, action::READ).await {
                Ok(()) => (),
                Err(e) if e.code() == tonic::Code::PermissionDenied => continue,
                Err(e) => return Err(e),
            }
            drop(connection);
            let columns = sqlx::query("SELECT c.id, c.display_name, c.field_type, c.currency, l.linked_table_id FROM table_definition_columns c
                LEFT JOIN table_definition_links l ON l.column_id = c.id WHERE c.table_definition_id = $1 AND c.child_link_column_id IS NULL ORDER BY c.ordinal")
                .bind(id).fetch_all(&self.db_pool).await.map_err(crate::error::internal)?.into_iter().map(|c| Ok(api::Column {
                    id: c.try_get::<i64, _>("id").map_err(crate::error::internal)?.to_string(),
                    name: c.try_get("display_name").map_err(crate::error::internal)?,
                    field_type: crate::table_definition::models::read_field_type(&c, "field_type")
                        .map_err(crate::error::internal)?.to_string(),
                    currency: c.try_get::<Option<String>, _>("currency").map_err(crate::error::internal)?.unwrap_or_default(),
                    linked_table_id: c.try_get::<Option<i64>, _>("linked_table_id").map_err(crate::error::internal)?.map(|v| v.to_string()).unwrap_or_default(),
                })).collect::<Result<Vec<_>, Status>>()?;
            result.tables.push(api::Table {
                id: id.to_string(),
                name: row.table_name,
                columns,
            });
        }
        if let Some(connection) = sqlx::query("SELECT endpoint, instance_id, cursor, row_revision, manifest, currency FROM shops WHERE schema_id = $1")
            .bind(schema).fetch_optional(&self.db_pool).await.map_err(crate::error::internal)? {
            result.endpoint = connection.try_get("endpoint").map_err(crate::error::internal)?;
            result.instance_id = connection.try_get("instance_id").map_err(crate::error::internal)?;
            result.cursor = connection.try_get("cursor").map_err(crate::error::internal)?;
            result.currency = connection.try_get("currency").map_err(crate::error::internal)?;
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
        result.bindings = storage::bindings(&self.db_pool, schema)
            .await?
            .into_iter()
            .map(|b| api::Binding {
                id: b.id.to_string(),
                resource: b.resource,
                table_id: b.table_id.to_string(),
                enabled: b.enabled,
                field_count: b.fields.len() as i32,
            })
            .filter(|b| result.tables.iter().any(|t| t.id == b.table_id))
            .collect();
        let conflicts = sqlx::query("SELECT i.id, i.resource, i.shop_key, i.shop_revision, i.explanation, i.conflict_fields, b.table_id, r.row_id
            FROM eshop_inbox i LEFT JOIN shop_links b ON b.schema_id = i.schema_id AND b.resource = i.resource AND NOT b.deleted
            LEFT JOIN shop_syncs r ON r.schema_id = i.schema_id AND r.resource = i.resource AND r.shop_key = i.shop_key
            WHERE i.schema_id = $1 AND i.state <> 'applied' AND i.explanation IS NOT NULL ORDER BY i.id LIMIT 200")
            .bind(schema).fetch_all(&self.db_pool).await.map_err(crate::error::internal)?;
        for row in conflicts {
            let table_id = row
                .try_get::<Option<i64>, _>("table_id")
                .map_err(crate::error::internal)?
                .map(|v| v.to_string())
                .unwrap_or_default();
            if !table_id.is_empty() && !result.tables.iter().any(|t| t.id == table_id) {
                continue;
            }
            result.conflicts.push(api::Conflict {
                id: row
                    .try_get::<i64, _>("id")
                    .map_err(crate::error::internal)?
                    .to_string(),
                resource: row.try_get("resource").map_err(crate::error::internal)?,
                shop_key: row.try_get("shop_key").map_err(crate::error::internal)?,
                table_id,
                row_id: row
                    .try_get::<Option<i64>, _>("row_id")
                    .map_err(crate::error::internal)?
                    .map(|v| v.to_string())
                    .unwrap_or_default(),
                explanation: row.try_get("explanation").map_err(crate::error::internal)?,
                shop_revision: row
                    .try_get::<i64, _>("shop_revision")
                    .map_err(crate::error::internal)?
                    .to_string(),
                fields: row
                    .try_get::<Option<serde_json::Value>, _>("conflict_fields")
                    .map_err(crate::error::internal)?
                    .and_then(|fields| fields.as_array().cloned())
                    .unwrap_or_default()
                    .into_iter()
                    .map(|field| {
                        let text = |side: &str| field[side].as_str().map(str::to_string);
                        api::ConflictField {
                            name: field["name"].as_str().unwrap_or_default().into(),
                            erp_empty: text("erp").is_none(),
                            shop_empty: text("shop").is_none(),
                            erp: text("erp").unwrap_or_default(),
                            shop: text("shop").unwrap_or_default(),
                        }
                    })
                    .collect(),
            });
        }
        result.pending = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM eshop_outbox WHERE schema_id = $1 AND state = 'pending'",
        )
        .bind(schema)
        .fetch_one(&self.db_pool)
        .await
        .map_err(crate::error::internal)? as i32;
        let rejections = sqlx::query("SELECT resource, table_id, row_id, explanation FROM eshop_outbox WHERE schema_id = $1 AND state = 'rejected' ORDER BY id LIMIT 200")
            .bind(schema).fetch_all(&self.db_pool).await.map_err(crate::error::internal)?;
        for row in rejections {
            let table_id = row
                .try_get::<i64, _>("table_id")
                .map_err(crate::error::internal)?
                .to_string();
            if !result.tables.iter().any(|t| t.id == table_id) {
                continue;
            }
            result.rejections.push(api::Rejection {
                resource: row.try_get("resource").map_err(crate::error::internal)?,
                table_id,
                row_id: row
                    .try_get::<i64, _>("row_id")
                    .map_err(crate::error::internal)?
                    .to_string(),
                explanation: row
                    .try_get::<Option<String>, _>("explanation")
                    .map_err(crate::error::internal)?
                    .unwrap_or_default(),
            });
        }
        if let Some(at) = self.worker.next_retry(schema) {
            result.next_retry_at = at.to_string();
            result.last_error = "The shop could not be reached".into();
        }
        let records = sqlx::query("SELECT resource, shop_key, table_id, row_id, shop_revision, baseline FROM shop_syncs WHERE schema_id = $1 AND resource = 'orders' AND row_id IS NOT NULL ORDER BY id DESC LIMIT 200")
            .bind(schema).fetch_all(&self.db_pool).await.map_err(crate::error::internal)?;
        for row in records {
            let table_id = row
                .try_get::<i64, _>("table_id")
                .map_err(crate::error::internal)?
                .to_string();
            if !result.tables.iter().any(|t| t.id == table_id) {
                continue;
            }
            let data: serde_json::Value = row
                .try_get::<Option<serde_json::Value>, _>("baseline")
                .map_err(crate::error::internal)?
                .unwrap_or_default();
            result.records.push(api::LinkedRecord {
                resource: row.try_get("resource").map_err(crate::error::internal)?,
                shop_key: row.try_get("shop_key").map_err(crate::error::internal)?,
                table_id,
                row_id: row
                    .try_get::<i64, _>("row_id")
                    .map_err(crate::error::internal)?
                    .to_string(),
                shop_revision: row
                    .try_get::<i64, _>("shop_revision")
                    .map_err(crate::error::internal)?
                    .to_string(),
                label: data["order_number"]
                    .as_str()
                    .or_else(|| data["name"].as_str())
                    .unwrap_or_default()
                    .into(),
                status: data["status"].as_str().unwrap_or_default().into(),
                shipment_state: data["shipment_state"].as_str().unwrap_or_default().into(),
            });
        }
        Ok(result)
    }

    async fn result(
        &self,
        profile: &str,
        role: &str,
        received: i32,
        published: i32,
        has_more: bool,
    ) -> Result<Response<api::SyncResult>, Status> {
        Ok(Response::new(api::SyncResult {
            received,
            published,
            has_more,
            workspace: Some(self.workspace(profile, role).await?),
        }))
    }

    /// Receive up to [`PAGES_PER_CALL`] pages of the shop's feed.
    async fn receive(
        &self,
        profile: &str,
        role: &str,
        actor: Uuid,
        connection: &storage::Connection,
    ) -> Result<(i32, bool), Status> {
        let mut received = 0;
        for _ in 0..PAGES_PER_CALL {
            let (count, more) = sync::receive(
                &self.db_pool,
                profile,
                Some(role),
                actor,
                &self.indexer_tx,
                connection,
            )
            .await?;
            received += count;
            if !more {
                return Ok((received, false));
            }
        }
        Ok((received, true))
    }
}

#[tonic::async_trait]
impl Eshop for EshopService {
    type WatchSyncStream = ReceiverStream<Result<api::SyncStatus, Status>>;

    async fn get_workspace(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::Workspace>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(
            self.workspace(&request.get_ref().profile_name, &role)
                .await?,
        ))
    }

    async fn configure_connection(
        &self,
        request: Request<api::ConnectRequest>,
    ) -> Result<Response<api::Workspace>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let schema = storage::scope(&self.db_pool, &input.profile_name).await?;
        let _lock = sync::lock(&self.db_pool, schema).await?;
        let currency = crate::column_types::money::require_iso_currency_code(&input.currency)
            .map_err(Status::invalid_argument)?;
        let shop = Shop::new(&input.endpoint, input.token.clone())?;
        let manifest: Manifest = shop.get("manifest", &[]).await?;
        if manifest.protocol != 2
            || manifest.instance_id.is_empty()
            || manifest.resources.len() > 100
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-109344d51d1a",
            ));
        }
        let mut shop_lock = self.db_pool.begin().await.map_err(crate::error::internal)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 486735))")
            .bind(&manifest.instance_id)
            .execute(&mut *shop_lock)
            .await
            .map_err(crate::error::internal)?;
        let linked: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM shops WHERE instance_id = $1 AND schema_id <> $2)")
            .bind(&manifest.instance_id).bind(schema).fetch_one(&mut *shop_lock).await.map_err(crate::error::internal)?;
        if linked {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-3e08c4b0c5d3",
            ));
        }
        let current = sqlx::query(
            "SELECT instance_id, row_revision FROM shops WHERE schema_id = $1",
        )
        .bind(schema)
        .fetch_optional(&self.db_pool)
        .await
        .map_err(crate::error::internal)?;
        let expected = model::number(&input.expected_revision)?;
        if let Some(current) = current {
            if current
                .try_get::<i64, _>("row_revision")
                .map_err(crate::error::internal)?
                != expected
            {
                return Err(crate::i18n::status(tonic::Code::Aborted, "server-3a56786ef056"));
            }
            if current
                .try_get::<String, _>("instance_id")
                .map_err(crate::error::internal)?
                != manifest.instance_id
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-9a95f691fd59",
                ));
            }
            sqlx::query("UPDATE shops SET endpoint = $2, token = $3, manifest = $4, currency = $5, row_revision = row_revision + 1 WHERE schema_id = $1")
                .bind(schema).bind(&input.endpoint).bind(&input.token).bind(serde_json::to_value(&manifest).map_err(crate::error::internal)?).bind(currency.iso_alpha_code)
                .execute(&self.db_pool).await.map_err(crate::error::internal)?;
        } else {
            if expected != 0 {
                return Err(crate::i18n::status(tonic::Code::Aborted, "server-3a56786ef056"));
            }
            sqlx::query("INSERT INTO shops (schema_id, endpoint, token, instance_id, manifest, currency) VALUES ($1, $2, $3, $4, $5, $6)")
                .bind(schema).bind(&input.endpoint).bind(&input.token).bind(&manifest.instance_id).bind(serde_json::to_value(&manifest).map_err(crate::error::internal)?).bind(currency.iso_alpha_code)
                .execute(&self.db_pool).await.map_err(crate::error::internal)?;
        }
        shop_lock.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(
            self.workspace(&input.profile_name, &role).await?,
        ))
    }

    async fn create_tables(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::Workspace>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let profile = request.into_inner().profile_name;
        let connection = storage::connection(&self.db_pool, &profile).await?;
        let _lock = sync::lock(&self.db_pool, connection.schema).await?;
        starter_tables(&self.db_pool, &profile, &connection).await?;
        Ok(Response::new(self.workspace(&profile, &role).await?))
    }

    async fn synchronize(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::SyncResult>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let profile = request.into_inner().profile_name;
        let connection = storage::connection(&self.db_pool, &profile).await?;
        let (received, more) = {
            let _lock = sync::lock(&self.db_pool, connection.schema).await?;
            self.receive(&profile, &role, actor, &connection).await?
        };
        // Sending runs in the background; its outcome arrives on WatchSync.
        self.worker.wake(connection.schema);
        self.result(&profile, &role, received, 0, more).await
    }

    async fn refresh_table(
        &self,
        request: Request<api::RefreshTableRequest>,
    ) -> Result<Response<api::RefreshTableResult>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let schema = storage::scope(&self.db_pool, &input.profile_name).await?;
        let bound: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM shop_links b JOIN active_table_definitions t ON t.id = b.table_id
            WHERE b.schema_id = $1 AND b.enabled AND NOT b.deleted AND t.table_name = $2)")
            .bind(schema).bind(&input.table_name).fetch_one(&self.db_pool).await.map_err(crate::error::internal)?;
        if !bound {
            return Ok(Response::new(api::RefreshTableResult {
                bound: false,
                received: 0,
            }));
        }
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let _lock = sync::lock(&self.db_pool, schema).await?;
        let (received, _) = self
            .receive(&input.profile_name, &role, actor, &connection)
            .await?;
        Ok(Response::new(api::RefreshTableResult {
            bound: true,
            received,
        }))
    }

    async fn publish(
        &self,
        request: Request<api::PublishRequest>,
    ) -> Result<Response<api::SyncResult>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let binding = storage::binding(&self.db_pool, connection.schema, &input.resource).await?;
        let table_id = binding.table_id;
        let mut permissions = self
            .db_pool
            .acquire()
            .await
            .map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(&mut permissions, &role, table_id, action::UPDATE).await?;
        drop(permissions);
        let source = crate::catalog::shared::table_source::load(&self.db_pool, table_id).await?;
        let rows: Vec<i64> = if input.row_ids.is_empty() {
            // Rows the shop has never had, or whose last send is behind the row.
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT t.id FROM {} t
                LEFT JOIN shop_syncs r ON r.schema_id = $1 AND r.resource = $2 AND r.row_id = t.id
                WHERE NOT t.deleted AND (r.row_id IS NULL OR r.erp_revision IS DISTINCT FROM t.row_revision)", source.read_sql())))
                .bind(connection.schema).bind(&input.resource).fetch_all(&self.db_pool).await.map_err(crate::error::internal)?
        } else {
            input
                .row_ids
                .iter()
                .map(|id| model::number(id))
                .collect::<Result<_, _>>()?
        };
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        for row in &rows {
            sync::mark(
                &mut tx,
                connection.schema,
                table_id,
                *row,
                &input.resource,
                Some(actor),
            )
            .await?;
        }
        tx.commit().await.map_err(crate::error::internal)?;
        self.result(&input.profile_name, &role, 0, rows.len() as i32, false)
            .await
    }

    async fn resolve(
        &self,
        request: Request<api::ResolveRequest>,
    ) -> Result<Response<api::SyncResult>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let resolution = api::Resolution::try_from(input.resolution)
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-dde085486348"))?;
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let _lock = sync::lock(&self.db_pool, connection.schema).await?;
        let event = model::number(&input.conflict_id)?;
        let row = sqlx::query("SELECT payload, shop_revision FROM eshop_inbox WHERE schema_id = $1 AND id = $2 AND state <> 'applied'")
            .bind(connection.schema).bind(event).fetch_optional(&self.db_pool).await.map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-dfa3dcc6ba12"))?;
        if row
            .try_get::<i64, _>("shop_revision")
            .map_err(crate::error::internal)?
            != model::number(&input.expected_shop_revision)?
        {
            return Err(crate::i18n::status(tonic::Code::Aborted, "server-db000fe1c253"));
        }
        let change: model::Change =
            serde_json::from_value(row.try_get("payload").map_err(crate::error::internal)?)
                .map_err(crate::error::internal)?;
        let binding = storage::binding(&self.db_pool, connection.schema, &change.resource).await?;
        let table_id = binding.table_id;
        let mut permissions = self
            .db_pool
            .acquire()
            .await
            .map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(&mut permissions, &role, table_id, action::UPDATE).await?;
        drop(permissions);
        let version = change
            .version
            .as_deref()
            .map(model::number)
            .transpose()?
            .unwrap_or(0);
        if !input.fields.is_empty() {
            let mut take_shop = Vec::new();
            for choice in &input.fields {
                match api::Resolution::try_from(choice.resolution)
                    .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-dde085486348"))?
                {
                    api::Resolution::UseShop => take_shop.push(choice.name.clone()),
                    api::Resolution::UseErp => {}
                    api::Resolution::Unspecified => {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-579c2c518c5d",
                            &[("v0", format!("{}", choice.name))],
                        ));
                    }
                }
            }
            sync::resolve_fields(
                &self.db_pool,
                &input.profile_name,
                Some(&role),
                actor,
                &self.indexer_tx,
                &connection,
                event,
                &change,
                &take_shop,
            )
            .await?;
        } else {
            match resolution {
                api::Resolution::UseShop if change.data.is_some() => {
                    Box::pin(sync::apply_event(
                        &self.db_pool,
                        &input.profile_name,
                        Some(&role),
                        actor,
                        &self.indexer_tx,
                        &connection,
                        event,
                        &change,
                        true,
                    ))
                    .await?;
                }
                api::Resolution::UseShop | api::Resolution::UseErp => {
                    // Accept the shop's state as the new common ground; with UseErp the
                    // ERP values are then sent over it, guarded by the shop's version.
                    let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
                    let row_id: Option<i64> = sqlx::query_scalar(
                        "UPDATE shop_syncs SET shop_revision = $4, baseline = $5,
                        erp_revision = CASE WHEN $6 THEN NULL ELSE erp_revision END
                        WHERE schema_id = $1 AND resource = $2 AND shop_key = $3 RETURNING row_id",
                    )
                    .bind(connection.schema)
                    .bind(&change.resource)
                    .bind(&change.key)
                    .bind(version)
                    .bind(serde_json::to_value(&change.data).map_err(crate::error::internal)?)
                    .bind(resolution == api::Resolution::UseErp)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(crate::error::internal)?
                    .flatten();
                    sqlx::query("UPDATE eshop_inbox SET state = 'applied', explanation = NULL WHERE id = $1")
                        .bind(event).execute(&mut *tx).await.map_err(crate::error::internal)?;
                    if let (api::Resolution::UseErp, Some(row_id)) = (resolution, row_id) {
                        sync::mark(
                            &mut tx,
                            connection.schema,
                            table_id,
                            row_id,
                            &change.resource,
                            Some(actor),
                        )
                        .await?;
                    }
                    tx.commit().await.map_err(crate::error::internal)?;
                }
                api::Resolution::Unspecified => {
                    return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-6fb055c11fce"));
                }
            }
        }
        // A send that stopped on this conflict may continue now.
        sqlx::query("UPDATE eshop_outbox SET state = 'pending', explanation = NULL WHERE schema_id = $1 AND state = 'conflict'
            AND row_id = (SELECT row_id FROM shop_syncs WHERE schema_id = $1 AND resource = $2 AND shop_key = $3)")
            .bind(connection.schema).bind(&change.resource).bind(&change.key).execute(&self.db_pool).await.map_err(crate::error::internal)?;
        self.worker.wake(connection.schema);
        self.result(&input.profile_name, &role, 1, 0, false).await
    }

    async fn upload_image(
        &self,
        request: Request<api::UploadImageRequest>,
    ) -> Result<Response<api::UploadImageResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let binding = storage::binding(&self.db_pool, connection.schema, "product_images").await?;
        let mut permissions = self
            .db_pool
            .acquire()
            .await
            .map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(
            &mut permissions,
            &role,
            binding.table_id,
            action::UPDATE,
        )
        .await?;
        drop(permissions);
        let response = connection.shop.image(input.data).await?;
        Ok(Response::new(api::UploadImageResponse {
            filename: response["filename"]
                .as_str()
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-f2302f338ef3"))?
                .into(),
            url: response["url"]
                .as_str()
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-36c9aaa37d4c"))?
                .into(),
        }))
    }

    async fn order_action(
        &self,
        request: Request<api::OrderActionRequest>,
    ) -> Result<Response<api::SyncResult>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let connection = storage::connection(&self.db_pool, &input.profile_name).await?;
        let binding = storage::binding(&self.db_pool, connection.schema, "orders").await?;
        let mut permissions = self
            .db_pool
            .acquire()
            .await
            .map_err(crate::error::internal)?;
        rbac::authorize_catalogue_on(
            &mut permissions,
            &role,
            binding.table_id,
            action::UPDATE,
        )
        .await?;
        drop(permissions);
        let operation = match api::OrderOperation::try_from(input.operation)
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-98047e915612"))?
        {
            api::OrderOperation::MarkPaid => "paid",
            api::OrderOperation::MarkShipped => "shipped",
            api::OrderOperation::MarkDelivered => "delivered",
            api::OrderOperation::Cancel => "cancelled",
            api::OrderOperation::Dispatch => "dispatch",
            api::OrderOperation::Unspecified => {
                return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-c6635ebfe575"));
            }
        };
        let _lock = sync::lock(&self.db_pool, connection.schema).await?;
        let pending = sqlx::query("SELECT id, operation, request_id, expected_version FROM eshop_actions WHERE schema_id = $1 AND shop_key = $2 AND state = 'pending'")
            .bind(connection.schema).bind(&input.shop_key).fetch_optional(&self.db_pool).await.map_err(crate::error::internal)?;
        // A pending action is resent unchanged, so a lost response cannot apply it twice.
        let (id, key, version) = if let Some(pending) = pending {
            if pending
                .try_get::<String, _>("operation")
                .map_err(crate::error::internal)?
                != operation
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-9937f53def31",
                ));
            }
            (
                pending
                    .try_get::<i64, _>("id")
                    .map_err(crate::error::internal)?,
                pending
                    .try_get::<Uuid, _>("request_id")
                    .map_err(crate::error::internal)?,
                pending
                    .try_get::<i64, _>("expected_version")
                    .map_err(crate::error::internal)?,
            )
        } else {
            let key = Uuid::parse_str(&input.request_id)
                .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-db27dac20611"))?;
            let version = model::number(&input.expected_revision)?;
            let id: i64 = sqlx::query_scalar("INSERT INTO eshop_actions (schema_id, shop_key, request_id, operation, expected_version) VALUES ($1, $2, $3, $4, $5) RETURNING id")
                .bind(connection.schema).bind(&input.shop_key).bind(key).bind(operation).bind(version)
                .fetch_one(&self.db_pool).await.map_err(crate::error::internal)?;
            (id, key, version)
        };
        let body = serde_json::json!({ "operation": operation });
        let outcome = connection
            .shop
            .write::<serde_json::Value>(
                Method::POST,
                &format!("orders/{}/actions", input.shop_key),
                key,
                Some(version),
                Some(&body),
            )
            .await;
        let state = match &outcome {
            Ok(Reply::Done(_)) => "applied",
            Ok(Reply::Stale(_)) => "conflict",
            Err(error) if error.code() == tonic::Code::InvalidArgument => "rejected",
            Err(_) => "pending",
        };
        sqlx::query("UPDATE eshop_actions SET state = $2 WHERE id = $1")
            .bind(id)
            .bind(state)
            .execute(&self.db_pool)
            .await
            .map_err(crate::error::internal)?;
        match outcome {
            Ok(Reply::Done(_)) => {}
            Ok(Reply::Stale(_)) => {
                return Err(crate::i18n::status(
                    tonic::Code::Aborted,
                    "server-40e6a2c00757",
                ));
            }
            Err(error) => return Err(error),
        }
        // The order's new state comes back through the feed.
        let (received, more) = self
            .receive(&input.profile_name, &role, actor, &connection)
            .await?;
        self.result(&input.profile_name, &role, received, 1, more)
            .await
    }

    async fn watch_sync(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<Self::WatchSyncStream>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        let profile = request.into_inner().profile_name;
        storage::scope(&self.db_pool, &profile).await?;
        let mut events = self.worker.subscribe();
        let (sender, receiver) = mpsc::channel(16);
        tokio::spawn(async move {
            loop {
                match events.recv().await {
                    Ok(status) if status.profile_name == profile => {
                        if sender.send(Ok(status)).await.is_err() {
                            return;
                        }
                    }
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
                if sender.is_closed() {
                    return;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}
