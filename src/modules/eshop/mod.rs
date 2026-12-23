use common::field_type::FieldType;
mod configuration;
#[cfg(test)]
mod e2e_tests;
pub mod grpc;
mod mapping;
mod model;
mod storage;
mod sync;
mod tables;
mod transport;
pub mod worker;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, IntrinsicOptions,
    ModuleContext, RowContext, RowPhase, TableGroup,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) const ID: &str = "eshop";
#[derive(Clone, Copy)]
pub(crate) struct EshopCapability;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reception {
    Matched,
    PendingLocalChanges,
    PartialConflict,
}

/// Commit the incoming record with its ERP row, before a local edit can
/// supersede the shared state.
pub(crate) struct Received {
    schema: i64,
    table: i64,
    resource: String,
    key: String,
    shop_revision: i64,
    baseline: serde_json::Value,
    event: i64,
    state: Reception,
}

/// Only a confirmed exchange or a durable, immutable request can have
/// reached the shop. Merely marking a row pending is not a shared read.
pub(crate) async fn shared_revision(
    tx: &mut sqlx::PgConnection,
    table: i64,
    row: i64,
    revision: i64,
    version: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM shop_links b
             JOIN schemas s ON s.id = b.schema_id
             JOIN profile_modules m ON m.scope_name = s.name AND m.module_id = $4
             JOIN active_table_definitions t ON t.id = b.table_id AND t.schema_id = b.schema_id
             WHERE b.table_id = $1 AND b.enabled AND NOT b.deleted AND (
                 EXISTS (SELECT 1 FROM shop_syncs r
                         WHERE r.schema_id = b.schema_id AND r.table_id = b.table_id AND r.resource = b.resource
                           AND r.row_id = $2 AND r.shared_revision = $3)
                 OR EXISTS (SELECT 1 FROM eshop_ledger_positions p
                            WHERE p.schema_id = b.schema_id AND p.table_id = b.table_id AND p.row_id = $2
                              AND p.record_version = $5)
                 OR EXISTS (SELECT 1 FROM eshop_outbox o
                            WHERE o.schema_id = b.schema_id AND o.table_id = b.table_id AND o.resource = b.resource
                              AND o.row_id = $2 AND (o.erp_revision = $3 OR o.record_version = $5) AND o.state = 'pending'
                              AND o.request_id IS NOT NULL AND o.payload IS NOT NULL)
             )
         )",
    )
    .bind(table)
    .bind(row)
    .bind(revision)
    .bind(ID)
    .bind(version)
    .fetch_one(tx)
    .await
    .map_err(crate::error::internal)
}

/// The same row lock used for posting protects both the version and the
/// movement ids. An empty stream has an explicit null id.
struct LedgerPosition {
    version: i64,
    ids: sqlx::types::Json<std::collections::BTreeMap<String, Option<i64>>>,
}

impl LedgerPosition {
    async fn capture(
        tx: &mut sqlx::PgConnection, schema: i64, table: i64, row: i64,
    ) -> Result<Option<Self>, Status> {
        use crate::catalog::shared::{
            column_mapping::load_table_column_mappings,
            row_data::{read_stored_row, stored_row_select},
            table_source,
        };
        use crate::error::internal;
        let source = table_source::load(&mut *tx, table).await?;
        if source.schema_id != schema {
            return Err(crate::error::data_loss("Shop ledger target belongs to a different profile"));
        }
        if source.history() != crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions {
            return Ok(None);
        }
        let mappings = load_table_column_mappings(&mut *tx, table, &[]).await.map_err(internal)?;
        let columns = crate::tables_data::operations::row_versioning::ledger_column_names(tx, table, &mappings).await?;
        if columns.is_empty() { return Ok(None) }
        let types = mappings.iter().filter(|col| columns.contains(&col.physical_name))
            .map(|col| (col.physical_name.clone(), col.field_type.clone())).collect();
        let names = columns.into_iter().collect();
        let (fields, _) = stored_row_select(tx, table, &names, &types, &mappings, "src.").await?;
        let data = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT version, {fields} FROM {} src WHERE src.id = $1 AND NOT src.deleted",
            source.read_sql(),
        )))
        .bind(row).fetch_one(&mut *tx).await.map_err(internal)?;
        let balances = read_stored_row(&data, &names, &types, &mappings)?;
        let ids = crate::ledgers::numeric::ledger::column_entry_ids(tx, schema, table, row, &balances).await?;
        Ok(Some(Self {
            version: sqlx::Row::try_get(&data, "version").map_err(internal)?,
            ids: sqlx::types::Json(ids),
        }))
    }
}

impl Received {
    async fn remember_position(
        &self, tx: &mut sqlx::PgConnection, table: i64, row: i64, shared: bool,
    ) -> Result<(), Status> {
        let Some(position) = LedgerPosition::capture(tx, self.schema, table, row).await? else {
            return Ok(());
        };
        sqlx::query(
            "INSERT INTO eshop_ledger_positions
                 (schema_id, table_id, row_id, resource, shop_key, shop_revision, record_version, ledger_entry_ids)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT DO NOTHING",
        )
        .bind(self.schema).bind(table).bind(row).bind(&self.resource).bind(&self.key)
        .bind(self.shop_revision).bind(shared.then_some(position.version)).bind(position.ids)
        .execute(tx).await.map_err(crate::error::internal)?;
        Ok(())
    }
}

/// A PUT with identical assignments still bumps row_revision. Carry only
/// existing references forward, without changing any saved request body.
pub(crate) async fn unchanged(
    tx: &mut sqlx::PgConnection,
    schema: i64,
    table: i64,
    row: i64,
    previous: i64,
    revision: i64,
) -> Result<(), Status> {
    sqlx::query(
        "WITH carried AS (
             UPDATE shop_syncs SET shared_revision = $5,
                    erp_revision = CASE WHEN erp_revision = $4 THEN $5 ELSE erp_revision END
             WHERE schema_id = $1 AND table_id = $2 AND row_id = $3 AND shared_revision = $4
         )
         UPDATE eshop_outbox SET erp_revision = $5
         WHERE schema_id = $1 AND table_id = $2 AND row_id = $3 AND erp_revision = $4 AND request_id IS NOT NULL",
    )
    .bind(schema).bind(table).bind(row).bind(previous).bind(revision)
    .execute(tx).await.map_err(crate::error::internal)?;
    Ok(())
}

/// A received movement also shares the resulting stock of its variant.
/// Follow the shop key, never a bare ERP row id or a similarly named table.
/// A variant with unsent ERP edits is not a shared state.
pub(crate) struct StockTarget<'a> {
    received: &'a Received,
    shared: bool,
    table: i64,
    row: i64,
    source: crate::catalog::shared::table_source::TableSource,
}

impl<'a> StockTarget<'a> {
    pub(crate) async fn lock(
        tx: &mut sqlx::PgConnection,
        options: Option<&'a crate::capabilities::ModuleRowOptions>,
    ) -> Result<Option<Self>, Status> {
        let Some(received) = options.and_then(|options| options.eshop.as_deref())
            .filter(|received| received.state == Reception::Matched && received.resource == "stock_movements")
        else {
            return Ok(None);
        };
        let Some(key) = received.baseline["variant_id"].as_str() else {
            return Ok(None);
        };
        let target: Option<(i64, i64, Option<i64>)> = sqlx::query_as(
            "SELECT r.table_id, r.row_id, r.erp_revision FROM shop_syncs r
             JOIN shop_links b ON b.schema_id = r.schema_id AND b.table_id = r.table_id AND b.resource = r.resource
             WHERE r.schema_id = $1 AND r.resource = 'product_variants' AND r.shop_key = $2
               AND r.row_id IS NOT NULL AND b.enabled AND NOT b.deleted",
        )
        .bind(received.schema).bind(key)
        .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?;
        let Some((table, row, revision)) = target else {
            return Ok(None);
        };
        let source = crate::catalog::shared::table_source::load(&mut *tx, table).await?;
        if source.schema_id != received.schema
            || source.history() != crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions
        {
            return Ok(None);
        }
        let current: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {} WHERE id = $1 AND NOT deleted AND {} FOR NO KEY UPDATE",
            source.physical_relation(), source.scope_predicate(),
        )))
        .bind(row).fetch_optional(tx).await.map_err(crate::error::internal)?;
        Ok(current.map(|value| Self {
            table, row, source, received, shared: Some(value) == revision,
        }))
    }

    pub(crate) async fn finish(
        self,
        tx: &mut sqlx::PgConnection,
        touched: &std::collections::BTreeSet<crate::ledgers::TouchedTarget>,
    ) -> Result<(), Status> {
        if touched.contains(&(self.table, self.row)) {
            self.received.remember_position(tx, self.table, self.row, self.shared).await?;
            if !self.shared { return Ok(()) }
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE shop_syncs SET (erp_revision, shared_revision) =
                     (SELECT row_revision, row_revision FROM {} WHERE id = $3 AND {})
                 WHERE schema_id = $1 AND table_id = $2 AND row_id = $3",
                self.source.physical_relation(), self.source.scope_predicate(),
            )))
            .bind(self.source.schema_id).bind(self.table).bind(self.row)
            .execute(tx).await.map_err(crate::error::internal)?;
        }
        Ok(())
    }
}

impl Capability for EshopCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = Received;
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        ID
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Eshop",
            &[("sk", "E-shop"), ("cs", "E-shop"), ("hu", "Webáruház")],
        )
    }
    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/eshop"))
    }
    fn tables(&self) -> Vec<ExposedTable> {
        tables::declarations()
    }
    fn reserved_tables(&self) -> &'static [&'static str] {
        tables::ALL
    }
    fn row_write_tables(&self) -> &'static [&'static str] {
        tables::EDITABLE
    }
    fn column_types(&self) -> &'static [ColumnTypeSpec] {
        tables::COLUMN_TYPES
    }
    fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        tables::storage_type(field_type)
    }
    fn validation_type(&self, field_type: &FieldType) -> Option<Storage> {
        tables::storage_type(field_type)
    }
    fn intrinsic_options(&self, field_type: &FieldType) -> Option<IntrinsicOptions> {
        tables::intrinsic_options(field_type)
    }
    fn storage_error(&self, error: &sqlx::Error, _state: Option<&()>) -> Option<Status> {
        let error = error.as_database_error()?;
        if error.code().as_deref() != Some("23505") {
            return None;
        }
        let message = match error.constraint()? {
            "eshop_binding_resource" => "server-5df8e364f61d",
            "eshop_binding_table" => "server-09a1cdbd035d",
            "eshop_binding_field_name" => "server-149e974fa0d6",
            "eshop_binding_field_column" => "server-d298c06122fb",
            _ => return None,
        };
        Some(crate::i18n::status(tonic::Code::AlreadyExists, message))
    }
    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-79b3d0267801",
            ));
        }
        Ok(())
    }
    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        let Some(table_id) = table.table_definition_id else {
            return Ok(());
        };
        if phase != DefinitionPhase::BeforeDelete {
            return Ok(());
        }
        let used: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM shop_links WHERE table_id = $1)
                 OR EXISTS (SELECT 1 FROM shop_syncs WHERE table_id = $1)
                 OR EXISTS (SELECT 1 FROM eshop_outbox WHERE table_id = $1)",
        )
        .bind(table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if used {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-table-deletion-shop",
            ));
        }
        Ok(())
    }
    /// Binding and field rows are checked against the shop's manifest. A
    /// saved row bound to the shop is marked for sending in the same
    /// transaction; the background sender is notified when it commits. The
    /// save itself never waits for the shop.
    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, Received>,
    ) -> Result<Option<()>, Status> {
        configuration::row(tx, phase, context).await?;
        if phase != RowPhase::AfterWrite {
            return Ok(None);
        }
        let Some(row) = context.record_id else {
            return Ok(None);
        };
        let resource: Option<String> = sqlx::query_scalar(
            "SELECT resource FROM shop_links WHERE schema_id = $1 AND table_id = $2 AND enabled AND NOT deleted",
        )
        .bind(context.table.schema_id)
        .bind(context.table.table_definition_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if let Some(received) = context.options {
            if received.table != context.table.table_definition_id
                || received.schema != context.table.schema_id
                || resource.as_ref() != Some(&received.resource)
            {
                return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-b8ed947daa71"));
            }
            received.apply(tx, row, context.revision, Some(context.revision)).await?;
        }
        if let Some(resource) = resource {
            sync::mark(
                &mut *tx,
                context.table.schema_id,
                context.table.table_definition_id,
                row,
                &resource,
                context.actor_id,
            )
            .await?;
        }
        Ok(None)
    }

    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let columns: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT f.column_id FROM shop_fields f JOIN shop_links b ON b.id = f.binding_id
             WHERE b.table_id = $1 AND NOT f.deleted AND NOT b.deleted",
        )
        .bind(table)
        .fetch_all(connection)
        .await
        .map_err(crate::error::internal)?;
        let restrictions = columns
            .into_iter()
            .map(|column| {
                (
                    column,
                    ColumnRestrictions {
                        remove_error: Some("server-4e5d3761ce0e"),
                        ..Default::default()
                    },
                )
            })
            .collect();
        Ok(restrictions)
    }
}
