use common::field_type::FieldType;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, IntrinsicOptions,
    ModuleContext, RowContext, RowPhase, TableGroup,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use crate::table_definition::managed_table::ManagedColumnDefinition;

use super::{configuration, schema, tables};

#[derive(Clone, Copy)]
pub(crate) struct PricingCapability;

impl Capability for PricingCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = super::options::SaveOptions;
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = super::blueprint::PricingBlueprint;

    fn id(&self) -> &'static str {
        "pricing"
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Pricing",
            &[("sk", "Cenotvorba"), ("cs", "Cenotvorba"), ("hu", "Árazás")],
        )
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/pricing"))
    }

    fn tables(&self) -> Vec<ExposedTable> {
        tables::declarations()
    }

    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(super::blueprint::PricingBlueprint)
    }

    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::ProfileCopyPhase,
        context: &crate::capabilities::contracts::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        super::blueprint::copy(tx, phase, context).await
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        tables::ALL
    }

    fn row_write_tables(&self) -> &'static [&'static str] {
        tables::EDITABLE
    }

    fn column_types(&self) -> &'static [ColumnTypeSpec] {
        schema::COLUMN_TYPES
    }

    fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        schema::storage_type(field_type)
    }

    fn validation_type(&self, field_type: &FieldType) -> Option<Storage> {
        schema::storage_type(field_type)
    }

    fn intrinsic_options(&self, field_type: &FieldType) -> Option<IntrinsicOptions> {
        schema::intrinsic_options(field_type)
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f9a6f1aefc2b",
            ));
        }
        Ok(())
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, Self::RowOptions>,
    ) -> Result<Option<()>, Status> {
        configuration::row(tx, phase, context).await?;
        super::decisions::row(tx, phase, context).await?;
        Ok(None)
    }

    async fn column_restrictions(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let ids = referenced_columns(connection, table_definition_id).await?;
        Ok(ids.into_iter().map(|id| (id, ColumnRestrictions {
            remove_error: Some("server-ab9117879532"),
            ..Default::default()
        })).collect())
    }

    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        _columns: &[ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        let Some(table_id) = table.table_definition_id else {
            return Ok(());
        };
        if phase == DefinitionPhase::BeforeDelete {
            let used: bool = sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM sources WHERE entry_table_id = $1 OR assignment_table_id = $1)
                     OR EXISTS (SELECT 1 FROM price_links WHERE sale_table_id = $1)
                     OR EXISTS (SELECT 1 FROM price_choices WHERE sale_table_id = $1) AS "exists!""#, table_id,
            ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used || !referenced_columns(&mut **tx, table_id).await?.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-acc2f6db09f5",
                ));
            }
        }
        if phase == DefinitionPhase::AfterChange {
            let sources: Vec<i64> = sqlx::query_scalar!(
                "SELECT id FROM sources WHERE schema_id = $1 AND deleted = FALSE",
                table.schema_id,
            )
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            for id in sources {
                let source =
                    super::source::PriceSource::load(&mut **tx, table.schema_id, id).await?;
                super::assignments::AssignmentSource::load(&mut **tx, table.schema_id, &source)
                    .await?;
            }
            let bindings: Vec<i64> = sqlx::query_scalar!(
                "SELECT id FROM price_links WHERE schema_id = $1 AND deleted = FALSE",
                table.schema_id,
            )
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            for id in bindings {
                super::binding::Binding::load(&mut **tx, table.schema_id, id).await?;
            }
        }
        Ok(())
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        let used: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM price_links WHERE schema_id = $1 AND enabled = TRUE AND deleted = FALSE)
                 OR EXISTS (SELECT 1 FROM list_versions WHERE schema_id = $1 AND withdrawn_at IS NULL) AS "exists!""#, context.schema_id,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if used {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-e22762e65046",
            ));
        }
        Ok(())
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        let history: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM price_choices WHERE schema_id = $1) AS "exists!""#,
            schema_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if history {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-ebbe1d9f81cc",
            ));
        }
        for table in [
            tables::DECISIONS,
            tables::REVISIONS,
            tables::BINDINGS,
            tables::LISTS,
            tables::SOURCES,
            tables::POLICIES,
        ] {
            let query = format!("DELETE FROM {table} WHERE schema_id = $1");
            sqlx::query(sqlx::AssertSqlSafe(query))
                .bind(schema_id)
                .execute(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        }
        Ok(())
    }
}

/// Only active pricing bindings can make an otherwise ordinary reference
/// part of the record review. Profiles without pricing do not need its tables.
pub(crate) async fn review_inputs(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<Vec<i64>, Status> {
    if !crate::capabilities::for_table_on(connection, table_id).await?.contains(PricingCapability.id()) {
        return Ok(Vec::new());
    }
    sqlx::query_scalar(
        "SELECT DISTINCT input.id
         FROM price_links price
         JOIN table_definitions t ON t.id = price.sale_table_id AND t.schema_id = price.schema_id
         CROSS JOIN LATERAL unnest(ARRAY[
             price.item_column_id, price.customer_link_column_id, price.date_link_column_id
         ]) AS input(id)
         WHERE t.id = $1 AND NOT t.deleted AND price.enabled AND NOT price.deleted AND input.id IS NOT NULL",
    ).bind(table_id).fetch_all(connection).await.map_err(crate::error::internal)
}

async fn referenced_columns(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar!(
        "SELECT column_meta.id FROM table_definition_columns column_meta
         WHERE column_meta.table_definition_id = $1
           AND (EXISTS (
               SELECT 1 FROM sources source WHERE column_meta.id = ANY(ARRAY[
                   source.list_column_id, source.item_column_id, source.customer_column_id,
                   source.quantity_column_id, source.price_column_id, source.valid_from_column_id,
                   source.valid_until_column_id, source.assignment_customer_column_id,
                   source.assignment_list_column_id, source.assignment_from_column_id,
                   source.assignment_until_column_id])
           ) OR EXISTS (
               SELECT 1 FROM price_links binding WHERE column_meta.id = ANY(ARRAY[
                   binding.item_column_id, binding.customer_link_column_id, binding.customer_column_id,
                   binding.quantity_column_id, binding.date_link_column_id, binding.date_column_id,
                   binding.price_column_id])
           )) ORDER BY column_meta.id", table_id,
    ).fetch_all(connection).await.map_err(crate::error::internal)
}
