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
pub(crate) struct PostingTemplatesCapability;

impl Capability for PostingTemplatesCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = configuration::Deferred;
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        super::ID
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Posting templates",
            &[("sk", "Predkontácie"), ("cs", "Předkontace"), ("hu", "Kontírozási sablonok")],
        )
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/posting_templates"))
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
                "server-edb292984d0e",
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
        Ok(None)
    }

    async fn rows_written(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        options: &Self::RowOptions,
    ) -> Result<(), Status> {
        configuration::finish(tx, options).await
    }

    async fn column_restrictions(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let ids = referenced_columns(connection, table_definition_id).await?;
        Ok(ids.into_iter().map(|id| (id, ColumnRestrictions {
            remove_error: Some("server-21c1e0745d5c"),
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
                r#"SELECT EXISTS (SELECT 1 FROM post_templates WHERE target_table_id = $1 AND deleted = FALSE) AS "exists!""#,
                table_id,
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if used {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-b9b0ce485474",
                ));
            }
        }
        Ok(())
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        for table in [
            tables::APPLICATIONS,
            tables::VALUES,
            tables::LINES,
            tables::INPUTS,
            tables::TEMPLATES,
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

// Runs while the module is being activated, before the catalog adds the
// `deleted` column, so soft-deleted template rows still count as references.
async fn referenced_columns(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar!(
        "SELECT column_meta.id FROM table_definition_columns column_meta
         WHERE column_meta.table_definition_id = $1
           AND (EXISTS (SELECT 1 FROM post_inputs input WHERE input.target_column_id = column_meta.id)
                OR EXISTS (SELECT 1 FROM post_values value WHERE value.column_id = column_meta.id))
         ORDER BY column_meta.id",
        table_id,
    )
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}
