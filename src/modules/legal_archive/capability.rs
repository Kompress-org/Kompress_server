use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{Capability, ModuleContext, TableGroup};
use crate::catalog::module_tables::exposure::ExposedTable;

#[derive(Clone, Copy)]
pub(crate) struct LegalArchiveCapability;

impl Capability for LegalArchiveCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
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
            "Legal archive",
            &[("sk", "Zákonný archív"), ("cs", "Zákonný archiv"), ("hu", "Törvényes archívum")],
        )
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/legal_archive"))
    }

    /// Searchable and readable like any table; content stays in the API.
    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared(super::TABLE)
                .columns([
                    "kind",
                    "title",
                    "media_type",
                    "content_sha256",
                    "byte_size",
                    "search_text",
                    "source_table_id",
                    "source_record_id",
                    "archived_by",
                    "archived_at",
                    "retain_until",
                ])
                .display_by("title")
                .created_at("archived_at"),
        ]
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        &[super::TABLE]
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-1c7e4b9a2f85",
            ));
        }
        Ok(())
    }

    /// Archived records outlive everything else in the profile.
    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        if super::storage::any(&mut **tx, schema_id).await? {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-8f2a6c1e9d53",
            ));
        }
        Ok(())
    }
}
