pub mod grpc;

use crate::capabilities::contracts::{Capability, RowInput};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::catalog::shared::cell::Cell;
use common::proto::komp_ac::companies::CompanyDirectory;
use sqlx::PgPool;
use tonic::Status;

#[derive(Clone, Copy)]
pub(crate) struct CompaniesCapability(pub CompanyDirectory);

impl Capability for CompaniesCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        self.0.module()
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(match self.0 {
            CompanyDirectory::SkCz => sqlx::migrate!("./migrations/modules/companies_sk_cz"),
            CompanyDirectory::International => sqlx::migrate!("./migrations/modules/companies"),
            CompanyDirectory::Unspecified => unreachable!(),
        })
    }

    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared(self.0.manual_table())
                .columns(["name", "registration_number", "country_code", "address"])
                .catalog_managed()
                .display_columns(["name", "registration_number", "country_code", "address"]),
            ExposedTable::shared(self.0.selections_table())
                .columns([
                    "name",
                    "registration_number",
                    "country_code",
                    "address",
                    "street",
                    "postal_code",
                    "city",
                    "vat_id",
                    "legal_form",
                    "status",
                    "established_on",
                    "terminated_on",
                    "headquarters_address",
                    "registration_authority",
                    "source",
                    "source_id",
                ])
                .display_columns(["name", "registration_number", "country_code", "address"]),
        ]
    }

    fn global_tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::global(self.0.registry_table())
                .columns([
                    "name",
                    "registration_number",
                    "country_code",
                    "address",
                    "street",
                    "postal_code",
                    "city",
                    "vat_id",
                    "legal_form",
                    "status",
                    "established_on",
                    "terminated_on",
                    "headquarters_address",
                    "registration_authority",
                    "source",
                    "source_id",
                    "payload",
                    "fetched_at",
                ])
                .created_at("fetched_at")
                .display_columns(["name", "registration_number", "country_code", "address"]),
        ]
    }

    fn row_write_tables(&self) -> &'static [&'static str] {
        match self.0 {
            CompanyDirectory::SkCz => &["skcz_manual_firms"],
            CompanyDirectory::International => &["manual_firms"],
            CompanyDirectory::Unspecified => unreachable!(),
        }
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        match self.0 {
            CompanyDirectory::SkCz => &[
                "skcz_manual_firms",
                "skcz_registry",
                "skcz_companies",
            ],
            CompanyDirectory::International => &[
                "manual_firms",
                "registry",
                "companies",
            ],
            CompanyDirectory::Unspecified => unreachable!(),
        }
    }

    async fn activate(
        &self,
        _tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-1e4352f9a533",
            ));
        }
        Ok(())
    }

    async fn row_input(&self, _pool: &PgPool, input: &mut RowInput<'_, ()>) -> Result<(), Status> {
        if input.table.table_name != self.0.manual_table() {
            return Ok(());
        }
        for (name, value) in input.data.iter() {
            if !matches!(
                name.as_str(),
                "name" | "registration_number" | "country_code" | "address"
            ) {
                continue;
            }
            if matches!(name.as_str(), "registration_number" | "address")
                && matches!(value, Cell::Empty)
            {
                continue;
            }
            let Cell::Text(value) = value else {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-123ecfbe63e4",
                ));
            };
            if value.len() > 2048 || value.chars().any(char::is_control) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-f6ad71b61310",
                ));
            }
            if name == "name" && value.trim().is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-5006e8423f55",
                ));
            }
            if name == "country_code"
                && (value.len() != 2 || !value.bytes().all(|c| c.is_ascii_uppercase()))
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-c33aa96384c6",
                ));
            }
        }
        Ok(())
    }
}
