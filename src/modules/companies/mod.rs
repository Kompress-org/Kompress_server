pub mod grpc;

use crate::capabilities::contracts::{Capability, RowInput};
use crate::catalog::module_tables::exposure::ExposedTable;
use common::proto::komp_ac::companies::CompanyDirectory;
use prost_types::value::Kind;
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
            CompanyDirectory::SkCz => &["sk_cz_manual_companies"],
            CompanyDirectory::International => &["manual_companies"],
            CompanyDirectory::Unspecified => unreachable!(),
        }
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        match self.0 {
            CompanyDirectory::SkCz => &[
                "sk_cz_manual_companies",
                "sk_cz_registry_companies",
                "sk_cz_company_selections",
            ],
            CompanyDirectory::International => &[
                "manual_companies",
                "registry_companies",
                "company_selections",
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
                && matches!(&value.kind, None | Some(Kind::NullValue(_)))
            {
                continue;
            }
            let Some(Kind::StringValue(value)) = &value.kind else {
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
