pub mod grpc;

use crate::capabilities::contracts::Capability;
use crate::catalog::module_tables::exposure::ExposedTable;
use tonic::Status;

#[derive(Clone, Copy)]
pub(crate) enum RegistryProvider {
    Gleif,
    SkCz,
}

#[derive(Clone, Copy)]
pub(crate) struct CompaniesCapability(pub RegistryProvider);

impl CompaniesCapability {
    fn registry_table(self) -> &'static str {
        match self.0 {
            RegistryProvider::Gleif => "registry",
            RegistryProvider::SkCz => "skcz_registry",
        }
    }
}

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
        match self.0 {
            RegistryProvider::Gleif => "companies",
            RegistryProvider::SkCz => "companies_sk_cz",
        }
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(match self.0 {
            RegistryProvider::Gleif => sqlx::migrate!("./migrations/modules/companies"),
            RegistryProvider::SkCz => sqlx::migrate!("./migrations/modules/companies_sk_cz"),
        })
    }

    fn global_tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::global(self.registry_table())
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

    fn reserved_tables(&self) -> &'static [&'static str] {
        match self.0 {
            RegistryProvider::Gleif => &["registry"],
            RegistryProvider::SkCz => &["skcz_registry"],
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
}
