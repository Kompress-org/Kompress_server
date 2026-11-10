pub mod grpc;
pub(crate) mod search;

use crate::capabilities::contracts::Capability;
use crate::catalog::module_tables::exposure::ExposedTable;

#[derive(Clone, Copy)]
pub(crate) enum RegistryProvider {
    Gleif,
    Cz,
    Sk,
}

#[derive(Clone, Copy)]
pub(crate) struct CompaniesCapability(pub RegistryProvider);

impl CompaniesCapability {
    fn registry_table(self) -> &'static str {
        match self.0 {
            RegistryProvider::Gleif => "registry",
            RegistryProvider::Cz => "cz_registry",
            RegistryProvider::Sk => "sk_registry",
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
            RegistryProvider::Cz => "companies_cz",
            RegistryProvider::Sk => "companies_sk",
        }
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        match self.0 {
            RegistryProvider::Gleif => Some(sqlx::migrate!("./migrations/modules/companies")),
            RegistryProvider::Cz => Some(sqlx::migrate!("./migrations/modules/companies_cz")),
            // The Slovak register lives in the data database (`crate::data_db`).
            RegistryProvider::Sk => None,
        }
    }

    fn global_tables(&self) -> Vec<ExposedTable> {
        // The Slovak mirror holds the whole register; it is read only through company lookup.
        if matches!(self.0, RegistryProvider::Sk) {
            return Vec::new();
        }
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
            RegistryProvider::Cz => &["cz_registry"],
            RegistryProvider::Sk => &[],
        }
    }
}
