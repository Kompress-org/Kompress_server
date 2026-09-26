pub mod grpc;

use crate::capabilities::contracts::{Capability, RowInput};
use crate::catalog::module_tables::exposure::ExposedTable;
use common::company_registry::{MANUAL_TABLE, MODULE, REGISTRY_TABLE, SELECTIONS_TABLE};
use prost_types::value::Kind;
use sqlx::PgPool;
use tonic::Status;

#[derive(Clone, Copy)]
pub(crate) struct CompaniesCapability;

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
        MODULE
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/companies"))
    }

    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared(MANUAL_TABLE)
                .columns(["name", "registration_number", "country_code", "address"])
                .catalog_managed()
                .display_columns(["name", "registration_number", "address"]),
            ExposedTable::shared(SELECTIONS_TABLE)
                .columns([
                    "name",
                    "registration_number",
                    "country_code",
                    "address",
                    "source",
                    "source_id",
                ])
                .display_columns(["name", "registration_number", "address"]),
        ]
    }

    fn global_tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::global(REGISTRY_TABLE)
                .columns([
                    "name",
                    "registration_number",
                    "country_code",
                    "address",
                    "payload",
                    "fetched_at",
                ])
                .created_at("fetched_at")
                .display_columns(["name", "registration_number", "address"]),
        ]
    }

    fn row_write_tables(&self) -> &'static [&'static str] {
        &[MANUAL_TABLE]
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        &[MANUAL_TABLE, REGISTRY_TABLE, SELECTIONS_TABLE]
    }

    async fn activate(
        &self,
        _tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(Status::invalid_argument(
                "Enable companies in an individual profile",
            ));
        }
        Ok(())
    }

    async fn row_input(&self, _pool: &PgPool, input: &mut RowInput<'_, ()>) -> Result<(), Status> {
        if input.table.table_name != MANUAL_TABLE {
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
                return Err(Status::invalid_argument("Company fields must be text"));
            };
            if value.len() > 2048 || value.chars().any(char::is_control) {
                return Err(Status::invalid_argument(
                    "Company fields must contain at most 2048 printable bytes",
                ));
            }
            if name == "name" && value.trim().is_empty() {
                return Err(Status::invalid_argument("Company name is required"));
            }
            if name == "country_code"
                && (value.len() != 2 || !value.bytes().all(|c| c.is_ascii_uppercase()))
            {
                return Err(Status::invalid_argument(
                    "Country must be a two-letter uppercase code",
                ));
            }
        }
        Ok(())
    }
}
