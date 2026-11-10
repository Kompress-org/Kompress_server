use crate::capabilities::contracts::{Capability, RowContext, RowInput, RowMutation, RowPhase};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use common::company_registry::{DIRECTORY_MODULE, DIRECTORY_TABLE};
use common::proto::komp_ac::companies::{CompanySource, CompanyStatus};
use common::field_type::FieldType;
use sqlx::PgPool;
use tonic::Status;

#[derive(Clone, Copy)]
pub(crate) struct CompanyDirectoryCapability;

impl Capability for CompanyDirectoryCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        DIRECTORY_MODULE
    }

    fn uses_definition(&self, request: &crate::table_definition::models::TableDefinitionRequest) -> bool {
        request.columns.iter().any(|column| is_company_link(&column.field_type))
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/company_directory"))
    }

    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared(DIRECTORY_TABLE)
                .in_global_scope()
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
                .catalog_managed()
                .hidden_from_forms(["source", "source_id"])
                .display_columns(["name", "registration_number", "country_code", "address"]),
        ]
    }

    fn row_write_tables(&self) -> &'static [&'static str] {
        &[DIRECTORY_TABLE]
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        &[DIRECTORY_TABLE]
    }

    async fn row_input(&self, _pool: &PgPool, input: &mut RowInput<'_, ()>) -> Result<(), Status> {
        if input.table.table_name != DIRECTORY_TABLE {
            return Ok(());
        }
        if input.mutation == RowMutation::Insert {
            input
                .data
                .insert("source".into(), Cell::Integer(CompanySource::Manual as i64));
            // Manual identity is the directory row id; no external source id exists.
            input
                .data
                .insert("source_id".into(), Cell::Text(String::new()));
            if !input.data.contains_key("name") {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-5006e8423f55",
                ));
            }
            if !input.data.contains_key("country_code") {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-c33aa96384c6",
                ));
            }
        }
        for name in [
            "registration_number",
            "address",
            "street",
            "postal_code",
            "city",
            "vat_id",
            "legal_form",
            "headquarters_address",
            "registration_authority",
        ] {
            if matches!(input.data.get(name), Some(Cell::Empty)) {
                input.data.insert(name.into(), Cell::Text(String::new()));
            }
        }
        validate_fields(input.data)
    }

    async fn row(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if context.table.table_name != DIRECTORY_TABLE {
            return Ok(None);
        }
        if phase == RowPhase::BeforeWrite {
            if let Some(changes) = context.changes {
                let invalid_identity = if context.mutation == RowMutation::Insert {
                    changes.get("source") != Some(&Cell::Integer(CompanySource::Manual as i64))
                        || changes.get("source_id") != Some(&Cell::Text(String::new()))
                } else {
                    ["source", "source_id"].iter().any(|name| {
                        changes.get(*name).is_some_and(|value| {
                            context.previous.and_then(|previous| previous.get(*name))
                                .is_none_or(|previous| !previous.same_value(value))
                        })
                    })
                };
                validate_fields(changes)?;
                if invalid_identity {
                    return Err(crate::i18n::status(
                        tonic::Code::PermissionDenied,
                        "server-company-directory-immutable",
                    ));
                }
            }
        }
        if phase == RowPhase::BeforeWrite && context.mutation != RowMutation::Insert {
            // The platform already locks the row before this hook, including deletes.
            let source: i32 = sqlx::query_scalar(
                "SELECT COALESCE(source, 2) FROM company_directory WHERE schema_id = $1 AND id = $2 FOR UPDATE",
            )
            .bind(context.table.schema_id)
            .bind(context.record_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if CompanySource::try_from(source).ok() != Some(CompanySource::Manual) {
                return Err(crate::i18n::status(
                    tonic::Code::PermissionDenied,
                    "server-company-directory-immutable",
                ));
            }
        }
        Ok(None)
    }
}

pub(crate) fn is_company_link(field_type: &FieldType) -> bool {
    field_type.link_target().is_some_and(|target|
        common::alias::canonical_table_name(target) == DIRECTORY_TABLE)
}

/// company_directory is shared by every profile, so the foreign key alone
/// cannot stop a link to another profile's company.
pub(crate) async fn check_company_links(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    schema_id: i64,
    logical_types: &std::collections::HashMap<String, FieldType>,
    data: &PhysicalRow<Cell>,
) -> Result<(), Status> {
    if !logical_types.values().any(is_company_link) {
        return Ok(());
    }
    crate::capabilities::for_table_on(&mut **tx, table_id).await?
        .require_modules(&[DIRECTORY_MODULE])?;
    for (column, field_type) in logical_types {
        if !is_company_link(field_type) {
            continue;
        }
        let id = match data.get(column) {
            None | Some(Cell::Empty) => continue,
            Some(Cell::Link { id, .. }) => *id,
            Some(_) => return Err(invalid_company_link()),
        };
        let found: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM company_directory WHERE schema_id = $1 AND id = $2 FOR SHARE",
        )
        .bind(schema_id).bind(id).fetch_optional(&mut **tx).await
        .map_err(crate::error::internal)?;
        if found.is_none() {
            return Err(invalid_company_link());
        }
    }
    Ok(())
}

fn invalid_company_link() -> Status {
    crate::i18n::status(tonic::Code::InvalidArgument, "server-company-link-invalid")
}

fn validate_fields(data: &PhysicalRow<Cell>) -> Result<(), Status> {
    if let Some(value) = data.get("status").filter(|value| !matches!(value, Cell::Empty)) {
        let Cell::Integer(value) = value else {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-company-directory-invalid-status",
            ));
        };
        i32::try_from(*value)
            .ok()
            .and_then(|value| CompanyStatus::try_from(value).ok())
            .ok_or_else(|| {
                crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-company-directory-invalid-status",
                )
            })?;
    }
    for (name, value) in data.iter() {
        if !matches!(
            name.as_str(),
            "name"
                | "registration_number"
                | "country_code"
                | "address"
                | "street"
                | "postal_code"
                | "city"
                | "vat_id"
                | "legal_form"
                | "headquarters_address"
                | "registration_authority"
        ) {
            continue;
        }
        if matches!(value, Cell::Empty) && !matches!(name.as_str(), "name" | "country_code") {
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
