use crate::capabilities::contracts::{
    Capability, RowContext, RowInput, RowMutation, RowPhase, TableGroup,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::registry::ColumnTypeSpec;
use common::company_registry::{DIRECTORY_MODULE, DIRECTORY_TABLE};
use common::proto::kompress::companies::{CompanyDirectory, CompanySource, CompanyStatus};
use common::field_type::FieldType;
use tonic::Status;

/// The directory and the registers it is filled from.
pub(crate) const TABLE_GROUP: TableGroup = TableGroup::new(
    DIRECTORY_MODULE,
    "Company directory",
    &[("sk", "Adresár firiem"), ("cs", "Adresář firem"), ("hu", "Cégjegyzék")],
);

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

    fn table_group(&self) -> TableGroup {
        TABLE_GROUP
    }

    fn uses_definition(&self, request: &crate::table_definition::models::TableDefinitionRequest) -> bool {
        request.columns.iter().any(|column| is_company_link(&column.field_type)
            || column.field_type == FieldType::CompanySource)
    }

    fn column_types(&self) -> &'static [ColumnTypeSpec] {
        static TYPES: std::sync::LazyLock<[ColumnTypeSpec; 1]> = std::sync::LazyLock::new(|| {
            let options = sources().map(|(directory, label)| {
                (directory.value().expect("A listed directory has a stored value"), label)
            }).collect();
            [ColumnTypeSpec::generated(FieldType::CompanySource)
                .requiring_modules(&[DIRECTORY_MODULE])
                .with_program_options(options)]
        });
        &*TYPES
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
                    "tax_id",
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

    async fn unchangeable_rows(
        &self,
        connection: &mut sqlx::PgConnection,
        table: i64,
        ids: &[i64],
    ) -> Result<Vec<i64>, Status> {
        let companies = sqlx::query_as::<_, (i64, i32)>(
            "SELECT company.id, COALESCE(company.source, 2)
             FROM company_directory company JOIN table_definitions directory ON directory.schema_id = company.schema_id
             WHERE directory.id = $1 AND directory.canonical_table_name = $2 AND company.id = ANY($3)",
        )
        .bind(table).bind(DIRECTORY_TABLE).bind(ids)
        .fetch_all(connection).await.map_err(crate::error::database)?;
        Ok(companies.into_iter().filter(|(_, source)| from_register(*source)).map(|(id, _)| id).collect())
    }

    async fn row_input(
        &self,
        _connection: &mut sqlx::PgConnection,
        input: &mut RowInput<'_, ()>,
    ) -> Result<(), Status> {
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
            "tax_id",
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
            let source: i32 = sqlx::query_scalar!(
                r#"SELECT COALESCE(source, 2) AS "source!" FROM company_directory WHERE schema_id = $1 AND id = $2 FOR UPDATE"#,
                context.table.schema_id,
                context.record_id,
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if from_register(source) {
                return Err(crate::i18n::status(
                    tonic::Code::PermissionDenied,
                    "server-company-directory-immutable",
                ));
            }
        }
        Ok(None)
    }
}

/// A company from a register stays as the register told it. Only one that a
/// person entered can be changed or deleted.
fn from_register(source: i32) -> bool {
    CompanySource::try_from(source).ok() != Some(CompanySource::Manual)
}

pub(crate) fn is_company_link(field_type: &FieldType) -> bool {
    field_type.link_target().is_some_and(|target|
        common::alias::canonical_table_name(target) == DIRECTORY_TABLE)
}

pub(crate) fn sources() -> impl Iterator<Item = (CompanyDirectory, &'static str)> {
    CompanyDirectory::VALUES.iter().map(|value| {
        let directory = CompanyDirectory::from_value(value).expect("A listed directory has a stored value");
        let label = match directory {
            CompanyDirectory::Sk => "Slovakia (RPO)",
            CompanyDirectory::Cz => "Czechia (ARES)",
            CompanyDirectory::International => "International (GLEIF)",
            CompanyDirectory::Manual => "Manual entry",
            CompanyDirectory::Unspecified => unreachable!("An unspecified directory has no stored value"),
        };
        (directory, label)
    })
}

fn source_error(key: &'static str) -> Status {
    crate::i18n::status(tonic::Code::InvalidArgument, key)
}

pub(crate) fn source_options() -> Vec<common::proto::kompress::table_definition::CompanySourceOption> {
    sources().map(|(directory, label)| {
        common::proto::kompress::table_definition::CompanySourceOption {
            directory: directory.into(),
            value: label.into(),
        }
    }).collect()
}

fn read_source(value: Option<&Cell>) -> Result<Option<CompanyDirectory>, Status> {
    match value {
        None | Some(Cell::Empty) => Ok(None),
        Some(Cell::Text(value)) if value.is_empty() => Ok(None),
        Some(Cell::Text(value)) => CompanyDirectory::from_value(value)
            .map(Some)
            .map_err(|_| source_error("server-company-source-invalid")),
        _ => Err(source_error("server-company-source-invalid")),
    }
}

fn resolve_source(
    chosen: Option<CompanyDirectory>,
    linked: Option<CompanyDirectory>,
    enabled: &crate::capabilities::CapabilityRegistry,
) -> Result<Option<CompanyDirectory>, Status> {
    if let (Some(chosen), Some(linked)) = (chosen, linked) {
        if chosen != linked {
            return Err(source_error("server-company-source-mismatch"));
        }
    }
    let source = chosen;
    if let Some(source) = source {
        if !source.provider_module().is_some_and(|module| enabled.contains(module)) {
            return Err(source_error("server-company-source-disabled"));
        }
    }
    Ok(source)
}

pub(crate) async fn check_company_sources(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    schema_id: i64,
    logical_types: &std::collections::HashMap<String, FieldType>,
    companions: &crate::catalog::shared::column_mapping::CompanionColumns,
    data: &PhysicalRow<Cell>,
    previous: Option<&PhysicalRow<Cell>>,
) -> Result<(), Status> {
    if !logical_types.values().any(is_company_link) {
        return Ok(());
    }
    let enabled = crate::capabilities::for_table_on(&mut **tx, table_id).await?;
    enabled.require_modules(&[DIRECTORY_MODULE])?;
    for (parent, field_type) in logical_types {
        if !is_company_link(field_type) {
            continue;
        }
        let companion = companions.of(parent, crate::table_definition::models::companion_role::SOURCE)
            .ok_or_else(|| crate::error::internal("Company link has no recorded source companion"))?;
        let value = |name: &str| data.get(name).or_else(|| previous.and_then(|row| row.get(name)));
        let chosen = read_source(value(companion))?;
        if chosen.is_none() {
            continue;
        }
        // The source is immutable for a given company. Advancing an existing
        // link only needs the directory, even if the provider was disabled.
        if let Some(row) = previous
            && let Some(id) = value(parent).and_then(Cell::link_id)
            && row.get(parent).and_then(Cell::link_id) == Some(id)
            && read_source(row.get(companion))? == chosen
        {
            continue;
        }
        resolve_source(chosen, None, &enabled)?;
        let linked = match value(parent) {
            None | Some(Cell::Empty) => None,
            Some(Cell::Link { id, .. }) => {
                let source = sqlx::query_scalar!(
                    "SELECT source FROM company_directory WHERE schema_id = $1 AND id = $2 AND NOT deleted FOR SHARE",
                    schema_id,
                    id,
                )
                .fetch_optional(&mut **tx).await
                .map_err(crate::error::internal)?
                .flatten()
                .ok_or_else(|| source_error("server-company-source-invalid-link"))?;
                Some(CompanySource::try_from(source).ok().and_then(CompanyDirectory::from_source)
                    .ok_or_else(|| source_error("server-company-source-invalid-link"))?)
            }
            _ => return Err(source_error("server-company-source-invalid-link")),
        };
        resolve_source(chosen, linked, &enabled)?;
    }
    Ok(())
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
                | "tax_id"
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

#[cfg(test)]
mod source_tests {
    use super::*;

    #[test]
    fn source_metadata_and_validation_share_the_directory_choices() {
        let options = source_options();
        let kind = FieldType::CompanySource;
        let vocabulary = crate::catalog::shared::option_aliases::option_vocabulary(
            &kind, "1", Some(serde_json::json!({"allowed_values": {"values": ["sk"]}})),
        ).unwrap().unwrap();
        assert_eq!(vocabulary.values, CompanyDirectory::VALUES);
        assert_eq!(options.len(), vocabulary.values.len());
        for (option, value) in options.iter().zip(vocabulary.values) {
            assert_eq!(CompanyDirectory::parse(option.directory).unwrap().value(), Some(value.as_str()));
            assert_eq!(crate::catalog::shared::option_aliases::program_label(&kind, &value), Some(option.value.as_str()));
            let mut input = Cell::Text(option.value.clone());
            crate::catalog::shared::option_aliases::resolve_program_cell(&kind, &mut input);
            assert_eq!(input, Cell::Text(value));
        }
    }

    #[test]
    fn sources_are_typed_optional_and_have_intrinsic_choices() {
        assert_eq!(read_source(None).unwrap(), None);
        assert_eq!(read_source(Some(&Cell::Empty)).unwrap(), None);
        assert_eq!(read_source(Some(&Cell::Text(String::new()))).unwrap(), None);
        for value in CompanyDirectory::VALUES {
            let source = read_source(Some(&Cell::Text((*value).into()))).unwrap().unwrap();
            assert_eq!(source.value(), Some(*value));
        }
        for value in [Cell::Text("SK".into()), Cell::Text("unknown".into()), Cell::Integer(1)] {
            assert!(read_source(Some(&value)).is_err());
        }
        let mut validation = crate::table_validation::config::default_field_validation(
            "renamed_source".into(), &FieldType::CompanySource, false,
        );
        assert!(validation.allowed_values.is_none());
        crate::table_validation::config::apply_program_options(&FieldType::CompanySource, &mut validation);
        let options = validation.allowed_values.unwrap();
        assert_eq!(options.values, CompanyDirectory::VALUES);
        assert!(options.allow_empty);
        assert!(!options.case_insensitive);
        assert!(!validation.required);
    }

    #[test]
    fn empty_choices_stay_empty_and_chosen_sources_reject_mismatches() {
        let enabled = crate::capabilities::registry();
        for (provider, source) in [
            (CompanySource::SlovakRpo, CompanyDirectory::Sk),
            (CompanySource::CzechAres, CompanyDirectory::Cz),
            (CompanySource::Gleif, CompanyDirectory::International),
            (CompanySource::Manual, CompanyDirectory::Manual),
        ] {
            let linked = CompanyDirectory::from_source(provider);
            assert_eq!(resolve_source(None, linked, &enabled).unwrap(), None);
            assert_eq!(resolve_source(Some(source), linked, &enabled).unwrap(), Some(source));
            let other = if source == CompanyDirectory::Manual { CompanyDirectory::Sk } else { CompanyDirectory::Manual };
            assert_eq!(resolve_source(Some(other), linked, &enabled).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn every_choice_requires_its_provider_even_without_a_link() {
        for (source, _) in sources() {
            let modules = if source == CompanyDirectory::Manual { vec![] } else { vec![DIRECTORY_MODULE.into()] };
            let disabled = crate::capabilities::registry().selected(&modules).unwrap();
            let error = resolve_source(Some(source), None, &disabled).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(error.message(), crate::i18n::text("server-company-source-disabled"));
            assert_eq!(resolve_source(None, Some(source), &disabled).unwrap(), None);
        }
    }
}
