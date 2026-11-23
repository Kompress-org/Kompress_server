// src/table_definition/operations/get_profile_details.rs
use crate::script_support::naming::ScriptNaming;
use crate::table_definition::managed_table::ManagedTableKind;
use common::carry::CarryRules;
use common::proto::komp_ac::table_definition::{
    ColumnBehavior, GetProfileDetailsRequest, GetProfileDetailsResponse,
    LinkMode, LinkedValueDefinition, ScriptInfo, TableDetail,
};
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use tonic::{Request, Response, Status};

use crate::catalog::shared::features::CatalogFeatures;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::table_definition::models::column_semantics;
use crate::table_definition::operations::post_table_definition::validate_profile_scope;

#[derive(sqlx::FromRow)]
struct TableRecord {
    id: i64,
    row_revision: i64,
    table_name: String,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    row_display_columns: Vec<String>,
    table_kind: ManagedTableKind,
    schema_id: i64,
    is_global: bool,
    owner_profile: String,
    storage: Option<serde_json::Value>,
    /// Whether naming this table by its owner and name finds this very table,
    /// so its rows can be counted without resolving it again.
    names_itself: bool,
}

#[derive(sqlx::FromRow)]
struct ScriptRecord {
    id: i64,
    table_definitions_id: i64,
    target_column: String,
    target_column_type: String,
    script: String,
    description: Option<String>,
}

pub async fn get_profile_details(
    db_pool: &PgPool,
    request: Request<GetProfileDetailsRequest>,
) -> Result<Response<GetProfileDetailsResponse>, Status> {
    let user_id = crate::auth::rbac::claims(&request)?.sub;
    let role = crate::auth::rbac::role_of(db_pool, &request).await?;
    let sees_every_table = crate::auth::rbac::enforce(
        &role,
        crate::auth::rbac::area::TABLE,
        crate::auth::rbac::MANAGE,
    )
    .map_err(|e| crate::error::internal(e.to_string()))?;
    let request = request.into_inner();
    let profile_name = validate_profile_scope(&request.profile_name)?;

    let schema = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_optional(db_pool)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to fetch profile: {}", e)))?;

    let schema_id = schema.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-e927b7623722",
            &[("v0", format!("{}", profile_name))],
        )
    })?;

    let table_records = sqlx::query_as::<_, TableRecord>(
        r#"
        SELECT definition.id, definition.row_revision, definition.table_name, definition.columns,
               definition.indexes,
               definition.row_display_columns, definition.table_kind,
               definition.schema_id, definition.is_global,
               owner_schema.name AS owner_profile,
               binding.storage,
               definition.id IS NOT DISTINCT FROM (
                   SELECT candidate.id
                   FROM active_table_definitions candidate
                   JOIN schemas candidate_schema ON candidate_schema.id = candidate.schema_id
                   WHERE candidate.canonical_table_name = definition.canonical_table_name
                     AND (candidate_schema.name = owner_schema.name OR candidate.is_global = TRUE)
                   ORDER BY candidate.is_global ASC
                   LIMIT 1
               ) AS names_itself
        FROM active_table_definitions definition
        JOIN schemas owner_schema ON owner_schema.id = definition.schema_id
        LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
        WHERE (definition.schema_id = $1
               OR ($2 <> $3 AND definition.is_global = TRUE))
        ORDER BY definition.table_name
        "#,
    )
    .bind(schema_id)
    .bind(&profile_name)
    .bind(GLOBAL_SCHEMA_NAME)
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch tables: {}", e)))?;

    // Same rule as the profile tree: a data role sees what it may read or bulk
    // transfer, and nothing else.
    let visible_ids = if sees_every_table {
        None
    } else {
        let table_ids = table_records.iter().map(|record| record.id).collect::<Vec<_>>();
        Some(crate::auth::rbac::visible_table_definitions(db_pool, &role, &table_ids).await?)
    };
    let visible_records = table_records
        .into_iter()
        .filter(|record| visible_ids.as_ref().is_none_or(|ids| ids.contains(&record.id)))
        .collect::<Vec<_>>();
    // Asking for one named profile and being able to read nothing in it is a
    // permission problem, and is reported as one. Silently returning an empty
    // profile would leave the caller guessing whether the tables are missing or
    // merely out of reach.
    if !sees_every_table && visible_records.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-e4c997cc7556",
            &[
                ("v0", format!("{}", role)),
                ("v1", format!("{}", profile_name)),
            ],
        ));
    }

    let table_records = visible_records;
    let visible_table_ids = table_records
        .iter()
        .map(|record| record.id)
        .collect::<Vec<_>>();
    let mut carry_rules_by_table = crate::table_definition::carry_rules::load(
        db_pool,
        &visible_table_ids,
        Some(&visible_table_ids),
    )
    .await?;
    let mut my_carry_rules_by_table = crate::table_definition::carry_rules::load_mine(
        db_pool,
        user_id,
        &visible_table_ids,
        Some(&visible_table_ids),
    )
    .await?;
    // A table its own name finds is counted from the metadata already loaded,
    // all in one query; any other is resolved by name as before.
    let mut own_sources = Vec::with_capacity(table_records.len());
    let mut has_data_by_table = HashMap::with_capacity(table_records.len());
    for record in &table_records {
        if record.names_itself {
            own_sources.push((
                record.id,
                crate::catalog::shared::table_source::from_metadata(
                    record.schema_id,
                    record.owner_profile.clone(),
                    record.table_name.clone(),
                    record.storage.clone(),
                )?,
            ));
            continue;
        }
        let has_data = crate::catalog::shared::table_data_state::table_has_rows(
            db_pool,
            &record.owner_profile,
            &record.table_name,
        )
        .await?;
        has_data_by_table.insert(record.id, has_data);
    }
    has_data_by_table.extend(
        crate::catalog::shared::table_data_state::sources_have_rows(db_pool, &own_sources)
            .await?,
    );

    let script_records = sqlx::query_as::<_, ScriptRecord>(
        r#"
        SELECT ts.id, ts.table_definitions_id,
               target_column.display_name AS target_column,
               ts.target_column_type, ts.script, ts.description
        FROM table_scripts ts
        JOIN active_table_definitions td ON ts.table_definitions_id = td.id
        JOIN table_definition_columns target_column
          ON target_column.table_definition_id = ts.table_definitions_id
         AND target_column.physical_name = ts.target_column
        WHERE td.id = ANY($1)
        ORDER BY ts.table_definitions_id, target_column.display_name
        "#,
    )
    .bind(&visible_table_ids)
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch scripts: {}", e)))?;

    // Scripts are kept in real column names, which mean nothing outside the
    // server, so each is put back into the aliases its columns carry now.
    let mut naming_tx = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to read column names: {}", e)))?;
    let mut scripts_by_table: HashMap<i64, Vec<ScriptInfo>> = HashMap::new();
    let mut naming_by_table: HashMap<i64, ScriptNaming> = HashMap::new();
    for rec in script_records {
        let owner_schema_id = table_records
            .iter()
            .find(|record| record.id == rec.table_definitions_id)
            .map(|record| record.schema_id)
            .ok_or_else(|| crate::error::internal("Script owner table is missing"))?;
        if !naming_by_table.contains_key(&rec.table_definitions_id) {
            let naming =
                ScriptNaming::load(&mut naming_tx, owner_schema_id, rec.table_definitions_id)
                    .await?;
            naming_by_table.insert(rec.table_definitions_id, naming);
        }
        let naming = &naming_by_table[&rec.table_definitions_id];
        let script_info = ScriptInfo {
            script_id: rec.id,
            target_column: rec.target_column,
            target_column_type: rec.target_column_type.to_string(),
            script: naming.to_alias(&rec.script)?,
            description: rec.description.unwrap_or_default(),
        };
        scripts_by_table
            .entry(rec.table_definitions_id)
            .or_default()
            .push(script_info);
    }
    naming_tx
        .rollback()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to read column names: {}", e)))?;

    let projection_rows = sqlx::query(
        r#"SELECT output.table_definition_id, output.display_name,
                  link_column.display_name AS link_name,
                  source_column.display_name AS source_name, projection.mode
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definition_columns link_column ON link_column.id = projection.link_column_id
           JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
           WHERE output.table_definition_id = ANY($1)"#,
    )
    .bind(&visible_table_ids)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load projection behavior: {error}")))?;
    let mut projections_by_table = HashMap::<i64, Vec<(String, String, String, LinkMode)>>::new();
    for projection in projection_rows {
        let table_id: i64 = projection.try_get("table_definition_id").map_err(|error| {
            crate::error::internal(format!("Invalid projection table: {error}"))
        })?;
        let output: String = projection.try_get("display_name").map_err(|error| {
            crate::error::internal(format!("Invalid projection output: {error}"))
        })?;
        let link: String = projection
            .try_get("link_name")
            .map_err(|error| crate::error::internal(format!("Invalid projection link: {error}")))?;
        let source: String = projection.try_get("source_name").map_err(|error| {
            crate::error::internal(format!("Invalid projection source: {error}"))
        })?;
        let mode = crate::table_definition::models::read_link_mode(&projection)?;
        projections_by_table
            .entry(table_id)
            .or_default()
            .push((output, link, source, mode));
    }

    let module_column_metadata = crate::capabilities::registry()
        .column_metadata_for_tables(db_pool, &visible_table_ids)
        .await?;
    // Which column was generated from which, as recorded when they were
    // created -- the only thing that still knows, now that a companion need not
    // be named after its parent.
    let generated_from_by_table =
        crate::catalog::shared::column_mapping::load_generated_from_by_table(
            db_pool,
            &visible_table_ids,
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to load generated column provenance: {error}"
            ))
        })?;
    let column_id_rows = sqlx::query(
        r#"SELECT table_definition_id, id, ordinal, physical_name, display_name, field_type,
                  hidden_from_forms
           FROM table_definition_columns
           WHERE table_definition_id = ANY($1) AND child_link_column_id IS NULL"#,
    )
    .bind(&visible_table_ids)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load column identities: {error}")))?;
    let mut column_behaviors_by_table = HashMap::<i64, HashMap<String, (i64, bool)>>::new();
    let mut column_ordinals = HashMap::<(i64, String), i32>::new();
    let mut column_public_names = HashMap::new();
    let selected_modules = crate::capabilities::for_profile(db_pool, &profile_name).await?;
    let mut column_visibility_by_table =
        HashMap::<i64, crate::capabilities::ColumnVisibility>::new();
    let table_names_by_id = table_records
        .iter()
        .map(|table| (table.id, table.table_name.as_str()))
        .collect::<HashMap<_, _>>();
    for row in column_id_rows {
        let table_id: i64 = row
            .try_get("table_definition_id")
            .map_err(|error| crate::error::internal(format!("Invalid column table: {error}")))?;
        let column_id: i64 = row
            .try_get("id")
            .map_err(|error| crate::error::internal(format!("Invalid column id: {error}")))?;
        let display_name: String = row
            .try_get("display_name")
            .map_err(|error| crate::error::internal(format!("Invalid column alias: {error}")))?;
        let hidden_from_forms: bool = row.try_get("hidden_from_forms").map_err(|error| {
            crate::error::internal(format!("Invalid column visibility: {error}"))
        })?;
        let ordinal: i32 = row
            .try_get("ordinal")
            .map_err(|error| crate::error::internal(format!("Invalid column position: {error}")))?;
        column_ordinals.insert((table_id, display_name.clone()), ordinal);
        let physical_name: String = row.try_get("physical_name").map_err(|error| {
            crate::error::internal(format!("Invalid physical column name: {error}"))
        })?;
        let field_type = crate::table_definition::models::read_field_type(&row, "field_type")
            .map_err(|error| crate::error::internal(format!("Invalid column type: {error}")))?;
        let table_name = table_names_by_id
            .get(&table_id)
            .ok_or_else(|| crate::error::internal("Column owner table is missing"))?;
        if !selected_modules.column_visible(&crate::capabilities::ColumnPresentationContext {
            table_name,
            physical_name: &physical_name,
            public_name: &display_name,
            logical_type: Some(&field_type),
        })? {
            column_visibility_by_table
                .entry(table_id)
                .or_default()
                .hide(&display_name);
        }
        column_public_names.insert((table_id, physical_name), display_name.clone());
        column_behaviors_by_table
            .entry(table_id)
            .or_default()
            .insert(display_name, (column_id, hidden_from_forms));
    }
    let option_vocabulary_rows = sqlx::query(
        r#"SELECT column_definition.id AS column_id, column_definition.field_type,
                  column_definition.physical_name, validation.config
           FROM table_definition_columns column_definition
           LEFT JOIN table_validation_rules validation
             ON validation.table_def_id = column_definition.table_definition_id
            AND validation.data_key = column_definition.physical_name
           WHERE column_definition.table_definition_id = ANY($1)
             AND column_definition.child_link_column_id IS NULL"#,
    )
    .bind(&visible_table_ids)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load option vocabularies: {error}"))
    })?;
    let mut option_values_by_column = HashMap::<i64, Vec<String>>::new();
    for row in option_vocabulary_rows {
        let column_id: i64 = row
            .try_get("column_id")
            .map_err(|error| crate::error::internal(format!("Invalid option column: {error}")))?;
        let field_type = crate::table_definition::models::read_field_type(&row, "field_type")
            .map_err(|error| {
                crate::error::internal(format!("Invalid option field type: {error}"))
            })?;
        let physical_name: String = row
            .try_get("physical_name")
            .map_err(|error| crate::error::internal(format!("Invalid option data key: {error}")))?;
        let config: Option<serde_json::Value> = row.try_get("config").map_err(|error| {
            crate::error::internal(format!("Invalid option validation: {error}"))
        })?;
        if let Some(vocabulary) = crate::catalog::shared::option_aliases::option_vocabulary(
            &field_type,
            &physical_name,
            config,
        )? {
            option_values_by_column.insert(column_id, vocabulary.values);
        }
    }
    let option_alias_rows = sqlx::query(
        r#"SELECT alias.column_id, alias.canonical_value, alias.display_alias
           FROM column_option_value_aliases alias
           JOIN table_definition_columns column_definition ON column_definition.id = alias.column_id
           WHERE column_definition.table_definition_id = ANY($1)
           ORDER BY alias.column_id, alias.canonical_value"#,
    )
    .bind(&visible_table_ids)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load option aliases: {error}")))?;
    let mut option_alias_overrides_by_column = HashMap::<i64, HashMap<String, String>>::new();
    for row in option_alias_rows {
        let column_id: i64 = row.try_get("column_id").map_err(|error| {
            crate::error::internal(format!("Invalid option alias column: {error}"))
        })?;
        let value: String = row.try_get("canonical_value").map_err(|error| {
            crate::error::internal(format!("Invalid option alias value: {error}"))
        })?;
        let alias: String = row.try_get("display_alias").map_err(|error| {
            crate::error::internal(format!("Invalid option alias label: {error}"))
        })?;
        option_alias_overrides_by_column
            .entry(column_id)
            .or_default()
            .insert(value, alias);
    }
    let mut module_semantics_by_table =
        HashMap::<i64, HashMap<String, crate::table_definition::models::ColumnSemantics>>::new();
    for (identity, semantics) in module_column_metadata {
        if let Some(public_name) = column_public_names.get(&identity) {
            module_semantics_by_table
                .entry(identity.0)
                .or_default()
                .insert(public_name.clone(), semantics);
        }
    }

    // The stored column JSON never carries a conversion: it lives in its own table.
    let conversion_rows = sqlx::query_as::<_, (i64, String, String, Option<String>, String)>(
        "SELECT amount.table_definition_id, amount.display_name, converted.display_name,
                converted.currency, date_column.display_name
         FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         JOIN table_definition_columns converted ON converted.id = conversion.converted_column_id
         JOIN table_definition_columns date_column ON date_column.id = conversion.date_column_id
         WHERE amount.table_definition_id = ANY($1)",
    )
    .bind(&visible_table_ids)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load conversions: {error}")))?;
    let mut conversions_by_column = HashMap::new();
    for (table_id, amount, converted, target, date_column) in conversion_rows {
        conversions_by_column.insert(
            (table_id, amount),
            common::proto::komp_ac::table_definition::ConversionDefinition {
                column: converted,
                target_currency: target.unwrap_or_default(),
                date_column,
            },
        );
    }

    let rate_companion_rows = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT table_definition_id, display_name, generated_role
         FROM table_definition_columns
         WHERE table_definition_id = ANY($1)
           AND generated_role IN ('converted', 'conversion', 'rate_mode', 'rate_date', 'rate')",
    )
    .bind(&visible_table_ids)
    .fetch_all(db_pool)
    .await
    .map_err(crate::error::internal)?;
    let mut rate_companions_by_table = HashMap::<i64, Vec<(String, String)>>::new();
    for (table_id, name, role) in rate_companion_rows {
        rate_companions_by_table
            .entry(table_id)
            .or_default()
            .push((name, role));
    }

    // Like a conversion, a ledger posting lives in its own table.
    let postings_by_column =
        crate::ledgers::posting::details(db_pool, &visible_table_ids).await?;

    let requirements_by_table = crate::table_script::derived::display_requirements(db_pool, &visible_table_ids).await?;

    // A child reference column is shown only beside a child the caller sees.
    let mut child_references_by_table =
        HashMap::<i64, Vec<crate::table_definition::child_references::ChildReferenceColumn>>::new();
    for reference in
        crate::table_definition::child_references::load_in_scope(db_pool, &visible_table_ids, schema_id)
            .await?
    {
        if visible_table_ids.contains(&reference.child_table_id) {
            child_references_by_table
                .entry(reference.parent_table_id)
                .or_default()
                .push(reference);
        }
    }

    let tables = table_records
        .into_iter()
        .map(|rec| -> Result<TableDetail, Status> {
            let table_name = rec.table_name;
            let mut columns: Vec<crate::table_definition::models::ColumnDeclaration> =
                serde_json::from_value(rec.columns).map_err(|e| {
                    crate::error::internal(format!(
                        "Failed to parse columns for table '{}': {}",
                        table_name, e
                    ))
                })?;
            for column in &mut columns {
                column.conversion = conversions_by_column
                    .get(&(rec.id, column.name.clone()))
                    .cloned();
                column.ledger_postings = postings_by_column
                    .get(&(rec.id, column.name.clone()))
                    .cloned()
                    .unwrap_or_default();
            }
            let generated_from = generated_from_by_table.get(&rec.id);
            let stored_behaviors = column_behaviors_by_table.get(&rec.id);
            let mut column_semantics_by_name = columns
                .iter()
                .map(|column| {
                    let semantics = column_semantics(
                        &column.field_type,
                        generated_from
                            .and_then(|parents| parents.get(&column.name))
                            .map(String::as_str),
                    );
                    (column.name.clone(), semantics)
                })
                .collect::<HashMap<_, _>>();
            for (name, role) in rate_companions_by_table.remove(&rec.id).unwrap_or_default() {
                if let Some(semantics) = column_semantics_by_name.get_mut(&name) {
                    semantics.generated = true;
                    semantics.read_only = matches!(role.as_str(), "converted" | "conversion");
                }
            }
            for (column_name, metadata) in module_semantics_by_table
                .remove(&rec.id)
                .unwrap_or_default()
            {
                if let Some(semantics) = column_semantics_by_name.get_mut(&column_name) {
                    *semantics = metadata;
                }
            }
            for (output, link, source, mode) in projections_by_table.remove(&rec.id).unwrap_or_default() {
                if let Some(column) = columns.iter_mut().find(|column| column.name == output) {
                    column.linked_value = Some(LinkedValueDefinition {
                        link_column: link.clone(),
                        source_column: source.clone(),
                        mode: mode as i32,
                    });
                }
                if let Some(semantics) = column_semantics_by_name.get_mut(&output) {
                    semantics.generated = false;
                    semantics.read_only = true;
                    if semantics.generated_from.is_empty() {
                        semantics.generated_from = format!("{link}.{source}");
                    }
                    semantics.renameable = true;
                }
            }
            // A user-maintained system table is filled in by the profile itself, so its
            // columns stay writable even though its structure is backend-owned.
            let storage =
                rec.storage
                    .map(
                        serde_json::from_value::<
                            crate::catalog::module_tables::table_spec::StorageSpec,
                        >,
                    )
                    .transpose()
                    .map_err(crate::error::internal)?;
            let features = CatalogFeatures::new(rec.table_kind, &table_name, storage.as_ref());
            if !features
                .supports(common::proto::komp_ac::table_definition::CatalogFeature::WriteRows)
            {
                for semantics in column_semantics_by_name.values_mut() {
                    semantics.read_only = true;
                }
            }

            let mut column_behaviors = column_semantics_by_name
                .into_iter()
                .map(|(column_name, semantics)| {
                    let (column_id, hidden_from_forms) = stored_behaviors
                        .and_then(|behaviors| behaviors.get(&column_name))
                        .copied()
                        .filter(|(column_id, _)| *column_id > 0)
                        .ok_or_else(|| {
                            crate::error::internal(format!(
                                "Column identity for '{}.{}' is missing",
                                table_name, column_name
                            ))
                        })?;
                    Ok((
                        column_name.clone(),
                        ColumnBehavior {
                            required_by: requirements_by_table.get(&rec.id).and_then(|requirements| requirements.get(&column_name)).cloned().unwrap_or_default(),
                            generated: semantics.generated,
                            read_only: semantics.read_only,
                            generated_from: semantics.generated_from,
                            renameable: semantics.renameable,
                            column_id,
                            hidden_from_forms,
                            company_source_options: if columns.iter().any(|column|
                                column.name == column_name && column.field_type == common::field_type::FieldType::CompanySource)
                            {
                                crate::modules::company_directory::source_options(
                                    option_alias_overrides_by_column.get(&column_id),
                                )
                            } else {
                                Vec::new()
                            },
                            option_value_aliases: option_values_by_column
                                .remove(&column_id)
                                .map(|values| {
                                    crate::catalog::shared::option_aliases::public_aliases(
                                        &values,
                                        &option_alias_overrides_by_column
                                            .remove(&column_id)
                                            .unwrap_or_default(),
                                    )
                                })
                                .unwrap_or_default(),
                        },
                    ))
                })
                .collect::<Result<HashMap<_, _>, Status>>()?;

            let mut scripts = scripts_by_table.remove(&rec.id).unwrap_or_default();
            let mut indexes: Vec<String> =
                serde_json::from_value(rec.indexes).map_err(|error| {
                    crate::error::internal(format!("Failed to parse table indexes: {error}"))
                })?;

            let visibility = column_visibility_by_table
                .remove(&rec.id)
                .unwrap_or_default();
            columns.retain(|column| visibility.is_visible(&column.name));
            column_behaviors.retain(|name, _| visibility.is_visible(name));
            scripts.retain(|script| visibility.is_visible(&script.target_column));
            indexes.retain(|name| visibility.is_visible(name));
            let row_display_columns = rec
                .row_display_columns
                .into_iter()
                .filter(|name| visibility.is_visible(name))
                .collect();
            // The table's own columns and its child reference columns, in the
            // order the table presents them.
            let mut ordered_columns = columns
                .iter()
                .map(|column| {
                    let ordinal = column_ordinals
                        .get(&(rec.id, column.name.clone()))
                        .copied()
                        .unwrap_or(i32::MAX);
                    ((false, ordinal), column.to_request())
                })
                .collect::<Vec<_>>();
            for reference in child_references_by_table.remove(&rec.id).unwrap_or_default() {
                let semantics = column_semantics(&common::field_type::FieldType::ChildReference, None);
                column_behaviors.insert(
                    reference.display_name.clone(),
                    ColumnBehavior {
                        generated: semantics.generated,
                        read_only: semantics.read_only,
                        generated_from: semantics.generated_from,
                        renameable: semantics.renameable,
                        column_id: reference.column_id,
                        hidden_from_forms: reference.hidden_from_forms,
                        ..Default::default()
                    },
                );
                let mut definition = crate::table_definition::models::ColumnDeclaration::new(
                    reference.display_name.clone(),
                    common::field_type::FieldType::ChildReference,
                )
                .to_request();
                definition.child_reference = Some(reference.definition(&profile_name));
                ordered_columns.push((reference.order_key(), definition));
            }
            ordered_columns.sort_by_key(|(key, _)| *key);
            Ok(TableDetail {
                name: table_name,
                id: rec.id,
                row_version: rec.row_revision,
                columns: ordered_columns.into_iter().map(|(_, column)| column).collect(),
                scripts,
                row_display_columns,
                column_behaviors,
                table_kind: common::proto::komp_ac::table_definition::ManagedTableKind::from(
                    rec.table_kind,
                )
                .into(),
                global: rec.is_global,
                catalog_features: features.public_features(),
                profile_name: rec.owner_profile,
                has_data: has_data_by_table.get(&rec.id).copied().unwrap_or(false),
                indexes,
                carry_rules: Some((&CarryRules {
                    defaults: carry_rules_by_table.remove(&rec.id).unwrap_or_default(),
                    mine: my_carry_rules_by_table.remove(&rec.id),
                }).into()),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(Response::new(GetProfileDetailsResponse {
        profile_name,
        tables,
    }))
}
