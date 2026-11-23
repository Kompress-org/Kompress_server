use crate::table_definition::managed_table::ManagedTableKind;
// src/table_structure/handlers/table_structure.rs
use crate::catalog::shared::column_mapping::{
    load_table_column_mappings_by_table, physical_to_display_map,
};
use crate::catalog::shared::features::CatalogFeatures;
use crate::table_definition::models::column_semantics;
use crate::table_definition::models::ColumnDeclaration;
use common::field_type::FieldType;
use common::proto::komp_ac::common::{CellKind, CurrencyFill};
use common::proto::komp_ac::table_structure::{
    GetTableStructureRequest, GetTableStructureResponse, TableColumn, TableStructureResponse,
};
use common::system_column::{is_internal_column, is_system_column};
use sqlx::PgPool;
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use tonic::Status;

#[derive(sqlx::FromRow, Debug)]
struct DbColumnInfo {
    table_name: String,
    column_name: String,
    formatted_data_type: String,
    is_nullable: bool,
    is_primary_key: bool,
}

/// A column's per-row currency relationship, as a client is told it.
#[derive(Clone, Default)]
struct ColumnRowCurrency {
    currency_column: String,
    currency_fill: i32,
    currency_source_link: String,
}

fn column_row_currency(
    mapping: &crate::catalog::shared::column_mapping::TableColumnMapping,
    display_names: &HashMap<String, String>,
) -> ColumnRowCurrency {
    use common::row_currency::RowCurrency;
    let display = |physical: &str| {
        display_names
            .get(physical)
            .cloned()
            .unwrap_or_else(|| physical.to_string())
    };
    match &mapping.row_currency {
        RowCurrency::None => ColumnRowCurrency::default(),
        RowCurrency::Amount { currency_column } => ColumnRowCurrency {
            currency_column: display(currency_column),
            ..Default::default()
        },
        // No column holds this currency: the amount names the field each row
        // carries it under, and the link it is read through.
        RowCurrency::SourceAmount { field, source } => ColumnRowCurrency {
            currency_column: field.clone(),
            currency_fill: CurrencyFill::LockedToSource as i32,
            currency_source_link: display(&source.link_column),
        },
        RowCurrency::Currency { fill } => ColumnRowCurrency {
            currency_column: String::new(),
            currency_fill: fill.to_proto() as i32,
            currency_source_link: fill
                .source()
                .map(|source| display(&source.link_column))
                .unwrap_or_default(),
        },
    }
}

fn is_valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-'))
        && value
            .chars()
            .next()
            .is_some_and(|ch| ch.is_ascii_alphanumeric())
        && value
            .chars()
            .last()
            .is_some_and(|ch| ch.is_ascii_alphanumeric())
}

fn validate_table_names(table_names: &[String]) -> Result<(), Status> {
    if table_names.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-c2ea18da1cfa",
        ));
    }

    let mut seen = HashSet::new();

    for table_name in table_names {
        if !is_valid_identifier(table_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-bb0af3b23979",
                &[("v0", format!("{}", table_name))],
            ));
        }

        if !seen.insert(common::alias::canonical_table_name(table_name)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f77ce87afe79",
                &[("v0", format!("{}", table_name))],
            ));
        }
    }

    Ok(())
}

pub async fn get_table_structure(
    db_pool: &PgPool,
    request: GetTableStructureRequest,
) -> Result<GetTableStructureResponse, Status> {
    get_table_structure_seen_by(db_pool, request, None).await
}

/// The structure as `role` sees it: a child reference column is listed only
/// when the role may see its child table. `None` sees every table.
pub async fn get_table_structure_seen_by(
    db_pool: &PgPool,
    request: GetTableStructureRequest,
    role: Option<&str>,
) -> Result<GetTableStructureResponse, Status> {
    let profile_name = request.profile_name;
    let requested_table_names = request.table_names;
    validate_table_names(&requested_table_names)?;

    let schema_id =
        crate::catalog::shared::table_resolution::require_data_scope(db_pool, &profile_name)
            .await?;

    let requested_canonical_names = requested_table_names
        .iter()
        .map(|name| common::alias::canonical_table_name(name))
        .collect::<Vec<_>>();
    // A profile table shadows a global one with the same canonical name.
    let mapping_rows = sqlx::query(
        r#"SELECT DISTINCT ON (definition.canonical_table_name)
                  definition.id, definition.canonical_table_name, definition.table_name,
                  definition.columns, definition.table_kind, schema_meta.name AS schema_name
           FROM table_definitions definition
           JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
           WHERE (definition.schema_id = $1 OR definition.is_global = TRUE)
             AND definition.deleted = FALSE
             AND definition.canonical_table_name = ANY($2)
           ORDER BY definition.canonical_table_name, definition.is_global ASC"#,
    )
    .bind(schema_id)
    .bind(&requested_canonical_names)
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to query table_definitions: {}", e)))?;
    let found_table_names = mapping_rows
        .iter()
        .map(|row| -> Result<(String, (String, String)), sqlx::Error> {
            Ok((
                row.try_get("canonical_table_name")?,
                (row.try_get("schema_name")?, row.try_get("table_name")?),
            ))
        })
        .collect::<Result<HashMap<_, _>, _>>()
        .map_err(|e| crate::error::internal(format!("Failed to query table_definitions: {}", e)))?;

    let missing_tables = requested_table_names
        .iter()
        .filter(|table_name| {
            !found_table_names.contains_key(&common::alias::canonical_table_name(table_name))
        })
        .cloned()
        .collect::<Vec<_>>();

    if !missing_tables.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-7f3f3c7acbcf",
            &[
                ("v0", format!("{}", missing_tables.join(", "))),
                ("v1", format!("{}", profile_name)),
            ],
        ));
    }
    let resolved_schemas = requested_canonical_names
        .iter()
        .map(|name| found_table_names[name].0.clone())
        .collect::<Vec<_>>();
    let table_names = requested_canonical_names
        .iter()
        .map(|name| found_table_names[name].1.clone())
        .collect::<Vec<_>>();

    // Which column was generated from which, as recorded when they were
    // created. A companion's name need not contain its parent's any more, so
    // this is the only thing that knows.
    let table_definition_ids = mapping_rows
        .iter()
        .filter_map(|row| row.try_get::<i64, _>("id").ok())
        .collect::<Vec<_>>();
    let generated_from_by_table =
        crate::catalog::shared::column_mapping::load_generated_from_by_table(
            db_pool,
            &table_definition_ids,
        )
        .await
        .map_err(|e| {
            crate::error::internal(format!("Failed to load generated column provenance: {e}"))
        })?;
    let mut storage_by_table =
        crate::catalog::shared::table_source::load_storage_by_table(db_pool, &table_definition_ids)
            .await?;
    let mut projections_by_table = HashMap::<i64, Vec<sqlx::postgres::PgRow>>::new();
    for projection in sqlx::query(
        r#"SELECT output.table_definition_id, output.display_name, output.physical_name, output.field_type,
                  link_column.display_name AS link_name, source_column.display_name AS source_name
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definition_columns link_column ON link_column.id = projection.link_column_id
           JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
           WHERE output.table_definition_id = ANY($1)"#,
    )
    .bind(&table_definition_ids)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load projection behavior: {error}")))?
    {
        let table_definition_id: i64 = projection.try_get("table_definition_id").map_err(|error| {
            crate::error::internal(format!("Failed to load projection behavior: {error}"))
        })?;
        projections_by_table.entry(table_definition_id).or_default().push(projection);
    }
    let mut metadata_by_table = crate::capabilities::registry()
        .column_metadata_for_tables(db_pool, &table_definition_ids)
        .await?;
    let mut mappings_by_table =
        load_table_column_mappings_by_table(db_pool, &table_definition_ids)
            .await
            .map_err(|e| {
                crate::error::internal(format!("Failed to load column mappings: {}", e))
            })?;

    let mut virtual_columns = Vec::new();
    let mut display_names_by_table = HashMap::<String, HashMap<String, String>>::new();
    let mut row_currency_by_table = HashMap::<String, HashMap<String, ColumnRowCurrency>>::new();
    let mut roles_by_table = HashMap::new();
    let mut link_modes_by_table = HashMap::<String, HashMap<String, common::proto::komp_ac::table_definition::LinkMode>>::new();
    let mut column_ids_by_table = HashMap::<String, HashMap<String, i64>>::new();
    let mut column_order_by_table = HashMap::<String, HashMap<String, (bool, i32)>>::new();
    let mut table_names_by_id = HashMap::<i64, String>::new();
    let mut quantity_ledger_by_table = HashMap::<String, HashMap<String, bool>>::new();
    let mut ledger_backed_by_table = HashMap::<String, HashMap<String, bool>>::new();
    let mut logical_types_by_table = HashMap::<String, HashMap<String, FieldType>>::new();
    let mut currencies_by_table = HashMap::<String, HashMap<String, String>>::new();
    let mut text_inputs_by_table = HashMap::<String, HashSet<String>>::new();
    let mut behavior_by_table = HashMap::new();
    let mut system_tables = HashSet::new();
    let mut declared_storage = HashMap::new();
    for row in mapping_rows {
        let table_definition_id: i64 = row
            .try_get("id")
            .map_err(|e| crate::error::internal(format!("Failed to read table id: {}", e)))?;
        let table_name: String = row
            .try_get("table_name")
            .map_err(|e| crate::error::internal(format!("Failed to read table name: {}", e)))?;
        table_names_by_id.insert(table_definition_id, table_name.clone());
        if let Some(storage) = storage_by_table.remove(&table_definition_id) {
            declared_storage.insert(table_name.clone(), storage);
        }
        let table_kind: ManagedTableKind = row
            .try_get("table_kind")
            .map_err(|e| crate::error::internal(format!("Failed to read table kind: {}", e)))?;
        // Only backend-owned system tables read as read-only. A user-maintained one is
        // written through this very API.
        if !CatalogFeatures::new(table_kind, &table_name, declared_storage.get(&table_name))
            .supports(common::proto::komp_ac::table_definition::CatalogFeature::WriteRows)
        {
            system_tables.insert(table_name.clone());
        }
        let stored_columns: Vec<ColumnDeclaration> =
            serde_json::from_value(row.try_get("columns").map_err(|e| {
                crate::error::internal(format!("Failed to read column metadata: {}", e))
            })?)
            .map_err(|e| {
                crate::error::internal(format!("Failed to parse column metadata: {}", e))
            })?;
        link_modes_by_table.insert(table_name.clone(), stored_columns.iter().map(|column| (column.name.clone(), column.link_mode)).collect());
        quantity_ledger_by_table.insert(
            table_name.clone(),
            stored_columns
                .iter()
                .map(|column| (column.name.clone(), column.quantity_ledger))
                .collect(),
        );
        ledger_backed_by_table.insert(
            table_name.clone(),
            stored_columns
                .iter()
                .map(|column| {
                    (
                        column.name.clone(),
                        crate::table_definition::models::is_ledger_backed(column),
                    )
                })
                .collect(),
        );
        logical_types_by_table.insert(
            table_name.clone(),
            stored_columns
                .iter()
                .map(|column| (column.name.clone(), column.field_type.clone()))
                .collect(),
        );
        currencies_by_table.insert(
            table_name.clone(),
            stored_columns
                .iter()
                .filter(|column| column.field_type.is_money())
                .map(|column| (column.name.clone(), column.currency.clone()))
                .collect(),
        );
        let bindings = crate::capabilities::registry()
            .load_value_bindings(db_pool, table_definition_id)
            .await?;
        text_inputs_by_table.insert(
            table_name.clone(),
            bindings.import_bindings().iter()
                .map(|binding| binding.physical_name.to_string())
                .collect(),
        );
        let generated_from = generated_from_by_table.get(&table_definition_id);
        let mut behaviors = stored_columns
            .iter()
            .map(|column| {
                (
                    column.name.clone(),
                    column_semantics(
                        &column.field_type,
                        generated_from
                            .and_then(|parents| parents.get(&column.name))
                            .map(String::as_str),
                    ),
                )
            })
            .collect::<HashMap<_, _>>();
        let projection_rows = projections_by_table
            .remove(&table_definition_id)
            .unwrap_or_default();
        for projection in projection_rows {
            if !declared_storage.contains_key(&table_name) {
                let field_type = crate::table_definition::models::read_field_type(&projection, "field_type")
                    .map_err(crate::error::internal)?;
                virtual_columns.push(DbColumnInfo {
                    table_name: table_name.clone(),
                    column_name: projection.try_get("physical_name").map_err(crate::error::internal)?,
                    formatted_data_type: crate::table_definition::models::field_type_sql(&field_type)
                        .ok_or_else(|| crate::error::internal("Linked value has no scalar SQL type"))?,
                    is_nullable: true,
                    is_primary_key: false,
                });
            }
            let output: String = projection.try_get("display_name").map_err(|error| {
                crate::error::internal(format!("Invalid projection output: {error}"))
            })?;
            let link: String = projection.try_get("link_name").map_err(|error| {
                crate::error::internal(format!("Invalid projection link: {error}"))
            })?;
            let source: String = projection.try_get("source_name").map_err(|error| {
                crate::error::internal(format!("Invalid projection source: {error}"))
            })?;
            if let Some(behavior) = behaviors.get_mut(&output) {
                behavior.generated = false;
                behavior.read_only = true;
                if behavior.generated_from.is_empty() {
                    behavior.generated_from = format!("{link}.{source}");
                }
                behavior.renameable = true;
            }
        }
        let mappings = mappings_by_table
            .remove(&table_definition_id)
            .unwrap_or_default();
        for mapping in &mappings {
            if matches!(mapping.generated_role.as_deref(), Some("rate_mode" | "rate_date" | "rate")) {
                if let Some(behavior) = behaviors.get_mut(&mapping.display_name) {
                    behavior.generated = true;
                    behavior.read_only = false;
                }
            }
        }
        // The server fills a converted money column's generated columns on save.
        for mapping in &mappings {
            let generated_by_conversion = matches!(
                mapping.generated_role.as_deref(),
                Some(crate::table_definition::models::companion_role::CONVERTED)
                    | Some(crate::table_definition::models::companion_role::CONVERSION)
            );
            if generated_by_conversion
                && let Some(behavior) = behaviors.get_mut(&mapping.display_name)
            {
                behavior.generated = true;
                behavior.read_only = true;
            }
        }
        if mappings.is_empty() && !stored_columns.is_empty() {
            return Err(crate::error::internal(sqlx::Error::RowNotFound));
        }
        for mapping in &mappings {
            if let Some(semantics) =
                metadata_by_table.remove(&(table_definition_id, mapping.physical_name.clone()))
            {
                if let Some(behavior) = behaviors.get_mut(&mapping.display_name) {
                    *behavior = semantics;
                }
            }
        }
        behavior_by_table.insert(table_name.clone(), behaviors);
        roles_by_table.insert(table_name.clone(), mappings.iter().map(|mapping| {
            (mapping.display_name.clone(), mapping.generated_role.clone())
        }).collect::<HashMap<_, _>>());
        column_ids_by_table.insert(
            table_name.clone(),
            mappings
                .iter()
                .map(|mapping| (mapping.display_name.clone(), mapping.id))
                .collect(),
        );
        column_order_by_table.insert(
            table_name.clone(),
            mappings
                .iter()
                .map(|mapping| (mapping.display_name.clone(), (false, mapping.ordinal)))
                .collect(),
        );
        let display_names = physical_to_display_map(&mappings);
        row_currency_by_table.insert(
            table_name.clone(),
            mappings
                .iter()
                .map(|mapping| {
                    (mapping.display_name.clone(), column_row_currency(mapping, &display_names))
                })
                .collect(),
        );
        display_names_by_table.insert(table_name, display_names);
    }

    // Read pg_catalog directly: information_schema.columns and its key views
    // are slow. A type modifier of -1 means none; otherwise varchar/bpchar
    // store length + 4 and numeric stores ((precision << 16) | scale) + 4.
    let query_str = r#"
        SELECT
            c.relname::TEXT AS table_name,
            a.attname::TEXT AS column_name,
            CASE
                WHEN t.typname = 'varchar' AND a.atttypmod <> -1 THEN
                    'VARCHAR(' || (a.atttypmod - 4) || ')'
                WHEN t.typname = 'bpchar' AND a.atttypmod <> -1 THEN
                    'CHAR(' || (a.atttypmod - 4) || ')'
                WHEN t.typname = 'numeric' AND a.atttypmod <> -1 THEN
                    'NUMERIC(' || (((a.atttypmod - 4) >> 16) & 65535) || ',' || ((a.atttypmod - 4) & 65535) || ')'
                WHEN STARTS_WITH(t.typname, '_') THEN
                    UPPER(SUBSTRING(t.typname FROM 2)) || '[]'
                ELSE
                    UPPER(t.typname)
            END AS formatted_data_type,
            NOT a.attnotnull AS is_nullable,
            EXISTS (
                SELECT 1 FROM pg_constraint pk
                WHERE pk.conrelid = c.oid AND pk.contype = 'p' AND a.attnum = ANY(pk.conkey)
            ) AS is_primary_key
        FROM
            pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_type t ON t.oid = a.atttypid
            JOIN UNNEST($1::TEXT[], $2::TEXT[]) AS requested(schema_name, table_name)
              ON requested.schema_name = n.nspname AND requested.table_name = c.relname
        WHERE
            c.relkind IN ('r', 'v', 'f', 'p')
            AND a.attnum > 0
            AND NOT a.attisdropped
            AND NOT EXISTS (
                SELECT 1
                FROM table_definition_links internal_link
                JOIN table_definitions source_definition
                  ON source_definition.id = internal_link.source_table_id
                JOIN schemas source_schema
                  ON source_schema.id = source_definition.schema_id
                WHERE source_schema.name = n.nspname
                  AND source_definition.table_name = c.relname
                  AND internal_link.version_column_name = a.attname
            )
        ORDER BY
            c.relname,
            a.attnum;
    "#;

    let mut db_columns = sqlx::query_as::<_, DbColumnInfo>(query_str)
        .bind(&resolved_schemas)
        .bind(&table_names)
        .fetch_all(db_pool)
        .await
        .map_err(|e| {
            crate::error::internal(format!(
                "Failed to query column information for profile '{}' tables [{}]: {}",
                profile_name,
                table_names.join(", "),
                e
            ))
        })?;

    db_columns.retain(|column| !declared_storage.contains_key(&column.table_name));
    db_columns.extend(virtual_columns);
    for (table_name, storage) in &declared_storage {
        for (name, kind, nullable) in [
            ("id", "INT8", false),
            ("deleted", "BOOL", false),
            ("row_revision", "INT8", false),
            ("created_at", "TIMESTAMPTZ", true),
        ] {
            db_columns.push(DbColumnInfo {
                table_name: table_name.clone(),
                column_name: name.into(),
                formatted_data_type: kind.into(),
                is_nullable: nullable,
                is_primary_key: name == "id",
            });
        }
        db_columns.extend(storage.columns.iter().map(|column| DbColumnInfo {
            table_name: table_name.clone(),
            column_name: column.physical_name.clone(),
            formatted_data_type: column.column_type.postgres_type().to_ascii_uppercase(),
            is_nullable: !column.not_null,
            is_primary_key: false,
        }));
    }
    let selected_modules = crate::capabilities::for_profile(db_pool, &profile_name).await?;
    let mut columns_by_table = HashMap::<String, Vec<TableColumn>>::new();
    for db_col in db_columns {
        if is_internal_column(&db_col.column_name) {
            continue;
        }
        let table_name = db_col.table_name.clone();
        let mapped_display_name = display_names_by_table
            .get(&table_name)
            .and_then(|mappings| mappings.get(&db_col.column_name))
            .cloned();
        let display_name = match mapped_display_name {
            Some(display_name) => display_name,
            None if is_system_column(&db_col.column_name) => db_col.column_name.clone(),
            None => {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-224291818713",
                    &[("v0", format!("{}", table_name))],
                ));
            }
        };
        let behavior = behavior_by_table
            .get(&table_name)
            .and_then(|columns| columns.get(&display_name));
        let column_id = column_ids_by_table
            .get(&table_name)
            .and_then(|columns| columns.get(&display_name))
            .copied()
            .unwrap_or_default();
        let quantity_ledger = quantity_ledger_by_table
            .get(&table_name)
            .and_then(|columns| columns.get(&display_name))
            .copied()
            .unwrap_or(false);
        let ledger_backed = ledger_backed_by_table
            .get(&table_name)
            .and_then(|columns| columns.get(&display_name))
            .copied()
            .unwrap_or(false);
        let presentation = crate::capabilities::registry().column_presentation(
            &crate::capabilities::ColumnPresentationContext {
                table_name: &table_name,
                physical_name: &db_col.column_name,
                public_name: &display_name,
                logical_type: logical_types_by_table
                    .get(&table_name)
                    .and_then(|columns| columns.get(&display_name)),
            },
        )?;
        if !selected_modules.column_visible(&crate::capabilities::ColumnPresentationContext {
            table_name: &table_name,
            physical_name: &db_col.column_name,
            public_name: &display_name,
            logical_type: logical_types_by_table
                .get(&table_name)
                .and_then(|columns| columns.get(&display_name)),
        })? {
            continue;
        }
        let row_currency = row_currency_by_table
            .get(&table_name)
            .and_then(|columns| columns.get(&display_name))
            .cloned()
            .unwrap_or_default();
        let read_only = system_tables.contains(&table_name)
            || presentation.read_only
            || ledger_backed
            || behavior.is_some_and(|behavior| behavior.read_only);
        let data_type = presentation
            .data_type
            .unwrap_or(&db_col.formatted_data_type)
            .to_string();
        let logical_type = logical_types_by_table
            .get(&table_name)
            .and_then(|columns| columns.get(&display_name))
            .cloned()
            .or_else(|| (db_col.column_name == "deleted").then_some(FieldType::Boolean));
        let writable = !read_only && !db_col.is_primary_key
            && (!is_system_column(&db_col.column_name) || db_col.column_name == "deleted");
        // Read-only columns keep their type too: imports verify projected values against it.
        let field_type = logical_type.as_ref().map(ToString::to_string).unwrap_or_default();
        let currency = currencies_by_table.get(&table_name)
            .and_then(|columns| columns.get(&display_name))
            .cloned()
            .unwrap_or_default();
        let cell_kind = if text_inputs_by_table.get(&table_name).is_some_and(|columns| columns.contains(&db_col.column_name)) {
            CellKind::Text
        } else {
            match logical_type.as_ref().and_then(crate::catalog::shared::cell::cell_kind) {
                Some(kind) => kind,
                None if writable => {
                    return Err(crate::error::internal(format!("Missing input type for {table_name}.{display_name}")));
                }
                None => CellKind::Unspecified,
            }
        };
        columns_by_table
            .entry(table_name.clone())
            .or_default()
            .push(TableColumn {
                link_mode: link_modes_by_table.get(&table_name).and_then(|columns| columns.get(&display_name)).copied().unwrap_or_default() as i32,
                column_id,
                field_type,
                currency,
                cell_kind: cell_kind as i32,
                name: display_name.clone(),
                data_type,
                is_nullable: db_col.is_nullable,
                is_primary_key: db_col.is_primary_key,
                quantity_ledger,
                generated: behavior.is_some_and(|behavior| behavior.generated),
                read_only,
                generated_role: roles_by_table.get(&table_name)
                    .and_then(|roles| roles.get(&display_name))
                    .and_then(|role| role.as_deref())
                    .and_then(|role| common::proto::komp_ac::table_structure::CompanionRole::from_str_name(
                        &format!("COMPANION_ROLE_{}", role.to_ascii_uppercase())))
                    .unwrap_or(common::proto::komp_ac::table_structure::CompanionRole::Unspecified) as i32,
                generated_from: behavior
                    .map(|behavior| behavior.generated_from.clone())
                    .unwrap_or_default(),
                renameable: behavior.is_some_and(|behavior| behavior.renameable),
                currency_column: row_currency.currency_column,
                currency_fill: row_currency.currency_fill,
                currency_source_link: row_currency.currency_source_link,
                child_reference: None,
            });
    }

    // Child reference columns have no PostgreSQL column: they come from the
    // catalog, beside the children the caller may see.
    let semantics = column_semantics(&FieldType::ChildReference, None);
    for reference in crate::table_definition::child_references::load_in_scope(
        db_pool,
        &table_definition_ids,
        schema_id,
    )
    .await?
    {
        if let Some(role) = role
            && !crate::auth::rbac::may_see_table_definition(db_pool, role, reference.child_table_id)
                .await?
        {
            continue;
        }
        let Some(table_name) = table_names_by_id.get(&reference.parent_table_id) else {
            continue;
        };
        column_order_by_table
            .entry(table_name.clone())
            .or_default()
            .insert(reference.display_name.clone(), reference.order_key());
        columns_by_table
            .entry(table_name.clone())
            .or_default()
            .push(TableColumn {
                name: reference.display_name.clone(),
                data_type: "BIGINT".to_string(),
                is_nullable: true,
                generated: semantics.generated,
                read_only: semantics.read_only,
                generated_from: semantics.generated_from.clone(),
                renameable: semantics.renameable,
                column_id: reference.column_id,
                field_type: FieldType::ChildReference.to_string(),
                cell_kind: CellKind::Unspecified as i32,
                child_reference: Some(reference.definition(&profile_name)),
                ..Default::default()
            });
    }

    let missing_columns = table_names
        .iter()
        .filter(|table_name| !columns_by_table.contains_key(*table_name))
        .cloned()
        .collect::<Vec<_>>();

    if !missing_columns.is_empty() {
        return Err(crate::error::internal(format!(
            "Tables [{}] exist in table_definitions but have no columns in information_schema for profile '{}'",
            missing_columns.join(", "),
            profile_name
        )));
    }

    for (table_name, columns) in &mut columns_by_table {
        let presentation_order = column_order_by_table.get(table_name);
        // Leading system columns, the table's columns and its unscoped child
        // reference columns by position, the profile's own child reference
        // columns by position, then trailing system columns.
        columns.sort_by_key(|column| {
            common::system_column::LEADING_SYSTEM_COLUMNS
                .iter()
                .position(|system| system.name == column.name)
                .map(|position| (0, false, position as i64))
                .or_else(|| {
                    presentation_order
                        .and_then(|order| order.get(&column.name))
                        .map(|(scoped, position)| (1, *scoped, i64::from(*position)))
                })
                .or_else(|| {
                    common::system_column::TRAILING_SYSTEM_COLUMNS
                        .iter()
                        .position(|system| system.name == column.name)
                        .map(|position| (2, false, position as i64))
                })
                .unwrap_or((3, false, 0))
        });
    }

    let table_structures = table_names
        .into_iter()
        .map(|table_name| {
            let columns = columns_by_table.remove(&table_name).unwrap_or_default();
            (table_name, TableStructureResponse { columns })
        })
        .collect();

    Ok(GetTableStructureResponse { table_structures })
}
