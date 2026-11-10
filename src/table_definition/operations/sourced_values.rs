use std::collections::{HashMap, HashSet};

use common::alias::{canonical_alias, canonical_table_name};
use common::field_type::FieldType;
use common::proto::komp_ac::table_definition as pb;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{PortableSource, PortableSourceKind};
use crate::catalog::shared::cell::{Cell, read_cast};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use crate::table_definition::models::{ColumnDeclaration, ValueSource, companion_role};

fn invalid(key: &'static str) -> Status {
    crate::i18n::status(tonic::Code::InvalidArgument, key)
}

impl ValueSource {
    pub(crate) fn from_request(source: pb::ValueSourceDefinition) -> Result<Self, Status> {
        use pb::value_source_definition::Source;
        match source.source {
            Some(Source::Table(source)) => Ok(Self::Table {
                table: source.table,
                column: source.column,
            }),
            Some(Source::Manual(_)) => Ok(Self::Manual),
            None => Err(invalid("server-sourced-definition")),
        }
    }

    pub(crate) fn to_request(&self) -> pb::ValueSourceDefinition {
        use pb::value_source_definition::Source;
        pb::ValueSourceDefinition {
            source: Some(match self {
                Self::Table { table, column } => Source::Table(pb::TableValueSource {
                    table: table.clone(),
                    column: column.clone(),
                }),
                Self::Manual => Source::Manual(pb::ManualValueSource {}),
            }),
        }
    }
}

pub(crate) fn atomic(field_type: &FieldType) -> bool {
    crate::column_types::registry::column_type_catalog()
        .iter()
        .any(|spec| {
            spec.describes(field_type)
                && (spec.projection_atomic || spec.takes_table())
                && !spec.compound
                && !crate::modules::company_directory::is_company_link(field_type)
        })
}

pub(crate) fn validate_definition(column: &ColumnDeclaration) -> Result<(), Status> {
    let Some(sources) = &column.sourced_value else {
        return Ok(());
    };
    if sources.is_empty()
        || !atomic(&column.field_type)
        || column.linked_value.is_some()
        || column.quantity_ledger
        || column.boolean_ledger != 0
        || column.row_currency.is_some()
        || column.conversion.is_some()
    {
        return Err(invalid("server-sourced-definition"));
    }
    let mut keys = HashSet::new();
    for source in sources {
        let key = match source {
            ValueSource::Manual => "manual".to_string(),
            ValueSource::Table { table, column } => {
                super::post_table_definition::validate_column_alias(column)?;
                if table.trim().is_empty() {
                    return Err(invalid("server-sourced-definition"));
                }
                canonical_table_name(table)
            }
        };
        if !keys.insert(key) {
            return Err(invalid("server-sourced-duplicate"));
        }
    }
    Ok(())
}

pub(crate) fn companion_fields(
    parent: &str,
    sources: &[ValueSource],
) -> Vec<(String, FieldType, &'static str)> {
    let mut fields = vec![(
        format!("{parent} source"),
        FieldType::ValueSource,
        companion_role::VALUE_SOURCE,
    )];
    for source in sources {
        if let ValueSource::Table { table, .. } = source {
            fields.push((
                format!("{parent} from {table}"),
                FieldType::Link(table.clone()),
                companion_role::VALUE_LINK,
            ));
        }
    }
    fields
}

pub(crate) fn declared(columns: &[ColumnDeclaration]) -> Vec<ColumnDeclaration> {
    columns
        .iter()
        .filter(|column| column.sourced_value.is_some())
        .cloned()
        .collect()
}

/// Runs inside the definition transaction, after the ordinary link machinery has
/// resolved and installed every generated FK. Metadata stores column identities.
pub(crate) async fn record(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    columns: &[ColumnDeclaration],
) -> Result<(), Status> {
    for column in columns {
        validate_definition(column)?;
        let Some(sources) = &column.sourced_value else {
            continue;
        };
        let output = sqlx::query("SELECT id, physical_name, currency FROM table_definition_columns WHERE table_definition_id = $1 AND canonical_display_name = $2")
            .bind(table_id).bind(canonical_alias(&column.name)).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let output_id: i64 = output.try_get("id").map_err(crate::error::internal)?;
        let output_physical: String = output
            .try_get("physical_name")
            .map_err(crate::error::internal)?;
        let output_currency: Option<String> =
            output.try_get("currency").map_err(crate::error::internal)?;
        let selector_id: i64 = sqlx::query_scalar("SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND generated_from_physical_column = $2 AND generated_role = 'value_source'")
            .bind(table_id).bind(&output_physical).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let mut options = Vec::new();
        let mut targets = HashSet::new();
        let links = sqlx::query(
            r#"SELECT link.column_id, target.id AS target_id,
                      target.table_name, target.canonical_table_name
               FROM table_definition_columns companion
               JOIN table_definition_links link ON link.column_id = companion.id
               JOIN table_definitions target ON target.id = link.linked_table_id
               WHERE companion.table_definition_id = $1
                 AND companion.generated_from_physical_column = $2
                 AND companion.generated_role = 'value_link'
               ORDER BY companion.ordinal"#,
        )
        .bind(table_id)
        .bind(&output_physical)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let mut links = links.into_iter();
        for (position, source) in sources.iter().enumerate() {
            let (key, alias, target_id, source_id, link_id, kind) = match source {
                ValueSource::Manual => (
                    "manual".to_string(),
                    "Manual entry".to_string(),
                    None,
                    None,
                    None,
                    pb::ValueSourceKind::Manual,
                ),
                ValueSource::Table {
                    column: source_column,
                    ..
                } => {
                    let link = links
                        .next()
                        .ok_or_else(|| crate::error::internal("Sourced value link is missing"))?;
                    let target_id: i64 =
                        link.try_get("target_id").map_err(crate::error::internal)?;
                    if !targets.insert(target_id) {
                        return Err(invalid("server-sourced-duplicate"));
                    }
                    let target = sqlx::query("SELECT id, field_type, currency, currency_column FROM table_definition_columns WHERE table_definition_id = $1 AND canonical_display_name = $2")
                        .bind(target_id).bind(canonical_alias(source_column)).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
                        .ok_or_else(|| invalid("server-sourced-column"))?;
                    let field_type =
                        crate::table_definition::models::read_field_type(&target, "field_type")
                            .map_err(crate::error::internal)?;
                    let currency: Option<String> =
                        target.try_get("currency").map_err(crate::error::internal)?;
                    let row_currency: Option<String> = target
                        .try_get("currency_column")
                        .map_err(crate::error::internal)?;
                    if field_type != column.field_type
                        || !atomic(&field_type)
                        || row_currency.is_some()
                        || (field_type.is_money() && currency != output_currency)
                    {
                        return Err(invalid("server-sourced-type"));
                    }
                    (
                        link.try_get("canonical_table_name")
                            .map_err(crate::error::internal)?,
                        link.try_get("table_name").map_err(crate::error::internal)?,
                        Some(target_id),
                        Some(
                            target
                                .try_get::<i64, _>("id")
                                .map_err(crate::error::internal)?,
                        ),
                        Some(
                            link.try_get::<i64, _>("column_id")
                                .map_err(crate::error::internal)?,
                        ),
                        pb::ValueSourceKind::Table,
                    )
                }
            };
            options.push(key.clone());
            sqlx::query("INSERT INTO table_definition_value_sources (output_column_id, selector_column_id, position, option_value, kind, target_table_id, source_column_id, link_column_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)")
                .bind(output_id).bind(selector_id).bind(position as i32).bind(&key).bind(kind as i32)
                .bind(target_id).bind(source_id).bind(link_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
            sqlx::query("INSERT INTO column_option_value_aliases (column_id, canonical_value, display_alias, canonical_display_alias) VALUES ($1,$2,$3,$4)")
                .bind(selector_id).bind(&key).bind(&alias).bind(canonical_alias(&alias)).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        let selector_physical: String =
            sqlx::query_scalar("SELECT physical_name FROM table_definition_columns WHERE id = $1")
                .bind(selector_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        let mut validation = crate::table_validation::config::default_field_validation(
            selector_physical.clone(),
            &FieldType::ValueSource,
            false,
        );
        validation.allowed_values = Some(common::proto::komp_ac::table_validation::AllowedValues {
            values: options,
            case_insensitive: false,
            allow_empty: true,
        });
        validation.locked = true;
        sqlx::query("UPDATE table_validation_rules SET config = $3, locked = TRUE WHERE table_def_id = $1 AND data_key = $2")
            .bind(table_id).bind(selector_physical).bind(crate::table_validation::config::serialize_field_validation(&validation)?)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
        sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND generated_from_physical_column = $2 AND generated_role = 'value_link'")
            .bind(table_id).bind(&output_physical).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

#[derive(Debug)]
struct WriteSource {
    key: String,
    /// `None` for the manual source.
    target: Option<TableTarget>,
}

/// Where a table source copies its value from, by physical names.
#[derive(Debug)]
struct TableTarget {
    table_id: i64,
    link: String,
    column: String,
    currency: Option<String>,
}

fn effective<'a>(
    data: &'a PhysicalRow<Cell>,
    previous: Option<&'a PhysicalRow<Cell>>,
    name: &str,
) -> Option<&'a Cell> {
    data.get(name)
        .or_else(|| previous.and_then(|row| row.get(name)))
}

fn selected(value: Option<&Cell>) -> Result<Option<&str>, Status> {
    match value {
        None | Some(Cell::Empty) => Ok(None),
        Some(Cell::Text(value)) if value.is_empty() => Ok(None),
        Some(Cell::Text(value)) => Ok(Some(value)),
        _ => Err(invalid("server-sourced-option")),
    }
}

/// Returns the selected row to copy, or leaves the manual/snapshot value alone.
/// `restore` is set for imports and server-built rows: a supplied table-sourced
/// value is the snapshot copied when the row was first written, so it is kept
/// rather than recopied.
fn prepare_write<'a>(
    output: &str,
    selector: &str,
    sources: &'a [WriteSource],
    data: &mut PhysicalRow<Cell>,
    previous: Option<&PhysicalRow<Cell>>,
    restore: bool,
) -> Result<Option<(&'a WriteSource, Option<i64>)>, Status> {
    let choice = selected(effective(data, previous, selector))?.map(str::to_owned);
    let old_choice = selected(previous.and_then(|row| row.get(selector)))?;
    let changed = choice.as_deref() != old_choice;
    let chosen = choice
        .as_deref()
        .map(|key| {
            sources
                .iter()
                .find(|source| source.key == key)
                .ok_or_else(|| invalid("server-sourced-option"))
        })
        .transpose()?;
    let table_source = chosen.is_some_and(|source| source.target.is_some());
    let restored = restore && table_source && data.contains_key(output);
    if table_source && !restored && data.contains_key(output) {
        return Err(invalid("server-sourced-owned"));
    }
    if chosen.is_none() && effective(data, previous, output).is_some_and(|cell| !cell.is_empty()) {
        return Err(invalid("server-sourced-choose"));
    }
    for source in sources {
        let Some(TableTarget { link, .. }) = &source.target else {
            continue;
        };
        if chosen.is_some_and(|chosen| chosen.key == source.key) {
            continue;
        }
        // Explicit foreign-source links are errors even on a selector switch.
        if data.get(link).is_some_and(|cell| !cell.is_empty()) {
            return Err(invalid(if chosen.is_none() {
                "server-sourced-choose"
            } else {
                "server-sourced-link"
            }));
        }
        if changed && chosen.is_some() {
            data.insert(link.clone(), Cell::Empty);
        } else if effective(data, previous, link).is_some_and(|cell| !cell.is_empty()) {
            return Err(invalid(if chosen.is_none() {
                "server-sourced-choose"
            } else {
                "server-sourced-link"
            }));
        }
    }
    if restored {
        return Ok(None);
    }
    let Some(chosen) = chosen else {
        return Ok(None);
    };
    let Some(TableTarget { link, .. }) = &chosen.target else {
        return Ok(None);
    };
    let value = effective(data, previous, link);
    let id = match value {
        None | Some(Cell::Empty) => None,
        Some(Cell::Link { id, .. }) => Some(*id),
        _ => return Err(invalid("server-sourced-link")),
    };
    let old_id = previous
        .and_then(|row| row.get(link))
        .and_then(Cell::link_id);
    if previous.is_some() && !changed && id == old_id {
        return Ok(None);
    }
    Ok(Some((chosen, id)))
}

#[derive(Default)]
pub(crate) struct CopiedValues {
    temporal: HashMap<
        String,
        (
            crate::column_types::temporal::TemporalType,
            Option<crate::column_types::temporal::SqlxTemporalValue>,
            Cell,
        ),
    >,
}

impl CopiedValues {
    pub(crate) fn add_to(
        &self,
        column: &str,
        cell: &Cell,
        arguments: &mut sqlx::postgres::PgArguments,
    ) -> Result<bool, Status> {
        let Some((kind, value, original)) = self.temporal.get(column) else {
            return Ok(false);
        };
        if !original.same_value(cell) {
            return Ok(false);
        }
        match value {
            Some(value) => value
                .clone()
                .add_to(arguments)
                .map_err(crate::error::internal)?,
            None => crate::column_types::temporal::add_null_for_sqlx(arguments, *kind)
                .map_err(crate::error::internal)?,
        }
        Ok(true)
    }
}

pub(crate) async fn enrich(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    data: &mut PhysicalRow<Cell>,
    previous: Option<&PhysicalRow<Cell>>,
    restore: bool,
) -> Result<CopiedValues, Status> {
    let mut copied = CopiedValues::default();
    let rows = sqlx::query(
        r#"SELECT output.physical_name AS output, output.field_type,
                  selector.physical_name AS selector, source.option_value, source.kind,
                  source.target_table_id, linked.physical_name AS link,
                  target.physical_name AS source_column, target.currency AS source_currency
           FROM table_definition_value_sources source
           JOIN table_definition_columns output ON output.id = source.output_column_id
           JOIN table_definition_columns selector ON selector.id = source.selector_column_id
           LEFT JOIN table_definition_columns linked ON linked.id = source.link_column_id
           LEFT JOIN table_definition_columns target ON target.id = source.source_column_id
           WHERE output.table_definition_id = $1
           ORDER BY output.id, source.position"#,
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut groups: HashMap<String, (String, FieldType, Vec<WriteSource>)> = HashMap::new();
    for row in rows {
        let output: String = row.try_get("output").map_err(crate::error::internal)?;
        let selector: String = row.try_get("selector").map_err(crate::error::internal)?;
        let field_type = crate::table_definition::models::read_field_type(&row, "field_type")
            .map_err(crate::error::internal)?;
        let kind = pb::ValueSourceKind::try_from(
            row.try_get::<i32, _>("kind")
                .map_err(crate::error::internal)?,
        )
        .map_err(crate::error::internal)?;
        let target = match kind {
            pb::ValueSourceKind::Table => Some(TableTarget {
                table_id: row
                    .try_get("target_table_id")
                    .map_err(crate::error::internal)?,
                link: row.try_get("link").map_err(crate::error::internal)?,
                column: row
                    .try_get("source_column")
                    .map_err(crate::error::internal)?,
                currency: row
                    .try_get("source_currency")
                    .map_err(crate::error::internal)?,
            }),
            pb::ValueSourceKind::Manual => None,
            pb::ValueSourceKind::Unspecified | pb::ValueSourceKind::Company => {
                return Err(crate::error::internal("Invalid stored value source kind"));
            }
        };
        groups
            .entry(output)
            .or_insert_with(|| (selector, field_type, Vec::new()))
            .2
            .push(WriteSource {
                key: row
                    .try_get("option_value")
                    .map_err(crate::error::internal)?,
                target,
            });
    }
    for (output, (selector, field_type, sources)) in groups {
        if let Some((source, id)) = prepare_write(&output, &selector, &sources, data, previous, restore)? {
            let cell = if let Some(id) = id {
                let TableTarget {
                    table_id,
                    column,
                    currency,
                    ..
                } = source
                    .target
                    .as_ref()
                    .ok_or_else(|| crate::error::internal("Missing source target"))?;
                let table =
                    crate::catalog::shared::table_source::load(&mut **tx, *table_id).await?;
                let sql = format!(
                    "SELECT {}{} AS value FROM {} WHERE id = $1 AND deleted = FALSE FOR SHARE",
                    quote(column),
                    read_cast(&field_type),
                    table.read_sql()
                );
                let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(id)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(crate::error::internal)?
                    .ok_or_else(|| invalid("server-sourced-row"))?;
                let cell = Cell::read(&row, "value", &field_type, currency.as_deref())?;
                if let Some(crate::column_types::storage::Storage::Temporal(kind)) =
                    crate::column_types::storage::Storage::of(&field_type)
                {
                    let value = crate::column_types::temporal::read_for_sqlx(&row, "value", kind)?;
                    copied
                        .temporal
                        .insert(output.clone(), (kind, value, cell.clone()));
                }
                cell
            } else {
                if let Some(crate::column_types::storage::Storage::Temporal(kind)) =
                    crate::column_types::storage::Storage::of(&field_type)
                {
                    copied
                        .temporal
                        .insert(output.clone(), (kind, None, Cell::Empty));
                }
                Cell::Empty
            };
            data.insert(output, cell);
        }
    }
    Ok(copied)
}

/// Table id -> output display name -> (selector display name, options).
pub(crate) async fn details(
    executor: impl sqlx::PgExecutor<'_>,
    table_ids: &[i64],
) -> Result<HashMap<i64, HashMap<String, (String, Vec<pb::ValueSourceOption>)>>, Status> {
    let rows = sqlx::query(r#"SELECT output.table_definition_id, output.display_name AS output,
                  selector.display_name AS selector, source.kind,
                  COALESCE(alias.display_alias, source.option_value) AS value,
                  target.table_name, target_column.display_name AS source_column,
                  linked.display_name AS link
           FROM table_definition_value_sources source
           JOIN table_definition_columns output ON output.id = source.output_column_id
           JOIN table_definition_columns selector ON selector.id = source.selector_column_id
           LEFT JOIN column_option_value_aliases alias
             ON alias.column_id = source.selector_column_id AND alias.canonical_value = source.option_value
           LEFT JOIN table_definitions target ON target.id = source.target_table_id
           LEFT JOIN table_definition_columns target_column ON target_column.id = source.source_column_id
           LEFT JOIN table_definition_columns linked ON linked.id = source.link_column_id
           WHERE output.table_definition_id = ANY($1)
           ORDER BY output.table_definition_id, source.position"#)
        .bind(table_ids).fetch_all(executor).await.map_err(crate::error::internal)?;
    let mut result: HashMap<i64, HashMap<_, _>> = HashMap::new();
    for row in rows {
        let table_id: i64 = row
            .try_get("table_definition_id")
            .map_err(crate::error::internal)?;
        let output: String = row.try_get("output").map_err(crate::error::internal)?;
        let selector: String = row.try_get("selector").map_err(crate::error::internal)?;
        let option = pb::ValueSourceOption {
            directory: 0,
            kind: row.try_get("kind").map_err(crate::error::internal)?,
            value: row.try_get("value").map_err(crate::error::internal)?,
            table: row
                .try_get::<Option<String>, _>("table_name")
                .map_err(crate::error::internal)?
                .unwrap_or_default(),
            column: row
                .try_get::<Option<String>, _>("source_column")
                .map_err(crate::error::internal)?
                .unwrap_or_default(),
            link_column: row
                .try_get::<Option<String>, _>("link")
                .map_err(crate::error::internal)?
                .unwrap_or_default(),
        };
        result
            .entry(table_id)
            .or_default()
            .entry(output)
            .or_insert_with(|| (selector, Vec::new()))
            .1
            .push(option);
    }
    Ok(result)
}

pub(crate) async fn write_columns(
    executor: impl sqlx::PgExecutor<'_>,
    table_id: i64,
) -> Result<Vec<String>, Status> {
    sqlx::query_scalar(r#"SELECT DISTINCT column_definition.physical_name
           FROM table_definition_value_sources source
           JOIN table_definition_columns output ON output.id = source.output_column_id
           JOIN table_definition_columns column_definition
             ON column_definition.id IN (source.output_column_id, source.selector_column_id, source.link_column_id)
           WHERE output.table_definition_id = $1"#)
        .bind(table_id).fetch_all(executor).await.map_err(crate::error::internal)
}

pub(crate) async fn export(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Vec<PortableSource>, Status> {
    let rows = sqlx::query(r#"SELECT output.physical_name AS output, selector.physical_name AS selector,
                  source.position, source.option_value, source.kind, target.is_global,
                  target.table_name, target_column.physical_name AS source_column,
                  linked.physical_name AS link
           FROM table_definition_value_sources source
           JOIN table_definition_columns output ON output.id = source.output_column_id
           JOIN table_definition_columns selector ON selector.id = source.selector_column_id
           LEFT JOIN table_definitions target ON target.id = source.target_table_id
           LEFT JOIN table_definition_columns target_column ON target_column.id = source.source_column_id
           LEFT JOIN table_definition_columns linked ON linked.id = source.link_column_id
           WHERE output.table_definition_id = $1
           ORDER BY output.ordinal, source.position"#)
        .bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            let kind = pb::ValueSourceKind::try_from(
                row.try_get::<i32, _>("kind")
                    .map_err(crate::error::internal)?,
            )
            .map_err(crate::error::internal)?;
            Ok(PortableSource {
                output: row.try_get("output").map_err(crate::error::internal)?,
                selector: row.try_get("selector").map_err(crate::error::internal)?,
                position: row.try_get("position").map_err(crate::error::internal)?,
                option: row
                    .try_get("option_value")
                    .map_err(crate::error::internal)?,
                source: match kind {
                    pb::ValueSourceKind::Manual => PortableSourceKind::Manual,
                    pb::ValueSourceKind::Table => PortableSourceKind::Table {
                        global: row.try_get("is_global").map_err(crate::error::internal)?,
                        table: row.try_get("table_name").map_err(crate::error::internal)?,
                        column: row
                            .try_get("source_column")
                            .map_err(crate::error::internal)?,
                        link: row.try_get("link").map_err(crate::error::internal)?,
                    },
                    pb::ValueSourceKind::Unspecified | pb::ValueSourceKind::Company => {
                        return Err(crate::error::internal("Invalid stored value source kind"));
                    }
                },
            })
        })
        .collect()
}

pub(crate) async fn import(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    sources: &[PortableSource],
) -> Result<(), Status> {
    for source in sources {
        let (target_id, column_id, link_id, kind) = match &source.source {
            PortableSourceKind::Manual => (None, None, None, pb::ValueSourceKind::Manual),
            PortableSourceKind::Table {
                global,
                table,
                column,
                link,
            } => {
                let row = sqlx::query(r#"SELECT target.id AS target_id, target_column.id AS column_id, linked.id AS link_id,
                          target_column.field_type AS source_type, output.field_type AS output_type,
                          target_column.currency AS source_currency, output.currency AS output_currency,
                          target_column.currency_column
                   FROM table_definition_columns linked
                   JOIN table_definition_links relation ON relation.column_id = linked.id
                   JOIN table_definitions target ON target.id = relation.linked_table_id
                   JOIN table_definition_columns target_column
                     ON target_column.table_definition_id = target.id AND target_column.physical_name = $3
                   JOIN table_definition_columns output
                     ON output.table_definition_id = linked.table_definition_id AND output.physical_name = $6
                   WHERE linked.table_definition_id = $1 AND linked.physical_name = $2
                     AND target.is_global = $4 AND target.canonical_table_name = $5"#)
                    .bind(table_id).bind(link).bind(column).bind(global).bind(canonical_table_name(table)).bind(&source.output)
                    .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?.ok_or_else(|| invalid("server-sourced-type"))?;
                let source_type =
                    crate::table_definition::models::read_field_type(&row, "source_type")
                        .map_err(crate::error::internal)?;
                let output_type =
                    crate::table_definition::models::read_field_type(&row, "output_type")
                        .map_err(crate::error::internal)?;
                let source_currency: Option<String> = row
                    .try_get("source_currency")
                    .map_err(crate::error::internal)?;
                let output_currency: Option<String> = row
                    .try_get("output_currency")
                    .map_err(crate::error::internal)?;
                let row_currency: Option<String> = row
                    .try_get("currency_column")
                    .map_err(crate::error::internal)?;
                if source_type != output_type
                    || !atomic(&source_type)
                    || source_currency != output_currency
                    || row_currency.is_some()
                {
                    return Err(invalid("server-sourced-type"));
                }
                (
                    Some(
                        row.try_get::<i64, _>("target_id")
                            .map_err(crate::error::internal)?,
                    ),
                    Some(
                        row.try_get::<i64, _>("column_id")
                            .map_err(crate::error::internal)?,
                    ),
                    Some(
                        row.try_get::<i64, _>("link_id")
                            .map_err(crate::error::internal)?,
                    ),
                    pb::ValueSourceKind::Table,
                )
            }
        };
        let result = sqlx::query(r#"INSERT INTO table_definition_value_sources
               (output_column_id, selector_column_id, position, option_value, kind,
                target_table_id, source_column_id, link_column_id)
           SELECT output.id, selector.id, $4, $5, $6, $7, $8, $9
           FROM table_definition_columns output
           JOIN table_definition_columns selector ON selector.table_definition_id = output.table_definition_id
           WHERE output.table_definition_id = $1 AND output.physical_name = $2 AND selector.physical_name = $3"#)
            .bind(table_id).bind(&source.output).bind(&source.selector).bind(source.position).bind(&source.option).bind(kind as i32)
            .bind(target_id).bind(column_id).bind(link_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
        if result.rows_affected() != 1 {
            return Err(invalid("server-sourced-definition"));
        }
    }
    Ok(())
}

pub(crate) fn validate_portable(
    table: &crate::capabilities::TableContract,
    tables: &[crate::capabilities::TableContract],
) -> Result<(), Status> {
    let find = |physical: &str| {
        table
            .columns
            .iter()
            .find(|column| column.physical_name == physical)
            .ok_or_else(|| invalid("server-sourced-definition"))
    };
    let mut keys = HashSet::new();
    let mut positions = HashSet::new();
    let mut targets = HashSet::new();
    let mut selectors = HashMap::new();
    let mut links: HashSet<&str> = HashSet::new();
    for source in &table.value_sources {
        let output = find(&source.output)?;
        let selector = find(&source.selector)?;
        if !atomic(&output.field_type)
            || output.quantity_ledger
            || output.boolean_ledger != 0
            || !matches!(
                output.row_currency,
                crate::column_types::row_currency::RowCurrency::None
            )
            || table
                .projections
                .iter()
                .any(|projection| projection.output_physical_column == source.output)
            || table
                .conversions
                .iter()
                .any(|conversion| conversion.amount_physical_column == source.output)
            || selector.field_type != FieldType::ValueSource
            || selector.generated_from_physical_column.as_deref() != Some(source.output.as_str())
            || selector.generated_role.as_deref() != Some(companion_role::VALUE_SOURCE)
            || !keys.insert((&source.output, &source.option))
            || source.position < 0
            || !positions.insert((&source.output, source.position))
            || selectors
                .insert(&source.output, &source.selector)
                .is_some_and(|old| old != &source.selector)
        {
            return Err(invalid("server-sourced-definition"));
        }
        match &source.source {
            PortableSourceKind::Manual if source.option == "manual" => {}
            PortableSourceKind::Manual => return Err(invalid("server-sourced-option")),
            PortableSourceKind::Table {
                global,
                table: target_name,
                column,
                link,
            } => {
                let linked = find(link)?;
                let target = tables.iter().find(|target| {
                    target.global == *global
                        && canonical_table_name(&target.name) == canonical_table_name(target_name)
                });
                let target_column = match target {
                    Some(target) => Some(
                        target
                            .columns
                            .iter()
                            .find(|candidate| candidate.physical_name == *column)
                            .ok_or_else(|| invalid("server-sourced-column"))?,
                    ),
                    None if (*global || !table.global)
                        && crate::capabilities::registry()
                            .is_provisioned_blueprint_table(*global, target_name) =>
                    {
                        None
                    }
                    None => return Err(invalid("server-sourced-definition")),
                };
                if source.option != canonical_table_name(target_name)
                    || !targets.insert((&source.output, *global, canonical_table_name(target_name)))
                    || !links.insert(link.as_str())
                    || !table.links.iter().any(|relation| {
                        relation.physical_column == *link
                            && relation.target_global == *global
                            && canonical_table_name(&relation.target_table)
                                == canonical_table_name(target_name)
                    })
                    || linked.generated_from_physical_column.as_deref()
                        != Some(source.output.as_str())
                    || linked.generated_role.as_deref() != Some(companion_role::VALUE_LINK)
                    || target_column.is_some_and(|target_column| {
                        output.field_type != target_column.field_type
                            || output.currency != target_column.currency
                            || !matches!(
                                target_column.row_currency,
                                crate::column_types::row_currency::RowCurrency::None
                            )
                    })
                {
                    return Err(invalid("server-sourced-type"));
                }
            }
        }
    }
    for column in &table.columns {
        if column.field_type == FieldType::ValueSource
            && !table
                .value_sources
                .iter()
                .any(|source| source.selector == column.physical_name)
            || column.generated_role.as_deref() == Some(companion_role::VALUE_LINK)
                && !links.contains(column.physical_name.as_str())
        {
            return Err(invalid("server-sourced-definition"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn definition(sources: Vec<ValueSource>) -> ColumnDeclaration {
        let mut column = ColumnDeclaration::new("amount", FieldType::Numeric);
        column.sourced_value = Some(sources);
        column
    }

    fn table(table: &str) -> ValueSource {
        ValueSource::Table {
            table: table.into(),
            column: "price".into(),
        }
    }

    fn row(values: &[(&str, Cell)]) -> PhysicalRow<Cell> {
        PhysicalRow::from_storage(
            values
                .iter()
                .map(|(name, cell)| (name.to_string(), cell.clone()))
                .collect(),
        )
    }

    fn sources() -> Vec<WriteSource> {
        vec![
            WriteSource {
                key: "first".into(),
                target: Some(target(1, "3")),
            },
            WriteSource {
                key: "second".into(),
                target: Some(target(2, "4")),
            },
            WriteSource {
                key: "manual".into(),
                target: None,
            },
        ]
    }

    fn target(table_id: i64, link: &str) -> TableTarget {
        TableTarget {
            table_id,
            link: link.into(),
            column: table_id.to_string(),
            currency: None,
        }
    }

    fn text(value: &str) -> Cell {
        Cell::Text(value.into())
    }
    fn link(id: i64) -> Cell {
        Cell::Link { id, version: None }
    }

    #[test]
    fn sourced_definitions_reject_duplicates_and_compound_or_incompatible_behaviors() {
        assert!(validate_definition(&definition(vec![])).is_err());
        assert!(
            validate_definition(&definition(vec![ValueSource::Manual, ValueSource::Manual]))
                .is_err()
        );
        assert!(validate_definition(&definition(vec![table("First"), table("first")])).is_err());
        assert!(
            validate_definition(&definition(vec![table("first"), ValueSource::Manual])).is_ok()
        );
        for field_type in [
            FieldType::Phone,
            FieldType::Iban,
            FieldType::ValueSource,
            FieldType::Link(common::company_registry::DIRECTORY_TABLE.into()),
        ] {
            let mut column = definition(vec![ValueSource::Manual]);
            column.field_type = field_type;
            assert!(validate_definition(&column).is_err());
        }
        let mut column = definition(vec![ValueSource::Manual]);
        column.quantity_ledger = true;
        assert!(validate_definition(&column).is_err());
        column.quantity_ledger = false;
        column.boolean_ledger = 1;
        assert!(validate_definition(&column).is_err());
        column.boolean_ledger = 0;
        column.linked_value = Some(pb::LinkedValueDefinition {
            link_column: "a".into(),
            source_column: "b".into(),
        });
        assert!(validate_definition(&column).is_err());
        column.linked_value = None;
        column.field_type = FieldType::Money;
        column.row_currency = Some(pb::RowCurrencyDefinition::default());
        assert!(validate_definition(&column).is_err());
        column.row_currency = None;
        column.conversion = Some(pb::ConversionDefinition::default());
        assert!(validate_definition(&column).is_err());
    }

    #[test]
    fn sourced_companions_keep_renamed_aliases_and_one_link_per_table() {
        use crate::table_definition::models::{GeneratedAliases, expand_generated_columns};
        let columns = vec![definition(vec![
            table("first"),
            table("second"),
            ValueSource::Manual,
        ])];
        let aliases = GeneratedAliases::new(&[
            pb::GeneratedColumnAlias {
                generated_name: "amount source".into(),
                alias: "Origin".into(),
            },
            pb::GeneratedColumnAlias {
                generated_name: "amount from first".into(),
                alias: "Chosen row".into(),
            },
        ])
        .unwrap();
        let expanded = expand_generated_columns(columns, &aliases).unwrap();
        assert_eq!(expanded.len(), 4);
        assert_eq!(expanded[1].definition.name, "Origin");
        assert_eq!(expanded[1].definition.field_type, FieldType::ValueSource);
        assert_eq!(
            expanded[1].generated_role,
            Some(companion_role::VALUE_SOURCE)
        );
        assert_eq!(expanded[2].definition.name, "Chosen row");
        assert_eq!(
            expanded[2].definition.field_type,
            FieldType::Link("first".into())
        );
        assert_eq!(
            expanded[3].definition.field_type,
            FieldType::Link("second".into())
        );
        assert_eq!(expanded[3].generated_from.as_deref(), Some("amount"));
    }

    #[test]
    fn sourced_writes_require_a_source_and_reject_unknown_options_and_foreign_links() {
        let sources = sources();
        for values in [
            vec![("1", text("value"))],
            vec![("3", link(7))],
            vec![("2", text("unknown"))],
            vec![("2", text("first")), ("4", link(8))],
            vec![("2", text("manual")), ("3", link(7))],
        ] {
            assert!(prepare_write("1", "2", &sources, &mut row(&values), None, false).is_err());
        }
        assert!(
            prepare_write("1", "2", &sources, &mut row(&[]), None, false)
                .unwrap()
                .is_none()
        );
        let mut manual = row(&[("2", text("manual")), ("1", Cell::Integer(12))]);
        assert!(
            prepare_write("1", "2", &sources, &mut manual, None, false)
                .unwrap()
                .is_none()
        );
        assert_eq!(manual.get("1"), Some(&Cell::Integer(12)));
    }

    #[test]
    fn sourced_writes_copy_only_when_the_source_or_link_changes() {
        let sources = sources();
        let previous = row(&[
            ("1", Cell::Integer(12)),
            ("2", text("first")),
            ("3", link(7)),
        ]);
        let mut unchanged = row(&[("2", text("first")), ("3", link(7))]);
        assert!(
            prepare_write("1", "2", &sources, &mut unchanged, Some(&previous), false)
                .unwrap()
                .is_none()
        );
        let mut changed = row(&[("3", link(8))]);
        assert_eq!(
            prepare_write("1", "2", &sources, &mut changed, Some(&previous), false)
                .unwrap()
                .unwrap()
                .1,
            Some(8)
        );
        let mut cleared = row(&[("3", Cell::Empty)]);
        assert_eq!(
            prepare_write("1", "2", &sources, &mut cleared, Some(&previous), false)
                .unwrap()
                .unwrap()
                .1,
            None
        );
        let mut supplied = row(&[("1", Cell::Empty)]);
        assert!(prepare_write("1", "2", &sources, &mut supplied, Some(&previous), false).is_err());
    }

    #[test]
    fn sourced_imports_keep_the_supplied_snapshot() {
        let sources = sources();
        let mut imported = row(&[
            ("1", Cell::Integer(12)),
            ("2", text("first")),
            ("3", link(7)),
        ]);
        assert!(
            prepare_write("1", "2", &sources, &mut imported, None, true)
                .unwrap()
                .is_none()
        );
        assert_eq!(imported.get("1"), Some(&Cell::Integer(12)));
        let mut not_imported = row(&[
            ("1", Cell::Integer(12)),
            ("2", text("first")),
            ("3", link(7)),
        ]);
        assert!(prepare_write("1", "2", &sources, &mut not_imported, None, false).is_err());
        let mut copied = row(&[("2", text("first")), ("3", link(7))]);
        assert_eq!(
            prepare_write("1", "2", &sources, &mut copied, None, true)
                .unwrap()
                .unwrap()
                .1,
            Some(7)
        );
        let mut foreign = row(&[
            ("1", Cell::Integer(12)),
            ("2", text("first")),
            ("4", link(8)),
        ]);
        assert!(prepare_write("1", "2", &sources, &mut foreign, None, true).is_err());
    }

    #[test]
    fn sourced_switches_clear_previous_links_and_merge_partial_puts() {
        let sources = sources();
        let previous = row(&[
            ("1", Cell::Integer(12)),
            ("2", text("first")),
            ("3", link(7)),
        ]);
        let mut changed = row(&[("2", text("second")), ("4", link(8))]);
        assert_eq!(
            prepare_write("1", "2", &sources, &mut changed, Some(&previous), false)
                .unwrap()
                .unwrap()
                .1,
            Some(8)
        );
        assert_eq!(changed.get("3"), Some(&Cell::Empty));
        let mut manual = row(&[("2", text("manual")), ("1", Cell::Integer(42))]);
        assert!(
            prepare_write("1", "2", &sources, &mut manual, Some(&previous), false)
                .unwrap()
                .is_none()
        );
        assert_eq!(manual.get("3"), Some(&Cell::Empty));
        let mut empty = row(&[("2", Cell::Empty)]);
        assert!(prepare_write("1", "2", &sources, &mut empty, Some(&previous), false).is_err());
        let mut cleared = row(&[("1", Cell::Empty), ("2", Cell::Empty), ("3", Cell::Empty)]);
        assert!(
            prepare_write("1", "2", &sources, &mut cleared, Some(&previous), false)
                .unwrap()
                .is_none()
        );
    }
}

#[cfg(test)]
mod portable_tests {
    use super::*;

    #[test]
    fn sourced_portable_contract_preserves_all_source_contents() {
        let source = PortableSource {
            output: "1".into(),
            selector: "2".into(),
            position: 0,
            option: "products".into(),
            source: PortableSourceKind::Table {
                global: true,
                table: "Products".into(),
                column: "7".into(),
                link: "3".into(),
            },
        };
        let json = serde_json::to_value(&source).unwrap();
        assert_eq!(
            serde_json::from_value::<PortableSource>(json.clone()).unwrap(),
            source
        );
        assert_eq!(
            serde_json::to_value(serde_json::from_value::<PortableSource>(json).unwrap()).unwrap(),
            serde_json::to_value(&source).unwrap()
        );
        let manual = PortableSource {
            source: PortableSourceKind::Manual,
            option: "manual".into(),
            position: 1,
            ..source
        };
        assert_eq!(
            serde_json::from_value::<PortableSource>(serde_json::to_value(&manual).unwrap())
                .unwrap(),
            manual
        );
    }
}
