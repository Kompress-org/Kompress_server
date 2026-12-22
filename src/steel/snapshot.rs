use common::field_type::FieldType;
use common::proto::kompress::tables_data::FieldState;
use crate::table_script::{live, waiting};
use crate::table_script::validation::ScriptFieldTypePolicy;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_script::dependencies::{AggregateOperation, DependencyKind};
use common::money::MoneyRounding;
use std::collections::{HashMap, HashSet};

use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::catalog::shared::cell::{Cell, read_cast};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::stored_decimal;
use crate::table_script::dependencies::{RelationshipHop, ScriptDependencyContext};

use super::builtins::functions::{ScriptValue, SteelContext};
use super::builtins::money::money_from_decimal;

const PROHIBITED_REFERENCE_TYPES: &[&str] = &["BIGINT"];

#[derive(sqlx::FromRow)]
struct ScriptTargetMetadata {
    #[sqlx(try_from = "String")]
    target_column_type: FieldType,
    currency: Option<String>,
    #[sqlx(try_from = "String")]
    rounding: MoneyRounding,
    physical_name: String,
}

pub async fn prepare_script_context(
    tx: &mut Transaction<'_, Postgres>,
    script_id: i64,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &PhysicalRow<Cell>,
    linked: &mut LinkedInputs,
) -> Result<SteelContext, Status> {
    if let Some((prepared_id, context)) = linked.prepared.take()
        && prepared_id == script_id
    {
        return Ok(context);
    }
    let mut issue = None;
    let context = script_context(tx, script_id, schema_name, current_table, current_row_id,
        row_data, linked, &mut issue).await?;
    if let Some(state) = issue {
        return Err(waiting::blocked(&state));
    }
    Ok(context)
}

async fn script_context(
    tx: &mut Transaction<'_, Postgres>,
    script_id: i64,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &PhysicalRow<Cell>,
    linked: &mut LinkedInputs,
    issue: &mut Option<FieldState>,
) -> Result<SteelContext, Status> {
    let target = sqlx::query!(
        r#"SELECT script.target_column_type, target_column.currency,
                  target_column.rounding, target_column.physical_name
           FROM table_scripts script
           JOIN table_definitions owner ON owner.id = script.table_definitions_id AND owner.deleted = FALSE
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = owner.id
            AND target_column.physical_name = script.target_column
           WHERE script.id = $1"#,
        script_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load script target: {}", error)))?;
    let target = ScriptTargetMetadata {
        target_column_type: target.target_column_type.try_into().map_err(crate::error::internal)?,
        currency: target.currency,
        rounding: target.rounding.try_into().map_err(crate::error::internal)?,
        physical_name: target.physical_name,
    };
    let target_money_currency = if target.target_column_type.is_money() {
        Some(target.currency.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-d733797fcba2")
        })?)
    } else {
        None
    };

    let dependencies = sqlx::query!(
        r#"SELECT target.table_name,
                  target_schema.name AS target_schema_name,
                  dependency.dependency_type AS "dependency_type: DependencyKind",
                  dependency.context_info,
                  column_meta.field_type AS "field_type?", column_meta.currency,
                  link_column.physical_name AS "link_column?",
                  dependency.link_column_id, dependency.target_table_id
           FROM script_dependencies dependency
           JOIN table_definitions target ON target.id = dependency.target_table_id AND target.deleted = FALSE
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           LEFT JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = dependency.context_info->>'column'
           LEFT JOIN table_definition_columns link_column
             ON link_column.id = dependency.link_column_id
           WHERE dependency.script_id = $1"#,
        script_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load script inputs: {}", error)))?;

    let mut own_column_values = HashMap::new();
    let mut column_values = HashMap::new();
    let mut aggregate_values = HashMap::new();

    for dependency in dependencies {
        let table = dependency.table_name;
        let context = dependency.context_info.ok_or_else(missing_dependency_context)?;
        let field_type = dependency.field_type.as_deref().map(crate::table_definition::models::parse_field_type).transpose()?;
        let currency = dependency.currency;

        match dependency.dependency_type {
            DependencyKind::ColumnAccess => {
                let ScriptDependencyContext::ColumnAccess {
                    column,
                    name_in_script,
                } = serde_json::from_value(context).map_err(|error| {
                    crate::error::internal(format!("Invalid column dependency: {}", error))
                })?
                else {
                    return Err(crate::error::internal(
                        "Column dependency has aggregate context",
                    ));
                };
                if field_type
                    .as_ref()
                    .is_some_and(is_prohibited_reference_type)
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-5ef2ce6b4757",
                        &[("v0", format!("{}", table)), ("v1", format!("{}", column))],
                    ));
                }

                let value = if dependency.link_column_id.is_none() {
                    let value = row_data.get(&column).unwrap_or(&Cell::Empty);
                    value.script_value(field_type.as_ref())?
                } else {
                    // The link this dependency travels was resolved when the
                    // script was saved; its column is the one holding the
                    // referenced row's id.
                    let foreign_key: String = dependency
                        .link_column
                        .ok_or_else(|| {
                            crate::i18n::status_args(
                                tonic::Code::FailedPrecondition,
                                "server-template-1ea2c6455e29",
                                &[("v0", format!("{}", table)), ("v1", format!("{}", column))],
                            )
                        })?;
                    match row_data.get(&foreign_key).and_then(Cell::link_id) {
                        Some(row_id) => {
                            let target_table_id = dependency.target_table_id;
                            let link_column_id = dependency.link_column_id.ok_or_else(|| {
                                crate::error::internal("Linked script input has no link column")
                            })?;
                            let saved_version = saved_link_version(
                                tx, link_column_id, row_data, current_row_id,
                            ).await?;
                            let (value, state) = linked.via(tx, link_column_id, current_row_id,
                                target_table_id, &column, row_id, saved_version).await?;
                            waiting::merge(issue, state);
                            value.script_value(field_type.as_ref())?
                        }
                        None => ScriptValue::Empty,
                    }
                };

                if dependency.link_column_id.is_none() {
                    own_column_values.insert(column, value);
                } else {
                    column_values.insert((name_in_script, column), value);
                }
            }
            DependencyKind::RelatedAggregate => {
                let ScriptDependencyContext::RelatedAggregate {
                    operation,
                    column,
                    via_table,
                    path,
                } = serde_json::from_value(context).map_err(|error| {
                    crate::error::internal(format!("Invalid aggregate dependency: {}", error))
                })?
                else {
                    return Err(crate::error::internal(
                        "Aggregate dependency has column context",
                    ));
                };
                let value = aggregate_dependency_value(
                    tx,
                    schema_name,
                    current_table,
                    current_row_id,
                    row_data,
                    &table,
                    operation,
                    column.as_deref(),
                    &path,
                    field_type.as_ref(),
                    currency.as_deref(),
                    issue,
                )
                .await?;
                aggregate_values.insert(
                    (operation, table, column.unwrap_or_default(), via_table),
                    value,
                );
            }
            DependencyKind::LedgerEffect => {}
        }
    }

    Ok(SteelContext::new(
        column_values,
        aggregate_values,
        row_data.keys().cloned().collect::<HashSet<_>>(),
        target_money_currency,
    )
    .with_own_column_values(own_column_values)
    .with_money_rounding(target.rounding))
}

/// The script of a column whose imported value differs from what it
/// calculates, in public names, and the values it read for this row. Only
/// explains a mismatch already found: when the explanation itself fails, the
/// mismatch is still reported, just without these details.
pub(crate) async fn import_script_details(
    tx: &mut Transaction<'_, Postgres>,
    script_id: i64,
    script: &str,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &PhysicalRow<Cell>,
    decision: common::steel::presence::DerivationDecision,
    linked: &mut LinkedInputs,
) -> (String, Vec<common::proto::kompress::tables_data::ImportScriptInput>) {
    explain_script_reads(tx, script_id, script, schema_name, current_table, current_row_id, row_data, decision, linked)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(script_id, error = %error.message(), "Failed to explain a calculated value mismatch");
            Default::default()
        })
}

async fn explain_script_reads(
    tx: &mut Transaction<'_, Postgres>,
    script_id: i64,
    script: &str,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &PhysicalRow<Cell>,
    decision: common::steel::presence::DerivationDecision,
    linked: &mut LinkedInputs,
) -> Result<(String, Vec<common::proto::kompress::tables_data::ImportScriptInput>), Status> {
    use common::proto::kompress::tables_data::ImportScriptInput;

    let owner = sqlx::query!(
        r#"SELECT owner.id, owner.schema_id
           FROM table_scripts script
           JOIN table_definitions owner ON owner.id = script.table_definitions_id AND owner.deleted = FALSE
           WHERE script.id = $1"#,
        script_id,
    ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let naming = crate::script_support::naming::ScriptNaming::load(
        tx, owner.schema_id, owner.id,
    ).await?;
    let public_script = naming.to_display(&naming.to_alias(script)?)?;
    let mut context = prepare_script_context(tx, script_id, schema_name, current_table, current_row_id, row_data, linked).await?;
    context.record_reads();
    if decision != common::steel::presence::DerivationDecision::Run {
        let own_reads = context.available_own_columns().cloned().collect::<Vec<_>>();
        for column in own_reads {
            let _ = context.steel_get_own_column(&column);
        }
        let linked_reads = context.available_columns().cloned().collect::<Vec<_>>();
        for (link, column) in linked_reads {
            let _ = context.steel_get_column(&link, &column);
        }
    } else {
        // The replay's ledger effects are deliberately discarded.
        super::execution::execute_script_with_reused_engine(script.to_owned(), context.clone())
            .await.map_err(|error| crate::error::internal(format!("Failed to explain script: {error}")))?;
    }
    let dependencies = sqlx::query!(
        r#"SELECT target.id AS table_id, target.table_name, dependency.context_info,
                  link_column.physical_name AS "link_column?"
           FROM script_dependencies dependency
           JOIN table_definitions target ON target.id = dependency.target_table_id AND target.deleted = FALSE
           LEFT JOIN table_definition_columns link_column ON link_column.id = dependency.link_column_id
           WHERE dependency.script_id = $1"#,
        script_id,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut inputs = Vec::new();
    for read in context.recorded_reads().map_err(crate::error::internal)? {
        let mut matched = false;
        for dependency in &dependencies {
            let table = dependency.table_name.as_str();
            let info = dependency.context_info.clone().ok_or_else(missing_dependency_context)?;
            let info: ScriptDependencyContext = serde_json::from_value(info).map_err(crate::error::internal)?;
            let (column, row, aggregate, aggregated_rows) = match (&read.aggregate, info) {
                (None, ScriptDependencyContext::ColumnAccess { column, name_in_script })
                    if column == read.column
                        && if read.own_row {
                            dependency.link_column.is_none()
                        } else {
                            dependency.link_column.is_some() && name_in_script == read.table
                        } => {
                    let column = naming.column_to_alias(&table, &column)?;
                    let row = match dependency.link_column.as_deref() {
                        None => None,
                        Some(link) => match row_data.get(link).and_then(Cell::link_id) {
                            // An empty link reads as empty values from no row.
                            Some(id) => Some(crate::catalog::shared::link_paths::row_reference(
                                tx, dependency.table_id, id, &column,
                            ).await?),
                            None => None,
                        },
                    };
                    (column, row, String::new(), 0)
                }
                (Some((read_operation, anchor)), ScriptDependencyContext::RelatedAggregate { operation, column, via_table, path })
                    if table == read.table && operation == *read_operation && column.as_deref().unwrap_or_default() == read.column && via_table == *anchor => {
                    let count = aggregate_dependency_value(tx, schema_name, current_table, current_row_id, row_data,
                        &table, AggregateOperation::CountRows, None, &path, None, None, &mut None).await?;
                    let ScriptValue::Decimal(count) = count else {
                        return Err(crate::error::internal("Invalid aggregate row count"));
                    };
                    let count = count.to_string().parse::<i64>().map_err(crate::error::internal)?;
                    let column = column.map(|column| naming.column_to_alias(&table, &column)).transpose()?.unwrap_or_default();
                    (column, None, operation.to_string(), count)
                }
                _ => continue,
            };
            let value = match &read.value {
                ScriptValue::Empty => String::new(),
                ScriptValue::Text(value) => value.clone(),
                ScriptValue::Decimal(value) => common::decimal::format_decimal(value),
                ScriptValue::Boolean(value) => value.to_string(),
                ScriptValue::Money(value) => common::iso_money::money_text(value),
            };
            let input = ImportScriptInput { table: table.to_owned(), column, value, row, aggregate, aggregated_rows };
            // A script may read one value several times; it is one input.
            if !inputs.contains(&input) {
                inputs.push(input);
            }
            matched = true;
            break;
        }
        if !matched {
            return Err(crate::error::internal("Recorded script input has no declared dependency"));
        }
    }
    Ok((public_script, inputs))
}

/// Values read from linked rows during one row save, so presence checks, run
/// decisions and script contexts load each linked value once.
#[derive(Default)]
pub(crate) struct LinkedInputs {
    values: HashMap<(i64, String, i64, Option<i64>), (Cell, Option<FieldState>)>,
    prepared: Option<(i64, SteelContext)>,
    pub(crate) refreshed: HashSet<String>,
}

impl LinkedInputs {
    /// Aggregate state and value must refer to the same set of rows. Keep
    /// the context until the evaluator consumes it, without reading twice.
    pub(crate) async fn prepare_aggregate(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        script: i64,
        schema: &str,
        table: &str,
        id: Option<i64>,
        row: &PhysicalRow<Cell>,
    ) -> Result<Option<FieldState>, Status> {
        let mut issue = None;
        let context = script_context(tx, script, schema, table, id, row, self, &mut issue).await?;
        self.prepared = issue.is_none().then_some((script, context));
        Ok(issue)
    }

    pub(crate) async fn via(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        link: i64,
        source_row: Option<i64>,
        target: i64,
        column: &str,
        row_id: i64,
        version: Option<i64>,
    ) -> Result<(Cell, Option<FieldState>), Status> {
        if let (Some(source_row), Some(version)) = (source_row, version) {
            let (source, name, key) = sqlx::query_as::<_, (i64, String, String)>(
                "SELECT l.source_table_id, c.physical_name, l.version_column_name
                 FROM table_definition_links l JOIN table_definition_columns c ON c.id = l.column_id
                 WHERE l.column_id = $1",
            ).bind(link).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if !self.refreshed.contains(&name)
                && let Some(position) = crate::tables_data::operations::link_positions::referenced_position(
                    tx, source, source_row, 0, &key,
                ).await?
                && position.table == target && position.id == row_id && position.version == version
                && let Some(captured) = position.cells.get(column)
            {
                let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
                    &mut **tx, target, &[],
                ).await.map_err(crate::error::internal)?;
                let mapping = mappings.iter().find(|c| c.physical_name == column)
                    .ok_or_else(|| crate::error::internal("Missing copied input"))?;
                return Ok((captured.read(mapping)?, captured.state.clone()));
            }
        }
        self.read(tx, target, column, row_id, version).await
    }

    pub(crate) async fn read(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        column: &str,
        row_id: i64,
        saved_version: Option<i64>,
    ) -> Result<(Cell, Option<FieldState>), Status> {
        let key = (table_id, column.to_owned(), row_id, saved_version);
        if let Some(value) = self.values.get(&key) {
            return Ok(value.clone());
        }
        let evaluated = live::is_live(tx, table_id, Some(column)).await?;
        let frozen = if evaluated && let Some(version) = saved_version {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM table_row_versions
                                WHERE table_definition_id = $1 AND source_row_id = $2 AND version_number = $3)",
            ).bind(table_id).bind(row_id).bind(version)
                .fetch_one(&mut **tx).await.map_err(crate::error::internal)?
        } else {
            false
        };
        let result = if evaluated && !frozen {
            live::read(tx, table_id, row_id, Some(column)).await?.take(column)?
        } else {
            let value = match saved_version {
                Some(version) => load_linked_input_at(tx, table_id, column, row_id, version).await?,
                None => load_linked_input(tx, table_id, column, row_id).await?,
            };
            let state = waiting::at(tx, table_id, row_id, saved_version).await?.remove(column);
            (value, state)
        };
        self.values.insert(key, result.clone());
        Ok(result)
    }
}

/// A suspended LOOKUP uses the version visible at capture. A COPIED link
/// uses the version the write names, falling back to the stored version
/// for an unchanged target. `None` reads the live target.
pub(crate) async fn saved_link_version(
    tx: &mut Transaction<'_, Postgres>,
    link_column_id: i64,
    row_data: &PhysicalRow<Cell>,
    current_row_id: Option<i64>,
) -> Result<Option<i64>, Status> {
    let link = sqlx::query!(
        r#"SELECT link.source_table_id, link.mode, link.version_column_name,
                  link_column.physical_name AS link_name,
                  EXISTS (SELECT 1 FROM table_definition_link_projections projection WHERE projection.output_column_id = link.column_id) AS "virtual_link!"
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           WHERE link.column_id = $1"#,
        link_column_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let current_row_id = current_row_id.or_else(|| match row_data.get("id") {
        Some(Cell::Integer(id)) => Some(*id),
        _ => None,
    });
    if crate::table_definition::models::parse_link_mode(link.mode)?
        == common::proto::kompress::table_definition::LinkMode::Lookup
    {
        let Some(id) = current_row_id else { return Ok(None); };
        return sqlx::query_scalar::<_, Option<i64>>(
            "SELECT (held.lookup_values -> '$links' ->> $3::text)::bigint
             FROM table_row_lookup_suspensions held
             JOIN active_table_definitions owner ON owner.id = held.table_definition_id AND owner.schema_id = held.schema_id
             WHERE held.table_definition_id = $1 AND held.row_id = $2",
        )
        .bind(link.source_table_id)
        .bind(id)
        .bind(link.version_column_name)
        .fetch_optional(&mut **tx)
        .await
        .map(Option::flatten)
        .map_err(crate::error::internal);
    }
    let Some(Cell::Link { id, version }) = row_data.get(&link.link_name) else {
        return Ok(None);
    };
    if version.is_some() {
        return Ok(*version);
    }
    if let Some(Cell::Integer(version)) = row_data.get(&link.version_column_name) {
        return Ok(Some(*version));
    }
    // A projected link stores no version of its own.
    if link.virtual_link {
        return Ok(None);
    }
    let Some(current_row_id) = current_row_id else {
        return Ok(None);
    };
    ensure_identifier(&link.link_name, "physical column")?;
    ensure_identifier(&link.version_column_name, "physical column")?;
    let source = crate::catalog::shared::table_source::load(&mut **tx, link.source_table_id).await?;
    let stored = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT \"{}\"::BIGINT AS link, \"{}\"::BIGINT AS version FROM {} WHERE id = $1 AND {}",
        link.link_name,
        link.version_column_name,
        source.physical_relation(),
        source.scope_predicate(),
    )))
    .bind(current_row_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let Some(stored) = stored else {
        return Ok(None);
    };
    let stored_link: Option<i64> = stored.try_get("link").map_err(crate::error::internal)?;
    if stored_link != Some(*id) {
        return Ok(None);
    }
    stored.try_get("version").map_err(crate::error::internal)
}

async fn load_linked_input(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    column: &str,
    row_id: i64,
) -> Result<Cell, Status> {
    let metadata = sqlx::query!(
        r#"SELECT c.field_type, c.currency, t.table_name
           FROM table_definition_columns c
           JOIN table_definitions t ON t.id = c.table_definition_id AND t.deleted = FALSE
           WHERE c.table_definition_id = $1 AND c.physical_name = $2"#,
        table_id,
        column,
    ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let field_type = crate::table_definition::models::parse_field_type(&metadata.field_type)?;
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    // The script's result rests on this row, so it stays locked until the
    // write commits. The read source may be a subquery that cannot be locked;
    // the physical relation it reads is a table for every kind of table.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {} WHERE id = $1 AND {} FOR SHARE",
        source.physical_relation(),
        source.scope_predicate(),
    )))
    .bind(row_id)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let sql = dependency_column_sql(&source.read_sql(), column, read_cast(&field_type))?;
    let row = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(row_id).fetch_optional(&mut **tx)
        .await.map_err(crate::error::internal)?;
    let row = row.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-8222f13d0e36",
            &[("v0", metadata.table_name), ("v1", row_id.to_string())],
        )
    })?;
    Cell::read(&row, "value", &field_type, metadata.currency.as_deref())
}

/// Reads `column` of the target row at `version`: the live row while it is
/// that version and not deleted, else its saved version, like a COPIED
/// projection reads it.
async fn load_linked_input_at(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    column: &str,
    row_id: i64,
    version: i64,
) -> Result<Cell, Status> {
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    if source.history() != crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions
        && version == 1
    {
        // Without saved versions the first version is the live row.
        return load_linked_input(tx, table_id, column, row_id).await;
    }
    let metadata = sqlx::query!(
        r#"SELECT c.field_type, c.currency, t.table_name
           FROM table_definition_columns c
           JOIN table_definitions t ON t.id = c.table_definition_id AND t.deleted = FALSE
           WHERE c.table_definition_id = $1 AND c.physical_name = $2"#,
        table_id,
        column,
    ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let field_type = crate::table_definition::models::parse_field_type(&metadata.field_type)?;
    ensure_identifier(column, "physical column")?;
    let row = if source.history() == crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions {
        let at_version = crate::catalog::shared::link_paths::join_at_version(
            &source, table_id, "current_row", "$2::BIGINT", "frozen_row",
        );
        // Lock the row like a live read: the result rests on this version.
        let sql = format!(
            "SELECT frozen_row.\"{column}\"{cast} AS value FROM {physical} current_row {at_version} \
             WHERE current_row.id = $1{scope} AND frozen_row.id IS NOT NULL \
               AND (current_row.deleted = FALSE OR frozen_row_saved_version.id IS NOT NULL) \
             FOR SHARE OF current_row",
            cast = read_cast(&field_type),
            physical = source.physical_relation(),
            scope = source.owner_column().map(|owner| format!(
                " AND current_row.{} = {}",
                crate::catalog::shared::schema_qualifier::quote_identifier(owner),
                source.schema_id,
            )).unwrap_or_default(),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql)).bind(row_id).bind(version).fetch_optional(&mut **tx)
            .await.map_err(crate::error::internal)?
    } else {
        None
    };
    let row = row.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-8222f13d0e36",
            &[("v0", metadata.table_name), ("v1", row_id.to_string())],
        )
    })?;
    Cell::read(&row, "value", &field_type, metadata.currency.as_deref())
}

fn dependency_column_sql(source: &str, column: &str, cast: &str) -> Result<String, Status> {
    ensure_identifier(column, "physical column")?;
    Ok(format!(
        "SELECT \"{column}\"{cast} AS value FROM {source} dependency \
         WHERE id = $1 AND deleted = FALSE"
    ))
}

pub(crate) async fn aggregate_dependency_value(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &PhysicalRow<Cell>,
    target_table: &str,
    operation: AggregateOperation,
    column: Option<&str>,
    path: &[RelationshipHop],
    field_type: Option<&FieldType>,
    currency: Option<&str>,
    issue: &mut Option<FieldState>,
) -> Result<ScriptValue, Status> {
    let is_money_aggregate = field_type
        .is_some_and(|field_type| field_type.is_money())
        && matches!(
            operation,
            AggregateOperation::Sum | AggregateOperation::Min | AggregateOperation::Max
        );
    let expression = match (operation, column) {
        (AggregateOperation::CountRows | AggregateOperation::Exists, None) => "COUNT(*)",
        (AggregateOperation::Sum, Some(_)) if is_money_aggregate => "COALESCE(SUM(value), 0)",
        (AggregateOperation::Sum, Some(_)) => "SUM(value)::NUMERIC",
        (AggregateOperation::Min, Some(_)) => "MIN(value)",
        (AggregateOperation::Max, Some(_)) => "MAX(value)",
        (AggregateOperation::Count, Some(_)) => "COUNT(value)",
        (AggregateOperation::CountDistinct, Some(_)) => "COUNT(DISTINCT value)",
        (AggregateOperation::Any, Some(_)) => "BOOL_OR(value)",
        (AggregateOperation::All, Some(_)) => "BOOL_AND(value)",
        (AggregateOperation::CountRows | AggregateOperation::Exists, _) => {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-ccab61f615df",
                &[("v0", format!("{}", operation))],
            ));
        }
        _ => {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-81cc0cd970c1",
                &[("v0", format!("{}", operation))],
            ));
        }
    };

    if path
        .last()
        .map(|hop| hop.to_table.as_str())
        .unwrap_or(current_table)
        != target_table
    {
        return Err(crate::error::internal(
            "Stored aggregate path ends at the wrong table",
        ));
    }

    let money_currency = if is_money_aggregate {
        let currency_code = currency.ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-8975a0c291f7",
                &[
                    ("v0", format!("{}", target_table)),
                    ("v1", format!("{}", column.unwrap_or_default())),
                ],
            )
        })?;
        money_from_decimal(Decimal::ZERO, currency_code).map_err(Status::failed_precondition)?;
        Some(currency_code)
    } else {
        None
    };

    if path.is_empty() && (current_row_id.is_none() || column.is_none_or(|name| row_data.contains_key(name))) {
        return pending_current_row_aggregate_value(operation, column, row_data, money_currency, field_type);
    }

    let pending_link = if let Some(first) = path
        .first()
        .filter(|hop| hop.fk_source_table == hop.from_table)
    {
        row_data
            .get(&first.fk_column)
            .map(|value| (first.fk_column.as_str(), value))
    } else {
        None
    };
    let (start_row_id, start_table, query_path) = if let Some((column, value)) = pending_link {
        if value.is_empty() {
            return empty_aggregate_value(operation, money_currency);
        }
        let row_id = value.link_id().ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7c907eacb149",
                &[("v0", format!("{}", column))],
            )
        })?;
        (row_id, path[0].to_table.as_str(), &path[1..])
    } else if let Some(row_id) = current_row_id {
        (row_id, current_table, path)
    } else {
        return empty_aggregate_value(operation, money_currency);
    };

    let sources = relationship_sources(tx, schema_name, start_table, query_path).await?;
    let reachable = reachable_rows_sql(
        schema_name,
        start_table,
        target_table,
        query_path,
        column,
        &sources,
    )?;

    let cast = match operation {
        AggregateOperation::Min | AggregateOperation::Max => field_type.map_or("", read_cast),
        _ => "",
    };
    let read_error =
        |error: sqlx::Error| crate::error::internal(format!("Related aggregate failed: {}", error));
    let mut live_source = None;
    if let Some(column) = column {
        let target = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx, schema_name, target_table,
        ).await?.table_definition_id;
        if live::is_live(tx, target, Some(column)).await? {
            live_source = Some((target, column));
        } else {
            let query = format!(
                "SELECT w.reason, w.source_table, w.source_id, w.source_column, w.basis_date
                 FROM ({reachable}) r JOIN table_row_waiting w ON w.row_id = r.id
                 WHERE w.table_definition_id = $2 AND w.target_column = $3
                 ORDER BY w.basis_date NULLS FIRST, w.row_id LIMIT 1",
            );
            if let Some((reason, source_table, source_id, source_column, date)) =
                sqlx::query_as::<_, (String, String, i64, String, Option<jiff_sqlx::Date>)>(sqlx::AssertSqlSafe(query))
                    .bind(start_row_id).bind(target).bind(column)
                    .fetch_optional(&mut **tx).await.map_err(read_error)?
            {
                waiting::merge(issue, Some(FieldState {
                    state: common::proto::kompress::tables_data::ValueState::Waiting.into(),
                    reason, source_table, source_id, source_column,
                    basis_date: date.map(|d| d.to_jiff().to_string()),
                }));
                return Ok(ScriptValue::Empty);
            }
        }
    }
    let row = if let Some((table, name)) = live_source {
        // A live input may itself be a projection or a formula. Its physical
        // NULL is never a substitute for the value the linked row exposes.
        let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM ({reachable}) r ORDER BY id",
        ))).bind(start_row_id).fetch_all(&mut **tx).await.map_err(read_error)?;
        if ids.is_empty() {
            return empty_aggregate_value(operation, money_currency);
        }
        let Some(row) = live::aggregate(tx, table, name, ids, expression, cast, issue).await? else {
            return Ok(ScriptValue::Empty);
        };
        row
    } else {
        let sql = format!("SELECT {expression}{cast} AS value FROM ({reachable}) reachable");
        sqlx::query(sqlx::AssertSqlSafe(sql)).bind(start_row_id)
            .fetch_one(&mut **tx).await.map_err(read_error)?
    };
    match operation {
        AggregateOperation::Exists => {
            let count: i64 = row.try_get("value").map_err(read_error)?;
            Ok(ScriptValue::Boolean(count != 0))
        }
        AggregateOperation::CountRows | AggregateOperation::Count | AggregateOperation::CountDistinct => {
            let count: i64 = row.try_get("value").map_err(read_error)?;
            Ok(ScriptValue::Decimal(count.into()))
        }
        AggregateOperation::Any | AggregateOperation::All => {
            let value: Option<bool> = row.try_get("value").map_err(read_error)?;
            Ok(value.map_or(ScriptValue::Empty, ScriptValue::Boolean))
        }
        AggregateOperation::Sum if money_currency.is_none() => {
            Ok(stored_decimal::read_optional(&row, "value")
                .map_err(read_error)?
                .map_or(ScriptValue::Empty, ScriptValue::Decimal))
        }
        AggregateOperation::Sum | AggregateOperation::Min | AggregateOperation::Max => {
            let field_type = field_type.ok_or_else(|| {
                crate::error::internal("Related aggregate column has no column type")
            })?;
            Cell::read(&row, "value", field_type, currency)?.script_value(Some(field_type))
        }
    }
}

fn pending_current_row_aggregate_value(
    operation: AggregateOperation,
    column: Option<&str>,
    row_data: &PhysicalRow<Cell>,
    money_currency: Option<&str>,
    field_type: Option<&FieldType>,
) -> Result<ScriptValue, Status> {
    if operation == AggregateOperation::CountRows {
        return Ok(ScriptValue::Decimal(Decimal::ONE));
    }
    if operation == AggregateOperation::Exists {
        return Ok(ScriptValue::Boolean(true));
    }

    let value = column
        .and_then(|column| row_data.get(column))
        .filter(|value| !value.is_empty());
    match (operation, money_currency) {
        (AggregateOperation::Count | AggregateOperation::CountDistinct, _) => Ok(
            ScriptValue::Decimal(if value.is_some() { Decimal::ONE } else { Decimal::ZERO }),
        ),
        (AggregateOperation::Sum, Some(currency_code)) if value.is_none() => {
            money_zero(currency_code)
        }
        (
            AggregateOperation::Sum
            | AggregateOperation::Min
            | AggregateOperation::Max
            | AggregateOperation::Any
            | AggregateOperation::All,
            _,
        ) => value.map_or(Ok(ScriptValue::Empty), |value| value.script_value(field_type)),
        (operation, _) => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-81cc0cd970c1",
            &[("v0", format!("{}", operation))],
        )),
    }
}

fn empty_aggregate_value(
    operation: AggregateOperation,
    money_currency: Option<&str>,
) -> Result<ScriptValue, Status> {
    match (operation, money_currency) {
        (
            AggregateOperation::Count
            | AggregateOperation::CountDistinct
            | AggregateOperation::CountRows,
            _,
        ) => Ok(ScriptValue::Decimal(Decimal::ZERO)),
        (AggregateOperation::Exists, _) => Ok(ScriptValue::Boolean(false)),
        (AggregateOperation::Sum, Some(currency_code)) => money_zero(currency_code),
        (
            AggregateOperation::Sum
            | AggregateOperation::Min
            | AggregateOperation::Max
            | AggregateOperation::Any
            | AggregateOperation::All,
            _,
        ) => Ok(ScriptValue::Empty),
    }
}

fn money_zero(currency_code: &str) -> Result<ScriptValue, Status> {
    money_from_decimal(Decimal::ZERO, currency_code)
        .map(ScriptValue::Money)
        .map_err(Status::failed_precondition)
}

pub(crate) async fn relationship_sources(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    start_table: &str,
    path: &[RelationshipHop],
) -> Result<HashMap<String, String>, Status> {
    let mut sources = HashMap::new();
    for table in std::iter::once(start_table).chain(path.iter().map(|hop| hop.to_table.as_str())) {
        if !sources.contains_key(table) {
            sources.insert(
                table.to_string(),
                crate::catalog::shared::schema_qualifier::qualify_table_name_for_data(
                    &mut **tx, schema_name, table,
                ).await?,
            );
        }
    }
    Ok(sources)
}

fn reachable_rows_sql(
    schema_name: &str,
    start_table: &str,
    target_table: &str,
    path: &[RelationshipHop],
    physical_column: Option<&str>,
    sources: &HashMap<String, String>,
) -> Result<String, Status> {
    if let Some(column) = physical_column {
        ensure_identifier(column, "physical column")?;
    }
    let from = relationship_from_sql(schema_name, start_table, target_table, path, sources)?;
    Ok(format!(
        "SELECT DISTINCT t{}.id{} {from} WHERE t0.id = $1 AND t0.deleted = FALSE",
        path.len(),
        physical_column
            .map(|column| format!(", t{}.\"{}\" AS value", path.len(), column))
            .unwrap_or_default(),
    ))
}

/// Read the same path for an aggregate and for changes to its inputs. The
/// caller chooses which end to constrain and must filter deleted start rows.
pub(crate) fn relationship_from_sql(
    schema_name: &str,
    start_table: &str,
    target_table: &str,
    path: &[RelationshipHop],
    sources: &HashMap<String, String>,
) -> Result<String, Status> {
    ensure_identifier(schema_name, "schema")?;
    ensure_table_identifier(start_table)?;
    ensure_table_identifier(target_table)?;
    for hop in path {
        ensure_table_identifier(&hop.to_table)?;
        ensure_identifier(&hop.fk_column, "relationship foreign key")?;
    }

    let source = |table: &str| {
        sources
            .get(table)
            .ok_or_else(|| crate::error::internal("Missing relationship table source"))
    };
    let mut sql = format!("FROM {} t0", source(start_table)?);
    for (index, hop) in path.iter().enumerate() {
        let condition = if hop.fk_source_table == hop.from_table {
            format!("t{}.id = t{}.\"{}\"", index + 1, index, hop.fk_column)
        } else {
            format!("t{}.\"{}\" = t{}.id", index + 1, hop.fk_column, index)
        };
        sql.push_str(&format!(
            " JOIN {} t{} ON {} AND t{}.deleted = FALSE",
            source(&hop.to_table)?,
            index + 1,
            condition,
            index + 1
        ));
    }
    if path
        .last()
        .map(|hop| hop.to_table.as_str())
        .unwrap_or(start_table)
        != target_table
    {
        return Err(crate::error::internal(
            "Stored aggregate path ends at the wrong table",
        ));
    }
    Ok(sql)
}


fn is_prohibited_reference_type(field_type: &FieldType) -> bool {
    field_type.prohibits_script_reference()
}

fn ensure_identifier(identifier: &str, kind: &str) -> Result<(), Status> {
    if crate::catalog::shared::object_naming::is_physical_identifier(identifier) {
        Ok(())
    } else {
        Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-910e1ce262c8",
            &[
                ("v0", format!("{}", kind)),
                ("v1", format!("{}", identifier)),
            ],
        ))
    }
}

fn ensure_table_identifier(identifier: &str) -> Result<(), Status> {
    crate::table_definition::operations::post_table_definition::validate_table_identifier(
        identifier,
        TableIdentifierKind::Reference {
            label: "Stored table name",
        },
    )
    .map(|_| ())
    .map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-6a6afc04b21d",
            &[("v0", format!("{}", identifier))],
        )
    })
}

fn missing_dependency_context() -> Status {
    crate::error::internal("Failed to read script dependency: missing context_info")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn script_target_metadata_decodes_by_name_not_position(pool: sqlx::PgPool) {
        let target = sqlx::query_as::<_, ScriptTargetMetadata>(
            "SELECT '13'::text AS physical_name, 'half_up'::text AS rounding, 'EUR'::text AS currency, 'money'::text AS target_column_type",
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(target.target_column_type, FieldType::Money);
        assert_eq!(target.currency.as_deref(), Some("EUR"));
        assert_eq!(target.physical_name, "13");
        assert_eq!(
            target.rounding,
            common::proto::kompress::table_definition::MoneyRounding::HalfUp
        );

        for invalid in ["", "NONE", "half-up", "unknown"] {
            let row = sqlx::query(
                r#"
                SELECT '13'::text AS physical_name,
                    $1::text AS rounding,
                    'EUR'::text AS currency,
                    'money'::text AS target_column_type
                "#,
            )
            .bind(invalid)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(
                <ScriptTargetMetadata as sqlx::FromRow<'_, sqlx::postgres::PgRow>>::from_row(&row)
                    .is_err()
            );
            assert!(crate::column_types::money::read_rounding(&row, "rounding").is_err());
        }
    }

    #[test]
    fn boolean_script_inputs_preserve_their_type() {
        for expected in [true, false] {
            let value = Cell::Boolean(expected).script_value(Some(&FieldType::Boolean)).unwrap();
            let context = SteelContext::new(
                HashMap::from([(("orders".to_string(), "approved".to_string()), value)]),
                HashMap::new(),
                HashSet::new(),
                None,
            );
            assert!(matches!(
                context.steel_get_column("orders", "approved").unwrap(),
                steel::rvals::SteelVal::BoolV(actual) if actual == expected
            ));
        }
        for raw in ["true", "false", "#true", "#false"] {
            assert!(matches!(
                Cell::Text(raw.to_string()).script_value(Some(&FieldType::Text)).unwrap(),
                ScriptValue::Text(value) if value == raw
            ));
        }
    }

    #[tokio::test]
    async fn boolean_script_inputs_branch_correctly_in_all_execution_modes() {
        use crate::steel::execution::{execute_script, execute_script_with_reused_engine};

        let script = r#"(if (steel_get_column "orders" "approved") "yes" "no")"#;
        for mode in 0..2 {
            for (approved, expected) in [(false, "no"), (true, "yes"), (false, "no")] {
                let context = SteelContext::new(
                    HashMap::from([(
                        ("orders".to_string(), "approved".to_string()),
                        ScriptValue::Boolean(approved),
                    )]),
                    HashMap::new(),
                    HashSet::new(),
                    None,
                );
                let result = match mode {
                    0 => execute_script(script.to_string(), context).await,
                    _ => execute_script_with_reused_engine(script.to_string(), context).await,
                }
                .unwrap();
                let (values, effects) = result.into_values_and_ledger_effects();
                assert!(
                    matches!(values.as_slice(), [ScriptValue::Text(value)] if value == expected),
                    "execution mode {mode}"
                );
                assert!(effects.is_empty());
            }
        }
    }

    #[test]
    fn script_snapshot_sql_accepts_supported_table_names() {
        for table_name in ["Invoices", "2026_Invoices", "Invoice-Lines", "sales_2026"] {
            let source = crate::catalog::shared::schema_qualifier::qualified_table_name(
                "finance", table_name,
            );
            let sql = dependency_column_sql(&source, "1", "")
                .expect("supported table name must remain usable by Steel");

            assert!(sql.contains(&format!("\"finance\".\"{table_name}\"")));
        }
    }

    #[test]
    fn aggregate_reachability_uses_physical_columns_and_filters_deleted_rows() {
        let path = vec![RelationshipHop {
            from_table: "invoice".to_string(),
            to_table: "item".to_string(),
            fk_source_table: "item".to_string(),
            fk_column: "4".to_string(),
        }];

        let sql = reachable_rows_sql(
            "finance",
            "invoice",
            "item",
            &path,
            Some("column_2"),
            &HashMap::from([
                ("invoice".into(), "\"finance\".\"invoice\"".into()),
                ("item".into(), "\"finance\".\"item\"".into()),
            ]),
        )
        .expect("valid relationship path should produce SQL");

        assert!(sql.contains("\"finance\".\"invoice\" t0"));
        assert!(sql.contains("t1.\"column_2\" AS value"));
        assert!(!sql.contains("has_input"));
        assert!(sql.contains("t1.deleted = FALSE"));
        assert!(sql.contains("t0.deleted = FALSE"));
        assert!(sql.contains("t1.\"4\" = t0.id"));
    }

    #[test]
    fn temporal_columns_are_available_to_script_snapshots() {
        assert!(!is_prohibited_reference_type(&FieldType::Instant(common::field_type::FieldPrecision::new(6).unwrap())));
        assert!(!is_prohibited_reference_type(&FieldType::RawDateTime(common::field_type::FieldPrecision::new(3).unwrap())));
        assert!(!is_prohibited_reference_type(&FieldType::Date));
        assert!(!is_prohibited_reference_type(&FieldType::Time(common::field_type::FieldPrecision::new(6).unwrap())));
        assert!(!is_prohibited_reference_type(&FieldType::Duration(common::field_type::FieldPrecision::new(6).unwrap())));
        assert!(!is_prohibited_reference_type(&FieldType::Period));
        assert!(is_prohibited_reference_type(&FieldType::BigInt));
    }

    #[test]
    fn aggregate_reachability_rejects_a_path_ending_at_another_table() {
        let path = vec![RelationshipHop {
            from_table: "invoice".to_string(),
            to_table: "item".to_string(),
            fk_source_table: "item".to_string(),
            fk_column: "4".to_string(),
        }];

        let error = reachable_rows_sql(
            "finance",
            "invoice",
            "payment",
            &path,
            None,
            &HashMap::from([
                ("invoice".into(), "\"finance\".\"invoice\"".into()),
                ("item".into(), "\"finance\".\"item\"".into()),
            ]),
        )
        .expect_err("wrong terminal table must be rejected");

        assert_eq!(error.code(), tonic::Code::Internal);
        assert!(error.message().starts_with("Internal server error: "));
        assert!(error.message().contains("reference: "));
        assert!(
            error
                .message()
                .contains("Stored aggregate path ends at the wrong table")
        );
    }

    #[test]
    fn pending_current_row_aggregates_use_the_unsaved_row() {
        let row_data = PhysicalRow::from_storage(HashMap::from([(
            "amount".to_string(),
            Cell::Decimal(Decimal::new(1250, 2)),
        )]));

        let ScriptValue::Decimal(sum) = pending_current_row_aggregate_value(
            AggregateOperation::Sum,
            Some("amount"),
            &row_data,
            None,
            Some(&FieldType::Numeric),
        )
        .expect("pending sum should use the current value") else {
            panic!("plain pending sum expected");
        };
        let ScriptValue::Decimal(count_rows) = pending_current_row_aggregate_value(
            AggregateOperation::CountRows,
            None,
            &row_data,
            None,
            Some(&FieldType::Numeric),
        )
        .expect("pending row should count itself") else {
            panic!("plain row count expected");
        };

        assert_eq!(sum, Decimal::new(1250, 2));
        assert_eq!(count_rows, Decimal::ONE);
    }

    #[test]
    fn pending_unreachable_relationship_uses_empty_set_aggregates() {
        let ScriptValue::Decimal(count_rows) =
            empty_aggregate_value(AggregateOperation::CountRows, None)
                .expect("an unreachable pending relationship should contain no rows")
        else {
            panic!("plain row count expected");
        };
        let ScriptValue::Boolean(exists) = empty_aggregate_value(AggregateOperation::Exists, None)
            .expect("an unreachable pending relationship should not exist")
        else {
            panic!("plain existence value expected");
        };
        let ScriptValue::Money(sum) = empty_aggregate_value(AggregateOperation::Sum, Some("EUR"))
            .expect("an empty money aggregate should have a typed zero sum")
        else {
            panic!("money sum expected");
        };

        assert_eq!(count_rows, Decimal::ZERO);
        assert!(!exists);
        assert_eq!(*sum.amount(), Decimal::ZERO);
        assert_eq!(sum.currency().iso_alpha_code, "EUR");
    }
}
