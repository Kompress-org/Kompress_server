use common::field_type::FieldType;
use crate::table_script::validation::ScriptFieldTypePolicy;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_script::dependencies::{AggregateOperation, DependencyKind};
use common::money::MoneyRounding;
use std::collections::{BTreeSet, HashMap, HashSet};

use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::catalog::shared::cell::{Cell, read_cast};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::{row_currency, stored_decimal};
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
    let target = sqlx::query!(
        r#"SELECT script.target_column_type, target_column.currency, owner.id,
                  target_column.currency_column, target_column.currency_fill,
                  target_column.currency_source_link, target_column.currency_source_column,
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
    let row_currency = row_currency::decode(target.currency_column, target.currency_fill,
        target.currency_source_link, target.currency_source_column).map_err(crate::error::internal)?;
    let table_id = target.id;
    let target = ScriptTargetMetadata {
        target_column_type: target.target_column_type.try_into().map_err(crate::error::internal)?,
        currency: target.currency,
        rounding: target.rounding.try_into().map_err(crate::error::internal)?,
        physical_name: target.physical_name,
    };
    let target_money_currency = if row_currency.is_row_money() {
        row_currency::currency_for_write(tx, table_id, row_data, &row_currency).await?
    } else if target.target_column_type.is_money() {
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
    let mut missing_money_sum = false;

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
                    ..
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
                            linked.get(tx, target_table_id, &column, row_id, link_column_id, row_data, current_row_id).await?
                                .script_value(field_type.as_ref())?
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
                    target_money_currency.as_deref(),
                )
                .await?;
                if operation == AggregateOperation::Sum && field_type.as_ref().is_some_and(FieldType::is_money)
                    && matches!(value, ScriptValue::Empty)
                {
                    missing_money_sum = true;
                }
                aggregate_values.insert(
                    (operation, table, column.unwrap_or_default(), via_table),
                    value,
                );
            }
            DependencyKind::LedgerEffect => {}
        }
    }

    let mut context = SteelContext::new(
        column_values,
        aggregate_values,
        row_data.iter().filter(|(_, value)| !value.is_empty()).map(|(name, _)| name.clone()).collect(),
        target_money_currency,
    )
    .with_own_column_values(own_column_values)
    .with_money_rounding(target.rounding);
    context.missing_money_sum = missing_money_sum;
    Ok(context)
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
    if decision == common::steel::presence::DerivationDecision::Empty || context.missing_money_sum {
        if context.missing_money_sum {
            context.record_aggregate_reads();
        }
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
                (None, ScriptDependencyContext::ColumnAccess { column, name_in_script, .. })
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
                        &table, AggregateOperation::CountRows, None, &path, None, None, None).await?;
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
    // Two links to the same generation can have copied different results.
    values: HashMap<(i64, Option<i64>, i64, String), Cell>,
    pub(crate) refreshed: HashSet<String>,
    pub(crate) original: Option<i64>,
    pub(crate) restored: std::collections::BTreeMap<String, Option<crate::tables_data::operations::link_positions::LinkPosition>>,
    /// A preview runs in a read only transaction, which cannot lock rows.
    preview: bool,
}

impl LinkedInputs {
    /// The inputs a save of `row_data` would read. A link sent with a version
    /// accepts the present values of its record.
    pub(crate) fn preview(row_data: &PhysicalRow<Cell>) -> Self {
        let accepted = row_data.iter()
            .filter(|(_, cell)| matches!(cell, Cell::Link { version: Some(_), .. }))
            .map(|(name, _)| name.clone());
        Self { refreshed: accepted.collect(), preview: true, ..Self::default() }
    }

    pub(crate) async fn get(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        column: &str,
        row_id: i64,
        link_column_id: i64,
        row_data: &PhysicalRow<Cell>,
        current_row_id: Option<i64>,
    ) -> Result<Cell, Status> {
        let current_row_id = current_row_id.or_else(|| match row_data.get("id") {
            Some(Cell::Integer(id)) => Some(*id),
            _ => None,
        });
        let key = (link_column_id, current_row_id, row_id, column.to_owned());
        if let Some(value) = self.values.get(&key) {
            return Ok(value.clone());
        }
        let value = self.read(tx, table_id, column, row_id, link_column_id, row_data, current_row_id).await?;
        self.values.insert(key, value.clone());
        Ok(value)
    }

    async fn read(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        column: &str,
        row_id: i64,
        link_column_id: i64,
        row_data: &PhysicalRow<Cell>,
        current_row_id: Option<i64>,
    ) -> Result<Cell, Status> {
        let link = sqlx::query!(
            r#"SELECT link.source_table_id, link.mode, link.version_column_name,
                      link_column.physical_name AS link_name,
                      EXISTS (SELECT 1 FROM table_definition_link_projections p
                              WHERE p.output_column_id = link.column_id) AS "projected!"
               FROM table_definition_links link
               JOIN table_definition_columns link_column ON link_column.id = link.column_id
               WHERE link.column_id = $1"#,
            link_column_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let copied = crate::table_definition::models::parse_link_mode(link.mode)?
            == common::proto::kompress::table_definition::LinkMode::Copied;
        let version = match row_data.get(&link.link_name) {
            Some(Cell::Link { version: Some(version), .. }) => Some(*version),
            _ => match row_data.get(&link.version_column_name) {
                Some(Cell::Integer(version)) => Some(*version),
                _ => None,
            },
        };
        let inherited = if copied && link.projected && self.original.is_none() {
            crate::tables_data::operations::link_positions::projected_position(
                tx, link.source_table_id, &link.link_name, row_data, current_row_id.is_some(),
            ).await?
        } else {
            None
        };
        let position = if copied && let Some(restored) = self.restored.get(&link.version_column_name) {
            restored.clone()
        } else if inherited.is_some() {
            inherited
        } else if copied && self.refreshed.contains(&link.link_name) {
            // Explicit acceptance also refreshes a copy within the same version.
            None
        } else if let Some(id) = current_row_id.or(self.original.filter(|_| copied)) {
            crate::tables_data::operations::link_positions::referenced_position(
                tx, link.source_table_id, id, 0, &link.version_column_name,
            ).await?
        } else {
            None
        };
        if let Some(pin) = position.filter(|pin| pin.table == table_id && pin.id == row_id
            && (!copied || version.is_none_or(|v| v == pin.version)))
        {
            if let Some(captured) = pin.cells.get(column) {
                let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
                    &mut **tx, table_id, &[],
                ).await.map_err(crate::error::internal)?;
                let mapping = mappings.iter().find(|c| c.physical_name == column)
                    .ok_or_else(|| crate::error::data_loss("Missing copied input column"))?;
                return captured.read(mapping);
            }
            if pin.versioned.as_ref().is_some_and(|names| !names.contains(column)) {
                return Ok(Cell::Empty);
            }
            return load_linked_input_at(tx, table_id, column, row_id, pin.version, !self.preview).await;
        }
        if copied && let Some(version) = version {
            return load_linked_input_at(tx, table_id, column, row_id, version, !self.preview).await;
        }
        load_linked_input(tx, table_id, column, row_id, !self.preview).await
    }
}

async fn load_linked_input(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    column: &str,
    row_id: i64,
    lock: bool,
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
    let (extra, currency_col) = if field_type.is_money() && metadata.currency.is_none() {
        let (sql, _, col) =
            row_currency::input_currency_sql_with_column(tx, table_id, column, "dependency.")
                .await?;
        (format!(", {sql} AS currency"), col)
    } else {
        (String::new(), None)
    };
    let mut needed = vec![column];
    if let Some(col) = currency_col.as_deref() {
        needed.push(col);
    }
    let source = crate::catalog::shared::link_paths::load_columns(&mut **tx, table_id, &needed).await?;
    // The script's result rests on this row, so it stays locked until the
    // write commits. The read source may be a subquery that cannot be locked;
    // the physical relation it reads is a table for every kind of table.
    if lock {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT 1 FROM {} WHERE id = $1 AND {} FOR SHARE",
            source.physical_relation(),
            source.scope_predicate(),
        )))
        .bind(row_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    let sql = dependency_column_sql(&source.read_sql(), column, read_cast(&field_type), &extra)?;
    let row = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(row_id).fetch_optional(&mut **tx)
        .await.map_err(crate::error::internal)?;
    let row = row.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-8222f13d0e36",
            &[("v0", metadata.table_name), ("v1", row_id.to_string())],
        )
    })?;
    let currency = if extra.is_empty() { metadata.currency } else {
        row.try_get("currency").map_err(crate::error::internal)?
    };
    Cell::read(&row, "value", &field_type, currency.as_deref())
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
    lock: bool,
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
    ensure_identifier(column, "physical column")?;
    let (extra, currency_col) = if field_type.is_money() && metadata.currency.is_none() {
        let (sql, _, col) =
            row_currency::input_currency_sql_with_column(tx, table_id, column, "frozen_row.")
                .await?;
        (format!(", {sql} AS currency"), col)
    } else {
        (String::new(), None)
    };
    let mut needed = vec![column];
    if let Some(col) = currency_col.as_deref() {
        needed.push(col);
    }
    let source = crate::catalog::shared::link_paths::load_columns(&mut **tx, table_id, &needed).await?;
    if source.history() != crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions
        && version == 1
    {
        // Without saved versions the first version is the live row.
        return load_linked_input(tx, table_id, column, row_id, lock).await;
    }
    let row = if source.history() == crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions {
        let at_version = crate::catalog::shared::link_paths::join_at_version(
            &source, table_id, "current_row", "$2::BIGINT", "frozen_row",
        );
        // Lock the row like a live read: the result rests on this version.
        let sql = format!(
            "SELECT frozen_row.\"{column}\"{cast} AS value{extra} FROM {physical} current_row {at_version} \
             WHERE current_row.id = $1{scope} AND frozen_row.id IS NOT NULL \
               AND (current_row.deleted = FALSE OR frozen_row_saved_version.id IS NOT NULL){lock}",
            lock = if lock { " FOR SHARE OF current_row" } else { "" },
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
    let currency = if extra.is_empty() { metadata.currency } else {
        row.try_get("currency").map_err(crate::error::internal)?
    };
    Cell::read(&row, "value", &field_type, currency.as_deref())
}

fn dependency_column_sql(source: &str, column: &str, cast: &str, extra: &str) -> Result<String, Status> {
    ensure_identifier(column, "physical column")?;
    Ok(format!(
        "SELECT \"{column}\"{cast} AS value{extra} FROM {source} dependency \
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
    result_currency: Option<&str>,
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

    let money_currency = if is_money_aggregate { currency.or(result_currency) } else { None };

    if path.is_empty()
        && (current_row_id.is_none()
            || column.is_none()
            || column.is_some_and(|column| row_data.contains_key(column)))
    {
        return pending_current_row_aggregate_value(operation, column, row_data, field_type);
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

    let mut needed_columns: HashMap<&str, BTreeSet<String>> = HashMap::new();
    needed_columns.entry(start_table).or_default();
    for hop in query_path {
        needed_columns.entry(hop.to_table.as_str()).or_default();
        if hop.fk_source_table == hop.from_table {
            needed_columns
                .entry(hop.from_table.as_str())
                .or_default()
                .insert(hop.fk_column.clone());
        } else {
            needed_columns
                .entry(hop.to_table.as_str())
                .or_default()
                .insert(hop.fk_column.clone());
        }
    }
    if let Some(column) = column {
        needed_columns
            .entry(target_table)
            .or_default()
            .insert(column.to_owned());
    }
    let mut resolved_ids: HashMap<&str, i64> = HashMap::new();
    let dynamic = if is_money_aggregate && currency.is_none() {
        let target = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx, schema_name, target_table,
        ).await?;
        resolved_ids.insert(target_table, target.table_definition_id);
        let (sql, display_name, needed_col) = row_currency::input_currency_sql_with_column(
            tx,
            target.table_definition_id,
            column.unwrap_or_default(),
            &format!("t{}.", query_path.len()),
        )
        .await?;
        if let Some(col) = needed_col {
            needed_columns.entry(target_table).or_default().insert(col);
        }
        Some((sql, display_name))
    } else {
        None
    };
    let mut sources = HashMap::new();
    for table in
        std::iter::once(start_table).chain(query_path.iter().map(|hop| hop.to_table.as_str()))
    {
        if !sources.contains_key(table) {
            let table_id = match resolved_ids.get(table).copied() {
                Some(id) => id,
                None => {
                    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
                        &mut **tx, schema_name, table,
                    )
                    .await?;
                    resolved_ids.insert(table, resolved.table_definition_id);
                    resolved.table_definition_id
                }
            };
            let cols = needed_columns
                .get(table)
                .map(|set| set.iter().map(String::as_str).collect::<Vec<_>>())
                .unwrap_or_default();
            let loaded = crate::catalog::shared::link_paths::load_columns(&mut **tx, table_id, &cols)
                .await?;
            sources.insert(table.to_string(), loaded.read_sql());
        }
    }
    let reachable = reachable_rows_sql(
        schema_name,
        start_table,
        target_table,
        query_path,
        column,
        dynamic.as_ref().map(|(sql, _)| sql.as_str()),
        &sources,
    )?;

    let cast = match operation {
        AggregateOperation::Min | AggregateOperation::Max => field_type.map_or("", read_cast),
        _ => "",
    };
    let money_sum = is_money_aggregate && operation == AggregateOperation::Sum;
    let sql = if money_sum {
        // A missing price has no currency to add. Still reject a mixture of
        // currencies among the amounts that are present.
        let currencies = if dynamic.is_some() {
            ", MIN(currency) AS currency, COUNT(DISTINCT currency) FILTER (WHERE value IS NOT NULL) > 1 AS mixed"
        } else {
            ""
        };
        format!("SELECT {expression} AS value, COUNT(value) <> COUNT(*) AS incomplete{currencies}
                 FROM ({reachable}) reachable")
    } else if dynamic.is_some() {
        format!("SELECT {expression}{cast} AS value, currency FROM ({reachable}) reachable
                 WHERE value IS NOT NULL GROUP BY currency LIMIT 2")
    } else {
        format!("SELECT {expression}{cast} AS value FROM ({reachable}) reachable")
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(start_row_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Related aggregate failed: {}", error)))?;
    let Some(row) = rows.first() else {
        return empty_aggregate_value(operation, money_currency);
    };
    if let Some((_, name)) = &dynamic
        && (rows.len() > 1 || (money_sum && row.try_get::<bool, _>("mixed").map_err(crate::error::internal)?))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument, "server-script-mixed-currencies",
            &[("v0", target_table.to_string()), ("v1", name.clone())],
        ));
    }
    if money_sum && row.try_get::<bool, _>("incomplete").map_err(crate::error::internal)? {
        return Ok(ScriptValue::Empty);
    }
    let currency = if dynamic.is_some() {
        let Some(currency) = row.try_get::<Option<&str>, _>("currency").map_err(crate::error::internal)? else {
            return empty_aggregate_value(operation, money_currency);
        };
        Some(currency)
    } else {
        currency
    };
    let read_error =
        |error: sqlx::Error| crate::error::internal(format!("Related aggregate failed: {}", error));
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
        AggregateOperation::Sum if !is_money_aggregate => {
            Ok(stored_decimal::read_optional(row, "value")
                .map_err(read_error)?
                .map_or(ScriptValue::Empty, ScriptValue::Decimal))
        }
        AggregateOperation::Sum | AggregateOperation::Min | AggregateOperation::Max => {
            let field_type = field_type.ok_or_else(|| {
                crate::error::internal("Related aggregate column has no column type")
            })?;
            Cell::read(row, "value", field_type, currency)?.script_value(Some(field_type))
        }
    }
}

fn pending_current_row_aggregate_value(
    operation: AggregateOperation,
    column: Option<&str>,
    row_data: &PhysicalRow<Cell>,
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
    match operation {
        AggregateOperation::Count | AggregateOperation::CountDistinct => Ok(
            ScriptValue::Decimal(if value.is_some() { Decimal::ONE } else { Decimal::ZERO }),
        ),
        AggregateOperation::Sum
        | AggregateOperation::Min
        | AggregateOperation::Max
        | AggregateOperation::Any
        | AggregateOperation::All => value.map_or(Ok(ScriptValue::Empty), |value| value.script_value(field_type)),
        operation => Err(crate::i18n::status_args(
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

fn reachable_rows_sql(
    schema_name: &str,
    start_table: &str,
    target_table: &str,
    path: &[RelationshipHop],
    physical_column: Option<&str>,
    currency: Option<&str>,
    sources: &HashMap<String, String>,
) -> Result<String, Status> {
    ensure_identifier(schema_name, "schema")?;
    ensure_table_identifier(start_table)?;
    ensure_table_identifier(target_table)?;
    if let Some(column) = physical_column {
        ensure_identifier(column, "physical column")?;
    }
    for hop in path {
        ensure_table_identifier(&hop.to_table)?;
        ensure_identifier(&hop.fk_column, "relationship foreign key")?;
    }

    let source = |table: &str| {
        sources
            .get(table)
            .ok_or_else(|| crate::error::internal("Missing relationship table source"))
    };
    let mut sql = format!(
        "SELECT DISTINCT t{}.id{}{} FROM {} t0",
        path.len(),
        physical_column
            .map(|column| format!(", t{}.\"{}\" AS value", path.len(), column))
            .unwrap_or_default(),
        currency.map(|sql| format!(", {sql} AS currency")).unwrap_or_default(),
        source(start_table)?,
    );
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
    sql.push_str(" WHERE t0.id = $1 AND t0.deleted = FALSE");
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
            let sql = dependency_column_sql(&source, "1", "", "")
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
            None,
            &HashMap::from([
                ("invoice".into(), "\"finance\".\"invoice\"".into()),
                ("item".into(), "\"finance\".\"item\"".into()),
            ]),
        )
        .expect("valid relationship path should produce SQL");

        assert!(sql.contains("\"finance\".\"invoice\" t0"));
        assert!(sql.contains("t1.\"column_2\" AS value"));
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
            Some(&FieldType::Numeric),
        )
        .expect("pending sum should use the current value") else {
            panic!("plain pending sum expected");
        };
        let ScriptValue::Decimal(count_rows) = pending_current_row_aggregate_value(
            AggregateOperation::CountRows,
            None,
            &row_data,
            Some(&FieldType::Numeric),
        )
        .expect("pending row should count itself") else {
            panic!("plain row count expected");
        };

        assert_eq!(sum, Decimal::new(1250, 2));
        assert_eq!(count_rows, Decimal::ONE);

        let pending = PhysicalRow::from_storage(HashMap::from([("amount".to_string(), Cell::Empty)]));
        let sum = pending_current_row_aggregate_value(
            AggregateOperation::Sum,
            Some("amount"),
            &pending,
            Some(&FieldType::Money),
        ).unwrap();
        assert!(matches!(sum, ScriptValue::Empty));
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
