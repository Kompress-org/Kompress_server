//! Query-time link paths: virtual values, frozen snapshots and batched row labels.
use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use crate::catalog::shared::table_source::TableSource;
use sqlx::{PgExecutor, Postgres, Transaction};
use std::collections::{BTreeSet, HashMap, HashSet};
use tonic::Status;

mod labels;
mod matching;
#[cfg(test)]
mod tests;
pub(crate) use labels::*;
pub(crate) use matching::*;

#[derive(Clone, Debug)]
pub(crate) struct CompiledSource {
    pub(crate) live: String,
    snapshot: String,
    /// Live rows with the raw manual cell, explicit mode and underlying copy.
    pub(crate) overrides: Option<String>,
    pub(crate) virtual_columns: HashSet<String>,
}

/// The column an override-reading source names an overridable value's copied value.
pub(crate) fn copied_column(output: &str) -> String {
    format!("{output}:copied")
}

pub(crate) fn manual_column(output: &str) -> String {
    format!("{output}:manual")
}

/// A selective refresh overrides the shared link position for just one
/// physical output. Alias changes never change the key.
pub(crate) fn field_position_key(version: &str, output: &str) -> String {
    format!("$field:{version}:{output}")
}

impl CompiledSource {
    pub(crate) fn snapshot_sql(&self, snapshot: &str) -> String {
        // Bind the input before entering compiled subqueries so their aliases
        // cannot capture references in the caller's snapshot expression.
        // Keep PostgreSQL from inlining the entire source row into every projected field.
        format!("(SELECT frozen.* FROM (SELECT {snapshot} AS value OFFSET 0) link_snapshot CROSS JOIN LATERAL ({}) frozen)",
            self.snapshot)
    }
}

struct CatalogTable {
    source: TableSource,
    columns: Vec<String>,
    projections: Vec<CatalogProjection>,
    invoice_status: Option<String>,
}

struct CatalogProjection {
    output: String,
    output_version: Option<String>,
    link: String,
    version_column_name: String,
    source: String,
    target_id: i64,
    field_type: common::field_type::FieldType,
    mode: common::proto::kompress::table_definition::LinkMode,
    row_currency: common::row_currency::RowCurrency,
    currency_target_id: Option<i64>,
    currency_version: Option<String>,
    source_version: Option<String>,
    overridable: bool,
}

pub(crate) async fn load(
    executor: impl PgExecutor<'_>,
    table_id: i64,
    include_deleted: bool,
    replacement: Option<TableSource>,
) -> Result<TableSource, Status> {
    load_selected(executor, Some(table_id), None, None, include_deleted, replacement, None).await
}

pub(crate) async fn load_columns(
    executor: impl PgExecutor<'_>,
    table_id: i64,
    columns: &[&str],
) -> Result<TableSource, Status> {
    load_selected(executor, Some(table_id), None, None, false, None, Some(columns)).await
}

pub(crate) async fn load_named(
    executor: impl PgExecutor<'_>,
    profile: &str,
    table: &str,
) -> Result<TableSource, Status> {
    load_selected(executor, None, Some(profile), Some(common::alias::canonical_table_name(table)), false, None, None).await
}

async fn load_selected(
    executor: impl PgExecutor<'_>,
    table_id: Option<i64>,
    profile: Option<&str>,
    table: Option<String>,
    include_deleted: bool,
    replacement: Option<TableSource>,
    requested: Option<&[&str]>,
) -> Result<TableSource, Status> {
    let (replacement_schema, replacement_relation) = match replacement.as_ref() {
        Some(source) => match &source.storage {
            Some(storage) => (Some(storage.schema.as_str()), Some(storage.relation.as_str())),
            None => (Some(source.schema.as_str()), Some(source.relation.as_str())),
        },
        None => (None, None),
    };
    let rows = sqlx::query!(
        r#"WITH RECURSIVE root AS (SELECT definition.id FROM table_definitions definition JOIN schemas owner ON owner.id = definition.schema_id
              WHERE ($2 OR definition.deleted = FALSE)
                AND (definition.id = $1 OR ($1 IS NULL AND definition.canonical_table_name = $4
                     AND (owner.name = $3 OR definition.is_global = TRUE)))
              ORDER BY definition.is_global ASC LIMIT 1), reachable(id) AS (
             SELECT id FROM root
             UNION
             SELECT dependency.table_definition_id FROM reachable owner
             JOIN table_definition_columns output ON output.table_definition_id = owner.id
             JOIN table_definition_link_projections projection ON projection.output_column_id = output.id
             JOIN table_definition_columns source ON source.id = projection.source_column_id
             LEFT JOIN table_definition_columns currency_link_column
               ON currency_link_column.table_definition_id = source.table_definition_id
              AND currency_link_column.physical_name = source.currency_source_link
             LEFT JOIN table_definition_links currency_link ON currency_link.column_id = currency_link_column.id
             JOIN table_definition_columns dependency
               ON dependency.id = source.id OR (source.currency_fill = 'locked_to_source'
                   AND dependency.table_definition_id = currency_link.linked_table_id
                   AND dependency.physical_name = source.currency_source_column)
         )
         SELECT definition.id, (SELECT id FROM root) AS "root_id!", definition.schema_id, schema.name AS schema_name, definition.table_name, binding.storage AS "storage?",
                physical_columns.columns AS "columns!",
                output.physical_name AS "output?", output.field_type AS "field_type?", link_column.physical_name AS "link?",
                link.version_column_name AS "version_column_name?", projection.mode AS "projection_mode?", source_column.physical_name AS "source?",
                source_column.currency_column AS "currency_column?", source_column.currency_fill AS "currency_fill?",
                source_column.currency_source_link AS "currency_source_link?", source_column.currency_source_column AS "currency_source_column?",
                currency_link.linked_table_id AS "currency_target_id?",
                currency_link.version_column_name AS "currency_version?",
                source_column.table_definition_id AS "target_id?",
                source_link.version_column_name AS "source_version?",
                output_link.version_column_name AS "output_version?",
                projection.overridable AS "overridable?"
         FROM reachable
         JOIN table_definitions definition ON definition.id = reachable.id
         JOIN schemas schema ON schema.id = definition.schema_id
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         CROSS JOIN LATERAL (
             SELECT COALESCE(ARRAY(
                 SELECT attribute.attname::TEXT
                 FROM pg_attribute attribute
                 JOIN pg_class relation ON relation.oid = attribute.attrelid
                 JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
                 WHERE namespace.nspname = CASE
                     WHEN definition.id = (SELECT id FROM root) AND $6::TEXT IS NOT NULL THEN $6
                     ELSE COALESCE(binding.storage ->> 'schema', schema.name)
                 END
                   AND relation.relname = CASE
                     WHEN definition.id = (SELECT id FROM root) AND $7::TEXT IS NOT NULL THEN $7
                     ELSE COALESCE(binding.storage ->> 'relation', definition.table_name)
                 END
                   AND attribute.attnum > 0 AND NOT attribute.attisdropped
                 ORDER BY attribute.attnum
             ), ARRAY[]::TEXT[]) AS columns
         ) physical_columns
         LEFT JOIN table_definition_columns output ON output.table_definition_id = definition.id
           AND (output.field_type = $5 OR EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = output.id))
         LEFT JOIN table_definition_link_projections projection ON projection.output_column_id = output.id
         LEFT JOIN table_definition_links link ON link.column_id = projection.link_column_id
         LEFT JOIN table_definition_columns link_column ON link_column.id = link.column_id
         LEFT JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
         LEFT JOIN table_definition_columns currency_link_column
           ON currency_link_column.table_definition_id = source_column.table_definition_id
          AND currency_link_column.physical_name = source_column.currency_source_link
         LEFT JOIN table_definition_links currency_link ON currency_link.column_id = currency_link_column.id
         LEFT JOIN table_definition_links source_link ON source_link.column_id = source_column.id
         LEFT JOIN table_definition_links output_link ON output_link.column_id = output.id
         ORDER BY definition.id, output.ordinal"#,
        table_id, include_deleted, profile, table, common::field_type::FieldType::EinvoiceStatus.name(),
        replacement_schema, replacement_relation,
    ).fetch_all(executor).await.map_err(crate::error::internal)?;
    let table_id: i64 = rows.first().ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?
        .root_id;
    let mut catalog = HashMap::new();
    for row in rows {
        let id = row.id;
        if !catalog.contains_key(&id) {
            let source = crate::catalog::shared::table_source::from_metadata(
                row.schema_id,
                row.schema_name,
                row.table_name,
                row.storage,
            )?;
            catalog.insert(id, CatalogTable { source, columns: row.columns, projections: Vec::new(), invoice_status: None });
        }
        if let Some(output) = row.output {
            if row.target_id.is_none() {
                let owner = catalog.get_mut(&id).unwrap();
                if owner.invoice_status.replace(output).is_some() {
                    return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-status-single"));
                }
                continue;
            }
            let missing = || crate::error::internal("Linked value metadata is incomplete");
            let projection = CatalogProjection {
                output,
                output_version: row.output_version,
                link: row.link.ok_or_else(missing)?,
                version_column_name: row.version_column_name.ok_or_else(missing)?,
                source: row.source.ok_or_else(missing)?,
                target_id: row.target_id.ok_or_else(missing)?,
                field_type: crate::table_definition::models::decode_field_type(
                    &row.field_type.ok_or_else(missing)?,
                    "field_type",
                )
                .map_err(crate::error::internal)?,
                mode: crate::table_definition::models::parse_link_mode(
                    row.projection_mode.ok_or_else(missing)?,
                )?,
                row_currency: crate::column_types::row_currency::decode(
                    row.currency_column,
                    row.currency_fill,
                    row.currency_source_link,
                    row.currency_source_column,
                )
                .map_err(crate::error::internal)?,
                currency_target_id: row.currency_target_id,
                currency_version: row.currency_version,
                source_version: row.source_version,
                overridable: row.overridable.ok_or_else(missing)?,
            };
            catalog.get_mut(&id).unwrap().projections.push(projection);
        }
    }
    if let Some(source) = replacement {
        if let Some(table) = catalog.get_mut(&table_id) { table.source = source; }
    }
    compile(table_id, requested, &catalog)
}

fn compile(
    table_id: i64,
    requested: Option<&[&str]>,
    catalog: &HashMap<i64, CatalogTable>,
) -> Result<TableSource, Status> {
    let mut order = HashMap::new();
    order_dependencies(table_id, catalog, &mut order, &mut BTreeSet::new())?;
    let requested = requested.map(|columns| columns.iter().copied().collect::<BTreeSet<_>>());
    compile_table(table_id, requested.as_ref(), catalog, &order, &mut HashMap::new())
}

impl CatalogProjection {
    fn computed_currency(&self) -> bool {
        self.field_type == common::field_type::FieldType::Currency && self.row_currency.is_row_money()
    }

    fn target_column(&self) -> Option<&str> {
        if !self.computed_currency() {
            return Some(self.source.as_str());
        }
        match &self.row_currency {
            common::row_currency::RowCurrency::Amount { currency_column } => Some(currency_column.as_str()),
            common::row_currency::RowCurrency::SourceAmount { source, .. } => Some(source.link_column.as_str()),
            _ => None,
        }
    }

    fn currency_target(&self) -> Option<i64> {
        self.currency_target_id.filter(|_| self.computed_currency() && self.row_currency.amount_source().is_some())
    }

    fn currency_source_column(&self) -> Option<&str> {
        self.row_currency.amount_source().map(|source| source.source_column.as_str())
    }
}

// Validate the complete graph, even the paths a particular SELECT will omit.
// Each table's linked columns must also follow the links they use.
fn order_dependencies<'a>(
    table_id: i64,
    catalog: &'a HashMap<i64, CatalogTable>,
    order: &mut HashMap<i64, Vec<&'a CatalogProjection>>,
    visiting: &mut BTreeSet<i64>,
) -> Result<(), Status> {
    if order.contains_key(&table_id) { return Ok(()); }
    if !visiting.insert(table_id) { return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-f0f3cb4adc29")); }
    let table = catalog.get(&table_id)
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    let mut pending = table.projections.iter().collect::<Vec<_>>();
    let mut rows = Vec::with_capacity(pending.len());
    while !pending.is_empty() {
        let ready = pending
            .iter()
            .position(|row| !pending.iter().any(|other| other.output == row.link))
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-f0f3cb4adc29"))?;
        let row = pending.remove(ready);
        order_dependencies(row.target_id, catalog, order, visiting)?;
        if let Some(id) = row.currency_target() {
            order_dependencies(id, catalog, order, visiting)?;
        }
        rows.push(row);
    }
    visiting.remove(&table_id);
    order.insert(table_id, rows);
    Ok(())
}

fn compile_table<'a>(
    table_id: i64,
    requested: Option<&BTreeSet<&'a str>>,
    catalog: &'a HashMap<i64, CatalogTable>,
    order: &HashMap<i64, Vec<&'a CatalogProjection>>,
    compiled: &mut HashMap<(i64, Option<BTreeSet<&'a str>>), TableSource>,
) -> Result<TableSource, Status> {
    let table = &catalog[&table_id];
    // Module views may need columns other than the one the caller selects.
    let requested = requested.filter(|_| table.source.storage.is_none());
    let key = (table_id, requested.cloned());
    if let Some(source) = compiled.get(&key) { return Ok(source.clone()); }
    let mut owner = table.source.clone();
    // A projected link and its version are emitted together. Walk back
    // through input links until we reach a physically stored column.
    let mut needed = requested.cloned();
    let mut rows = Vec::new();
    for &row in order[&table_id].iter().rev() {
        if let Some(columns) = needed.as_mut() {
            let matches_output = columns.contains(row.output.as_str())
                || row.output_version.as_deref().is_some_and(|version| columns.contains(version));
            if !matches_output { continue; }
            columns.insert(row.link.as_str());
        }
        rows.push(row);
    }
    let invoice_status = table.invoice_status.as_deref()
        .filter(|column| requested.is_none_or(|wanted| wanted.contains(*column)));
    if rows.is_empty() && invoice_status.is_none() {
        return Ok(owner);
    }
    let physical = owner.physical_relation();
    let mut select = match invoice_status {
        Some(column) => crate::modules::einvoicing::schema::live_source(
            table_id,
            owner.schema_id,
            &physical,
            &table.columns,
            column,
        ),
        None => format!("SELECT * FROM {physical} WHERE {}", owner.scope_predicate()),
    };
    let mut snapshot_select = format!("SELECT * FROM jsonb_populate_record(NULL::{physical}, link_snapshot.value)");
    // Keep the copied value separate until the mode selects which cell
    // the row reads. A manual NULL must hide even a nonempty source.
    let mut overridden = Vec::new();
    let mut kept = Vec::new();
    let mut virtual_columns: HashSet<String> = rows
        .iter()
        .map(|row| row.output.clone())
        .collect();
    if let Some(column) = invoice_status {
        virtual_columns.insert(column.to_owned());
    }
    while let Some(row) = rows.pop() {
        let output = row.output.clone();
        let output_version = row.output_version.clone();
        let target_id = row.target_id;
        let target_requested = row.target_column().map(|column| BTreeSet::from([column]));
        let target = compile_table(target_id, target_requested.as_ref(), catalog, order, compiled)?;
        let link = row.link.clone();
        let version = row.version_column_name.clone();
        let source = row.source.clone();
        let field_type = row.field_type.clone();
        let sql_type = crate::table_definition::models::field_type_sql(&field_type)
            .ok_or_else(|| crate::error::internal("Linked value has no scalar SQL type"))?;
        // A COPIED link carries only COPIED values, so the value's own mode is how it reads.
        let mode = row.mode;
        let row_currency = row.row_currency.clone();
        let currency_target_id = row.currency_target();
        // Only an amount locked to its source reads the currency through the
        // link; the catalog loads that table for exactly this case.
        let currency_target = match currency_target_id {
            Some(id) => {
                let currency_requested = row.currency_source_column().map(|column| BTreeSet::from([column]));
                Some(compile_table(id, currency_requested.as_ref(), catalog, order, compiled)?)
            }
            _ => None,
        };
        let owner_alias = format!("link_owner_{table_id}_{}", rows.len());
        let value = |alias: &str, column: &str, frozen: bool| -> Result<String, Status> {
            if row.computed_currency() && column == source {
                let sources = if let Some(currency_target) = &currency_target {
                    let currency_source = row_currency.amount_source().unwrap();
                    let relation = if frozen && currency_target.history() == crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions {
                        let version = row.currency_version.clone()
                            .ok_or_else(|| crate::error::internal("Linked currency has no version column"))?;
                        format!("(SELECT currency_frozen.* FROM {} currency_current {} WHERE {})",
                            currency_target.physical_relation(),
                            join_at_version(currency_target, currency_target_id.unwrap(), "currency_current",
                                &format!("{alias}.{}", quote(&version)), "currency_frozen"),
                            currency_target.owner_column().map(|column| format!("currency_current.{} = {}", quote(column), currency_target.schema_id))
                                .unwrap_or_else(|| "TRUE".into()))
                    } else if frozen {
                        let version = row.currency_version.clone()
                            .ok_or_else(|| crate::error::internal("Linked currency has no version column"))?;
                        format!("(SELECT * FROM {} currency_current WHERE {alias}.{} = 1)",
                            currency_target.read_sql(), quote(&version))
                    } else { currency_target.read_sql() };
                    crate::column_types::row_currency::CurrencySources::from_relation(currency_source.link_column.clone(), relation)
                } else { crate::column_types::row_currency::CurrencySources::default() };
                return crate::column_types::row_currency::currency_sql(&row_currency, &format!("{alias}."), &sources)?
                    .ok_or_else(|| crate::error::internal("Linked money has no currency"));
            }
            Ok(format!("{alias}.{}", quote(column)))
        };
        let target_scope = target.owner_column().map(|column| {
            format!(" AND current_row.{} = {}", quote(column), target.schema_id)
        }).unwrap_or_default();
        // A deleted target reads as NULL unless the link pins a saved
        // version, which outlives the live row; this matches link labels.
        let copied_mode = mode == common::proto::kompress::table_definition::LinkMode::Copied;
        let position = |frozen: bool| {
            let key = version.replace('\'', "''");
            if !copied_mode {
                return format!("(link_snapshot.value -> '$link_positions' -> '{key}')");
            }
            let field = field_position_key(&version, &output).replace('\'', "''");
            if frozen {
                return format!(
                    "COALESCE(link_snapshot.value -> '$copied_positions' -> '{field}', \
                     link_snapshot.value -> '$copied_positions' -> '{key}', \
                     link_snapshot.value -> '$link_positions' -> '{key}')"
                );
            }
            format!(
                "(SELECT COALESCE(pos.positions -> '{field}', pos.positions -> '{key}')
                  FROM table_row_link_positions pos
                  WHERE pos.table_definition_id = {table_id} AND pos.row_id = {owner_alias}.id)"
            )
        };
        let lookup = |column: &str, sql_type: &str, frozen: bool| -> Result<String, Status> {
            if !frozen_link(mode, frozen) {
                return Ok(format!(
                    "(SELECT {value}::{sql_type} FROM {target} current_row \
                     WHERE current_row.id = {owner_alias}.{link} AND current_row.deleted = FALSE)",
                    value = value("current_row", column, false)?, target = target.read_sql(), link = quote(&link),
                ));
            }
            if target.history() != crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions {
                return Ok(format!(
                    "(SELECT {value}::{sql_type} FROM {target} current_row WHERE current_row.id = {owner_alias}.{link} \
                     AND {owner_alias}.{version} = 1 AND current_row.deleted = FALSE)",
                    value = value("current_row", column, true)?, target = target.read_sql(),
                    link = quote(&link), version = quote(&version),
                ));
            }
            let mut selected = format!("{owner_alias}.{}", quote(&version));
            if copied_mode {
                // A LOOKUP can carry earlier COPIED terms. Saving the live
                // link's generation must not move those terms forward.
                selected = format!("COALESCE(({} ->> 'version')::bigint, {selected})", position(frozen));
            }
            Ok(format!(
                "(SELECT {value}::{sql_type} FROM {target} current_row {at_version} \
             WHERE current_row.id = {owner_alias}.{link}{target_scope} \
               AND (current_row.deleted = FALSE OR frozen_row_saved_version.id IS NOT NULL))",
                value = value("frozen_row", column, true)?,
                target = target.physical_relation(),
                at_version = join_at_version(&target, target_id, "current_row",
                    &selected, "frozen_row"),
                link = quote(&link),
            ))
        };
        let copied = if row.overridable {
            overridden.push(output.clone());
            copied_column(&output)
        } else {
            kept.push(output.clone());
            output.clone()
        };
        // A suspension stores the result, including a real NULL. Testing
        // key presence keeps that NULL distinct from a missing capture.
        // Never substitute the live suspension into an older row snapshot.
        let projected = |column: &str, output: &str, sql_type: &str, frozen: bool| -> Result<String, Status> {
            let mut resolved = lookup(column, sql_type, frozen)?;
            if copied_mode || frozen {
                let key = column.replace('\'', "''");
                let pin = position(frozen);
                if row.source_version.as_deref() == Some(column) {
                    resolved = format!(
                        "COALESCE(({pin} -> 'links' -> '{key}' ->> 'version')::bigint, {resolved})"
                    );
                } else {
                    use crate::column_types::storage::Storage;
                    let captured = format!("({pin} -> 'cells' -> '{key}')");
                    let scalar = if field_type == common::field_type::FieldType::Currency
                        && row_currency.is_row_money() && column == source
                    {
                        format!("COALESCE({captured} #>> '{{value,kind,Money,currency}}', {captured} ->> 'empty_currency')")
                    } else {
                        // Only the stored variant for this column may supply a value.
                        let path = match Storage::of(&field_type)
                            .ok_or_else(|| crate::error::internal("Linked value has no storage"))?
                        {
                            Storage::Integer | Storage::BigInt => "Integer",
                            Storage::Boolean => "Boolean",
                            Storage::Decimal => "Decimal",
                            Storage::Money => "Money,amount",
                            Storage::Text => "Text",
                            Storage::Temporal(_) => "Temporal",
                            Storage::Link => "Link,id",
                        };
                        format!("{captured} #>> '{{value,kind,{path}}}'")
                    };
                    resolved = format!(
                        "CASE WHEN {captured} IS NOT NULL THEN ({scalar})::{sql_type}
                              WHEN NOT ({pin} -> 'versioned' ? '{key}') THEN NULL ELSE {resolved} END"
                    );
                }
            }
            if copied_mode {
                return Ok(resolved);
            }
            let held = if frozen {
                "(link_snapshot.value -> '$suspended_lookups')".to_owned()
            } else {
                suspension_sql(owner.schema_id, table_id, &format!("{owner_alias}.id"))
            };
            let key = output.replace('\'', "''");
            Ok(format!("CASE WHEN {held} ? '{key}' THEN ({held} ->> '{key}')::{sql_type} ELSE {resolved} END"))
        };
        let mut live_columns = format!("{} AS {}", projected(&source, &output, &sql_type, false)?, quote(&copied));
        let mut frozen_columns = format!("{} AS {}", projected(&source, &output, &sql_type, true)?, quote(&copied));
        if row.overridable {
            let key = output.replace('\'', "''");
            let marker = quote(&manual_column(&output));
            live_columns.push_str(&format!(
                ", EXISTS (SELECT 1 FROM table_row_value_overrides entry
                           WHERE entry.table_definition_id = {table_id} AND entry.row_id = {owner_alias}.id
                             AND entry.target_column = '{key}') AS {marker}"
            ));
            frozen_columns.push_str(&format!(
                ", (link_snapshot.value -> '$manual' -> '{key}' = 'true'::jsonb) AS {marker}"
            ));
        }
        if let Some(output_version) = output_version {
            kept.push(output_version.clone());
            let source_version = row.source_version.clone()
                .ok_or_else(|| crate::error::internal("Linked value source has no version column"))?;
            live_columns.push_str(&format!(
                ", {} AS {}", projected(&source_version, &output_version, "BIGINT", false)?, quote(&output_version)
            ));
            frozen_columns.push_str(&format!(
                ", {} AS {}", projected(&source_version, &output_version, "BIGINT", true)?, quote(&output_version)
            ));
        }
        select = format!("SELECT {owner_alias}.*, {live_columns} FROM ({select}) {owner_alias}");
        snapshot_select = format!("SELECT {owner_alias}.*, {frozen_columns} FROM ({snapshot_select}) {owner_alias}");
    }
    let relation = |select: &str| match &owner.storage {
        Some(storage) => storage.read_sql_from(owner.schema_id, &format!("({select}) link_paths_owner")),
        None => format!("({select})"),
    };
    let overrides = (!overridden.is_empty()).then(|| relation(&select));
    if !overridden.is_empty() {
        if overridden.iter().any(|output| !table.columns.iter().any(|column| column == output)) {
            return Err(crate::error::internal("Overridable linked value is missing from physical columns"));
        }
        let live_columns = table.columns.iter().map(|column| {
            let quoted = quote(column);
            if overridden.iter().any(|output| output == column) {
                format!(
                    "CASE WHEN link_overrides.{} THEN link_overrides.{quoted} ELSE link_overrides.{} END AS {quoted}",
                    quote(&manual_column(column)), quote(&copied_column(column)),
                )
            } else {
                format!("link_overrides.{quoted}")
            }
        }).chain(kept.iter().map(|output| format!("link_overrides.{}", quote(output))))
            .collect::<Vec<_>>()
            .join(", ");
        select = format!("SELECT {live_columns} FROM ({select}) link_overrides");
        let selected = overridden.iter().map(|output| format!(
            " || jsonb_build_object('{}', CASE WHEN link_overrides.{} THEN link_overrides.{} ELSE link_overrides.{} END)",
            output.replace('\'', "''"), quote(&manual_column(output)), quote(output), quote(&copied_column(output)),
        )).collect::<String>();
        let kept = kept.iter().map(|output| format!(", link_overrides.{}", quote(output))).collect::<String>();
        snapshot_select = format!(
            "SELECT resolved.*{kept} FROM ({snapshot_select}) link_overrides \
             CROSS JOIN LATERAL jsonb_populate_record(NULL::{physical}, to_jsonb(link_overrides){selected}) resolved"
        );
    }
    let live = relation(&select);
    owner.link_paths = Some(CompiledSource {
        live,
        snapshot: snapshot_select,
        overrides,
        virtual_columns,
    });
    compiled.insert(key, owner.clone());
    Ok(owner)
}

pub(crate) async fn validate_definition(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let columns = sqlx::query!(
        "SELECT output.id, output.display_name, link_column.display_name AS link, link.mode, projection.mode AS projection_mode
         FROM table_definition_columns output
         JOIN table_definition_link_projections projection ON projection.output_column_id = output.id
         JOIN table_definition_links link ON link.column_id = projection.link_column_id
         JOIN table_definition_columns link_column ON link_column.id = link.column_id
         WHERE output.table_definition_id = $1",
        table_id,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for column in columns {
        let mode = crate::table_definition::models::parse_link_mode(column.projection_mode)?;
        if !crate::table_definition::models::parse_link_mode(column.mode)?.carries(mode) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-copied-link-lookup-value",
                &[
                    ("value", column.display_name),
                    ("link", column.link),
                ],
            ));
        }
    }
    load(&mut **tx, table_id, true, None).await?;
    Ok(())
}

pub(crate) async fn virtual_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<std::collections::HashSet<String>, Status> {
    let rows = sqlx::query!(
        r#"SELECT output.physical_name, link.version_column_name AS "version_column_name?"
         FROM table_definition_link_projections p
         JOIN table_definition_columns output ON output.id = p.output_column_id
         LEFT JOIN table_definition_links link ON link.column_id = output.id
         WHERE output.table_definition_id = $1 AND NOT p.overridable"#,
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(rows
        .into_iter()
        .flat_map(|row| std::iter::once(row.physical_name).chain(row.version_column_name))
        .collect())
}

/// The same physical link can be followed by row labels and document fields.
#[derive(Clone)]
pub(crate) struct RowLink {
    pub(crate) target: i64,
    pub(crate) version_column: String,
    pub(crate) mode: common::proto::kompress::table_definition::LinkMode,
}

pub(crate) async fn row_links(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
) -> Result<HashMap<i64, RowLink>, Status> {
    let rows = sqlx::query!(
        "SELECT column_id, linked_table_id, version_column_name, mode FROM table_definition_links WHERE source_table_id = $1",
        table_id,
    ).fetch_all(connection).await.map_err(crate::error::internal)?;
    rows.into_iter().map(|row| Ok((row.column_id, RowLink {
        target: row.linked_table_id,
        version_column: row.version_column_name,
        mode: crate::table_definition::models::parse_link_mode(row.mode)?,
    }))).collect()
}

/// Keep the suspension in a scalar subquery. Callers can still lock the
/// physical owner FOR UPDATE without attempting to lock a nullable join.
pub(crate) fn suspension_sql(schema_id: i64, table_id: i64, id: &str) -> String {
    format!(
        "(SELECT lookup_values FROM table_row_lookup_suspensions held_lookups
          WHERE held_lookups.schema_id = {schema_id} AND held_lookups.table_definition_id = {table_id}
            AND held_lookups.row_id = {id})"
    )
}

pub(crate) fn copied_positions_sql(table_id: i64, id: &str) -> String {
    format!(
        "(SELECT pos.positions FROM table_row_link_positions pos
          WHERE pos.table_definition_id = {table_id} AND pos.row_id = {id})"
    )
}

pub(crate) fn current_snapshot(source: &TableSource, table_id: i64, alias: &str) -> String {
    if source.link_paths.is_none() {
        return format!("to_jsonb({alias})");
    }
    let held = suspension_sql(source.schema_id, table_id, &format!("{alias}.id"));
    let copied = copied_positions_sql(table_id, &format!("{alias}.id"));
    let manual = format!(
        "(SELECT jsonb_object_agg(entry.target_column, TRUE) FROM table_row_value_overrides entry
          WHERE entry.table_definition_id = {table_id} AND entry.row_id = {alias}.id)"
    );
    format!("to_jsonb({alias}) || jsonb_build_object('$suspended_lookups', {held}, '$copied_positions', {copied}, '$manual', {manual})")
}

/// Prefer the immutable snapshot even while a protected row still uses its
/// number. Fall back to the current row only for an unsaved live generation.
pub(crate) fn join_at_version(source: &TableSource, table_id: i64, current: &str, version: &str, alias: &str) -> String {
    let live = current_snapshot(source, table_id, current);
    let snapshot = source.snapshot_sql(&format!(
        "CASE WHEN {alias}_saved_version.id IS NOT NULL THEN {alias}_saved_version.snapshot \
              WHEN {version} = {current}.version THEN {live} END"
    ));
    format!(
        "LEFT JOIN table_row_versions {alias}_saved_version ON {alias}_saved_version.table_definition_id = {table_id} \
           AND {alias}_saved_version.source_row_id = {current}.id AND {alias}_saved_version.version_number = {version} \
         LEFT JOIN LATERAL {snapshot} {alias} ON {version} = {current}.version OR {alias}_saved_version.id IS NOT NULL"
    )
}

pub(crate) fn frozen_link(mode: common::proto::kompress::table_definition::LinkMode, frozen: bool) -> bool {
    frozen || mode == common::proto::kompress::table_definition::LinkMode::Copied
}
