//! Moves record trees between tables and templates.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use common::proto::kompress::table_definition::ColumnDefinition;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use super::template::Template;
use super::write::Record;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::column_types::column_text::reads_natively;
use crate::db::DatabaseContext;
use crate::search::{BulkIndexCommandData, IndexCommand, notify_indexer};
use crate::tables_data::operations::get_table_data::decode_column_value;
use crate::catalog::shared::link_paths::LinkDisplayCache;
use crate::tables_data::operations::post_table_data::{
    IncomingRow, MappedLinks, TransactionalInsert, insert_row_in_transaction,
};

type Values = HashMap<String, String>;

pub(crate) struct SourceRow {
    pub key: i64,
    pub id: i64,
    pub revision: Option<i64>,
    pub values: Values,
}

/// Read canonical values and their revisions together. A link may only
/// contribute a few columns of a row owned by another record.
pub(crate) async fn source_rows(
    connection: &mut PgConnection,
    table: i64,
    column: &str,
    keys: &[i64],
    fields: Option<&BTreeSet<&str>>,
) -> Result<Vec<SourceRow>, Status> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    TableReader::load(connection, table, fields).await?.rows(connection, column, keys).await
}

/// Reads a table's rows as canonical text keyed by physical column.
struct TableReader {
    /// The value expressions, after `SELECT`.
    expressions: String,
    /// `FROM` and the live rows of the table.
    from: String,
    columns: Vec<(String, TableColumnMapping)>,
}

async fn column_mappings(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<Vec<TableColumnMapping>, Status> {
    let stored: serde_json::Value =
        sqlx::query_scalar!("SELECT columns FROM table_definitions WHERE id = $1", table_id)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    let stored: Vec<ColumnDefinition> =
        serde_json::from_value(stored).map_err(crate::error::internal)?;
    load_table_column_mappings(&mut *connection, table_id, &stored)
        .await
        .map_err(crate::error::internal)
}

impl TableReader {
    async fn load(
        connection: &mut PgConnection, table_id: i64, fields: Option<&BTreeSet<&str>>,
    ) -> Result<Self, Status> {
        let mut mappings = column_mappings(&mut *connection, table_id).await?;
        if let Some(fields) = fields {
            mappings.retain(|column| fields.contains(column.physical_name.as_str()));
        }
        let source = crate::catalog::shared::table_source::load(&mut *connection, table_id).await?;
        let revision = if source.has_retirement_columns() { "xml_row.row_revision" } else { "NULL::BIGINT" };
        let mut expressions = vec!["id".to_string(), format!("{revision} AS xml_revision")];
        let sources = crate::column_types::row_currency::CurrencySources::load(&mut *connection, table_id, &mappings).await?;
        expressions.extend(crate::column_types::row_currency::currency_select_items(&mappings, "xml_row.", &sources)?);
        let mut columns = Vec::with_capacity(mappings.len());
        for (position, mapping) in mappings.into_iter().enumerate() {
            let alias = format!("c{position}");
            let column = quote_identifier(&mapping.physical_name);
            expressions.push(if reads_natively(&mapping.field_type) {
                format!("{column} AS {alias}")
            } else {
                format!("COALESCE({column}::TEXT, '') AS {alias}")
            });
            columns.push((alias, mapping));
        }
        let live = if source
            .storage
            .as_ref()
            .is_none_or(|storage| storage.deletion.is_soft_delete())
        {
            "deleted = FALSE"
        } else {
            "TRUE"
        };
        Ok(Self {
            expressions: expressions.join(", "),
            from: format!("FROM {} xml_row WHERE {live}", source.read_sql()),
            columns,
        })
    }

    /// Rows whose `column` is one of `keys`, oldest first, each with the
    /// key it matched, in one query.
    async fn rows(
        &self,
        connection: &mut PgConnection,
        column: &str,
        keys: &[i64],
    ) -> Result<Vec<SourceRow>, Status> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let column = quote_identifier(column);
        let sql = format!(
            "SELECT {column}::BIGINT AS xml_key, {} {} AND {column} = ANY($1) ORDER BY id",
            self.expressions, self.from
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(keys)
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        rows.iter()
            .map(|row| {
                let key: i64 = row.try_get("xml_key").map_err(crate::error::internal)?;
                let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
                let mut values = HashMap::with_capacity(self.columns.len());
                for (alias, mapping) in &self.columns {
                    let value = decode_column_value(
                        row,
                        alias,
                        &mapping.display_name,
                        Some(mapping),
                        "UTC",
                    )?;
                    let value = crate::catalog::shared::option_aliases::program_label(&mapping.field_type, &value)
                        .map(str::to_owned).unwrap_or(value);
                    values.insert(mapping.physical_name.clone(), value);
                }
                let revision = row.try_get("xml_revision").map_err(crate::error::internal)?;
                Ok(SourceRow { key, id, revision, values })
            })
            .collect()
    }
}

struct Loader<'t> {
    template: &'t Template,
    readers: HashMap<i64, TableReader>,
    linked_repeats: BTreeSet<(i64, Option<i64>)>,
}

impl Loader<'_> {
    async fn reader(
        &mut self,
        connection: &mut PgConnection,
        table_id: i64,
    ) -> Result<&TableReader, Status> {
        Ok(match self.readers.entry(table_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(TableReader::load(connection, table_id, None).await?),
        })
    }

    /// Records of `scope` for its rows, with their linked rows and child
    /// rows. Each table is read once per level, not once per row.
    async fn records(
        &mut self,
        connection: &mut PgConnection,
        scope: usize,
        rows: Vec<(i64, Values)>,
    ) -> Result<Vec<Record>, Status> {
        let template = self.template;
        let ids = rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let mut records = rows
            .into_iter()
            .map(|(_, values)| Record {
                values,
                ..Default::default()
            })
            .collect::<Vec<_>>();
        for (via, target) in &template.scopes[scope].linked {
            let linked_id =
                |record: &Record| record.values.get(via).and_then(|id| id.parse::<i64>().ok());
            let mut keys = records.iter().filter_map(linked_id).collect::<Vec<_>>();
            keys.sort_unstable();
            keys.dedup();
            let rows = self
                .reader(connection, target.id)
                .await?
                .rows(connection, "id", &keys)
                .await?;
            let linked = rows
                .into_iter()
                .map(|row| (row.key, row.values))
                .collect::<HashMap<_, _>>();
            for record in &mut records {
                if let Some(row) = linked_id(&*record).and_then(|id| linked.get(&id)) {
                    record.linked.insert(via.clone(), row.clone());
                }
            }
        }
        for (child, child_scope) in template.scopes.iter().enumerate() {
            if child_scope.parent != Some(scope) || !child_scope.direction.exports() {
                continue;
            }
            let link = child_scope
                .link
                .as_deref()
                .expect("a child scope has a link");
            let target = child_scope.via.as_ref().map(|via| {
                let (_, table) = template.scopes[scope].linked.iter().find(|(column, _)| column == via)
                    .expect("a linked repeat has a target");
                table.id
            });
            let mut positions = HashMap::<i64, Vec<usize>>::new();
            for (position, record) in records.iter_mut().enumerate() {
                record.children.insert(child, Vec::new());
                let key = match &child_scope.via {
                    Some(via) if record.linked.contains_key(via) => {
                        record.values.get(via).and_then(|id| id.parse().ok())
                    }
                    Some(_) => None,
                    None => Some(ids[position]),
                };
                if let Some(table) = target {
                    self.linked_repeats.insert((table, key));
                }
                if let Some(key) = key {
                    positions.entry(key).or_default().push(position);
                }
            }
            let keys = positions.keys().copied().collect::<Vec<_>>();
            let rows = self
                .reader(connection, child_scope.table_id)
                .await?
                .rows(connection, link, &keys)
                .await?;
            let parents = rows
                .iter()
                .map(|row| row.key)
                .collect::<Vec<_>>();
            let rows = rows
                .into_iter()
                .map(|row| (row.id, row.values))
                .collect();
            // Recursion needs the indirection of a box.
            let children = Box::pin(self.records(connection, child, rows)).await?;
            for (parent, row) in parents.into_iter().zip(children) {
                let (last, others) = positions[&parent].split_last().expect("a matching parent");
                for &position in others {
                    records[position].children.get_mut(&child).unwrap().push(row.clone());
                }
                records[*last].children.get_mut(&child).unwrap().push(row);
            }
        }
        Ok(records)
    }
}

pub(crate) struct LoadedRecord {
    pub record: Record,
    /// Target table and row for each repeat selected through a link. A missing link has no row.
    pub linked_repeats: BTreeSet<(i64, Option<i64>)>,
}

/// Load a page of header values and direct links without reading any
/// repeating groups (in particular, embedded files).
pub(crate) async fn load_headers(
    connection: &mut PgConnection,
    template: &Template,
    ids: &[i64],
) -> Result<BTreeMap<i64, Record>, Status> {
    let mut header = template.clone();
    header.scopes.truncate(1);
    let mut loader = Loader { template: &header, readers: HashMap::new(), linked_repeats: BTreeSet::new() };
    let rows = loader.reader(connection, header.scopes[0].table_id).await?
        .rows(connection, "id", ids).await?;
    let ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
    let records = loader.records(connection, 0, rows.into_iter().map(|row| (row.id, row.values)).collect()).await?;
    Ok(ids.into_iter().zip(records).collect())
}

/// The record tree the template exports for one row of its table.
pub(crate) async fn load_record(
    connection: &mut PgConnection,
    template: &Template,
    id: i64,
) -> Result<LoadedRecord, Status> {
    let mut loader = Loader {
        template,
        readers: HashMap::new(),
        linked_repeats: BTreeSet::new(),
    };
    let rows = loader
        .reader(connection, template.scopes[0].table_id)
        .await?
        .rows(connection, "id", &[id])
        .await?;
    let row = rows
        .into_iter()
        .next()
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674"))?;
    let mut records = loader.records(connection, 0, vec![(row.id, row.values)]).await?;
    let record = records.remove(0);
    if let Some((table, physical, character)) = super::write::unwritable(template, &record) {
        let column = loader.readers.get(&table)
            .and_then(|reader| reader.columns.iter().find(|(_, column)| column.physical_name == physical))
            .map_or(physical, |(_, column)| column.display_name.as_str());
        return Err(crate::i18n::status_args(tonic::Code::InvalidArgument, "server-xml-character", &[
            ("column", column.to_string()),
            ("character", format!("U+{:04X}", u32::from(character))),
        ]));
    }
    Ok(LoadedRecord { record, linked_repeats: loader.linked_repeats })
}

/// Who writes imported rows.
pub(crate) struct Writer {
    pub actor: Uuid,
    pub timezone: String,
}

impl Writer {
    /// The server's own work, such as receiving in the background.
    pub(crate) fn system() -> Self {
        Self { actor: Uuid::nil(), timezone: "UTC".into() }
    }

    /// Who to name in history. The server is nobody's account.
    pub(crate) fn user(&self) -> Option<Uuid> {
        (!self.actor.is_nil()).then_some(self.actor)
    }
}

pub(crate) struct Inserted {
    pub(super) unfilled_links: Vec<super::links::UnfilledLink>,
    pub record_id: i64,
    /// Inserted ids per scope.
    pub ids: BTreeMap<usize, Vec<i64>>,
}

struct Inserter<'a> {
    db: &'a DatabaseContext,
    indexer: &'a mpsc::Sender<IndexCommand>,
    writer: &'a Writer,
    profile: &'a str,
    template: &'a Template,
    ancestors: Vec<(i64, PhysicalRow<Cell>)>,
    unfilled_links: Vec<super::links::UnfilledLink>,
    cache: LinkDisplayCache,
    ids: BTreeMap<usize, Vec<i64>>,
    /// Columns of each scope's table by physical name, loaded once.
    columns: HashMap<i64, HashMap<String, TableColumnMapping>>,
    /// Columns of each scope's table that a module binding reads as text.
    text_inputs: HashMap<i64, HashSet<String>>,
}

struct RowLinks<'a> {
    table_id: i64,
    rules: &'a [super::links::Rule],
    timezone: &'a str,
    ancestors: &'a mut Vec<(i64, PhysicalRow<Cell>)>,
    keep: bool,
    reports: &'a mut Vec<super::links::UnfilledLink>,
}

#[tonic::async_trait]
impl MappedLinks for RowLinks<'_> {
    async fn resolve(
        &mut self,
        connection: &mut PgConnection,
        row: &PhysicalRow<Cell>,
    ) -> Result<Vec<(String, i64)>, Status> {
        use super::links::{Resolution, lookup};
        let mut found = Vec::new();
        for rule in self.rules.iter().filter(|rule| rule.table.id == self.table_id) {
            match lookup(connection, rule, row, self.ancestors, self.timezone).await? {
                Resolution::Found(id) => found.push((rule.target.link_name.clone(), id)),
                Resolution::Miss(report) => self.reports.push(report),
                Resolution::Empty => {}
            }
        }
        if self.keep {
            self.ancestors.push((self.table_id, row.clone()));
        }
        Ok(found)
    }
}

impl Inserter<'_> {
    async fn insert(
        &mut self,
        tx: &mut Transaction<'static, Postgres>,
        scope: usize,
        record: &Record,
        parent: Option<i64>,
    ) -> Result<i64, Status> {
        let scope_def = &self.template.scopes[scope];
        let columns = match self.columns.entry(scope_def.table_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(
                column_mappings(&mut **tx, scope_def.table_id)
                    .await?
                    .into_iter()
                    .map(|mapping| (mapping.physical_name.clone(), mapping))
                    .collect(),
            ),
        };
        let text_inputs = match self.text_inputs.entry(scope_def.table_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let bindings = crate::capabilities::registry()
                    .value_bindings(&mut **tx, scope_def.table_id)
                    .await?;
                entry.insert(
                    bindings
                        .import_bindings()
                        .iter()
                        .map(|binding| binding.physical_name.to_string())
                        .collect(),
                )
            }
        };
        // The file holds text; each value is read as an import reads it.
        let mut data = HashMap::new();
        for (column, value) in &record.values {
            let mapping = columns.get(column).ok_or_else(|| {
                crate::error::internal(format!("XML template column '{column}' is not in its table"))
            })?;
            if mapping.field_type == common::field_type::FieldType::EinvoiceStatus {
                return Err(super::invalid_mapping(crate::i18n::text("server-invoice-status-import")));
            }
            let currency = match (&mapping.row_currency, parent) {
                (common::row_currency::RowCurrency::Amount { currency_column }, _) => {
                    record.values.get(currency_column).map(String::as_str)
                }
                (common::row_currency::RowCurrency::SourceAmount { source, .. }, Some(id))
                    if scope_def.link.as_ref() == Some(&source.link_column) => {
                    crate::column_types::row_currency::source_currency(
                        &mut **tx, scope_def.table_id, source, id,
                    ).await?.map(|currency| currency.iso_alpha_code)
                }
                _ => mapping.currency.as_deref(),
            };
            let cell = Cell::parse_import(
                value, &mapping.field_type, currency, &mapping.display_name, text_inputs.contains(column),
            )?;
            if let Cell::Money(amount) = &cell
                && let Some((_, code)) = record.currencies.iter().find(|(name, code)| {
                    name == column && code != amount.currency().iso_alpha_code
                })
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument, "server-cell-money-currency",
                    &[("v0", mapping.display_name.clone()), ("v1", amount.currency().iso_alpha_code.to_string()),
                      ("v2", code.clone())],
                ));
            }
            data.insert(column.clone(), cell);
        }
        if let (Some(link), Some(parent)) = (&scope_def.link, parent) {
            data.insert(link.clone(), Cell::Link { id: parent, version: None });
        }
        let data = PhysicalRow::from_storage(data);
        let first = self.unfilled_links.len();
        let keep = !self.template.rules.is_empty() && !record.children.is_empty();
        let mut links = RowLinks {
            table_id: scope_def.table_id,
            rules: &self.template.rules,
            timezone: &self.writer.timezone,
            ancestors: &mut self.ancestors,
            keep,
            reports: &mut self.unfilled_links,
        };
        let row = if self.template.rules.is_empty() {
            IncomingRow::MappedInputs(data)
        } else {
            IncomingRow::MappedWithLinks(data, &mut links)
        };
        let response = insert_row_in_transaction(
            self.db,
            tx,
            TransactionalInsert {
                profile_name: self.profile.to_string(),
                table_name: scope_def.table_name.clone(),
                // Keys come from the mapping, which stores physical columns.
                row,
                actor: self.writer.actor,
                user_timezone: self.writer.timezone.clone(),
                phone_country: None,
            },
            self.indexer,
            &mut self.cache,
        )
        .await?;
        let id = response.inserted_id;
        for report in &mut self.unfilled_links[first..] {
            report.row_id = id;
        }
        self.ids.entry(scope).or_default().push(id);
        let mut scopes = record.children.keys().copied().collect::<Vec<_>>();
        scopes.sort_unstable();
        for child in scopes {
            for row in &record.children[&child] {
                Box::pin(self.insert(tx, child, row, Some(id))).await?;
            }
        }
        if keep {
            self.ancestors.pop();
        }
        Ok(id)
    }
}

/// Inserts a record tree through the table-data path. The caller commits and
/// then calls [`notify`].
pub(crate) async fn insert_record(
    db: &DatabaseContext,
    tx: &mut Transaction<'static, Postgres>,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    profile: &str,
    template: &Template,
    record: &Record,
) -> Result<Inserted, Status> {
    let mut inserter = Inserter {
        db,
        indexer,
        writer,
        profile,
        template,
        ancestors: Vec::new(),
        unfilled_links: Vec::new(),
        cache: LinkDisplayCache::new(),
        ids: BTreeMap::new(),
        columns: HashMap::new(),
        text_inputs: HashMap::new(),
    };
    let record_id = inserter.insert(tx, 0, record, None).await?;
    Ok(Inserted {
        record_id,
        ids: inserter.ids,
        unfilled_links: inserter.unfilled_links,
    })
}

pub(crate) fn notify(
    indexer: &mpsc::Sender<IndexCommand>,
    profile: &str,
    template: &Template,
    inserted: &Inserted,
) {
    for (scope, ids) in &inserted.ids {
        notify_indexer(
            indexer,
            IndexCommand::BulkAddOrUpdate(BulkIndexCommandData {
                profile_name: profile.to_string(),
                table_name: template.scopes[*scope].table_name.clone(),
                row_ids: ids.clone(),
            }),
        );
    }
}
