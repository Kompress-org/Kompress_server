//! Moves record trees between tables and templates.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;

use common::proto::komp_ac::table_definition::ColumnDefinition;
use prost_types::{Value, value::Kind};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use super::template::Template;
use super::write::Record;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::column_types::temporal::TemporalType;
use crate::db::DatabaseContext;
use crate::search::{BulkIndexCommandData, IndexCommand, notify_indexer};
use crate::tables_data::operations::computed_value::ComputedValues;
use crate::tables_data::operations::get_table_data::decode_column_value;
use crate::tables_data::operations::link_display::LinkDisplayCache;
use crate::tables_data::operations::post_table_data::{
    IncomingRow, TransactionalInsert, insert_row_in_transaction,
};

type Values = HashMap<String, String>;

/// Reads a table's rows as canonical text keyed by physical column.
struct TableReader {
    select: String,
    columns: Vec<(String, TableColumnMapping, Option<TemporalType>)>,
}

impl TableReader {
    async fn load(connection: &mut PgConnection, table_id: i64) -> Result<Self, Status> {
        let stored: serde_json::Value =
            sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1")
                .bind(table_id)
                .fetch_one(&mut *connection)
                .await
                .map_err(crate::error::internal)?;
        let stored: Vec<ColumnDefinition> =
            serde_json::from_value(stored).map_err(crate::error::internal)?;
        let mappings = load_table_column_mappings(&mut *connection, table_id, &stored)
            .await
            .map_err(crate::error::internal)?;
        let source = crate::catalog::shared::table_source::load(&mut *connection, table_id).await?;
        let mut expressions = vec!["id".to_string()];
        let mut columns = Vec::with_capacity(mappings.len());
        for (position, mapping) in mappings.into_iter().enumerate() {
            let alias = format!("c{position}");
            let temporal = TemporalType::parse(&mapping.field_type).ok();
            let column = quote_identifier(&mapping.physical_name);
            expressions.push(
                if temporal.is_some() || mapping.field_type.eq_ignore_ascii_case("money") {
                    format!("{column} AS {alias}")
                } else {
                    format!("COALESCE({column}::TEXT, '') AS {alias}")
                },
            );
            columns.push((alias, mapping, temporal));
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
            select: format!(
                "SELECT {} FROM {} WHERE {live} AND {}",
                expressions.join(", "),
                source.physical_relation(),
                source.scope_predicate()
            ),
            columns,
        })
    }

    /// Rows whose `column` equals `value`, oldest first.
    async fn rows(
        &self,
        connection: &mut PgConnection,
        column: &str,
        value: i64,
    ) -> Result<Vec<(i64, Values)>, Status> {
        let sql = format!(
            "{} AND {} = $1 ORDER BY id",
            self.select,
            quote_identifier(column)
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(value)
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        rows.iter()
            .map(|row| {
                let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
                let mut values = HashMap::with_capacity(self.columns.len());
                for (alias, mapping, temporal) in &self.columns {
                    let value = decode_column_value(
                        row,
                        alias,
                        &mapping.display_name,
                        Some(mapping),
                        temporal.as_ref(),
                        "UTC",
                    )?;
                    values.insert(mapping.physical_name.clone(), value);
                }
                Ok((id, values))
            })
            .collect()
    }
}

struct Loader<'t> {
    template: &'t Template,
    readers: HashMap<i64, TableReader>,
}

impl Loader<'_> {
    async fn reader(
        &mut self,
        connection: &mut PgConnection,
        table_id: i64,
    ) -> Result<&TableReader, Status> {
        if !self.readers.contains_key(&table_id) {
            let reader = TableReader::load(connection, table_id).await?;
            self.readers.insert(table_id, reader);
        }
        Ok(&self.readers[&table_id])
    }

    fn record<'a>(
        &'a mut self,
        connection: &'a mut PgConnection,
        scope: usize,
        id: i64,
        values: Values,
    ) -> Pin<Box<dyn Future<Output = Result<Record, Status>> + Send + 'a>> {
        Box::pin(async move {
            let mut record = Record {
                values,
                ..Default::default()
            };
            let template = self.template;
            for (via, target) in &template.scopes[scope].linked {
                let Some(linked_id) = record.values.get(via).and_then(|id| id.parse::<i64>().ok())
                else {
                    continue;
                };
                let rows = self.reader(connection, *target).await?.rows(connection, "id", linked_id).await?;
                if let Some((_, row)) = rows.into_iter().next() {
                    record.linked.insert(via.clone(), row);
                }
            }
            for (child, child_scope) in template.scopes.iter().enumerate() {
                if child_scope.parent != Some(scope) {
                    continue;
                }
                let link = child_scope.link.as_deref().expect("a child scope has a link");
                let rows = self
                    .reader(connection, child_scope.table_id)
                    .await?
                    .rows(connection, link, id)
                    .await?;
                let mut children = Vec::with_capacity(rows.len());
                for (row_id, values) in rows {
                    children.push(self.record(connection, child, row_id, values).await?);
                }
                record.children.insert(child, children);
            }
            Ok(record)
        })
    }
}

/// The record tree the template exports for one row of its table.
pub(crate) async fn load_record(
    connection: &mut PgConnection,
    template: &Template,
    id: i64,
) -> Result<Record, Status> {
    let mut loader = Loader {
        template,
        readers: HashMap::new(),
    };
    let rows = loader
        .reader(connection, template.scopes[0].table_id)
        .await?
        .rows(connection, "id", id)
        .await?;
    let (_, values) = rows
        .into_iter()
        .next()
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674"))?;
    loader.record(connection, 0, id, values).await
}

/// Who writes imported rows.
pub(crate) struct Writer {
    pub actor: Uuid,
    pub timezone: String,
}

pub(crate) struct Inserted {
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
    cache: LinkDisplayCache,
    ids: BTreeMap<usize, Vec<i64>>,
}

impl Inserter<'_> {
    fn insert<'s>(
        &'s mut self,
        tx: &'s mut Transaction<'static, Postgres>,
        scope: usize,
        record: &'s Record,
        parent: Option<i64>,
    ) -> Pin<Box<dyn Future<Output = Result<i64, Status>> + Send + 's>> {
        Box::pin(async move {
            let text = |value: String| Value {
                kind: Some(Kind::StringValue(value)),
            };
            let mut data = record
                .values
                .iter()
                .map(|(column, value)| (column.clone(), text(value.clone())))
                .collect::<HashMap<_, _>>();
            let scope_def = &self.template.scopes[scope];
            if let (Some(link), Some(parent)) = (&scope_def.link, parent) {
                data.insert(link.clone(), text(parent.to_string()));
            }
            let response = insert_row_in_transaction(
                self.db,
                tx,
                TransactionalInsert {
                    profile_name: self.profile.to_string(),
                    table_name: scope_def.table_name.clone(),
                    // Keys come from the mapping, which stores physical columns.
                    row: IncomingRow::Physical(PhysicalRow::from_storage(data)),
                    computed: ComputedValues::Server,
                    actor: self.writer.actor,
                    user_timezone: self.writer.timezone.clone(),
                    phone_country: None,
                },
                self.indexer,
                &mut self.cache,
            )
            .await?;
            let id = response.inserted_id;
            self.ids.entry(scope).or_default().push(id);
            let mut scopes = record.children.keys().copied().collect::<Vec<_>>();
            scopes.sort_unstable();
            for child in scopes {
                for row in &record.children[&child] {
                    self.insert(tx, child, row, Some(id)).await?;
                }
            }
            Ok(id)
        })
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
        cache: LinkDisplayCache::new(),
        ids: BTreeMap::new(),
    };
    let record_id = inserter.insert(tx, 0, record, None).await?;
    Ok(Inserted {
        record_id,
        ids: inserter.ids,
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
