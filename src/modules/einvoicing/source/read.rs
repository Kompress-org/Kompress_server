//! Fills a draft from a record, its lines and the records they link to. Every
//! row is read on the caller's transaction, in one query per table.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use common::proto::kompress::einvoicing::InvoiceProblemKind;
use common::row_currency::RowCurrency;
use invoice_calculation::{Draft, DraftLine, Field, Place, Section, Values};
use sqlx::PgConnection;
use tonic::Status;

use super::draft::{Refusal, currency_of, refuse, text};
use super::mapping::{Binding, ColumnBinding, InvoiceSource};
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::catalog::shared::read_plan_cache::{self, ReadPlans};
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::column_types::temporal::InstantText;
use crate::db::DatabaseContext;
use crate::tables_data::operations::get_table_data::{
    TableReadPlan, load_link_rows_batch_on, load_table_read_plan,
};

/// Public values by column name.
type Data = HashMap<String, String>;

pub(super) struct Reader<'a> {
    db: &'a DatabaseContext,
    plans: ReadPlans,
    profile: &'a str,
    timezone: &'a str,
}

struct Row {
    data: Data,
    /// By the id of the link column.
    links: HashMap<i64, Linked>,
}

enum Linked {
    Empty,
    Unreadable,
    Record { plan: Arc<TableReadPlan>, data: Data },
}

/// The tables of a source as the caller may read them.
pub(super) struct ReadableTables {
    pub record: ResolvedTable,
    pub lines: ResolvedTable,
}

impl<'a> Reader<'a> {
    /// Holds table definitions still. Open it before the transaction, and drop
    /// it before writing.
    pub(super) async fn open(db: &'a DatabaseContext, profile: &'a str, timezone: &'a str) -> Self {
        Self { db, plans: read_plan_cache::read(db).await, profile, timezone }
    }

    async fn plan(&self, table: &ResolvedTable) -> Result<Arc<TableReadPlan>, Status> {
        self.plans
            .load(table.table_definition_id, || load_table_read_plan(self.db, table.clone()))
            .await
    }

    pub(super) async fn draft(
        &self,
        connection: &mut PgConnection,
        source: &InvoiceSource,
        tables: &ReadableTables,
        record_id: i64,
    ) -> Result<Draft, Refusal> {
        let plan = self.plan(&tables.record).await?;
        let record = self
            .rows(connection, &plan, &[record_id], &link_columns(source, false))
            .await?
            .pop()
            .ok_or_else(record_not_found)?;
        let line_plan = self.plan(&tables.lines).await?;
        let line_ids = line_ids(connection, source, record_id).await?;
        if line_ids.is_empty() {
            return Err(refuse(InvoiceProblemKind::NoLines, None, None, &source.line_table.name));
        }
        let lines = self.rows(connection, &line_plan, &line_ids, &link_columns(source, true)).await?;
        if lines.len() != line_ids.len() {
            return Err(crate::error::internal("An invoice line vanished within its transaction").into());
        }

        let read = |place: Place, currency: Option<&str>| {
            read_fields(source, place, place.section().fields(), &record, &plan, currency)
        };
        // Amounts are checked against the currency, so it is read first.
        let currency = read_fields(source, Place::Header, &[Field::CurrencyCode], &record, &plan, None)?;
        let currency = text(&currency, Field::CurrencyCode);
        if currency.is_empty() {
            return Err(refuse(InvoiceProblemKind::Currency, Some(Place::Header), Some(Field::CurrencyCode), ""));
        }
        let optional = |place: Place| -> Result<Vec<Values>, Refusal> {
            let values = read(place, Some(currency))?;
            Ok(if values.values().all(String::is_empty) { Vec::new() } else { vec![values] })
        };
        Ok(Draft {
            header: read(Place::Header, Some(currency))?,
            seller: read(Place::Seller, Some(currency))?,
            buyer: read(Place::Buyer, Some(currency))?,
            references: optional(Place::Reference(0))?,
            payments: optional(Place::Payment(0))?,
            lines: lines
                .iter()
                .enumerate()
                .map(|(index, line)| {
                    let place = Place::Line(index);
                    let values =
                        read_fields(source, place, Section::Line.fields(), line, &line_plan, Some(currency))?;
                    Ok(DraftLine { values, adjustments: Vec::new() })
                })
                .collect::<Result<_, Refusal>>()?,
            adjustments: Vec::new(),
            exemption_reason: String::new(),
        })
    }

    /// Live rows in the order of `ids`, without the ones that are gone.
    async fn rows(
        &self,
        connection: &mut PgConnection,
        plan: &TableReadPlan,
        ids: &[i64],
        links: &BTreeSet<i64>,
    ) -> Result<Vec<Row>, Status> {
        let instants = InstantText::UserZone(self.timezone);
        let live = ids.iter().map(|id| (*id, 0)).collect::<Vec<_>>();
        let mut loaded =
            load_link_rows_batch_on(connection, self.db, self.profile, plan, &live, instants, true).await?;
        loaded.retain(|_, row| !row.current_deleted);

        // What each link points at, grouped so that each table is read once.
        let mut wanted = BTreeMap::<i64, (ResolvedTable, BTreeSet<(i64, i64)>)>::new();
        let mut pointers = HashMap::new();
        for (&(id, _), row) in &loaded {
            for column in plan.column_mappings().iter().filter(|column| links.contains(&column.id)) {
                let name = &column.display_name;
                let value = row.saved.data.get(name).map(|value| value.trim());
                let link = plan.link_columns.iter().find(|link| link.display_name == *name);
                let pointer = match (value, link, row.saved_link_versions.get(name)) {
                    (Some(""), Some(_), _) => Pointer::Empty,
                    (Some(value), Some(link), Some(read)) => match value.parse::<i64>() {
                        Ok(target_id) => {
                            let key = (target_id, read.row_version(link.mode));
                            let table = link.target.table_definition_id;
                            wanted
                                .entry(table)
                                .or_insert_with(|| (link.target.clone(), BTreeSet::new()))
                                .1
                                .insert(key);
                            Pointer::Record { table, key, read: read.clone() }
                        }
                        Err(_) => Pointer::Unreadable,
                    },
                    _ => Pointer::Unreadable,
                };
                pointers.insert((id, column.id), pointer);
            }
        }
        let mut targets = HashMap::new();
        for (table, (resolved, keys)) in wanted {
            let target_plan = self.plan(&resolved).await?;
            let keys = keys.into_iter().collect::<Vec<_>>();
            let rows =
                load_link_rows_batch_on(connection, self.db, self.profile, &target_plan, &keys, instants, true)
                    .await?;
            targets.insert(table, (target_plan, rows));
        }

        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let Some(row) = loaded.remove(&(*id, 0)) else { continue };
            let mut linked = HashMap::new();
            for link in links {
                let record = match pointers.remove(&(*id, *link)) {
                    Some(Pointer::Empty) => Linked::Empty,
                    Some(Pointer::Record { table, key, read }) => {
                        let (target_plan, rows) = &targets[&table];
                        match rows.get(&key).filter(|row| !row.current_deleted) {
                            Some(row) => {
                                let mut data = row.saved.data.clone();
                                read.apply_captured(target_plan, &mut data)?;
                                Linked::Record { plan: target_plan.clone(), data }
                            }
                            None => Linked::Unreadable,
                        }
                    }
                    Some(Pointer::Unreadable) | None => Linked::Unreadable,
                };
                linked.insert(*link, record);
            }
            rows.push(Row { data: row.saved.data, links: linked });
        }
        Ok(rows)
    }
}

enum Pointer {
    Empty,
    Unreadable,
    Record {
        table: i64,
        key: (i64, i64),
        read: crate::tables_data::operations::get_table_data::LinkRead,
    },
}

pub(super) fn record_not_found() -> Status {
    crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674")
}

fn link_columns(source: &InvoiceSource, lines: bool) -> BTreeSet<i64> {
    source
        .fields
        .iter()
        .filter(|((section, _), _)| (*section == Section::Line) == lines)
        .filter_map(|(_, binding)| match binding {
            Binding::Column(ColumnBinding { link: Some(link), .. }) => Some(link.id),
            _ => None,
        })
        .collect()
}

async fn line_ids(
    connection: &mut PgConnection,
    source: &InvoiceSource,
    record_id: i64,
) -> Result<Vec<i64>, Status> {
    let link = sqlx::query_scalar!(
        "SELECT physical_name FROM table_definition_columns WHERE id = $1",
        source.line_link.id,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let lines = crate::catalog::shared::table_source::load(&mut *connection, source.line_table.id).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT line.id FROM {} line WHERE line.{} = $1 AND line.deleted = FALSE ORDER BY line.id",
        lines.read_sql(),
        quote_identifier(&link),
    )))
    .bind(record_id)
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}

fn read_fields(
    source: &InvoiceSource,
    place: Place,
    fields: &[Field],
    row: &Row,
    plan: &TableReadPlan,
    currency: Option<&str>,
) -> Result<Values, Refusal> {
    let section = place.section();
    let mut values = Values::new();
    for &field in fields {
        let value = match source.fields.get(&(section, field)) {
            None => continue,
            Some(Binding::Constant(value)) => value.clone(),
            Some(Binding::Column(binding)) => read_column(binding, place, field, row, plan, currency)?,
        };
        values.insert(field, value);
    }
    Ok(values)
}

fn read_column(
    binding: &ColumnBinding,
    place: Place,
    field: Field,
    row: &Row,
    plan: &TableReadPlan,
    currency: Option<&str>,
) -> Result<String, Refusal> {
    let section = place.section();
    let path = match &binding.link {
        Some(link) => format!("{} → {}", link.name, binding.column.name),
        None => binding.column.name.clone(),
    };
    let problem = |kind, detail: &str| refuse(kind, Some(place), Some(field), detail);
    let unreadable = || problem(InvoiceProblemKind::Unreadable, &path);
    let (data, plan) = match &binding.link {
        None => (&row.data, plan),
        Some(link) => match row.links.get(&link.id) {
            Some(Linked::Record { plan, data }) => (data, plan.as_ref()),
            // Nothing is linked, which only an optional value may accept. A
            // link that is set but cannot be followed never counts as empty.
            Some(Linked::Empty)
                if !section.requires(field) || matches!(section, Section::Payment | Section::Reference) =>
            {
                return Ok(String::new());
            }
            _ => return Err(unreadable()),
        },
    };
    let column = plan
        .column_mappings()
        .iter()
        .find(|column| column.id == binding.column.id)
        .ok_or_else(unreadable)?;
    let value = data.get(&column.display_name).ok_or_else(unreadable)?.trim();
    if value.is_empty() && !section.requires(field) {
        return Ok(String::new());
    }
    if column.field_type.is_money() {
        let stated = currency_on(column, plan, data);
        let expected = currency.map(|currency| currency_of(field, currency));
        if !field.is_money()
            || !binding.translations.is_empty()
            || stated.is_none_or(str::is_empty)
            || stated != expected
        {
            return Err(problem(InvoiceProblemKind::Currency, &path));
        }
    }
    if value.is_empty() || binding.translations.is_empty() {
        return Ok(value.to_owned());
    }
    binding
        .translations
        .iter()
        .find(|(from, _)| from == value)
        .map(|(_, to)| to.clone())
        .ok_or_else(|| problem(InvoiceProblemKind::Untranslated, &format!("{path} = {value}")))
}

fn currency_on<'r>(column: &'r TableColumnMapping, plan: &TableReadPlan, data: &'r Data) -> Option<&'r str> {
    match &column.row_currency {
        RowCurrency::Amount { currency_column } => plan
            .column_mappings()
            .iter()
            .find(|column| column.physical_name == *currency_column)
            .and_then(|column| data.get(&column.display_name)),
        RowCurrency::SourceAmount { field, .. } => data.get(field),
        RowCurrency::None | RowCurrency::Currency { .. } => column.currency.as_ref(),
    }
    .map(|currency| currency.trim())
}
