use super::*;
use crate::{
    auth::rbac,
    capabilities::contracts::Relinked,
    catalog::shared::{
        column_mapping::{TableColumnMapping, load_table_column_mappings},
        link_paths::{self, RowLink},
        row_data::{read_stored_row, stored_row_select},
        table_source::{self, TableSource, quote},
    },
    column_types::{storage::Storage, temporal::InstantText},
    error::database,
    tables_data::operations::cell_binding::{BoundColumn, bind_cell},
};
use common::field_type::FieldType;
use futures::future::BoxFuture;
use sqlx::{Arguments, AssertSqlSafe, PgConnection, Row, postgres::PgArguments};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// The legal form at the end of a name, as `company_search_fold` writes it.
const LEGAL_FORM: &str = " (spol s ?r ?o|s ?r ?o|a ?s|k ?s|v ?o ?s|j ?s ?a|s ?a|s ?e|o ?z|n ?o|gmbh( co kg)?|ag|kg|ohg|ug|kft|bt|zrt|nyrt|rt|sp z ?o ?o|d ?o ?o|ltd|llc|inc|plc|srl|spa|sarl|bv|nv)$";

#[derive(Clone, Debug)]
pub(super) struct Record {
    pub table: i64,
    pub id: i64,
    pub cells: BTreeMap<i64, Cell>,
}

impl Record {
    pub fn read(&self, column: &api::Column) -> Result<Cell> {
        if self.table != need(&column.table)?.id {
            return Err(invalid());
        }
        self.cells.get(&column.id).cloned().ok_or_else(invalid)
    }
}

pub(super) struct Relation {
    pub source: TableSource,
    pub columns: Vec<TableColumnMapping>,
    display: Vec<String>,
    types: HashMap<String, FieldType>,
    fields: HashSet<String>,
    select: String,
    active: String,
    modules: crate::capabilities::CapabilityRegistry,
}

impl Relation {
    pub fn column(&self, id: i64) -> Result<&TableColumnMapping> {
        self.columns.iter()
            .find(|c| c.id == id && self.fields.contains(&c.physical_name))
            .ok_or_else(invalid)
    }

    pub fn source_fields(&self, row: &Record) -> Vec<api::Field> {
        let mut fields: Vec<_> = self.columns
            .iter()
            .filter_map(|c| {
                let value = row.cells.get(&c.id)?;
                (!value.is_empty() && c.generated_role.is_none()).then(|| api::Field {
                    name: c.display_name.clone(),
                    value: Some(c.preview_value(value)),
                    in_display: self.display.contains(&c.display_name),
                })
            })
            .collect();
        fields.sort_by_key(|field| self.display.iter().position(|name| name == &field.name).unwrap_or(usize::MAX));
        fields
    }
}

// One conjunction of typed column tests. The alternatives of each test
// are ORed, so even a multi-column match is evaluated in the database.
#[derive(Default)]
pub(super) struct Filter {
    pub id: Option<i64>,
    pub ids: Vec<i64>,
    pub tests: Vec<(i64, Vec<Cell>)>,
    pub filled: Vec<i64>,
    pub empty: Option<i64>,
    pub include_retired: bool,
    pub page: Option<(i64, usize)>,
    /// An empty column fits too, as long as another one of the tests fits.
    pub loose: bool,
}

impl Filter {
    pub fn equal(values: &BTreeMap<i64, Cell>) -> Self {
        Self {
            tests: values
                .iter()
                .map(|(&id, v)| (id, vec![v.clone()]))
                .collect(),
            ..Self::default()
        }
    }

    pub fn linked(column: &api::Column, row: i64) -> Self {
        Self {
            tests: vec![(column.id, vec![link(row)])],
            ..Self::default()
        }
    }

    fn sql(self, relation: &Relation) -> Result<(String, PgArguments)> {
        let mut args = PgArguments::default();
        let mut sql = if self.include_retired {
            "NOT r.deleted".to_owned()
        } else {
            relation.active.clone()
        };
        if let Some(id) = self.id {
            args.add(id).map_err(crate::error::internal)?;
            sql.push_str(&format!(" AND r.id = ${}", args.len()));
        }
        if !self.ids.is_empty() {
            args.add(self.ids).map_err(crate::error::internal)?;
            sql.push_str(&format!(" AND r.id = ANY(${})", args.len()));
        }
        let mut filled = vec![];
        for (id, values) in self.tests {
            let column = relation.column(id)?;
            let bound = BoundColumn {
                label: &column.display_name,
                storage: Storage::of(&column.field_type).ok_or_else(invalid)?,
                mapping: Some(column),
            };
            let mut params = vec![];
            for value in values {
                bind_cell(&mut args, value, &bound, "UTC")?;
                params.push(format!("${}", args.len()));
            }
            if params.is_empty() {
                sql.push_str(" AND FALSE");
            } else if self.loose {
                let name = quote(&column.physical_name);
                sql.push_str(&format!(" AND (r.{name} IS NULL OR r.{name} IN ({}))", params.join(", ")));
                filled.push(format!("r.{name} IS NOT NULL"));
            } else {
                sql.push_str(&format!(
                    " AND r.{} IN ({})",
                    quote(&column.physical_name),
                    params.join(", ")
                ));
            }
        }
        if !filled.is_empty() {
            sql.push_str(&format!(" AND ({})", filled.join(" OR ")));
        }
        for id in self.filled {
            let column = relation.column(id)?;
            let name = quote(&column.physical_name);
            sql.push_str(&format!(" AND r.{name} IS NOT NULL"));
            if matches!(Storage::of(&column.field_type), Some(Storage::Text)) {
                sql.push_str(&format!(" AND r.{name} <> ''"));
            }
        }
        if let Some(id) = self.empty {
            sql.push_str(&format!(
                " AND r.{} IS NULL",
                quote(&relation.column(id)?.physical_name)
            ));
        }
        if let Some((before, limit)) = self.page {
            if before > 0 {
                args.add(before).map_err(crate::error::internal)?;
                sql.push_str(&format!(" AND r.id < ${}", args.len()));
            }
            sql.push_str(&format!(" ORDER BY r.id DESC LIMIT {limit}"));
        } else {
            sql.push_str(" ORDER BY r.id");
        }
        Ok((sql, args))
    }
}

#[derive(PartialEq, Eq, Hash)]
enum CellKey {
    Empty,
    Text(String),
    Boolean(bool),
    Integer(i64),
    Decimal(rust_decimal::Decimal),
    Money(String, rust_decimal::Decimal),
    Temporal(String),
    Link(i64, Option<i64>),
}

impl CellKey {
    fn from_cell(cell: &Cell) -> Self {
        match cell {
            Cell::Empty => Self::Empty,
            Cell::Text(s) => Self::Text(s.clone()),
            Cell::Boolean(b) => Self::Boolean(*b),
            Cell::Integer(i) => Self::Integer(*i),
            Cell::Decimal(d) => Self::Decimal(*d),
            Cell::Money(m) => Self::Money(m.currency().iso_alpha_code.to_owned(), *m.amount()),
            Cell::Temporal(t) => Self::Temporal(t.clone()),
            Cell::Link { id, version } => Self::Link(*id, *version),
        }
    }
}

#[derive(PartialEq, Eq, Hash)]
struct QueryKey {
    table: i64,
    id: Option<i64>,
    tests: Vec<(i64, Vec<CellKey>)>,
    filled: Vec<i64>,
    empty: Option<i64>,
    include_retired: bool,
    page: Option<(i64, usize)>,
    loose: bool,
}

pub(super) struct Store<'a> {
    pub db: &'a mut PgConnection,
    pub role: &'a str,
    pub today: jiff::civil::Date,
    relations: HashMap<i64, Arc<Relation>>,
    links: HashMap<i64, Arc<HashMap<i64, RowLink>>>,
    required: HashMap<i64, Arc<HashSet<i64>>>,
    by_id: HashMap<(i64, bool, i64), Option<Record>>,
    query_cache: HashMap<QueryKey, Vec<Record>>,
    cache_reads: bool,
    labels: HashMap<(i64, i64), String>,
    checked_labels: HashSet<i64>,
}

impl<'a> Store<'a> {
    pub fn new(db: &'a mut PgConnection, role: &'a str) -> Self {
        Self::with_relations(db, role, HashMap::new())
    }

    pub fn with_relations(
        db: &'a mut PgConnection,
        role: &'a str,
        relations: HashMap<i64, Arc<Relation>>,
    ) -> Self {
        Self {
            db,
            role,
            today: jiff::Zoned::now().date(),
            relations,
            links: HashMap::new(),
            required: HashMap::new(),
            by_id: HashMap::new(),
            query_cache: HashMap::new(),
            cache_reads: false,
            labels: HashMap::new(),
            checked_labels: HashSet::new(),
        }
    }

    pub fn into_relations(self) -> HashMap<i64, Arc<Relation>> {
        self.relations
    }

    pub fn set_cache_reads(&mut self, enabled: bool) {
        self.cache_reads = enabled;
        if !enabled {
            self.by_id.clear();
            self.query_cache.clear();
        }
    }

    pub async fn links(&mut self, table: i64) -> Result<Arc<HashMap<i64, RowLink>>> {
        if let Some(links) = self.links.get(&table) {
            return Ok(links.clone());
        }
        let links = Arc::new(link_paths::row_links(self.db, table).await?);
        self.links.insert(table, links.clone());
        Ok(links)
    }

    pub async fn required(&mut self, table: i64) -> Result<Arc<HashSet<i64>>> {
        if let Some(required) = self.required.get(&table) {
            return Ok(required.clone());
        }
        let required: Arc<HashSet<i64>> = Arc::new(
            sqlx::query_scalar::<_, i64>(
                "SELECT c.id FROM table_definition_columns c
                 JOIN table_validation_rules v ON v.table_def_id = c.table_definition_id AND v.data_key = c.physical_name
                 WHERE c.table_definition_id = $1 AND (v.config ->> 'required')::boolean",
            )
            .bind(table)
            .fetch_all(&mut *self.db)
            .await
            .map_err(database)?
            .into_iter()
            .collect(),
        );
        self.required.insert(table, required.clone());
        Ok(required)
    }

    pub async fn relation(&mut self, table: i64) -> Result<Arc<Relation>> {
        if let Some(r) = self.relations.get(&table) {
            return Ok(r.clone());
        }
        rbac::authorize_catalogue_read_on(self.db, self.role, table).await?;
        let source = table_source::load(&mut *self.db, table).await?;
        let columns = load_table_column_mappings(&mut *self.db, table, &[])
            .await
            .map_err(database)?;
        let projections: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT origin.table_definition_id
             FROM table_definition_link_projections p
             JOIN table_definition_columns origin ON origin.id = p.source_column_id
             JOIN table_definition_columns output ON output.id = p.output_column_id
             WHERE output.table_definition_id = $1",
        )
        .bind(table)
        .fetch_all(&mut *self.db)
        .await
        .map_err(database)?;
        for target in projections {
            rbac::authorize_catalogue_read_on(self.db, self.role, target).await?;
        }
        let modules = crate::capabilities::for_table_on(self.db, table).await?;
        let visible = modules.column_visibility(&source.relation, &columns)?;
        let bindings = crate::capabilities::registry()
            .value_bindings(self.db, table)
            .await?;
        let types: HashMap<_, _> = columns
            .iter()
            .filter(|c| {
                Storage::of(&c.field_type).is_some()
                    && visible.is_visible(bindings.expose_name(&c.display_name))
            })
            .map(|c| (c.physical_name.clone(), c.field_type.clone()))
            .collect();
        let fields: HashSet<_> = types.keys().cloned().collect();
        let mut display: Vec<String> = sqlx::query_scalar(
            "SELECT row_display_columns FROM active_table_definitions WHERE id = $1",
        ).bind(table).fetch_one(&mut *self.db).await.map_err(database)?;
        if display.is_empty() {
            // Only configured display columns can introduce links to another table.
            for id in modules.review_display_columns(self.db, table).await? {
                if let Some(column) = columns.iter().find(|c| c.id == id && c.field_type == FieldType::Text
                    && fields.contains(&c.physical_name) && c.generated_role.is_none())
                {
                    display.push(column.display_name.clone());
                }
            }
        }
        let select = stored_row_select(self.db, table, &fields, &types, &columns, "r.").await?;
        let mut active = "NOT r.deleted".to_owned();
        if source.has_retirement_columns() {
            let view = crate::tables_data::RetirementView::load(self.db, table, &source).await?;
            active.push_str(&format!(
                " AND NOT EXISTS (SELECT 1 FROM {} retired WHERE retired.id = r.id AND retired.retired_at IS NOT NULL)",
                view.relation,
            ));
        }
        let r = Arc::new(Relation {
            source,
            display,
            columns,
            types,
            fields,
            select,
            active,
            modules,
        });
        self.relations.insert(table, r.clone());
        Ok(r)
    }

    /// Which of these rows are counted in packages, as their module knows it.
    pub async fn packed(&mut self, table: i64, ids: &[i64]) -> Result<BTreeSet<i64>> {
        let relation = self.relation(table).await?;
        relation.modules.packed_rows(self.db, table, ids).await
    }

    /// A module refuses every change of this record, so it can only be linked.
    pub async fn unchangeable(&mut self, table: i64, id: i64) -> Result<bool> {
        let relation = self.relation(table).await?;
        Ok(relation.modules.unchangeable_rows(self.db, table, &[id]).await?.contains(&id))
    }

    pub async fn prefetch_ids(
        &mut self,
        table: i64,
        ids: &[i64],
        include_retired: bool,
    ) -> Result<()> {
        let mut missing = Vec::new();
        let mut seen = HashSet::new();
        for &id in ids {
            if seen.insert(id) && !self.by_id.contains_key(&(table, include_retired, id)) {
                missing.push(id);
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let rows = self
            .rows(
                table,
                Filter {
                    ids: missing.clone(),
                    include_retired,
                    ..Default::default()
                },
            )
            .await?;
        for id in missing {
            self.by_id.insert((table, include_retired, id), None);
        }
        for row in rows {
            self.by_id
                .insert((table, include_retired, row.id), Some(row));
        }
        Ok(())
    }

    pub async fn get_by_id(
        &mut self,
        table: i64,
        id: i64,
        include_retired: bool,
    ) -> Result<Option<Record>> {
        if let Some(hit) = self.by_id.get(&(table, include_retired, id)) {
            return Ok(hit.clone());
        }
        let row = self
            .rows(
                table,
                Filter {
                    id: Some(id),
                    include_retired,
                    ..Default::default()
                },
            )
            .await?
            .pop();
        if self.cache_reads {
            self.by_id.insert((table, include_retired, id), row.clone());
        }
        Ok(row)
    }

    pub async fn rows(&mut self, table: i64, filter: Filter) -> Result<Vec<Record>> {
        if filter.id.is_none() && filter.ids.is_empty() && filter.tests.is_empty() && filter.page.is_none() {
            return Err(invalid());
        }
        let pure_id = filter.id.filter(|_| {
            filter.ids.is_empty()
                && filter.tests.is_empty()
                && filter.filled.is_empty()
                && filter.empty.is_none()
                && filter.page.is_none()
        });
        if self.cache_reads
            && let Some(id) = pure_id
            && let Some(hit) = self.by_id.get(&(table, filter.include_retired, id))
        {
            return Ok(hit.clone().into_iter().collect());
        }
        let cache_key = (self.cache_reads && filter.ids.is_empty()).then(|| QueryKey {
            table,
            id: filter.id,
            tests: filter
                .tests
                .iter()
                .map(|(col, values)| (*col, values.iter().map(CellKey::from_cell).collect()))
                .collect(),
            filled: filter.filled.clone(),
            empty: filter.empty,
            include_retired: filter.include_retired,
            page: filter.page,
            loose: filter.loose,
        });
        if let Some(key) = &cache_key
            && let Some(hit) = self.query_cache.get(key)
        {
            return Ok(hit.clone());
        }
        let include_retired = filter.include_retired;
        let r = self.relation(table).await?;
        let (predicate, args) = filter.sql(&r)?;
        let mut sql = "SELECT r.id".to_string();
        if !r.select.is_empty() {
            sql.push_str(", ");
            sql.push_str(&r.select);
        }
        sql.push_str(&format!(
            " FROM {} r WHERE {predicate}",
            r.source.read_sql()
        ));
        let rows: Vec<Record> = sqlx::query_with(AssertSqlSafe(sql), args)
            .fetch_all(&mut *self.db)
            .await
            .map_err(database)?
            .into_iter()
            .map(|row| {
                let values = read_stored_row(&row, &r.fields, &r.types, &r.columns)?;
                Ok(Record {
                    table,
                    id: row.try_get("id").map_err(database)?,
                    cells: r
                        .columns
                        .iter()
                        .filter_map(|c| values.get(&c.physical_name).map(|v| (c.id, v.clone())))
                        .collect(),
                })
            })
            .collect::<Result<_>>()?;
        if let Some(id) = pure_id
            && self.cache_reads
        {
            self.by_id
                .insert((table, include_retired, id), rows.first().cloned());
        }
        if let Some(key) = cache_key {
            self.query_cache.insert(key, rows.clone());
        }
        Ok(rows)
    }

    pub async fn get(&mut self, table: i64, id: i64) -> Result<Record> {
        self.rows(
            table,
            Filter {
                id: Some(id),
                ..Default::default()
            },
        )
        .await?
        .pop()
        .ok_or_else(missing)
    }

    pub async fn linked_record(&mut self, table: i64, row: i64) -> Result<Option<api::LinkedRecord>> {
        // Retired rows still count towards ownership but stay out of the list.
        if self.get_by_id(table, row, false).await?.is_none() {
            return Ok(None);
        }
        let name = self.relation(table).await?.source.relation.clone();
        Ok(Some(api::LinkedRecord {
            table: Some(api::Table { id: table, name, global: false }),
            row,
            display: self.label(table, row).await?,
        }))
    }

    pub async fn label(&mut self, table: i64, id: i64) -> Result<String> {
        if let Some(label) = self.labels.get(&(table, id)) {
            return Ok(label.clone());
        }
        if !self.checked_labels.contains(&table) {
            let mut pending = vec![table];
            for _ in 0..link_paths::MAX_DEPTH {
                let targets: Vec<i64> = sqlx::query_scalar(
                    "SELECT DISTINCT l.linked_table_id FROM table_definition_links l
                     JOIN table_definition_columns c ON c.id = l.column_id
                     JOIN active_table_definitions t ON t.id = l.source_table_id
                     WHERE t.id = ANY($1) AND c.display_name = ANY(t.row_display_columns)",
                )
                .bind(&pending)
                .fetch_all(&mut *self.db)
                .await
                .map_err(database)?;
                for &target in &targets {
                    self.relation(target).await?;
                }
                if targets.is_empty() {
                    break;
                }
                pending = targets;
            }
            self.checked_labels.insert(table);
        }
        let relation = self.relation(table).await?;
        let mut labels = link_paths::label_rows(
            self.db,
            table,
            &[(id, 0)],
            Some(&relation.display),
            link_paths::MAX_DEPTH,
            InstantText::Canonical,
        )
        .await?;
        let label = link_paths::joined(&labels.remove(&(id, 0)).unwrap_or_default());
        let label = if label.is_empty() {
            format!("#{id}")
        } else {
            label
        };
        self.labels.insert((table, id), label.clone());
        Ok(label)
    }

    /// What to call records where there is no place for a whole label: the first
    /// display column with a value that is no time and no yes or no. A link
    /// gives the name of its record. Only dates give the first of them, and a
    /// record without anything has no name.
    pub fn names<'s>(
        &'s mut self,
        table: i64,
        ids: &'s BTreeSet<i64>,
        depth: usize,
    ) -> BoxFuture<'s, Result<HashMap<i64, String>>> {
        Box::pin(async move {
            let relation = match self.relation(table).await {
                Ok(relation) => relation,
                Err(error) if error.code() == Code::PermissionDenied => return Ok(HashMap::new()),
                Err(error) => return Err(error),
            };
            if ids.is_empty() {
                return Ok(HashMap::new());
            }
            let filter = Filter {
                ids: ids.iter().copied().collect(),
                include_retired: true,
                ..Filter::default()
            };
            let rows = self.rows(table, filter).await?;
            let links = self.links(table).await?;
            let display = relation.display.iter()
                .filter_map(|name| relation.columns.iter().find(|column| column.display_name == *name))
                .collect::<Vec<_>>();
            let linked = |row: &Record| display.iter()
                .filter_map(|column| Some((links.get(&column.id)?.target, row.cells.get(&column.id)?.link_id()?)))
                .collect::<Vec<_>>();
            let mut wanted = BTreeMap::<i64, BTreeSet<i64>>::new();
            for (target, id) in rows.iter().filter(|_| depth > 0).flat_map(&linked) {
                wanted.entry(target).or_default().insert(id);
            }
            let mut named = HashMap::new();
            for (target, ids) in &wanted {
                let names = self.names(*target, ids, depth - 1).await?;
                named.extend(names.into_iter().map(|(id, name)| ((*target, id), name)));
            }
            let name = |row: &Record| {
                let mut time = None;
                for column in &display {
                    let Some(cell) = row.cells.get(&column.id) else { continue };
                    let text = match cell {
                        Cell::Empty | Cell::Boolean(_) => continue,
                        Cell::Temporal(at) => {
                            time = time.or(Some(at.clone()));
                            continue;
                        }
                        Cell::Link { id, .. } => links.get(&column.id)
                            .and_then(|link| named.get(&(link.target, *id))).cloned().unwrap_or_default(),
                        cell => cell.to_string(),
                    };
                    if !text.trim().is_empty() {
                        return text;
                    }
                }
                time.unwrap_or_default()
            };
            Ok(rows.iter().map(|row| (row.id, name(row))).collect())
        })
    }

    /// The records with the same name as a new one would get, each with its name.
    /// Capital letters, accents, spaces, signs and the legal form of a company
    /// make no difference. The name is the first display column with one: a text
    /// of its own, a value shown through a link such as the name of the company,
    /// or the link itself.
    pub fn namesakes<'s>(
        &'s mut self,
        table: i64,
        values: &'s BTreeMap<i64, Cell>,
        depth: usize,
    ) -> BoxFuture<'s, Result<Vec<(String, Record)>>> {
        Box::pin(async move {
            let relation = self.relation(table).await?;
            let links = self.links(table).await?;
            let shown: HashMap<i64, (i64, i64)> = sqlx::query_as::<_, (i64, i64, i64)>(
                "SELECT shown.output_column_id, shown.link_column_id, shown.source_column_id
                 FROM table_definition_link_projections shown
                 JOIN table_definition_columns col ON col.id = shown.output_column_id WHERE col.table_definition_id = $1",
            )
            .bind(table).fetch_all(&mut *self.db).await.map_err(database)?
            .into_iter().map(|(output, via, source)| (output, (via, source))).collect();
            let name = |cell: Option<&Cell>| match cell {
                Some(Cell::Text(text)) if !text.trim().is_empty() => Some(text.clone()),
                _ => None,
            };
            let linked = |column: i64| {
                let id = values.get(&column).and_then(Cell::link_id).filter(|id| *id > 0)?;
                Some((links.get(&column)?.target, id))
            };
            let display = relation.display.iter()
                .filter_map(|name| relation.columns.iter().find(|column| column.display_name == *name));
            for column in display {
                let mut text = name(values.get(&column.id));
                if text.is_none()
                    && let Some((via, source)) = shown.get(&column.id)
                    && let Some((target, id)) = linked(*via)
                    && let Some(row) = self.get_by_id(target, id, true).await?
                {
                    text = name(row.cells.get(source));
                }
                if let Some(text) = text {
                    let plain = |text: &str| format!(
                        "replace(regexp_replace(company_search_fold({text}), '{LEGAL_FORM}', ''), ' ', '')"
                    );
                    let field = format!("r.{}::TEXT", quote(&column.physical_name));
                    let sql = format!(
                        "SELECT r.id FROM {} r WHERE NOT r.deleted AND {} = {} AND {} <> ''",
                        relation.source.read_sql(), plain(&field), plain("$1::TEXT"), plain("$1::TEXT"),
                    );
                    let ids: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(sql))
                        .bind(text).fetch_all(&mut *self.db).await.map_err(database)?;
                    if ids.is_empty() {
                        return Ok(vec![]);
                    }
                    let rows = self.rows(table, Filter { ids, include_retired: true, ..Filter::default() }).await?;
                    return Ok(rows.into_iter()
                        .map(|row| (name(row.cells.get(&column.id)).unwrap_or_default(), row)).collect());
                }
                if depth > 0
                    && let Some((target, id)) = linked(column.id)
                    && let Some(row) = self.get_by_id(target, id, true).await?
                {
                    let same = self.namesakes(target, &row.cells, depth - 1).await?;
                    let names = same.into_iter().map(|(name, row)| (row.id, name)).collect::<HashMap<_, _>>();
                    let ids = names.keys().copied().chain([id]).collect::<BTreeSet<_>>();
                    let filter = Filter {
                        tests: vec![(column.id, ids.into_iter().map(link).collect())],
                        include_retired: true,
                        ..Filter::default()
                    };
                    let rows = self.rows(table, filter).await?;
                    return Ok(rows.into_iter().map(|row| {
                        let named = row.cells.get(&column.id).and_then(Cell::link_id).and_then(|id| names.get(&id));
                        (named.cloned().unwrap_or_default(), row)
                    }).collect());
                }
            }
            Ok(vec![])
        })
    }

    /// Every column following these links and whether a typed value needs releasing.
    pub async fn copies(&mut self, row: &Record, links: &BTreeSet<i64>) -> Result<Vec<(i64, bool)>> {
        if links.is_empty() {
            return Ok(Vec::new());
        }
        sqlx::query_as(
            "WITH RECURSIVE copied AS (
                 SELECT output_column_id AS id, overridable FROM table_definition_link_projections WHERE link_column_id = ANY($1)
                 UNION
                 SELECT p.output_column_id, p.overridable FROM table_definition_link_projections p JOIN copied ON copied.id = p.link_column_id
             )
             SELECT col.id, copied.overridable AND EXISTS (
                 SELECT 1 FROM table_row_value_overrides typed
                 WHERE typed.table_definition_id = $2 AND typed.row_id = $3 AND typed.target_column = col.physical_name
             )
             FROM copied
             JOIN table_definition_columns col ON col.id = copied.id
             WHERE col.table_definition_id = $2 ORDER BY col.id",
        )
        .bind(links.iter().copied().collect::<Vec<_>>()).bind(row.table).bind(row.id)
        .fetch_all(&mut *self.db).await.map_err(database)
    }

    /// Asks the modules of a record whether it can lead to other linked rows.
    pub async fn check_relinked(&mut self, change: &Relinked<'_>) -> Result<()> {
        let relation = self.relation(change.table).await?;
        relation.modules.check_relinked(self.db, change).await
    }

    pub async fn lock(&mut self, table: i64, id: i64) -> Result<()> {
        let r = self.relation(table).await?;
        let sql = format!(
            "SELECT id FROM {} WHERE id = $1 AND {} FOR UPDATE",
            r.source.physical_relation(),
            r.source.scope_predicate()
        );
        sqlx::query(AssertSqlSafe(sql))
            .bind(id)
            .fetch_optional(&mut *self.db)
            .await
            .map_err(database)?
            .ok_or_else(missing)?;
        Ok(())
    }
}
