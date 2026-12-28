use super::super::row_path;
use super::data::{Filter, Record, Store};
use super::*;
use crate::{auth::rbac, error::database, modules::accounting::periods::lifecycle};
use sqlx::AssertSqlSafe;
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub(super) struct Scope {
    pub schema: i64,
    pub definition: api::Connection,
    conditions: Vec<(i64, Vec<Cell>)>,
    filled: Vec<i64>,
    tracks: Vec<Track>,
    matching_profiles: BTreeMap<i64, String>,
}

struct Track {
    profile: String,
    path: Vec<api::Column>,
    back: api::Column,
}

#[derive(Default)]
pub(super) struct Document {
    pub summary: api::Source,
    waits_in_later_year: bool,
    // (row, table) to the link columns of this connection that point at the root.
    root_links: BTreeMap<(i64, i64), BTreeSet<i64>>,
    linked: Vec<Record>,
    children: BTreeMap<Vec<i64>, Vec<Record>>,
    states: BTreeMap<(i64, i64), api::RowState>,
}

pub(super) struct SourcePath<'a> {
    pub root: &'a Record,
    pub rows: &'a [Record],
    parents: Vec<(&'a api::Column, &'a [Record])>,
}

impl SourcePath<'_> {
    pub fn read(&self, source: &Record, column: &api::Column) -> Result<Cell> {
        let table = need(&column.table)?.id;
        if table == self.root.table {
            return self.root.read(column);
        }
        let mut row = source;
        for &(link, parents) in &self.parents {
            if row.table == table {
                break;
            }
            let id = row.read(link)?.link_id().ok_or_else(missing)?;
            // Store loads each level in row id order.
            let index = parents.binary_search_by_key(&id, |parent| parent.id).map_err(|_| missing())?;
            row = &parents[index];
        }
        row.read(column)
    }
}

pub(super) async fn ancestor(
    store: &mut Store<'_>,
    mut id: i64,
    through: &[api::Column],
    include_retired: bool,
) -> Result<Option<i64>> {
    for link in through {
        let Some(row) = store.get_by_id(need(&link.table)?.id, id, include_retired).await? else {
            return Ok(None);
        };
        let Some(parent) = row.read(link)?.link_id() else {
            return Ok(None);
        };
        id = parent;
    }
    Ok(Some(id))
}

impl Document {
    pub(super) async fn load_path<'a>(
        &mut self,
        store: &mut Store<'_>,
        root: &Record,
        path: impl DoubleEndedIterator<Item = &'a api::Column>,
        include_retired: bool,
        deleting: Option<(i64, i64)>,
    ) -> Result<Vec<i64>> {
        let docs = std::slice::from_mut(self);
        Self::load_paths(docs, store, std::slice::from_ref(root), path, include_retired, false, deleting).await
    }

    // Cache common prefixes from the root down. A pending delete is still
    // visible in storage, so exclude it before looking for its children.
    // The documents belong to the roots in the same order and are loaded alike.
    async fn load_paths<'a>(
        docs: &mut [Self],
        store: &mut Store<'_>,
        roots: &[Record],
        path: impl DoubleEndedIterator<Item = &'a api::Column>,
        include_retired: bool,
        only_links: bool,
        deleting: Option<(i64, i64)>,
    ) -> Result<Vec<i64>> {
        let mut key = Vec::new();
        for column in path.rev() {
            key.push(column.id);
            if docs.iter().all(|doc| doc.children.contains_key(&key)) {
                continue;
            }
            let mut parents = Vec::new();
            let mut owners = HashMap::new();
            for (index, (doc, root)) in docs.iter().zip(roots).enumerate() {
                let rows = if key.len() == 1 {
                    std::slice::from_ref(root)
                } else {
                    doc.children[&key[..key.len() - 1]].as_slice()
                };
                parents.extend(rows.iter().map(|row| link(row.id)));
                owners.extend(rows.iter().map(|row| (row.id, index)));
            }
            let table = need(&column.table)?.id;
            let filter = Filter {
                tests: vec![(column.id, parents)],
                include_retired,
                only: only_links.then(|| vec![column.id]),
                ..Default::default()
            };
            let mut children = vec![Vec::new(); docs.len()];
            for row in store.rows(table, filter).await? {
                let owner = row.read(column)?.link_id().and_then(|id| owners.get(&id));
                if deleting != Some((table, row.id)) {
                    children[*owner.ok_or_else(missing)?].push(row);
                }
            }
            for (doc, rows) in docs.iter_mut().zip(children) {
                doc.children.insert(key.clone(), rows);
            }
        }
        Ok(key)
    }

    pub async fn load_linked(&mut self, store: &mut Store<'_>, root: &Record, group: &api::Group) -> Result<()> {
        let each = need(&group.each)?;
        let table = need(&each.table)?;
        self.linked = match root.read(need(&group.each_of)?)?.link_id() {
            Some(id) => store.rows(table.id, Filter::linked(each, id)).await?,
            None => Vec::new(),
        };
        if self.linked.is_empty() {
            return Err(super::reduced::nothing_to_divide(table));
        }
        Ok(())
    }

    pub fn source_path<'a>(&'a self, root: &'a Record, group: &'a api::Group) -> SourcePath<'a> {
        if group.each_of.is_some() {
            return SourcePath { root, rows: &self.linked, parents: vec![] };
        }
        let rows = self.path_rows(root, row_path(group));
        // Each link leads to the rows loaded by the remaining path to the root.
        let parents = row_path(group).take(group.through.len()).enumerate()
            .map(|(i, link)| (link, self.path_rows(root, group.through[i..].iter())))
            .collect();
        SourcePath { root, rows, parents }
    }

    fn path_rows<'a, 'b>(&'a self, root: &'a Record, path: impl DoubleEndedIterator<Item = &'b api::Column>) -> &'a [Record] {
        let key: Vec<_> = path.rev().map(|c| c.id).collect();
        if key.is_empty() {
            std::slice::from_ref(root)
        } else {
            &self.children[&key]
        }
    }

    /// Neither finished nor taken by another profile.
    fn unfinished(&self) -> bool {
        let row = &self.summary;
        row.taken_by.is_empty() && row.rows != row.linked + row.left_out
    }

    /// What waiting_only lists: unfinished and not waiting in a later year.
    fn waits(&self) -> bool {
        !self.waits_in_later_year && self.unfinished()
    }

    pub fn state(&self, group: &api::Group, row: &Record) -> api::RowState {
        if group.link_back.is_none() && !group.can_leave_out {
            return api::RowState::Waiting;
        }
        self.states
            .get(&(row.table, row.id))
            .copied()
            .unwrap_or(api::RowState::Waiting)
    }

    // The one active row this group has already taken. With several, nobody knows which one.
    pub async fn linked_main(&self, store: &mut Store<'_>, group: &api::Group) -> Result<Option<Record>> {
        let Some(back) = &group.link_back else {
            return Ok(None);
        };
        let mut found = None;
        for (&(row, table), columns) in &self.root_links {
            if !columns.contains(&back.id) {
                continue;
            }
            if let Some(record) = store.get_by_id(table, row, false).await?
                && found.replace(record).is_some()
            {
                return Ok(None);
            }
        }
        Ok(found)
    }

    async fn list_records(&mut self, store: &mut Store<'_>) -> Result<()> {
        for &(row, table) in self.root_links.keys() {
            match store.linked_record(table, row).await {
                Ok(Some(record)) => self.summary.records.push(record),
                Ok(None) => {}
                Err(error) if error.code() == Code::PermissionDenied => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    pub fn check_owner(&self) -> Result<()> {
        if self.summary.taken_by.is_empty() {
            return Ok(());
        }
        Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-connect-review-taken",
            &[("profile", self.summary.taken_by.clone())],
        ))
    }
}

pub(super) async fn conditions(
    store: &mut Store<'_>,
    conditions: &[api::Condition],
) -> Result<Vec<(i64, Vec<Cell>)>> {
    let mut tests = vec![];
    for condition in conditions {
        let c = need(&condition.column)?;
        let relation = store.relation(need(&c.table)?.id).await?;
        let mapping = relation.column(c.id)?;
        let values = condition
            .values
            .iter()
            .map(|value| {
                let mut cell = Cell::parse(
                    value,
                    &mapping.field_type,
                    mapping.currency.as_deref(),
                    &mapping.display_name,
                )?;
                crate::catalog::shared::option_aliases::resolve_program_cell(&mapping.field_type, &mut cell);
                Ok(cell)
            })
            .collect::<Result<Vec<_>>>()?;
        tests.push((c.id, values));
    }
    Ok(tests)
}

impl Scope {
    pub async fn review(store: &mut Store<'_>, profile: &str, name: &str) -> Result<Self> {
        let scope = Self::load(store, profile, name).await?;
        if scope.definition.follow {
            return Err(super::taken::change_source(need(&scope.definition.source)?));
        }
        Ok(scope)
    }

    pub async fn load(store: &mut Store<'_>, profile: &str, name: &str) -> Result<Self> {
        let schema =
            crate::catalog::shared::table_resolution::require_data_scope(&mut *store.db, profile)
                .await?;
        let definition = super::super::setup::load(store.db, schema, name).await?;
        let source = need(&definition.source)?.id;
        store.relation(source).await?;
        let mut conditions = conditions(store, &definition.conditions).await?;
        let filled = conditions.iter().filter(|(_, values)| values.is_empty()).map(|(id, _)| *id).collect();
        conditions.retain(|(_, values)| !values.is_empty());
        // Even a connection awaiting a setup edit still has live links.
        // Their stored table and column ids are protected by the setup FKs.
        let others: Vec<(String, Option<i64>, sqlx::types::Json<api::Connection>)> = sqlx::query_as(
            "SELECT s.name, CASE WHEN lower(c.name) = lower($2) THEN c.schema_id END, c.definition
             FROM table_connections c
             JOIN schemas s ON s.id = c.schema_id
             WHERE c.source_id = $1 ORDER BY c.id",
        )
        .bind(source)
        .bind(&definition.name)
        .fetch_all(&mut *store.db)
        .await
        .map_err(database)?;
        let mut tracks = vec![];
        let mut matching_profiles = BTreeMap::new();
        for (owner, same_connection, sqlx::types::Json(connection)) in others {
            if let Some(id) = same_connection
                && connection.conditions.len() == definition.conditions.len()
                && connection.conditions.iter().zip(&definition.conditions).all(|(a, b)| {
                    a.column.as_ref().map(|c| c.id) == b.column.as_ref().map(|c| c.id)
                        && a.filled == b.filled && a.values == b.values
                })
            {
                matching_profiles.insert(id, owner.clone());
            }
            for group in &connection.groups {
                if let Some(back) = &group.link_back {
                    tracks.push(Track {
                        profile: owner.clone(),
                        path: row_path(group).cloned().collect(),
                        back: back.clone(),
                    });
                }
            }
        }
        Ok(Self {
            schema,
            definition,
            conditions,
            filled,
            tracks,
            matching_profiles,
        })
    }

    pub fn matches(&self, root: &Record) -> bool {
        if self.filled.iter().any(|id| root.cells.get(id).is_none_or(Cell::is_empty)) {
            return false;
        }
        self.conditions.iter().all(|(id, values)| {
            let actual = root.cells.get(id).unwrap_or(&Cell::Empty);
            values.iter().any(|v| actual.same_value(v) || actual.is_empty() && *v == Cell::Boolean(false))
        })
    }

    pub async fn root(&self, store: &mut Store<'_>, id: i64, lock: bool) -> Result<Record> {
        let table = need(&self.definition.source)?.id;
        if lock {
            store.lock(table, id).await?;
        }
        store
            .rows(
                table,
                Filter {
                    id: Some(id),
                    tests: self.conditions.clone(),
                    filled: self.filled.clone(),
                    ..Default::default()
                },
            )
            .await?
            .pop()
            .ok_or_else(|| {
                crate::i18n::status(Code::FailedPrecondition, "server-connect-review-condition")
            })
    }

    pub async fn document(
        &self,
        store: &mut Store<'_>,
        root: &Record,
        include_display: bool,
        deleting: Option<(i64, i64)>,
    ) -> Result<Document> {
        let display = if include_display { store.label(root.table, root.id).await? } else { String::new() };
        let mut docs = self.documents(store, std::slice::from_ref(root), false, deleting).await?;
        let mut doc = docs.pop().ok_or_else(missing)?;
        doc.summary.display = display;
        // A link or an omission already decided the year for the whole record.
        if doc.states.is_empty() && doc.summary.taken_by.is_empty() {
            for column in &self.definition.year_dates {
                let Cell::Temporal(value) = root.read(column)? else {
                    continue;
                };
                let date = lifecycle::parse_accounting_date(&value, &column.name)?;
                if let Some((destination, later)) =
                    lifecycle::other_financial_year(store.db, self.schema, date).await?
                {
                    let profile = destination.and_then(|id| self.matching_profiles.get(&id));
                    doc.waits_in_later_year = later && profile.is_some();
                    doc.summary.other_year = Some(api::OtherYear {
                        date: date.to_string(),
                        profile: profile.cloned().unwrap_or_default(),
                    });
                }
                break;
            }
        }
        Ok(doc)
    }

    /// The documents of these records in the same order, with the same few
    /// queries for any number of them. `only_states` reads no more than what
    /// tells whether they are finished. The year is not looked at.
    async fn documents(
        &self,
        store: &mut Store<'_>,
        roots: &[Record],
        only_states: bool,
        deleting: Option<(i64, i64)>,
    ) -> Result<Vec<Document>> {
        if roots.is_empty() {
            return Ok(vec![]);
        }
        let mut docs: Vec<_> = roots.iter().map(|root| {
            Document { summary: api::Source { id: root.id, ..Default::default() }, ..Default::default() }
        }).collect();
        let source = need(&self.definition.source)?.id;
        let ids: Vec<_> = roots.iter().map(|root| root.id).collect();
        let index: HashMap<_, _> = ids.iter().enumerate().map(|(index, &id)| (id, index)).collect();
        let groups = &self.definition.groups;
        let mut mapped = BTreeSet::new();
        for group in groups.iter().filter(|g| g.each_of.is_none()) {
            mapped.insert(Document::load_paths(&mut docs, store, roots, row_path(group), self.definition.follow, only_states, deleting).await?);
        }
        for track in self.tracks.iter().filter(|t| t.profile == self.definition.profile) {
            mapped.insert(Document::load_paths(&mut docs, store, roots, track.path.iter(), self.definition.follow, only_states, deleting).await?);
        }
        // Ownership belongs to the whole document, including lines this
        // connection does not map. The link itself is the only receipt marker.
        for track in &self.tracks {
            let links = store.linked_sources(track.back.id).await?;
            if track.profile != self.definition.profile {
                // Check ownership without loading another profile's records or row counts.
                let taken: Vec<i64> = if let Some((each, through)) = track.path.split_first() {
                    let mut children = store.linked_sources(each.id).await?.to_string();
                    for column in through {
                        let parents = store.linked_sources(column.id).await?;
                        children = format!(
                            "SELECT child.id, parent.source_id FROM ({children}) child
                             JOIN ({parents}) parent ON parent.id = child.source_id"
                        );
                    }
                    let sql = format!(
                        "SELECT DISTINCT child.source_id FROM ({children}) child WHERE child.source_id = ANY($1) AND (
                             EXISTS (SELECT 1 FROM ({links}) receipt WHERE receipt.source_id = child.id)
                             OR EXISTS (SELECT 1 FROM connect_tables_left_out l JOIN schemas s ON s.id = l.schema_id
                                        WHERE l.source_table_id = $2 AND l.source_row_id = child.id AND s.name = $3))"
                    );
                    sqlx::query_scalar(AssertSqlSafe(sql))
                        .bind(&ids).bind(need(&each.table)?.id).bind(&track.profile)
                        .fetch_all(&mut *store.db).await.map_err(database)?
                } else {
                    let sql = format!("SELECT DISTINCT source_id FROM ({links}) receipt WHERE source_id = ANY($1)");
                    sqlx::query_scalar(AssertSqlSafe(sql))
                        .bind(&ids).fetch_all(&mut *store.db).await.map_err(database)?
                };
                for id in taken {
                    docs[index[&id]].summary.taken_by = track.profile.clone();
                }
                continue;
            }
            let own = groups.iter().any(|g| {
                g.each.is_none() && g.link_back.as_ref().is_some_and(|back| back.id == track.back.id)
            });
            if own && !self.definition.follow {
                let table = need(&track.back.table)?.id;
                let sql = format!("SELECT id, source_id FROM ({links}) links WHERE source_id = ANY($1)");
                for (row, id) in sqlx::query_as::<_, (i64, i64)>(AssertSqlSafe(sql))
                    .bind(&ids).fetch_all(&mut *store.db).await.map_err(database)?
                {
                    let doc = &mut docs[index[&id]];
                    doc.root_links.entry((row, table)).or_default().insert(track.back.id);
                    doc.states.insert((source, id), api::RowState::Linked);
                }
                continue;
            }
            let mut owners = HashMap::new();
            for (index, (doc, root)) in docs.iter().zip(roots).enumerate() {
                owners.extend(doc.path_rows(root, track.path.iter()).iter().map(|row| (row.id, (index, row.table))));
            }
            if owners.is_empty() {
                continue;
            }
            let sql = format!("SELECT DISTINCT source_id FROM ({links}) links WHERE source_id = ANY($1)");
            for id in sqlx::query_scalar::<_, i64>(AssertSqlSafe(sql))
                .bind(owners.keys().copied().collect::<Vec<_>>()).fetch_all(&mut *store.db).await.map_err(database)?
            {
                let (index, table) = owners[&id];
                docs[index].states.insert((table, id), api::RowState::Linked);
            }
        }
        // Intermediate rows supply parent values but only mapped rows can be left out.
        let rows: Vec<Vec<(i64, i64)>> = docs.iter().zip(roots).map(|(doc, root)| {
            let rows = std::iter::once(root).chain(mapped.iter().filter_map(|key| doc.children.get(key)).flatten());
            rows.map(|row| (row.table, row.id)).collect()
        }).collect();
        let (tables, ids): (Vec<_>, Vec<_>) = rows.iter().flatten().copied().unzip();
        let left_out: BTreeMap<(i64, i64), String> = sqlx::query_as::<_, (i64, i64, String)>(
            "SELECT l.source_table_id, l.source_row_id, s.name
             FROM connect_tables_left_out l
             JOIN schemas s ON s.id = l.schema_id
             JOIN unnest($1::bigint[], $2::bigint[]) AS q(table_id, row_id)
               ON l.source_table_id = q.table_id AND l.source_row_id = q.row_id",
        )
        .bind(&tables)
        .bind(&ids)
        .fetch_all(&mut *store.db)
        .await
        .map_err(database)?
        .into_iter()
        .map(|(table, row, owner)| ((table, row), owner))
        .collect();
        for (doc, rows) in docs.iter_mut().zip(rows) {
            for row in rows {
                if let Some(owner) = left_out.get(&row) {
                    if *owner != self.definition.profile {
                        doc.summary.taken_by = owner.clone();
                    } else {
                        doc.states.entry(row).or_insert(api::RowState::LeftOut);
                    }
                }
            }
        }
        let tracked = groups
            .iter()
            .any(|g| g.link_back.is_some() || g.can_leave_out);
        for (doc, root) in docs.iter_mut().zip(roots) {
            let mut states = BTreeMap::new();
            for group in groups
                .iter()
                .filter(|g| g.each_of.is_none() && (!tracked || g.link_back.is_some() || g.can_leave_out))
            {
                for row in doc.path_rows(root, row_path(group)) {
                    states.insert((row.table, row.id), doc.state(group, row));
                }
            }
            doc.summary.rows = states.len() as u32;
            for state in states.into_values() {
                match state {
                    api::RowState::Linked => doc.summary.linked += 1,
                    api::RowState::LeftOut => doc.summary.left_out += 1,
                    _ => {}
                }
            }
        }
        Ok(docs)
    }

    pub async fn list(
        &self,
        store: &mut Store<'_>,
        request: &api::SourcesRequest,
    ) -> Result<api::Sources> {
        let by_id = !request.ids.is_empty();
        let limit = if request.ids.len() > 500 {
            return Err(invalid());
        } else if by_id {
            request.ids.len()
        } else if request.limit <= 0 {
            100
        } else {
            request.limit.min(500) as usize
        };
        let mut out = api::Sources::default();
        let mut before = if by_id { 0 } else { request.before };
        loop {
            let page = store
                .rows(
                    need(&self.definition.source)?.id,
                    Filter {
                        ids: request.ids.clone(),
                        tests: self.conditions.clone(),
                        filled: self.filled.clone(),
                        page: Some((before, limit + 1)),
                        ..Default::default()
                    },
                )
                .await?;
            for root in &page {
                before = root.id;
                let mut doc = self.document(store, root, true, None).await?;
                if by_id {
                    doc.list_records(store).await?;
                    out.sources.push(doc.summary);
                    continue;
                }
                if request.waiting_only && !doc.waits() {
                    continue;
                }
                if out.sources.len() == limit {
                    out.next_before = out.sources[limit - 1].id;
                    return Ok(out);
                }
                out.sources.push(doc.summary);
            }
            if page.len() <= limit {
                return Ok(out);
            }
        }
    }

    /// Which of these records are unfinished, whatever year they belong to.
    pub async fn waiting(&self, store: &mut Store<'_>, ids: &[i64]) -> Result<Vec<i64>> {
        if ids.is_empty() {
            return Ok(vec![]);
        }
        let mut taken = BTreeSet::new();
        // Another profile's link to the record itself decides without reading
        // the rest of it. Most of the earlier years end here.
        for track in self.tracks.iter().filter(|t| t.profile != self.definition.profile && t.path.is_empty()) {
            let links = store.linked_sources(track.back.id).await?;
            let sql = format!("SELECT DISTINCT source_id FROM ({links}) links WHERE source_id = ANY($1)");
            taken.extend(sqlx::query_scalar::<_, i64>(AssertSqlSafe(sql))
                .bind(ids).fetch_all(&mut *store.db).await.map_err(database)?);
        }
        let ids = ids.iter().copied().filter(|id| !taken.contains(id)).collect::<Vec<_>>();
        if ids.is_empty() {
            return Ok(vec![]);
        }
        let filter = Filter {
            ids, tests: self.conditions.clone(), filled: self.filled.clone(), only: Some(vec![]), ..Default::default()
        };
        let roots = store.rows(need(&self.definition.source)?.id, filter).await?;
        let docs = self.documents(store, &roots, true, None).await?;
        Ok(docs.iter().filter(|doc| doc.unfinished()).map(|doc| doc.summary.id).collect())
    }

    pub async fn reopen(
        &self,
        store: &mut Store<'_>,
        request: &api::ReopenRowRequest,
    ) -> Result<()> {
        let group = self
            .definition
            .groups
            .iter()
            .find(|g| g.key == request.group && g.can_leave_out)
            .ok_or_else(invalid)?;
        let (table, root) = if let Some(each) = &group.each {
            let table = need(&each.table)?.id;
            let row = store.get(table, request.source_row).await?;
            let parent = row.read(each)?.link_id().ok_or_else(invalid)?;
            (table, ancestor(store, parent, &group.through, false).await?.ok_or_else(invalid)?)
        } else {
            (need(&self.definition.source)?.id, request.source_row)
        };
        let root = self.root(store, root, true).await?;
        self.document(store, &root, true, None).await?.check_owner()?;
        let main = group
            .targets
            .iter()
            .find(|t| t.key == group.main)
            .ok_or_else(invalid)?;
        rbac::authorize_catalogue_on(
            store.db,
            store.role,
            need(&main.table)?.id,
            rbac::action::UPDATE,
        )
        .await?;
        sqlx::query("DELETE FROM connect_tables_left_out WHERE source_table_id = $1 AND source_row_id = $2 AND schema_id = $3")
            .bind(table).bind(request.source_row).bind(self.schema)
            .execute(&mut *store.db).await.map_err(database)?;
        Ok(())
    }
}
