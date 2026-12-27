use super::data::{Filter, Record, Store};
use super::*;
use crate::{auth::rbac, error::database, modules::accounting::periods::lifecycle};
use sqlx::AssertSqlSafe;
use std::collections::BTreeMap;

pub(super) struct Scope {
    pub schema: i64,
    pub definition: api::Connection,
    conditions: Vec<(i64, Vec<Cell>)>,
    tracks: Vec<Track>,
    matching_profiles: BTreeMap<i64, String>,
}

struct Track {
    profile: String,
    each: Option<api::Column>,
    back: api::Column,
}

#[derive(Default)]
pub(super) struct Document {
    pub summary: api::Source,
    waits_in_later_year: bool,
    children: BTreeMap<i64, Vec<Record>>,
    states: BTreeMap<(i64, i64), api::RowState>,
}

impl Document {
    pub fn rows<'a>(&'a self, root: &'a Record, group: &api::Group) -> &'a [Record] {
        match &group.each {
            Some(each) => self
                .children
                .get(&each.id)
                .map(Vec::as_slice)
                .unwrap_or_default(),
            None => std::slice::from_ref(root),
        }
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
                Cell::parse(
                    value,
                    &mapping.field_type,
                    mapping.currency.as_deref(),
                    &mapping.display_name,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        tests.push((c.id, values));
    }
    Ok(tests)
}

impl Scope {
    pub async fn review(store: &mut Store<'_>, profile: &str, name: &str) -> Result<Self> {
        let scope = Self::load(store, profile, name).await?;
        if scope.definition.opening.is_some() {
            return Err(invalid());
        }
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
        let conditions = conditions(store, &definition.conditions).await?;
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
                        && a.values == b.values
                })
            {
                matching_profiles.insert(id, owner.clone());
            }
            for group in &connection.groups {
                if let Some(back) = &group.link_back {
                    tracks.push(Track {
                        profile: owner.clone(),
                        each: group.each.clone(),
                        back: back.clone(),
                    });
                }
            }
        }
        Ok(Self {
            schema,
            definition,
            conditions,
            tracks,
            matching_profiles,
        })
    }

    pub fn matches(&self, root: &Record) -> bool {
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
    ) -> Result<Document> {
        let mut doc = Document::default();
        doc.summary.id = root.id;
        if include_display {
            doc.summary.display = store.label(root.table, root.id).await?;
        }
        let groups = &self.definition.groups;
        for each in groups
            .iter()
            .filter_map(|g| g.each.as_ref())
            .chain(self.tracks.iter()
                .filter(|t| t.profile == self.definition.profile)
                .filter_map(|t| t.each.as_ref()))
        {
            if !doc.children.contains_key(&each.id) {
                let filter = Filter { include_retired: self.definition.follow, ..Filter::linked(each, root.id) };
                let children = store.rows(need(&each.table)?.id, filter).await?;
                doc.children.insert(each.id, children);
            }
        }
        // Ownership belongs to the whole document, including lines this
        // connection does not map. The link itself is the only receipt marker.
        for track in &self.tracks {
            let links = super::super::linked_sources(store.db, track.back.id).await?;
            if track.profile != self.definition.profile {
                // Check ownership without loading another profile's records or row counts.
                let taken: bool = if let Some(each) = &track.each {
                    let children = super::super::linked_sources(store.db, each.id).await?;
                    let sql = format!(
                        "SELECT EXISTS (SELECT 1 FROM ({children}) child WHERE child.source_id = $1 AND (
                             EXISTS (SELECT 1 FROM ({links}) receipt WHERE receipt.source_id = child.id)
                             OR EXISTS (SELECT 1 FROM connect_tables_left_out l JOIN schemas s ON s.id = l.schema_id
                                        WHERE l.source_table_id = $2 AND l.source_row_id = child.id AND s.name = $3)))"
                    );
                    sqlx::query_scalar(AssertSqlSafe(sql))
                        .bind(root.id).bind(need(&each.table)?.id).bind(&track.profile)
                        .fetch_one(&mut *store.db).await.map_err(database)?
                } else {
                    let sql = format!("SELECT EXISTS (SELECT 1 FROM ({links}) receipt WHERE source_id = $1)");
                    sqlx::query_scalar(AssertSqlSafe(sql))
                        .bind(root.id).fetch_one(&mut *store.db).await.map_err(database)?
                };
                if taken {
                    doc.summary.taken_by = track.profile.clone();
                }
                continue;
            }
            let rows = match &track.each {
                Some(each) => doc.children[&each.id].as_slice(),
                None => std::slice::from_ref(root),
            };
            if rows.is_empty() {
                continue;
            }
            let sql = format!("SELECT DISTINCT source_id FROM ({links}) links WHERE source_id = ANY($1)");
            let ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
            for id in sqlx::query_scalar::<_, i64>(AssertSqlSafe(sql))
                .bind(ids).fetch_all(&mut *store.db).await.map_err(database)?
            {
                doc.states.insert((rows[0].table, id), api::RowState::Linked);
            }
        }
        let mut tables = Vec::new();
        let mut ids = Vec::new();
        for row in std::iter::once(root).chain(doc.children.values().flatten()) {
            tables.push(row.table);
            ids.push(row.id);
        }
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
        for row in std::iter::once(root).chain(doc.children.values().flatten()) {
            if let Some(owner) = left_out.get(&(row.table, row.id)) {
                if *owner != self.definition.profile {
                    doc.summary.taken_by = owner.clone();
                } else {
                    doc.states.entry((row.table, row.id)).or_insert(api::RowState::LeftOut);
                }
            }
        }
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
        let tracked = groups
            .iter()
            .any(|g| g.link_back.is_some() || g.can_leave_out);
        let mut states = BTreeMap::new();
        for group in groups
            .iter()
            .filter(|g| !tracked || g.link_back.is_some() || g.can_leave_out)
        {
            for row in doc.rows(root, group) {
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
        Ok(doc)
    }

    pub async fn list(
        &self,
        store: &mut Store<'_>,
        request: &api::SourcesRequest,
    ) -> Result<api::Sources> {
        let limit = if request.limit <= 0 {
            100
        } else {
            request.limit.min(500) as usize
        };
        let mut out = api::Sources::default();
        let mut before = request.before;
        loop {
            let page = store
                .rows(
                    need(&self.definition.source)?.id,
                    Filter {
                        tests: self.conditions.clone(),
                        page: Some((before, limit + 1)),
                        ..Default::default()
                    },
                )
                .await?;
            for root in &page {
                before = root.id;
                let doc = self.document(store, root, true).await?;
                let row = doc.summary;
                if request.waiting_only
                    && (doc.waits_in_later_year
                        || !row.taken_by.is_empty()
                        || row.rows == row.linked + row.left_out)
                {
                    continue;
                }
                if out.sources.len() == limit {
                    out.next_before = out.sources[limit - 1].id;
                    return Ok(out);
                }
                out.sources.push(row);
            }
            if page.len() <= limit {
                return Ok(out);
            }
        }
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
            (table, row.read(each)?.link_id().ok_or_else(invalid)?)
        } else {
            (need(&self.definition.source)?.id, request.source_row)
        };
        let root = self.root(store, root, true).await?;
        self.document(store, &root, true).await?.check_owner()?;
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
