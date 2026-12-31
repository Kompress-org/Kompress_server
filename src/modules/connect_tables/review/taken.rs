use super::super::row_path;
use super::{
    data::{Filter, Record, Relation, Store},
    evaluate::{Eval, Values, fit, input},
    sources::{Document, Scope, ancestor},
    *,
};
use crate::{
    capabilities::contracts::{RecordEvent, RowMutation, SaveOrigin, SealedBy},
    catalog::shared::row_data::PhysicalRow,
    error::database,
    tables_data::{
        grpc::{UserTablePreferences, table_preferences_on},
        operations::row_batch::TransactionScope,
        row_locks::{self, RowLockLevel, RowLockRecord, RowLockSpec},
    },
};
use crate::tables_data::{operations::row_lifecycle, protection::LockOwner};
use api::value::Kind;
use common::field_type::FieldType;
use common::proto::kompress::common::CellValue;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, types::Json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

pub(super) type SharedRows = BTreeMap<(i64, i64), (String, BTreeSet<i64>)>;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Taken {
    pub source: i64,
    pub actor: uuid::Uuid,
    pub sealed: bool,
    pub rows: Vec<Line>,
    pub inputs: BTreeMap<String, BTreeMap<i64, CellValue>>,
    pub created: BTreeSet<(String, i64)>,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Line {
    pub group: String,
    pub source: i64,
    pub targets: BTreeMap<String, i64>,
    keys: BTreeMap<String, Vec<CellValue>>,
    locked: BTreeSet<i64>,
}

impl Line {
    // A manually selected address belongs to the draft until its match keys change.
    pub async fn read(group: &api::Group, eval: &mut Eval<'_, '_>) -> Result<Self> {
        let mut line = Self {
            group: group.key.clone(),
            source: eval.source.id,
            ..Default::default()
        };
        for target in &group.targets {
            for test in &target.find {
                for pair in &test.pairs {
                    let expr = need(&pair.value)?;
                    let value = match need(&expr.kind)? {
                        Kind::Source(c) => eval.path.read(eval.source, c)?,
                        _ if plan::certain::reads_child(expr) => eval.value(expr, pair.column.as_ref()).await?,
                        _ => continue,
                    };
                    let key = value.link_id().map_or(value, link);
                    line.keys
                        .entry(target.key.clone())
                        .or_default()
                        .push(key.to_proto());
                }
            }
        }
        Ok(line)
    }

    pub fn select(&self, prior: Option<&Self>, group: &api::Group, answer: &mut api::Answer) {
        answer.choice = api::Choice::Create.into();
        let Some(prior) = prior else { return };
        for target in &group.targets {
            let key = &target.key;
            let Some(&id) = prior.targets.get(key) else {
                continue;
            };
            if *key == group.main {
                answer.choice = api::Choice::Link.into();
                answer.main_rows.push(id);
            } else if self.keys.get(key) == prior.keys.get(key) {
                answer.rows.insert(key.clone(), id);
            }
        }
    }

    pub async fn values(
        &mut self,
        eval: &mut Eval<'_, '_>,
        scope: &Scope,
        group: &api::Group,
        target: &api::Target,
        old: Option<&Record>,
        prior: Option<&Self>,
        back: Option<&api::Column>,
    ) -> Result<Option<(Values, Vec<InputSource>)>> {
        if !target.can_create
            || eval
                .rows
                .get(&target.key)
                .and_then(Cell::link_id)
                .is_some_and(|id| id < 0)
        {
            return Ok(None);
        }
        let table = need(&target.table)?.id;
        let relation = eval.store.relation(table).await?;
        // The invoice owns its issue date after creation. Resolve the header
        // from the installed mapping, independent of the displayed column name.
        let issue_date = if scope.definition.groups.first().is_some_and(|root| root.main == target.key)
            && relation.columns.iter().any(|c| c.field_type == FieldType::Date)
        {
            crate::modules::einvoicing::issue_date_column(eval.store.db, table).await?
        } else {
            None
        };
        let mut values = Values::new();
        let mut sources = Vec::new();
        if let Some(back) = back {
            self.locked.insert(back.id);
            if old.is_none() {
                values.insert(back.id, link(eval.source.id));
            }
        }
        for pair in &target.pairs {
            let column = need(&pair.column)?;
            let expr = need(&pair.value)?;
            let initial_date = issue_date == Some(column.id)
                && relation.column(column.id)?.field_type == FieldType::Date;
            if initial_date && old.is_some() {
                continue;
            }
            // A suggestion belongs to the selected row. Keep edits until that row changes,
            // then also clear a stale suggestion when the new row has no value.
            let mut reset = match &expr.kind {
                Some(Kind::Ask(ask)) if !ask.suggest_next && ask.suggest_column.is_some() => {
                    let key = &ask.suggest_from;
                    group.targets.iter().any(|t| t.key == *key)
                        && prior.is_some_and(|p| p.targets.get(key).copied() != eval.rows.get(key).and_then(Cell::link_id))
                }
                _ => false,
            };
            if old.is_some() && !reset && matches!(expr.kind, Some(Kind::Ask(_) | Kind::Fixed(_))) {
                continue;
            }
            let (value, kind) = match need(&expr.kind)? {
                kind @ Kind::Remaining(_) => {
                    let amount = scope.remaining.get(&eval.source.id).ok_or_else(invalid)?;
                    (Cell::Decimal(*amount), kind)
                }
                _ => eval.value_with_kind(expr, Some(column)).await?,
            };
            // A check can need an unchanged blank that is omitted from the write.
            if !initial_date && blank(&value) {
                sources.extend(eval.blank_sources(expr, column).await?);
            }
            let supplied = match kind {
                Kind::Ask(_) | Kind::Fixed(_) => false,
                Kind::Row(key) => {
                    reset = prior.is_some_and(|p| p.keys.get(key) != self.keys.get(key));
                    if !reset
                        && self.keys.contains_key(key)
                        && prior.is_some_and(|p| !p.locked.contains(&column.id))
                        && let Some(row) = old
                        && !row.read(column)?.is_empty()
                    {
                        continue;
                    }
                    !group
                        .targets
                        .iter()
                        .any(|t| t.key == *key && t.suggest_last)
                }
                _ => true,
            };
            if old.is_some() && !supplied && !reset {
                continue;
            }
            if matches!(kind, Kind::Today(_)) && old.is_some() {
                self.locked.insert(column.id);
                continue;
            }
            let value = fit(value, relation.column(column.id)?)?;
            let locked = !initial_date && supplied && (pair.lock_empty || !value.is_empty());
            if locked {
                self.locked.insert(column.id);
            }
            if let Some(row) = old {
                if value.is_empty()
                    && !locked
                    && !reset
                    && !prior.is_some_and(|p| p.locked.contains(&column.id))
                {
                    continue;
                }
                // Taking over an automatic value still changes its mode, even at the same amount.
                if row.read(column)?.same_value(&value)
                    && prior.is_some_and(|p| p.locked.contains(&column.id)) == locked
                {
                    continue;
                }
            } else if value.is_empty() && !pair.lock_empty {
                continue;
            }
            values.insert(column.id, value);
        }
        Ok(Some((values, sources)))
    }
}

impl Taken {
    pub fn keep_group(&mut self, previous: &Self, source: &api::Table, root: &Record, group: &api::Group) -> Result<bool> {
        let inputs = self.inputs.entry(group.key.clone()).or_default();
        for id in super::super::setup::group_inputs(source, group)? {
            let value = root.cells.get(&id).ok_or_else(invalid)?;
            inputs.insert(id, value.link_id().map_or_else(|| value.to_proto(), |id| link(id).to_proto()));
        }
        if previous.inputs.get(&group.key) != Some(inputs) {
            return Ok(false);
        }
        let before = self.rows.len();
        self.rows.extend(previous.rows.iter().filter(|line| line.group == group.key).cloned());
        Ok(self.rows.len() > before)
    }

    async fn includes_source(&self, store: &mut Store<'_>, def: &api::Connection, (table, row): (i64, i64)) -> Result<bool> {
        if def.source.as_ref().is_some_and(|t| t.id == table && self.source == row) {
            return Ok(true);
        }
        for group in def.groups.iter().filter(|g| g.each_of.is_none()) {
            if group.each.as_ref().and_then(|c| c.table.as_ref()).is_some_and(|t| t.id == table)
                && self.rows.iter().any(|line| line.group == group.key && line.source == row)
            {
                return Ok(true);
            }
            for (i, column) in group.through.iter().enumerate() {
                if need(&column.table)?.id == table
                    && ancestor(store, row, &group.through[i..], true).await? == Some(self.source)
                {
                    return Ok(true);
                }
            }
        }
        let children: Vec<_> = child_lookups(def).collect();
        for child in children {
            let via = need(&child.via)?;
            if need(&via.table)?.id == table
                && let Some(record) = store.get_by_id(table, row, true).await?
                && record.read(via)?.link_id() == Some(self.source)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn last_pick(store: &mut Store<'_>, scope: &Scope, target: &api::Target) -> Result<Option<Record>> {
        let group = scope.definition.groups.first().ok_or_else(invalid)?;
        let key = &target.key;
        let pair = group.targets.iter().filter(|t| t.key == group.main).flat_map(|t| &t.pairs)
            .find(|p| matches!(p.value.as_ref().and_then(|v| v.kind.as_ref()), Some(Kind::Row(k)) if k == key));
        let latest: Option<(i64, i64)> = sqlx::query_as(
            "SELECT r.target_table, r.target_id FROM table_connection_reviews r
             JOIN table_connections c ON c.id = r.connection_id
             WHERE c.revision = $1 ORDER BY r.saved_at DESC LIMIT 1",
        )
        .bind(scope.definition.revision)
        .fetch_optional(&mut *store.db)
        .await
        .map_err(database)?;
        let choices = need(&target.table)?.id;
        if let (Some(pair), Some((table, id))) = (pair, latest) {
            let Some(draft) = store.get_by_id(table, id, true).await? else {
                return Ok(None);
            };
            if let Some(id) = draft.read(need(&pair.column)?)?.link_id()
                && let Some(row) = store.get_by_id(choices, id, false).await?
            {
                return Ok(Some(row));
            }
        }
        let page = Filter { page: Some((0, 2)), ..Default::default() };
        let mut rows = store.rows(choices, page).await?;
        Ok(if rows.len() == 1 { rows.pop() } else { None })
    }

    async fn lock(
        &self,
        db: &mut PgConnection,
        connection: i64,
        definition: &api::Connection,
        only: Option<(&str, i64)>,
        relations: &mut HashMap<i64, Arc<Relation>>,
    ) -> Result<()> {
        let mut store = Store::with_relations(
            db,
            crate::auth::rbac::SUPERADMIN,
            std::mem::take(relations),
        );
        let result = async {
            let root = definition.groups.first().ok_or_else(invalid)?;
            let document = root.targets.iter().find(|t| t.key == root.main).and_then(|t| t.table.as_ref()).ok_or_else(invalid)?;
            for group in &definition.groups {
                for target in &group.targets {
                    let sealed = self.sealed
                        && !target.can_create
                        && (!target.on_seal.is_empty() || !target.on_issue.is_empty() || target.seal_date.is_some());
                    if !target.can_create && !sealed {
                        continue;
                    }
                    let table = need(&target.table)?.id;
                    let relation = store.relation(table).await?;
                    let mut seen = BTreeSet::new();
                    let mut batches = BTreeMap::<Vec<String>, Vec<i64>>::new();
                    for line in self.rows.iter().filter(|r| r.group == group.key) {
                        let Some(&row) = line.targets.get(&target.key) else {
                            continue;
                        };
                        if (!sealed && !self.created.contains(&(target.key.clone(), row)))
                            || only.is_some_and(|id| id != (target.key.as_str(), row))
                            || !seen.insert(row)
                        {
                            continue;
                        }
                        let columns: Vec<_> = relation
                            .columns
                            .iter()
                            .filter(|c| sealed || line.locked.contains(&c.id))
                            .map(|c| c.physical_name.clone())
                            .collect();
                        if !columns.is_empty() {
                            batches.entry(columns).or_default().push(row);
                        }
                    }
                    for (columns, rows) in batches {
                        let spec = RowLockSpec {
                            owner_module: super::super::ID.into(),
                            owner_ref: match self.rows.first().and_then(|line| line.targets.get(&root.main)) {
                                // The document keeps what it finished, also after a change of setup.
                                Some(id) if sealed => format!("issued:{}:{id}", document.id),
                                _ => format!("{connection}:{}", self.source),
                            },
                            lock_level: RowLockLevel::Columns,
                            locked_columns: columns,
                            locked_by: (!self.actor.is_nil()).then_some(self.actor),
                            reason: String::new(),
                        };
                        row_locks::acquire_row_locks_batch_in_tx(
                            store.db,
                            relation.source.schema_id,
                            table,
                            &rows,
                            &spec,
                        )
                        .await?;
                    }
                }
            }
            Ok(())
        }
        .await;
        *relations = store.into_relations();
        result
    }

    pub fn removals(
        &self,
        next: &Self,
        definition: &api::Connection,
        shared: &mut SharedRows,
    ) -> Result<Vec<(api::Table, i64)>> {
        let mut removed = vec![];
        for group in definition.groups.iter().rev() {
            for t in group.targets.iter().rev().filter(|t| t.can_create) {
                for line in &self.rows {
                    let Some(id) = line.targets.get(&t.key) else { continue };
                    if self.created.contains(&(t.key.clone(), *id))
                        && !next.rows.iter().any(|r| r.targets.get(&t.key) == Some(id))
                    {
                        let item = (need(&t.table)?.clone(), *id);
                        if !removed.contains(&item) {
                            if t.key != group.main && !t.find.is_empty() {
                                let locks = t.pairs.iter().filter_map(|p| p.column.as_ref().map(|c| c.id))
                                    .filter(|id| line.locked.contains(id)).collect();
                                shared.insert((item.0.id, *id), (t.key.clone(), locks));
                            }
                            removed.push(item);
                        }
                    }
                }
            }
        }
        Ok(removed)
    }

    pub async fn save(
        mut self,
        db: &mut PgConnection,
        definition: &api::Connection,
        main: &str,
        table: i64,
        allowed: &api::Allowed,
        relations: &mut HashMap<i64, Arc<Relation>>,
    ) -> Result<()> {
        for line in &mut self.rows {
            for (key, id) in &mut line.targets {
                if *id < 0 {
                    *id = allowed
                        .rows
                        .get((-1 - *id) as usize)
                        .ok_or_else(invalid)?
                        .row;
                    self.created.insert((key.clone(), *id));
                }
            }
        }
        self.created
            .retain(|(key, id)| self.rows.iter().any(|r| r.targets.get(key) == Some(id)));
        let target = *self
            .rows
            .first()
            .and_then(|r| r.targets.get(main))
            .ok_or_else(invalid)?;
        let connection = sqlx::query_scalar("INSERT INTO table_connection_reviews (connection_id, source_id, target_table, target_id, taken)
            VALUES ((SELECT id FROM table_connections WHERE revision = $1), $2, $3, $4, $5)
            ON CONFLICT (connection_id, source_id) DO UPDATE
            SET target_id = excluded.target_id, taken = excluded.taken, saved_at = excluded.saved_at
            RETURNING connection_id")
            .bind(definition.revision).bind(self.source).bind(table).bind(target).bind(Json(&self))
            .fetch_one(&mut *db).await.map_err(database)?;
        // Replace the complete set, including unchanged lines and manually
        // selected matches, so a change of keys leaves no stale references.
        let mut rows = Vec::new();
        for line in &self.rows {
            let group = definition.groups.iter().find(|g| g.key == line.group).ok_or_else(invalid)?;
            for target in &group.targets {
                if let Some(&id) = line.targets.get(&target.key) {
                    rows.push(made::VersionRow::new(
                        definition, self.source, group, line.source, target, id,
                        self.created.contains(&(target.key.clone(), id)),
                    )?);
                }
            }
        }
        made::VersionRow::clear(db, connection, self.source).await?;
        made::VersionRow::save(db, connection, rows, allowed).await?;
        self.lock(db, connection, definition, None, relations).await
    }
}

pub(super) fn change_source(table: &api::Table) -> Status {
    crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-row-lock-source",
        &[("table", table.name.clone())],
    )
}

pub(crate) fn lock_owner(lock: &RowLockRecord) -> Option<(i64, i64)> {
    if lock.owner_module != super::super::ID || lock.lock_level != RowLockLevel::Columns {
        return None;
    }
    parse_owner(&lock.owner_ref)
}

pub(crate) async fn protection(
    db: &mut PgConnection,
    lock: &RowLockRecord,
    connection: i64,
    source: i64,
) -> Result<Option<LockOwner>> {
    let saved: Option<(Json<api::Connection>, i64, i64, Json<Taken>)> = sqlx::query_as(
        "SELECT c.definition, r.target_table, r.target_id, r.taken FROM table_connection_reviews r
         JOIN table_connections c ON c.id = r.connection_id
         WHERE r.connection_id = $1 AND r.source_id = $2",
    ).bind(connection).bind(source).fetch_optional(&mut *db).await.map_err(database)?;
    let Some((Json(def), table, target, Json(taken))) = saved else { return Ok(None) };
    let key = (lock.table_definition_id, lock.row_id);
    let made = def.groups.iter().flat_map(|group| &group.targets).any(|t| {
        t.table.as_ref().is_some_and(|table| table.id == key.0)
            && taken.created.contains(&(t.key.clone(), key.1))
    });
    if !made {
        return Ok(Some(LockOwner::Taken((table, target))));
    }
    let follows = def.follow && !taken.sealed;
    let immediate = follows && super::super::starts(&def).any(|t| t.id == key.0)
        && taken.includes_source(&mut Store::new(db, crate::auth::rbac::SUPERADMIN), &def, key).await?;
    Ok(Some(LockOwner::Filled { source: (need(&def.source)?.id, source), follows, immediate }))
}

pub(in crate::modules::connect_tables) fn parse_owner(owner: &str) -> Option<(i64, i64)> {
    let (connection, source) = owner.split_once(':')?;
    Some((connection.parse().ok()?, source.parse().ok()?))
}

// A locked blank can only be filled in on the source record.
pub(in crate::modules::connect_tables) async fn lock_inputs(
    db: &mut PgConnection,
    lock: &RowLockRecord,
) -> Result<Vec<InputSource>> {
    let mut found = Vec::new();
    let Some((connection, source)) = lock_owner(lock) else {
        return Ok(found);
    };
    let saved: Option<(String, String, Json<Taken>)> = sqlx::query_as(
        "SELECT s.name, c.name, r.taken FROM table_connection_reviews r
         JOIN table_connections c ON c.id = r.connection_id JOIN schemas s ON s.id = c.schema_id
         WHERE r.connection_id = $1 AND r.source_id = $2",
    )
    .bind(connection).bind(source)
    .fetch_optional(&mut *db).await.map_err(database)?;
    let Some((profile, name, Json(taken))) = saved else {
        return Ok(found);
    };
    let mut store = Store::new(db, crate::auth::rbac::SUPERADMIN);
    let scope = Scope::load(&mut store, &profile, &name).await?;
    let Some(root) = store.get_by_id(need(&scope.definition.source)?.id, source, true).await? else {
        return Ok(found);
    };
    let mut document = Document::default();
    for group in &scope.definition.groups {
        for target in &group.targets {
            if need(&target.table)?.id != lock.table_definition_id {
                continue;
            }
            let Some(line) = taken.rows.iter().find(|line| {
                line.group == group.key && line.targets.get(&target.key) == Some(&lock.row_id)
            }) else {
                continue;
            };
            if group.each_of.is_none() {
                document.load_path(&mut store, &root, row_path(group), true, None).await?;
            } else if document.load_linked(&mut store, &root, group).await.is_err() {
                continue;
            }
            let path = document.source_path(&root, group);
            let Some(row) = path.rows.iter().find(|r| r.id == line.source) else {
                continue;
            };
            let mut eval = Eval {
                store: &mut store, path: &path, source: row,
                rows: line.targets.iter().map(|(key, &id)| (key.clone(), link(id))).collect(),
                answer: &api::Answer::default(), numbers: &mut Default::default(),
                parts: vec![], defaults: Default::default(), questions: vec![],
                missing_result: false, allow_fixed: true, person_only: Default::default(),
            };
            for pair in &target.pairs {
                let column = need(&pair.column)?;
                if line.locked.contains(&column.id) {
                    found.extend(eval.blank_sources(need(&pair.value)?, column).await?);
                }
            }
        }
    }
    Ok(found)
}

// A row can be entirely hand-editable, or a person can have switched its lock off. It still
// comes and goes with its source, which could not be saved without it. The links of the row
// lead to that source, and its lock does when a person has cleared the link back.
async fn guard_made(
    db: &mut PgConnection,
    connection: i64,
    def: &api::Connection,
    table: i64,
    row: i64,
    linked: &[(i64, i64)],
) -> Result<()> {
    let keys = def.groups.iter().flat_map(|group| &group.targets)
        .filter(|t| t.can_create && t.table.as_ref().is_some_and(|t| t.id == table))
        .map(|t| t.key.clone()).collect::<Vec<_>>();
    let now = FOLLOWING.try_with(|path| path.get(&connection).cloned()).ok().flatten();
    // The connection itself removes what it has made.
    if now.as_ref().is_some_and(|now| {
        let created = now.created.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        keys.iter().any(|key| created.contains(&(key.clone(), row)))
    }) {
        return Ok(());
    }
    let sources = linked.iter().copied().chain(made::holders(db, table, &[row]).await?)
        .filter(|(by, _)| *by == connection).map(|(_, source)| source).collect::<Vec<_>>();
    let created = keys.iter().map(|key| serde_json::json!([[key, row]])).collect::<Vec<_>>();
    let owner: Option<i64> = sqlx::query_scalar(
        "SELECT source_id FROM table_connection_reviews
         WHERE connection_id = $1 AND target_table = $2 AND target_id = $3
         UNION ALL
         SELECT source_id FROM table_connection_reviews
         WHERE connection_id = $1 AND source_id = ANY($4) AND taken -> 'created' @> ANY($5::jsonb[]) LIMIT 1",
    )
    .bind(connection).bind(table).bind(row).bind(sources).bind(created)
    .fetch_optional(db).await.map_err(database)?;
    if let Some(owner) = owner && now.is_none_or(|now| now.source != owner) {
        return Err(change_source(need(&def.source)?));
    }
    Ok(())
}

// A new line, or a line moved from another document, has no lock of its own yet.
async fn guard_added(
    db: &mut PgConnection,
    connection: i64,
    def: &api::Connection,
    table: i64,
    row: i64,
    previous: Option<&PhysicalRow<Cell>>,
) -> Result<()> {
    let root = def.groups.first().ok_or_else(invalid)?;
    let mut source = None;
    let mut active = None;
    for target in def
        .groups
        .iter()
        .filter(|g| g.each.is_some())
        .flat_map(|g| &g.targets)
        .filter(|t| t.can_create && t.table.as_ref().is_some_and(|t| t.id == table))
    {
        for pair in &target.pairs {
            if !matches!(need(&need(&pair.value)?.kind)?, Kind::Row(key) if *key == root.main) {
                continue;
            }
            let column = crate::catalog::repo::columns::by_id(&mut *db, need(&pair.column)?.id)
                .await?
                .filter(|c| c.table_definition_id == table)
                .ok_or_else(invalid)?;
            let ts = match &source {
                Some(ts) => ts,
                None => source.insert(crate::catalog::shared::table_source::load(&mut *db, table).await?),
            };
            let predicate = match &active {
                Some(predicate) => predicate,
                None => {
                    let mut sql = "NOT r.deleted".to_owned();
                    if ts.has_retirement_columns() {
                        let view = crate::tables_data::RetirementView::load(&mut *db, table, ts).await?;
                        sql.push_str(&format!(
                            " AND NOT EXISTS (SELECT 1 FROM {} retired WHERE retired.id = r.id AND retired.retired_at IS NOT NULL)",
                            view.relation,
                        ));
                    }
                    active.insert(sql)
                }
            };
            let sql = format!(
                "SELECT r.{} FROM {} r WHERE {predicate} AND r.id = $1",
                crate::catalog::shared::table_source::quote(&column.physical_name),
                ts.read_sql(),
            );
            let parent: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .bind(row)
                .fetch_optional(&mut *db)
                .await
                .map_err(database)?
                .ok_or_else(missing)?;
            let Some(parent) = parent else {
                continue;
            };
            if previous
                .and_then(|p| p.get(&column.physical_name))
                .and_then(Cell::link_id)
                == Some(parent)
            {
                continue;
            }
            let main = root
                .targets
                .iter()
                .find(|t| t.key == root.main)
                .ok_or_else(invalid)?;
            let id = need(&main.table)?.id;
            guard_made(db, connection, def, id, parent, &[]).await?;
        }
    }
    Ok(())
}

pub(super) fn seal_values(pairs: &[api::Pair], relation: &Relation) -> Result<Values> {
    let mut values = Values::new();
    for pair in pairs {
        let c = need(&pair.column)?;
        let Kind::Fixed(value) = need(&need(&pair.value)?.kind)? else {
            return Err(invalid());
        };
        let column = relation.column(c.id)?;
        values.insert(c.id, fit(input(value, Some(column))?, column)?);
    }
    Ok(values)
}

// The guards compare stored options. The ordinary row writer accepts public names.
pub(super) async fn public_names(
    store: &mut Store<'_>,
    table: i64,
    relation: &Relation,
    mut values: Values,
) -> Result<Values> {
    let aliases = crate::catalog::shared::option_aliases::load_output_aliases(
        &mut *store.db, table,
    ).await?;
    for (id, value) in &mut values {
        if let Cell::Text(stored) = value
            && let Some(alias) = aliases.get(&relation.column(*id)?.display_name)
                .and_then(|names| names.get(stored))
        {
            stored.clone_from(alias);
        }
    }
    Ok(values)
}

struct EventPath<'a> {
    column: &'a api::Column,
    through: &'a [api::Column],
    child: Option<&'a api::Child>,
}

// Finish walking the definition before the save future awaits any row reads.
fn event_paths(def: &api::Connection, table: i64) -> Result<Vec<EventPath<'_>>> {
    let mut paths = Vec::new();
    for group in def.groups.iter().filter(|g| g.each_of.is_none()) {
        for (i, column) in row_path(group).enumerate() {
            if need(&column.table)?.id == table {
                paths.push(EventPath { column, through: &group.through[i..], child: None });
            }
        }
    }
    for child in child_lookups(def) {
        if let Some(column) = &child.via && need(&column.table)?.id == table {
            paths.push(EventPath { column, through: &[], child: Some(child) });
        }
    }
    Ok(paths)
}

// A child can also receive the final posting. Only its lookup inputs start a refresh.
fn child_changed(
    child: &api::Child,
    relation: &Relation,
    current: &Record,
    previous: &PhysicalRow<Cell>,
) -> Result<bool> {
    let filters = child.find.iter().flat_map(|test| &test.pairs).filter_map(|pair| pair.column.as_ref());
    for column in child.via.iter().chain(&child.column).chain(filters) {
        let name = &relation.column(column.id)?.physical_name;
        if let Some(old) = previous.get(name) && !old.same_value(&current.read(column)?) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What an issued document means for a connection that follows its source.
enum Issue {
    None,
    /// The source is locked, because this connection made the document.
    Locked(i64, i64),
    /// A person unlocked the source. It no longer feeds the document, nor what the document holds.
    Finished,
}

async fn issue(
    store: &mut Store<'_>,
    connection: i64,
    def: &api::Connection,
    source: i64,
    target: Option<(i64, i64)>,
) -> Result<Issue> {
    let from = need(&def.source)?.id;
    let schema = store.relation(from).await?.source.schema_id;
    let locks = row_locks::stored_row_locks(store.db, schema, from, source).await?;
    let mut held = Vec::new();
    for lock in &locks {
        let Some((by, (table, row))) = super::super::issued(lock) else { continue };
        match (by == connection, lock.in_force()) {
            (true, true) => return Ok(Issue::Locked(table, row)),
            (true, false) => return Ok(Issue::Finished),
            (false, true) => {}
            (false, false) => held.push(format!("issued:{table}:{row}")),
        }
    }
    if held.is_empty() {
        return Ok(Issue::None);
    }
    let main = def.groups.first().and_then(|g| g.targets.iter().find(|t| t.key == g.main)).ok_or_else(invalid)?;
    let table = target.map_or(need(&main.table)?.id, |(table, _)| table);
    let finished: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_row_locks WHERE table_definition_id = $1 AND ($2::bigint IS NULL OR row_id = $2)
                        AND owner_module = $3 AND owner_ref = ANY($4))",
    )
    .bind(table).bind(target.map(|(_, row)| row)).bind(super::super::ID).bind(held)
    .fetch_one(&mut *store.db).await.map_err(database)?;
    Ok(if finished { Issue::Finished } else { Issue::None })
}

/// What a document was made from is locked when it is issued. With `seal_source` that is the
/// whole source, otherwise what a person entered there and in what it owns. A calculated value
/// follows the record, and the document keeps the one it took. The lock of the source is also the
/// trace of the issue, so it is there when nothing the connection reads was entered by a person.
async fn lock_source(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    connection: i64,
    def: &api::Connection,
    source: i64,
    (table, row): (i64, i64),
    actor: uuid::Uuid,
) -> Result<()> {
    let root = need(&def.source)?.id;
    let owner_ref = format!("sealed:{connection}:{table}:{row}");
    if def.seal_source {
        return row_lifecycle::seal_after_posting(tx, root, source, super::super::ID, owner_ref, actor).await;
    }
    let entered: Vec<i64> = sqlx::query_scalar(
        "SELECT f.id FROM table_connection_columns i JOIN table_definition_columns f ON f.id = i.column_id
         WHERE i.connection_id = $1
           AND NOT EXISTS (SELECT 1 FROM table_scripts s WHERE s.table_definitions_id = f.table_definition_id AND s.target_column = f.physical_name)
           AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = f.id)",
    ).bind(connection).fetch_all(&mut **tx).await.map_err(database)?;
    let mut store = Store::new(tx, crate::auth::rbac::SUPERADMIN);
    let schema = store.relation(root).await?.source.schema_id;
    let mut parts = vec![(root, vec![source], owner_ref)];
    for (part, rows) in row_locks::lock_owned_children(store.db, schema, root, &[source]).await? {
        if super::super::starts(def).any(|t| t.id == part) {
            parts.push((part, rows, format!("taken:{table}:{row}")));
        }
    }
    for (part, rows, owner_ref) in parts {
        let posted = crate::table_definition::lifecycle_policy::declared_ledger_projection_columns_in_tx(store.db, part).await?;
        let locked_columns = store.relation(part).await?.columns.iter()
            .filter(|c| entered.contains(&c.id) && !posted.contains(&c.physical_name)
                && (c.accepts_record_input() || c.field_type.is_currency()))
            .map(|c| c.physical_name.clone()).collect::<Vec<_>>();
        if part == root || !locked_columns.is_empty() {
            row_locks::acquire_row_locks_batch_in_tx(store.db, schema, part, &rows, &RowLockSpec {
                owner_module: super::super::ID.into(), owner_ref, lock_level: RowLockLevel::Columns,
                locked_columns, locked_by: (!actor.is_nil()).then_some(actor), reason: String::new(),
            }).await?;
        }
    }
    Ok(())
}

// Split the rare seal path out of the hot saved-row future so
// its stack slots are not reserved during every ordinary follow save.
pub(in crate::modules::connect_tables) fn record_event(
    transaction: &mut TransactionScope<'_, '_>,
    table: i64,
    row: i64,
    event: &mut RecordEvent<'_>,
) -> impl Future<Output = Result<()>> + Send {
    let RecordEvent::Saved {
        mutation,
        origin,
        previous,
        pool,
        actor,
        indexer,
    } = event else {
        return futures::future::Either::Right(Box::pin(seal(transaction, table, row, event)));
    };
    futures::future::Either::Left(Box::pin(async move {
        let mut linked = Vec::new();
        match *mutation {
            RowMutation::Delete => linked = made::remove_links(&mut **transaction.as_mut(), table, row).await?,
            RowMutation::Update if previous.is_some_and(|old| old.values().any(|v| v.link_id().is_some())) => {
                made::drop_detached_links(&mut **transaction.as_mut(), table, row).await?;
            }
            _ => {}
        }
        let (posted_by, changed) = match *origin {
            SaveOrigin::Direct | SaveOrigin::Import { .. } => (None, None),
            SaveOrigin::Indirect { writer, ledger_columns } => (
                (!ledger_columns.is_empty()).then_some(writer),
                previous.map(|cells| cells.keys().cloned().collect::<Vec<_>>()),
            ),
        };
        let definitions: Vec<(i64, String, Json<api::Connection>)> = sqlx::query_as(
            "SELECT c.id, s.name, c.definition FROM table_connection_tables t
             JOIN table_connections c ON c.id = t.connection_id JOIN schemas s ON s.id = c.schema_id
             WHERE t.table_id = $1 AND c.definition @> '{\"follow\":true}'
               AND ($2::text[] IS NULL OR EXISTS (
                   SELECT 1 FROM table_connection_columns i JOIN table_definition_columns f ON f.id = i.column_id
                   WHERE i.connection_id = c.id AND f.table_definition_id = $1 AND f.physical_name = ANY($2)
               ))
               AND (NOT $3 OR c.definition @? '$.groups[*].targets[*].pairs[*].value.kind.Remaining')
             ORDER BY c.id FOR SHARE OF c",
        ).bind(table).bind(changed).bind(matches!(origin, SaveOrigin::Import { .. }))
            .fetch_all(&mut **transaction.as_mut()).await.map_err(database)?;
        for (connection, profile, Json(def)) in definitions {
            let tx = transaction.as_mut();
            let rule = super::super::remaining(&def);
            let usage = rule.and_then(|r| r.via.as_ref()).and_then(|c| c.table.as_ref());
            let uses = usage.is_some_and(|t| t.id == table);
            if rule.is_some() && need(&def.groups[0].targets[0].table)?.id == table
                && matches!(origin, SaveOrigin::Direct | SaveOrigin::Import { .. })
                && *mutation == RowMutation::Insert
                && !FOLLOWING.try_with(|path| path.contains_key(&connection)).unwrap_or(false)
            {
                return Err(change_source(need(&def.source)?));
            }
            let deleting = (*mutation == RowMutation::Delete).then_some((table, row));
            let mut sources = BTreeSet::new();
            if need(&def.source)?.id == table {
                sources.insert(row);
            }
            let mut relations = {
                let mut store = Store::new(tx, crate::auth::rbac::SUPERADMIN);
                store.set_cache_reads(true);
                for EventPath { column, through, child } in event_paths(&def, table)? {
                    let current = store.get_by_id(table, row, true).await?.ok_or_else(missing)?;
                    let relation = store.relation(table).await?;
                    if let (Some(child), Some(old)) = (child, *previous)
                        && !child_changed(child, &relation, &current, old)?
                    {
                        continue;
                    }
                    let name = &relation.column(column.id)?.physical_name;
                    let before = previous.and_then(|p| p.get(name)).and_then(Cell::link_id);
                    let after = current.read(column)?.link_id();
                    // The first link may have changed. Both parents still lead
                    // to their source through the remaining links.
                    for parent in [before, after].into_iter().flatten() {
                        if let Some(id) = ancestor(&mut store, parent, through, true).await? {
                            sources.insert(id);
                        }
                    }
                }
                store.into_relations()
            };
            if sources.is_empty() && !uses {
                if deleting.is_some() {
                    guard_made(tx, connection, &def, table, row, &linked).await?;
                } else if matches!(origin, SaveOrigin::Direct) {
                    guard_added(tx, connection, &def, table, row, *previous).await?;
                }
                continue;
            }
            let scope = {
                let mut store = Store::with_relations(tx, crate::auth::rbac::SUPERADMIN, relations);
                let mut scope = Scope::load(&mut store, &profile, &def.name).await?;
                if rule.is_some() {
                    remaining::refresh(&mut store, &mut scope, connection, table, row, *previous, deleting, *origin).await?;
                    sources.extend(scope.remaining.keys().copied());
                }
                relations = store.into_relations();
                scope
            };
            for source in sources {
                let tx = transaction.as_mut();
                let taken = {
                    let mut store = Store::with_relations(tx, crate::auth::rbac::SUPERADMIN, relations);
                    store.lock(need(&def.source)?.id, source).await?;
                    let saved: Option<(i64, i64, Json<Taken>)> = sqlx::query_as(
                        "SELECT r.target_table, r.target_id, r.taken FROM table_connection_reviews r
                         WHERE r.connection_id = $1 AND r.source_id = $2 FOR UPDATE",
                    )
                    .bind(connection)
                    .bind(source)
                    .fetch_optional(&mut *store.db)
                    .await
                    .map_err(database)?;
                    let issue = match issue(&mut store, connection, &def, source, saved.as_ref().map(|s| (s.0, s.1))).await? {
                        Issue::Finished => {
                            relations = store.into_relations();
                            continue;
                        }
                        Issue::Locked(table, row) => Some((table, row)),
                        Issue::None => None,
                    };
                    // The lock of the issue stands in for a review that a change of setup dropped.
                    let saved = saved.or_else(|| issue.map(|(table, row)| {
                        (table, row, Json(Taken { source, sealed: true, ..Default::default() }))
                    }));
                    let mut taken = Some(Taken::default());
                    let postings = def.groups.iter().flat_map(|g| &g.targets).filter(|t| {
                        (!t.on_seal.is_empty() || !t.on_issue.is_empty() || t.seal_date.is_some())
                            && t.table.as_ref().map(|t| t.id) == posted_by.map(|(table, _)| table)
                    });
                    if let Some((target, id, Json(saved))) = saved {
                        // The seal records its targets before their postings raise this event.
                        if saved.sealed && let Some((_, record)) = posted_by
                            && postings.clone().any(|t| saved.rows.iter().any(|r| r.targets.get(&t.key) == Some(&record)))
                        {
                            taken = None;
                        } else {
                            let document = store.relation(target).await?;
                            let schema = document.source.schema_id;
                            let locks = row_locks::list_row_locks(store.db, schema, target, id).await?;
                            if saved.sealed || locks.iter().any(|l| l.lock_level != RowLockLevel::Columns) {
                                // External edits can refresh live inputs, but their postings still count.
                                let postings_only = match *origin {
                                    SaveOrigin::Indirect { writer, ledger_columns }
                                        if !saved.includes_source(&mut store, &def, writer).await? => Some(ledger_columns),
                                    _ => None,
                                };
                                if postings_only.is_some_and(BTreeSet::is_empty) {
                                    relations = store.into_relations();
                                    continue;
                                }
                                let mut unchanged = false;
                                if let Some(before) = previous {
                                    // Only the current edit matters. A later LOOKUP may already differ from the sealed copy.
                                    let current = store.get_by_id(table, row, true).await?.ok_or_else(missing)?;
                                    let relation = store.relation(table).await?;
                                    let inputs: Vec<i64> = sqlx::query_scalar(
                                        "SELECT column_id FROM table_connection_columns WHERE connection_id = $1"
                                    ).bind(connection).fetch_all(&mut *store.db).await.map_err(database)?;
                                    if !relation.columns.iter().any(|c| {
                                        inputs.contains(&c.id)
                                            && postings_only.is_none_or(|columns| columns.contains(&c.physical_name))
                                            && current.cells.get(&c.id).is_some_and(|now| {
                                                let Some(old) = before.get(&c.physical_name) else {
                                                    return false;
                                                };
                                                !old.same_value(now)
                                                    && !(old.is_empty() && *now == Cell::Boolean(false))
                                                    && !(now.is_empty() && *old == Cell::Boolean(false))
                                            })
                                    }) {
                                        unchanged = true;
                                    }
                                }
                                if unchanged {
                                    taken = None;
                                } else {
                                    let sent = saved.sealed
                                        || locks.iter().any(|l| l.lock_level == RowLockLevel::Sealed);
                                    let status = crate::i18n::status_args(
                                        Code::FailedPrecondition,
                                        if sent {
                                            "server-connect-sent"
                                        } else if locks.iter().any(|l| l.held_for_delivery()) {
                                            "server-connect-sending"
                                        } else {
                                            "server-connect-locked"
                                        },
                                        &[("table", document.source.relation.clone())],
                                    );
                                    let Some(from) = issue.and(def.source.as_ref()) else { return Err(status) };
                                    return Err(crate::tables_data::protection::at_row(store.db, from.id, source, status).await);
                                }
                            } else {
                                taken = Some(saved);
                            }
                        }
                    }
                    // Only the seal writes its values, also while the source has no document.
                    if taken.is_some() && let Some((posting, record)) = posted_by {
                        for target in postings.filter(|t| !t.on_seal.is_empty() || !t.on_issue.is_empty()) {
                            let filter = Filter { id: Some(record), ..Default::default() };
                            let Some(posted) = store.rows(posting, filter).await?.pop() else { continue };
                            let relation = store.relation(posting).await?;
                            let mut reserved = seal_values(&target.on_seal, &relation)?.into_iter()
                                .chain(seal_values(&target.on_issue, &relation)?);
                            if reserved.any(|(id, value)| {
                                posted.cells.get(&id).is_some_and(|cell| cell.same_value(&value))
                                    && !row_lifecycle::FINAL_POSTING.try_with(|allowed| {
                                        allowed.root == (table, source) && allowed.writer == (posting, record)
                                            && allowed.column == id && matches!(&value, Cell::Text(text) if text == &allowed.value)
                                    }).unwrap_or(false)
                            }) {
                                let root = def.groups.first().ok_or_else(invalid)?;
                                let main = root.targets.iter().find(|t| t.key == root.main).ok_or_else(invalid)?;
                                let document = store.relation(need(&main.table)?.id).await?;
                                return Err(crate::i18n::status_args(
                                    Code::FailedPrecondition, "server-connect-after-send",
                                    &[("table", document.source.relation.clone())],
                                ));
                            }
                        }
                    }
                    relations = store.into_relations();
                    taken
                };
                let Some(taken) = taken else {
                    continue;
                };
                let actor = actor.unwrap_or(taken.actor);
                let direct = matches!(origin, SaveOrigin::Direct) && need(&def.source)?.id == table
                    && FOLLOWING.try_with(|_| ()).is_err();
                relations = sync(
                    transaction, pool, indexer, &scope, connection, source, taken, actor, deleting,
                    direct, relations,
                )
                .await?;
            }
        }
        Ok(())
    }))
}

async fn seal(
    transaction: &mut TransactionScope<'_, '_>,
    table: i64,
    row: i64,
    event: &mut RecordEvent<'_>,
) -> Result<()> {
    let tx = transaction.as_mut();
    let found: Option<(i64, String, String, Json<Taken>)> = sqlx::query_as(
        "SELECT c.id, s.name, c.name, r.taken FROM table_connection_reviews r
         JOIN table_connections c ON c.id = r.connection_id JOIN schemas s ON s.id = c.schema_id
         WHERE r.target_table = $1 AND r.target_id = $2 FOR SHARE OF c FOR UPDATE OF r",
    )
    .bind(table)
    .bind(row)
    .fetch_optional(&mut **tx)
    .await
    .map_err(database)?;
    let Some((connection, profile, name, Json(mut taken))) = found else {
        // A change of setup dropped the review of this draft. Its links still name the source.
        let origin: Option<(i64, i64, Json<api::Connection>)> = sqlx::query_as(
            "SELECT c.id, v.root_id, c.definition FROM table_connection_version_links v
             JOIN table_connections c ON c.id = v.connection_id AND c.source_id = v.root_table
             WHERE v.target_table = $1 AND v.target_id = $2 AND v.main AND c.definition @> '{\"follow\":true}' LIMIT 1",
        ).bind(table).bind(row).fetch_optional(&mut **tx).await.map_err(database)?;
        let RecordEvent::Sealed { actor, .. } = event else { unreachable!() };
        return match origin {
            Some((connection, source, Json(def))) =>
                lock_source(tx, connection, &def, source, (table, row), actor.unwrap_or_default()).await,
            None => Ok(()),
        };
    };
    if taken.sealed {
        return Ok(());
    }
    let mut store = Store::new(tx, crate::auth::rbac::SUPERADMIN);
    let scope = Scope::load(&mut store, &profile, &name).await?;
    match event {
        RecordEvent::Saved { .. } => unreachable!(),
        RecordEvent::Sealed { pool, at, by, actor, workspace } => {
            let preferences = preferences(store.db, &mut taken.actor).await?;
            taken.actor = actor.unwrap_or(taken.actor);
            let date = at
                .in_tz(&preferences.timezone)
                .map_err(crate::error::internal)?
                .date();
            let mut plan = plan::Plan::default();
            let root = store.get_by_id(need(&scope.definition.source)?.id, taken.source, true)
                .await?.ok_or_else(missing)?;
            let mut earlier = std::collections::HashMap::new();
            let mut document = Document::default();
            let mut accepted = Vec::new();
            let mut posting = false;
            for group in &scope.definition.groups {
                for target in &group.targets {
                    // Issuing may seal the source without changing its status or posting date.
                    let pairs = match by {
                        SealedBy::Delivery if !target.on_seal.is_empty() || target.seal_date.is_some() => &target.on_seal,
                        SealedBy::Document if !target.on_issue.is_empty() => &target.on_issue,
                        _ => continue,
                    };
                    posting = true;
                    let table = need(&target.table)?;
                    let relation = store.relation(table.id).await?;
                    let stored = seal_values(pairs, &relation)?;
                    let mut values = public_names(&mut store, table.id, &relation, stored.clone()).await?;
                    if let Some(c) = &target.seal_date {
                        values.insert(c.id, Cell::Temporal(date.to_string()));
                    }
                    let lookup = if !target.can_create && group.each_of.is_none() {
                        document.load_path(&mut store, &root, row_path(group), true, None).await?;
                        Some(document.source_path(&root, group))
                    } else {
                        None
                    };
                    for line in taken.rows.iter_mut().filter(|r| r.group == group.key) {
                        let id = if let Some(path) = &lookup {
                            let source = path.rows.iter().find(|r| r.id == line.source).ok_or_else(missing)?;
                            let mut rows = earlier.clone();
                            rows.extend(line.targets.iter().map(|(key, &id)| (key.clone(), link(id))));
                            let mut eval = Eval {
                                store: &mut store, path, source, rows,
                                answer: &api::Answer::default(), numbers: &mut Default::default(),
                                parts: vec![], defaults: Default::default(), questions: vec![],
                                missing_result: false, allow_fixed: true, person_only: Default::default(),
                            };
                            let found = eval.find(table.id, &target.find, None, &[]).await?;
                            let id = found.agreed().ok_or_else(missing)?.id;
                            line.targets.insert(target.key.clone(), id);
                            id
                        } else {
                            let Some(&id) = line.targets.get(&target.key) else { continue };
                            if write::revision(store.db, table.id, id).await?.is_none() {
                                continue;
                            }
                            id
                        };
                        for (&column, value) in &stored {
                            if let Cell::Text(value) = value {
                                accepted.push(row_lifecycle::FinalPosting {
                                    root: (root.table, root.id), writer: (table.id, id),
                                    column, value: value.clone(),
                                });
                            }
                        }
                        plan.edits.push(plan::Edit {
                            table: table.clone(),
                            sources: Vec::new(),
                            row: Some(id),
                            values: values.clone(),
                            keep_empty: Vec::new(),
                        });
                    }
                }
                if group.each.is_none() && let Some(line) = taken.rows.iter().find(|r| r.group == group.key) {
                    earlier.extend(line.targets.iter().map(|(key, &id)| (key.clone(), link(id))));
                }
            }
            if posting && scope.definition.seal_source && plan.edits.is_empty() {
                return Err(missing());
            }
            let mut relations = store.into_relations();
            taken.sealed = true;
            sqlx::query("UPDATE table_connection_reviews SET taken = $3 WHERE target_table = $1 AND target_id = $2")
                .bind(table).bind(row).bind(Json(&taken)).execute(&mut **tx).await.map_err(database)?;
            let (indexer, _receiver) = tokio::sync::mpsc::channel(1);
            unlock(tx, connection, taken.source).await?;
            let write = plan.apply_nested(transaction, pool, &indexer, &scope, taken.actor, preferences, relations,
                FOLLOWING.try_with(Clone::clone).unwrap_or_default());
            relations = row_lifecycle::ACCEPTED_POSTINGS.scope(accepted, write).await?;
            taken.lock(transaction.as_mut(), connection, &scope.definition, None, &mut relations).await?;
            lock_source(transaction.as_mut(), connection, &scope.definition, root.id, (table, row), taken.actor).await?;
            if posting {
                **workspace = Some(profile);
            }
        }
    }
    Ok(())
}

async fn preferences(db: &mut PgConnection, actor: &mut uuid::Uuid) -> Result<UserTablePreferences> {
    if !actor.is_nil() && let Some(preferences) = table_preferences_on(db, *actor).await? {
        return Ok(preferences);
    }
    *actor = uuid::Uuid::nil();
    Ok(UserTablePreferences { timezone: "UTC".into(), phone_country: "SK".into() })
}

/// The record a connection is writing for, and the rows it has made from it until now.
/// Their locks are released before the first write, and a version saved from then on still needs them.
#[derive(Clone)]
pub(super) struct Following {
    pub source: i64,
    pub created: Made,
}

/// Grows while the connection writes, because a version can be saved between two of its writes.
pub(super) type Made = Arc<std::sync::Mutex<BTreeSet<(String, i64)>>>;

tokio::task_local! {
    pub(super) static FOLLOWING: BTreeMap<i64, Following>;
}

/// Whether a connection makes the current write, and not the person who saved its source.
pub(crate) fn following() -> bool {
    FOLLOWING.try_with(|_| ()).is_ok()
}

async fn sync(
    transaction: &mut TransactionScope<'_, '_>,
    pool: &sqlx::PgPool,
    indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    scope: &Scope,
    connection: i64,
    source: i64,
    previous: Taken,
    mut actor: uuid::Uuid,
    deleting: Option<(i64, i64)>,
    direct: bool,
    relations: HashMap<i64, Arc<Relation>>,
) -> Result<HashMap<i64, Arc<Relation>>> {
    let tx = transaction.as_mut();
    let preferences = preferences(tx, &mut actor).await?;
    let mut store = Store::with_relations(tx, crate::auth::rbac::SUPERADMIN, relations);
    store.today = jiff::Timestamp::now()
        .in_tz(&preferences.timezone)
        .map_err(crate::error::internal)?
        .date();
    let request = api::ReviewRequest {
        source,
        ..Default::default()
    };
    let created = Made::new(previous.created.clone().into());
    let purpose = plan::Purpose::Follow {
        previous,
        deleting,
        direct,
    };
    let mut plan = plan::Plan::compute(&mut store, scope, &request, purpose).await?;
    let mut relations = store.into_relations();
    if plan.edits.is_empty() && plan.removals.is_empty() && !plan.tracking_changed {
        return Ok(relations);
    }
    plan.made = created.clone();
    // A cycle of inserts can produce a fresh row id on every visit.
    let mut path = FOLLOWING.try_with(Clone::clone).unwrap_or_default();
    if path.insert(connection, Following { source, created }).is_some() {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition, "server-connect-cycle", &[("name", scope.definition.name.clone())],
        ));
    }
    unlock(tx, connection, source).await?;
    for (&(table, row), (key, locks)) in &plan.shared {
        let next: Option<Json<Taken>> = sqlx::query_scalar(
            "SELECT taken FROM table_connection_reviews
             WHERE connection_id = $1 AND source_id <> $2 AND taken @> $3
             ORDER BY source_id LIMIT 1 FOR UPDATE",
        )
        .bind(connection).bind(source).bind(serde_json::json!({"rows": [{"targets": {(key.as_str()): row}}]}))
        .fetch_optional(&mut **tx).await.map_err(database)?;
        let Some(Json(mut owner)) = next else { continue };
        let target = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
        row_locks::guard_row_mutation(tx, target.schema_id, table, row, &[], row_locks::RowMutationKind::Delete).await?;
        let policy = crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(&mut **tx, table).await?;
        row_locks::guard_stored_owners(tx, &target, table, &policy, row).await?;
        owner.created.insert((key.clone(), row));
        for line in owner.rows.iter_mut().filter(|l| l.targets.get(key) == Some(&row)) {
            line.locked.extend(locks);
        }
        sqlx::query("UPDATE table_connection_reviews SET taken = $3 WHERE connection_id = $1 AND source_id = $2")
            .bind(connection).bind(owner.source).bind(Json(&owner)).execute(&mut **tx).await.map_err(database)?;
        owner.lock(tx, connection, &scope.definition, Some((key.as_str(), row)), &mut relations).await?;
        plan.removals.retain(|(t, id)| (t.id, *id) != (table, row));
    }
    if plan.taken.is_none() {
        made::VersionRow::clear(&mut **tx, connection, source).await?;
        sqlx::query(
            "DELETE FROM table_connection_reviews WHERE connection_id = $1 AND source_id = $2",
        )
        .bind(connection)
        .bind(source)
        .execute(&mut **tx)
        .await
        .map_err(database)?;
    }
    plan.apply_nested(transaction, pool, indexer, scope, actor, preferences, relations, path).await
}

async fn unlock(db: &mut PgConnection, connection: i64, source: i64) -> Result<()> {
    sqlx::query("DELETE FROM table_row_locks WHERE owner_module = $1 AND owner_ref = $2 AND lock_level = 'columns'")
        .bind(super::super::ID).bind(format!("{connection}:{source}")).execute(db).await.map_err(database)?;
    Ok(())
}
