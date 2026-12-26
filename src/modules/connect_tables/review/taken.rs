use super::{
    data::{Filter, Record, Relation, Store},
    evaluate::{Eval, Values, fit, input},
    sources::Scope,
    *,
};
use crate::{
    capabilities::contracts::{RecordEvent, RowMutation},
    catalog::shared::row_data::PhysicalRow,
    error::database,
    tables_data::row_locks::{self, RowLockLevel, RowLockSpec},
};
use api::value::Kind;
use common::proto::kompress::common::CellValue;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, types::Json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Taken {
    pub source: i64,
    pub actor: uuid::Uuid,
    pub sealed: bool,
    pub rows: Vec<Line>,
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
    pub fn read(group: &api::Group, root: &Record, row: &Record) -> Result<Self> {
        let mut line = Self {
            group: group.key.clone(),
            source: row.id,
            ..Default::default()
        };
        for target in &group.targets {
            for pair in target.find.iter().flat_map(|m| &m.pairs) {
                if let Kind::Source(c) = need(&need(&pair.value)?.kind)? {
                    let source = if need(&c.table)?.id == root.table {
                        root
                    } else {
                        row
                    };
                    let value = source.read(c)?;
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
        group: &api::Group,
        target: &api::Target,
        old: Option<&Record>,
        prior: Option<&Self>,
        back: Option<&api::Column>,
        refresh_dates: bool,
    ) -> Result<Option<Values>> {
        if !target.can_create
            || eval
                .rows
                .get(&target.key)
                .and_then(Cell::link_id)
                .is_some_and(|id| id < 0)
        {
            return Ok(None);
        }
        let relation = eval.store.relation(need(&target.table)?.id).await?;
        let mut values = Values::new();
        if let Some(back) = back {
            self.locked.insert(back.id);
            if old.is_none() {
                values.insert(back.id, link(eval.source.id));
            }
        }
        for pair in &target.pairs {
            let column = need(&pair.column)?;
            let expr = need(&pair.value)?;
            let kind = need(&expr.kind)?;
            let mut reset = false;
            let supplied = match kind {
                Kind::Ask(_) | Kind::Fixed(_) => false,
                Kind::First(list) => list
                    .values
                    .iter()
                    .any(|v| matches!(v.kind, Some(Kind::Source(_)))),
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
            if old.is_some() && !supplied {
                continue;
            }
            if matches!(kind, Kind::Today(_)) && old.is_some() && !refresh_dates {
                self.locked.insert(column.id);
                continue;
            }
            let value = fit(
                eval.value(expr, Some(column)).await?,
                relation.column(column.id)?,
            )?;
            if supplied && !value.is_empty() {
                self.locked.insert(column.id);
            }
            if let Some(row) = old {
                if value.is_empty()
                    && !reset
                    && !prior.is_some_and(|p| p.locked.contains(&column.id))
                {
                    continue;
                }
                if row.read(column)?.same_value(&value) {
                    continue;
                }
            } else if value.is_empty() {
                continue;
            }
            values.insert(column.id, value);
        }
        Ok(Some(values))
    }
}

impl Taken {
    pub async fn last_pick(store: &mut Store<'_>, scope: &Scope, key: &str) -> Result<Option<i64>> {
        let group = scope.definition.groups.first().ok_or_else(invalid)?;
        let Some(pair) = group.targets.iter().filter(|t| t.key == group.main).flat_map(|t| &t.pairs)
            .find(|p| matches!(p.value.as_ref().and_then(|v| v.kind.as_ref()), Some(Kind::Row(k)) if k == key))
        else { return Ok(None) };
        let latest: Option<(i64, i64)> = sqlx::query_as(
            "SELECT r.target_table, r.target_id FROM table_connection_reviews r
             JOIN table_connections c ON c.id = r.connection_id
             WHERE c.revision = $1 ORDER BY r.saved_at DESC LIMIT 1",
        )
        .bind(scope.definition.revision)
        .fetch_optional(&mut *store.db)
        .await
        .map_err(database)?;
        let Some((table, id)) = latest else {
            return Ok(None);
        };
        Ok(store
            .get(table, id)
            .await?
            .read(need(&pair.column)?)?
            .link_id())
    }
    async fn lock(
        &self,
        db: &mut PgConnection,
        connection: i64,
        definition: &api::Connection,
        kept: &BTreeSet<(i64, i64)>,
        relations: &mut HashMap<i64, Arc<Relation>>,
    ) -> Result<()> {
        let mut store = Store::with_relations(
            db,
            crate::auth::rbac::SUPERADMIN,
            std::mem::take(relations),
        );
        let result = async {
            for group in &definition.groups {
                for target in &group.targets {
                    let sealed = self.sealed
                        && !target.can_create
                        && (!target.on_seal.is_empty() || target.seal_date.is_some());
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
                            || !seen.insert(row)
                            || kept.contains(&(table, row))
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
                            owner_ref: format!("{connection}:{}", self.source),
                            lock_level: RowLockLevel::Columns,
                            locked_columns: columns,
                            locked_by: Some(self.actor),
                            reason: if sealed {
                                String::new()
                            } else {
                                format!("source:{}", need(&definition.source)?.name)
                            },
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
    ) -> Result<Vec<(api::Table, i64)>> {
        let mut removed = vec![];
        for group in definition.groups.iter().rev() {
            for t in group.targets.iter().rev().filter(|t| t.can_create) {
                for id in self.rows.iter().filter_map(|r| r.targets.get(&t.key)) {
                    if self.created.contains(&(t.key.clone(), *id))
                        && !next.rows.iter().any(|r| r.targets.get(&t.key) == Some(id))
                    {
                        let item = (need(&t.table)?.clone(), *id);
                        if !removed.contains(&item) {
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
        kept: &BTreeSet<(i64, i64)>,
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
            ON CONFLICT (connection_id, source_id) DO UPDATE SET taken = excluded.taken, saved_at = excluded.saved_at
            RETURNING connection_id")
            .bind(definition.revision).bind(self.source).bind(table).bind(target).bind(Json(&self))
            .fetch_one(&mut *db).await.map_err(database)?;
        self.lock(db, connection, definition, kept, relations).await
    }
}

pub(super) fn change_source(table: &api::Table) -> Status {
    crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-row-lock-source",
        &[("table", table.name.clone())],
    )
}

// A new line, or a line moved from another document, has no lock of its own yet.
// During a nested write the module has released its own column locks.
async fn guard_added(
    db: &mut PgConnection,
    def: &api::Connection,
    table: i64,
    row: i64,
    previous: Option<&PhysicalRow<Cell>>,
) -> Result<()> {
    let root = def.groups.first().ok_or_else(invalid)?;
    let mut source = None;
    let mut active = None;
    let mut main_schema = None;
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
            let schema = match main_schema {
                Some(schema) => schema,
                None => {
                    let schema: i64 = sqlx::query_scalar(
                        "SELECT schema_id FROM active_table_definitions WHERE id = $1",
                    )
                    .bind(id)
                    .fetch_optional(&mut *db)
                    .await
                    .map_err(database)?
                    .ok_or_else(invalid)?;
                    *main_schema.insert(schema)
                }
            };
            if row_locks::list_row_locks(db, schema, id, parent)
                .await?
                .iter()
                .any(|l| l.owner_module == super::super::ID)
            {
                return Err(change_source(need(&def.source)?));
            }
        }
    }
    Ok(())
}

fn seal_values(target: &api::Target, relation: &Relation) -> Result<Values> {
    let mut values = Values::new();
    for pair in &target.on_seal {
        let c = need(&pair.column)?;
        let Kind::Fixed(value) = need(&need(&pair.value)?.kind)? else {
            return Err(invalid());
        };
        let column = relation.column(c.id)?;
        values.insert(c.id, fit(input(value, Some(column))?, column)?);
    }
    Ok(values)
}

pub(in crate::modules::connect_tables) async fn record_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table: i64,
    row: i64,
    event: &mut RecordEvent<'_>,
) -> Result<()> {
    if let RecordEvent::Saved {
        mutation,
        posted_by,
        previous,
        pool,
        actor,
        indexer,
    } = event
    {
        let definitions: Vec<(i64, String, Json<api::Connection>)> = sqlx::query_as(
            "SELECT c.id, s.name, c.definition FROM table_connection_tables t
             JOIN table_connections c ON c.id = t.connection_id JOIN schemas s ON s.id = c.schema_id
             WHERE t.table_id = $1 AND c.definition @> '{\"follow\":true}' ORDER BY c.id FOR SHARE OF c",
        ).bind(table).fetch_all(&mut **tx).await.map_err(database)?;
        for (connection, profile, Json(def)) in definitions {
            let mut relations = HashMap::new();
            let deleting = (*mutation == RowMutation::Delete).then_some((table, row));
            let mut sources = BTreeSet::new();
            if need(&def.source)?.id == table {
                sources.insert(row);
            } else {
                let mut store = Store::with_relations(tx, crate::auth::rbac::SUPERADMIN, relations);
                for each in def
                    .groups
                    .iter()
                    .filter_map(|g| g.each.as_ref())
                    .filter(|c| c.table.as_ref().is_some_and(|t| t.id == table))
                {
                    if let Some(id) = store.get(table, row).await?.read(each)?.link_id() {
                        sources.insert(id);
                    }
                    let relation = store.relation(table).await?;
                    if let Some(id) = previous.and_then(|p| {
                        p.get(&relation.column(each.id).ok()?.physical_name)?
                            .link_id()
                    }) {
                        sources.insert(id);
                    }
                }
                relations = store.into_relations();
            }
            if sources.is_empty() {
                if deleting.is_none() && posted_by.is_none() {
                    guard_added(tx, &def, table, row, *previous).await?;
                }
                continue;
            }
            let scope = {
                let mut store = Store::with_relations(tx, crate::auth::rbac::SUPERADMIN, relations);
                let scope = Scope::load(&mut store, &profile, &def.name).await?;
                relations = store.into_relations();
                scope
            };
            for source in sources {
                let taken = {
                    let mut store = Store::with_relations(tx, crate::auth::rbac::SUPERADMIN, relations);
                    store.lock(need(&def.source)?.id, source).await?;
                    let saved: Option<(i64, i64, Json<Taken>)> = sqlx::query_as(
                        "SELECT r.target_table, r.target_id, r.taken FROM table_connection_reviews r
                         WHERE r.connection_id = $1 AND r.source_id = $2",
                    )
                    .bind(connection)
                    .bind(source)
                    .fetch_optional(&mut *store.db)
                    .await
                    .map_err(database)?;
                    let mut taken = Some(Taken::default());
                    if let Some((target, id, Json(saved))) = saved {
                        let postings = def.groups.iter().flat_map(|g| &g.targets).filter(|t| {
                            (!t.on_seal.is_empty() || t.seal_date.is_some())
                                && t.table.as_ref().map(|t| t.id) == posted_by.map(|(table, _)| table)
                        });
                        // The seal records its targets before their postings raise this event.
                        if saved.sealed && let Some((_, record)) = *posted_by
                            && postings.clone().any(|t| saved.rows.iter().any(|r| r.targets.get(&t.key) == Some(&record)))
                        {
                            taken = None;
                        } else {
                            let schema = store.relation(target).await?.source.schema_id;
                            let locks = row_locks::list_row_locks(store.db, schema, target, id).await?;
                            if saved.sealed || locks.iter().any(|l| l.lock_level != RowLockLevel::Columns) {
                                let mut unchanged = false;
                                if let Some(before) = previous {
                                    // Only the current edit matters. A later LOOKUP may already differ from the sealed copy.
                                    let current = store.get(table, row).await?;
                                    let relation = store.relation(table).await?;
                                    let inputs: Vec<i64> = sqlx::query_scalar(
                                        "SELECT column_id FROM table_connection_columns WHERE connection_id = $1"
                                    ).bind(connection).fetch_all(&mut *store.db).await.map_err(database)?;
                                    if !relation.columns.iter().any(|c| {
                                        inputs.contains(&c.id)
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
                                    return Err(crate::i18n::status(
                                        Code::FailedPrecondition,
                                        if sent {
                                            "server-connect-sent"
                                        } else if locks.iter().any(|l| l.held_for_delivery()) {
                                            "server-connect-sending"
                                        } else {
                                            "server-connect-locked"
                                        },
                                    ));
                                }
                            } else {
                                if let Some((posting, record)) = *posted_by {
                                    for target in postings.filter(|t| !t.on_seal.is_empty()) {
                                        let filter = Filter { id: Some(record), ..Default::default() };
                                        let Some(posted) = store.rows(posting, filter).await?.pop() else { continue };
                                        let relation = store.relation(posting).await?;
                                        if seal_values(target, &relation)?.iter().any(|(id, value)| {
                                            posted.cells.get(id).is_some_and(|cell| cell.same_value(value))
                                        }) {
                                            return Err(crate::i18n::status(Code::FailedPrecondition, "server-connect-after-send"));
                                        }
                                    }
                                }
                                taken = Some(saved);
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
                relations = sync(
                    tx, pool, indexer, &scope, connection, source, taken, actor, deleting, None,
                    relations,
                )
                .await?;
            }
        }
        return Ok(());
    }
    let found: Option<(i64, String, String, Json<Taken>)> = sqlx::query_as(
        "SELECT c.id, s.name, c.name, r.taken FROM table_connection_reviews r
         JOIN table_connections c ON c.id = r.connection_id JOIN schemas s ON s.id = c.schema_id
         WHERE r.target_table = $1 AND r.target_id = $2 FOR SHARE OF c",
    )
    .bind(table)
    .bind(row)
    .fetch_optional(&mut **tx)
    .await
    .map_err(database)?;
    let Some((connection, profile, name, Json(mut taken))) = found else {
        return Ok(());
    };
    if let RecordEvent::Prepare { follows, .. } = event {
        **follows = true;
    }
    if taken.sealed {
        return Ok(());
    }
    let mut store = Store::new(tx, crate::auth::rbac::SUPERADMIN);
    let scope = Scope::load(&mut store, &profile, &name).await?;
    match event {
        RecordEvent::Saved { .. } => unreachable!(),
        RecordEvent::Prepare {
            pool,
            today,
            ..
        } => {
            let schema = store.relation(table).await?.source.schema_id;
            if row_locks::list_row_locks(store.db, schema, table, row)
                .await?
                .iter()
                .any(|l| l.lock_level != RowLockLevel::Columns)
            {
                return Ok(());
            }
            store
                .lock(need(&scope.definition.source)?.id, taken.source)
                .await?;
            let relations = store.into_relations();
            let (indexer, _receiver) = tokio::sync::mpsc::channel(1);
            let actor = taken.actor;
            sync(
                tx,
                pool,
                &indexer,
                &scope,
                connection,
                taken.source,
                taken,
                actor,
                None,
                Some(*today),
                relations,
            )
            .await?;
        }
        RecordEvent::Sealed { pool, at } => {
            let preferences =
                crate::tables_data::grpc::table_preferences_on(&mut *store.db, taken.actor).await?;
            let date = at
                .in_tz(&preferences.timezone)
                .map_err(crate::error::internal)?
                .date();
            let mut plan = plan::Plan::default();
            let root = store.get(need(&scope.definition.source)?.id, taken.source).await?;
            let mut earlier = std::collections::HashMap::new();
            for group in &scope.definition.groups {
                for target in group.targets.iter().filter(|t| !t.on_seal.is_empty() || t.seal_date.is_some()) {
                    let table = need(&target.table)?;
                    let relation = store.relation(table.id).await?;
                    let mut values = seal_values(target, &relation)?;
                    if let Some(c) = &target.seal_date {
                        values.insert(c.id, Cell::Temporal(date.to_string()));
                    }
                    let children;
                    let sources = if !target.can_create && let Some(each) = &group.each {
                        children = store.rows(need(&each.table)?.id, Filter::linked(each, root.id)).await?;
                        children.as_slice()
                    } else {
                        std::slice::from_ref(&root)
                    };
                    for line in taken.rows.iter_mut().filter(|r| r.group == group.key) {
                        let id = if target.can_create {
                            let Some(&id) = line.targets.get(&target.key) else { continue };
                            if write::revision(store.db, table.id, id).await?.is_none() {
                                continue;
                            }
                            id
                        } else {
                            let source = sources.iter().find(|r| r.id == line.source).ok_or_else(missing)?;
                            let mut rows = earlier.clone();
                            rows.extend(line.targets.iter().map(|(key, &id)| (key.clone(), link(id))));
                            let mut eval = Eval {
                                store: &mut store, root: &root, source, sources, rows,
                                answer: &api::Answer::default(), numbers: &mut Default::default(),
                                parts: vec![], defaults: Default::default(), questions: vec![],
                                missing_result: false, allow_fixed: true,
                            };
                            let found = eval.find(table.id, &target.find, None, &[]).await?;
                            let id = found.agreed().ok_or_else(missing)?.id;
                            line.targets.insert(target.key.clone(), id);
                            id
                        };
                        plan.edits.push(plan::Edit {
                            table: table.clone(),
                            row: Some(id),
                            values: values.clone(),
                        });
                    }
                }
                if group.each.is_none() && let Some(line) = taken.rows.iter().find(|r| r.group == group.key) {
                    earlier.extend(line.targets.iter().map(|(key, &id)| (key.clone(), link(id))));
                }
            }
            let mut relations = store.into_relations();
            taken.sealed = true;
            sqlx::query("UPDATE table_connection_reviews SET taken = $3 WHERE target_table = $1 AND target_id = $2")
                .bind(table).bind(row).bind(Json(&taken)).execute(&mut **tx).await.map_err(database)?;
            let (indexer, _receiver) = tokio::sync::mpsc::channel(1);
            let none = BTreeSet::new();
            unlock(tx, connection, taken.source).await?;
            plan.apply_nested(tx, pool, &indexer, &scope, taken.actor, &preferences, &none, &mut relations)
                .await?;
            taken.lock(tx, connection, &scope.definition, &none, &mut relations).await?;
        }
    }
    Ok(())
}

#[derive(PartialEq, Eq)]
struct HeldLock {
    columns: Vec<String>,
    locked_by: Option<uuid::Uuid>,
    reason: String,
}

async fn prepare_locks(
    db: &mut PgConnection,
    scope: &Scope,
    connection: i64,
    source: i64,
    actor: uuid::Uuid,
    plan: &plan::Plan,
    relations: &mut HashMap<i64, Arc<Relation>>,
) -> Result<BTreeSet<(i64, i64)>> {
    let Some(next) = &plan.taken else {
        unlock(db, connection, source).await?;
        return Ok(BTreeSet::new());
    };
    let owner_ref = format!("{connection}:{source}");
    let held_rows: Vec<(i64, i64, Vec<String>, Option<uuid::Uuid>, String)> = sqlx::query_as(
        "SELECT table_definition_id, row_id, locked_columns, locked_by, reason
         FROM table_row_locks
         WHERE owner_module = $1 AND owner_ref = $2 AND lock_level = 'columns'",
    )
    .bind(super::super::ID)
    .bind(&owner_ref)
    .fetch_all(&mut *db)
    .await
    .map_err(database)?;
    if held_rows.is_empty() {
        return Ok(BTreeSet::new());
    }
    let reason = format!("source:{}", need(&scope.definition.source)?.name);
    let mut desired = BTreeMap::<(i64, i64), HeldLock>::new();
    let mut store = Store::with_relations(
        &mut *db,
        crate::auth::rbac::SUPERADMIN,
        std::mem::take(relations),
    );
    let build: Result<()> = async {
        for group in &scope.definition.groups {
            for target in &group.targets {
                if !target.can_create {
                    continue;
                }
                let table = need(&target.table)?.id;
                let relation = store.relation(table).await?;
                let mut seen = BTreeSet::new();
                for line in next.rows.iter().filter(|r| r.group == group.key) {
                    let Some(&row) = line.targets.get(&target.key) else {
                        continue;
                    };
                    if row <= 0
                        || !next.created.contains(&(target.key.clone(), row))
                        || !seen.insert(row)
                    {
                        continue;
                    }
                    let columns: Vec<_> = relation
                        .columns
                        .iter()
                        .filter(|c| line.locked.contains(&c.id))
                        .map(|c| c.physical_name.clone())
                        .collect();
                    if !columns.is_empty() {
                        desired.insert(
                            (table, row),
                            HeldLock {
                                columns,
                                locked_by: Some(actor),
                                reason: reason.clone(),
                            },
                        );
                    }
                }
            }
        }
        Ok(())
    }
    .await;
    *relations = store.into_relations();
    build?;

    let mut must_release = BTreeSet::new();
    let mut must_release_tables = BTreeSet::new();
    for edit in &plan.edits {
        if let Some(row) = edit.row {
            must_release.insert((edit.table.id, row));
        }
    }
    let mut removed_tables = BTreeSet::new();
    for (table, row) in &plan.removals {
        must_release.insert((table.id, *row));
        removed_tables.insert(table.id);
    }
    if !removed_tables.is_empty() {
        let held_tables: Vec<i64> = held_rows
            .iter()
            .map(|(t, ..)| *t)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let linked: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT source_table_id FROM table_definition_links
             WHERE source_table_id = ANY($1) AND linked_table_id = ANY($2)",
        )
        .bind(&held_tables)
        .bind(Vec::from_iter(removed_tables))
        .fetch_all(&mut *db)
        .await
        .map_err(database)?;
        must_release_tables.extend(linked);
    }
    if let Some(root) = scope.definition.groups.first() {
        let main = root
            .targets
            .iter()
            .find(|t| t.key == root.main)
            .ok_or_else(invalid)?;
        let main_table = need(&main.table)?.id;
        let triggers_guard = scope
            .definition
            .groups
            .iter()
            .filter(|g| g.each.is_some())
            .flat_map(|g| &g.targets)
            .filter(|t| t.can_create)
            .any(|t| {
                let Some(t_id) = t.table.as_ref().map(|x| x.id) else {
                    return false;
                };
                t.pairs.iter().any(|pair| {
                    let is_root_link = pair
                        .value
                        .as_ref()
                        .and_then(|v| v.kind.as_ref())
                        .is_some_and(|k| matches!(k, Kind::Row(key) if *key == root.main));
                    let Some(col_id) = pair.column.as_ref().map(|c| c.id) else {
                        return false;
                    };
                    is_root_link
                        && plan.edits.iter().any(|edit| {
                            edit.table.id == t_id
                                && (edit.row.is_none() || edit.values.contains_key(&col_id))
                        })
                })
            });
        if triggers_guard {
            must_release_tables.insert(main_table);
        }
    }
    let mut derived_cols = HashSet::<(i64, String)>::new();
    if !plan.edits.is_empty() || !plan.removals.is_empty() {
        let candidate_tables: Vec<i64> = held_rows
            .iter()
            .map(|(t, ..)| *t)
            .filter(|t| !must_release_tables.contains(t))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if !candidate_tables.is_empty() {
            let rows: Vec<(i64, String)> = sqlx::query_as(
                "SELECT table_definitions_id, target_column
                 FROM table_scripts
                 WHERE table_definitions_id = ANY($1)
                 UNION
                 SELECT c.table_definition_id, c.physical_name
                 FROM table_definition_link_projections p
                 JOIN table_definition_columns c ON c.id = p.output_column_id
                 WHERE c.table_definition_id = ANY($1)",
            )
            .bind(&candidate_tables)
            .fetch_all(&mut *db)
            .await
            .map_err(database)?;
            derived_cols.extend(rows);
        }
    }
    let mut kept = BTreeSet::new();
    let mut release_tables = Vec::new();
    let mut release_rows = Vec::new();
    for (t_id, r_id, columns, locked_by, rsn) in held_rows {
        let can_keep = !must_release_tables.contains(&t_id)
            && !must_release.contains(&(t_id, r_id))
            && !columns.iter().any(|c| derived_cols.contains(&(t_id, c.clone())))
            && desired.get(&(t_id, r_id))
                == Some(&HeldLock {
                    columns,
                    locked_by,
                    reason: rsn,
                });
        if can_keep {
            kept.insert((t_id, r_id));
        } else {
            release_tables.push(t_id);
            release_rows.push(r_id);
        }
    }
    if !release_tables.is_empty() {
        if kept.is_empty() {
            unlock(db, connection, source).await?;
        } else {
            sqlx::query(
                "DELETE FROM table_row_locks
                 WHERE owner_module = $1 AND owner_ref = $2 AND lock_level = 'columns'
                   AND (table_definition_id, row_id) IN (SELECT * FROM unnest($3::bigint[], $4::bigint[]))",
            )
            .bind(super::super::ID)
            .bind(&owner_ref)
            .bind(&release_tables)
            .bind(&release_rows)
            .execute(db)
            .await
            .map_err(database)?;
        }
    }
    Ok(kept)
}

async fn sync(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pool: &sqlx::PgPool,
    indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    scope: &Scope,
    connection: i64,
    source: i64,
    previous: Taken,
    actor: uuid::Uuid,
    deleting: Option<(i64, i64)>,
    today: Option<jiff::civil::Date>,
    relations: HashMap<i64, Arc<Relation>>,
) -> Result<HashMap<i64, Arc<Relation>>> {
    let preferences = crate::tables_data::grpc::table_preferences_on(&mut **tx, actor).await?;
    let mut store = Store::with_relations(tx, crate::auth::rbac::SUPERADMIN, relations);
    store.today = match today {
        Some(date) => date,
        None => jiff::Timestamp::now()
            .in_tz(&preferences.timezone)
            .map_err(crate::error::internal)?
            .date(),
    };
    let request = api::ReviewRequest {
        source,
        ..Default::default()
    };
    let purpose = plan::Purpose::Follow {
        previous,
        deleting,
        refresh_dates: today.is_some(),
    };
    let plan = plan::Plan::compute(&mut store, scope, &request, purpose).await?;
    let mut relations = store.into_relations();
    if plan.edits.is_empty() && plan.removals.is_empty() && !plan.tracking_changed {
        return Ok(relations);
    }
    let kept = prepare_locks(tx, scope, connection, source, actor, &plan, &mut relations).await?;
    if plan.taken.is_none() {
        sqlx::query(
            "DELETE FROM table_connection_reviews WHERE connection_id = $1 AND source_id = $2",
        )
        .bind(connection)
        .bind(source)
        .execute(&mut **tx)
        .await
        .map_err(database)?;
    }
    plan.apply_nested(tx, pool, indexer, scope, actor, &preferences, &kept, &mut relations)
        .await?;
    Ok(relations)
}

async fn unlock(db: &mut PgConnection, connection: i64, source: i64) -> Result<()> {
    sqlx::query("DELETE FROM table_row_locks WHERE owner_module = $1 AND owner_ref = $2 AND lock_level = 'columns'")
        .bind(super::super::ID).bind(format!("{connection}:{source}")).execute(db).await.map_err(database)?;
    Ok(())
}
