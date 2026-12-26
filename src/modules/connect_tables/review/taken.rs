use super::{
    data::{Record, Store},
    evaluate::input,
    sources::Scope,
    *,
};

use crate::capabilities::contracts::RecordEvent;
use common::proto::kompress::common::{SourceChange, SourceRecord};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, types::Json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Taken {
    pub source: i64,
    pub actor: uuid::Uuid,
    pub sealed: bool,
    pub rows: Vec<Line>,
    pub created: BTreeSet<(String, i64)>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Line {
    pub group: String,
    pub source: i64,
    pub table: i64,
    pub targets: BTreeMap<String, i64>,
    pub offered: BTreeMap<i64, api::Field>,
}

impl Line {
    // Capture source inputs even when the answer overrides the suggested cell.
    // For a link, its match keys are what came from the source, not the picked id.
    pub fn read(group: &api::Group, root: &Record, row: &Record) -> Result<Self> {
        use api::value::Kind;
        let mut line = Self {
            group: group.key.clone(),
            source: row.id,
            table: row.table,
            ..Default::default()
        };
        for pair in group.targets.iter().flat_map(|t| &t.pairs) {
            let column = need(&pair.column)?;
            let mut pending = vec![need(&pair.value)?];
            while let Some(expr) = pending.pop() {
                match need(&expr.kind)? {
                    Kind::Source(c) => {
                        let value = if need(&c.table)?.id == root.table {
                            root
                        } else {
                            row
                        }
                        .read(c)?;
                        line.offered.insert(
                            column.id,
                            api::Field {
                                name: c.name.clone(),
                                value: Some(value.to_proto()),
                            },
                        );
                        break;
                    }
                    Kind::Ask(a) => pending.extend(a.initial.as_deref()),
                    Kind::First(list) => pending.extend(list.values.iter().rev()),
                    Kind::Row(key) => {
                        if let Some(target) = group.targets.iter().find(|t| &t.key == key) {
                            pending.extend(
                                target
                                    .find
                                    .iter()
                                    .flat_map(|m| &m.pairs)
                                    .filter_map(|p| p.value.as_ref()),
                            );
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(line)
    }

    pub fn changed(&self, prior: &Self, id: i64) -> Result<bool> {
        let Some(now) = self.offered.get(&id) else {
            return Ok(false);
        };
        let Some(old) = prior.offered.get(&id) else {
            return Ok(true);
        };
        Ok(!input(need(&now.value)?, None)?.same_value(&input(need(&old.value)?, None)?))
    }

    pub async fn removed_fields(
        &self,
        store: &mut Store<'_>,
        definition: &api::Connection,
    ) -> Result<Vec<api::Field>> {
        let group = definition
            .groups
            .iter()
            .find(|g| g.key == self.group)
            .ok_or_else(invalid)?;
        let mut fields = vec![];
        for t in &group.targets {
            if !t.can_create || t.pairs.is_empty() {
                continue;
            }
            let Some(&id) = self.targets.get(&t.key) else {
                continue;
            };
            let Some(row) = store
                .rows(
                    need(&t.table)?.id,
                    data::Filter {
                        id: Some(id),
                        ..Default::default()
                    },
                )
                .await?
                .pop()
            else {
                continue;
            };
            for pair in &t.pairs {
                let col = need(&pair.column)?;
                if self.offered.contains_key(&col.id)
                    && !matches!(need(&pair.value)?.kind, Some(api::value::Kind::Row(_)))
                {
                    fields.push(api::Field {
                        name: col.name.clone(),
                        value: Some(row.read(col)?.to_proto()),
                    });
                }
            }
        }
        Ok(fields)
    }

    pub fn select(&self, prior: &Self, group: &api::Group, answer: &mut api::Answer) -> Result<()> {
        let main = prior.targets.get(&group.main);
        answer.choice = if main.is_some() { api::Choice::Link } else { api::Choice::Create }.into();
        answer.main_rows = main.copied().into_iter().collect();
        for t in &group.targets {
            if t.key == group.main {
                continue;
            }
            let mut rematch = false;
            for pair in group.targets.iter().flat_map(|t| &t.pairs) {
                if matches!(&need(&pair.value)?.kind,Some(api::value::Kind::Row(k)) if k==&t.key)
                    && self.changed(prior, need(&pair.column)?.id)?
                {
                    rematch = true;
                }
            }
            if !rematch && let Some(&id) = prior.targets.get(&t.key) {
                if t.can_create {
                    answer.rows.insert(t.key.clone(), id);
                } else {
                    answer.rows.entry(t.key.clone()).or_insert(id);
                }
            }
        }
        Ok(())
    }
}

impl Taken {
    pub async fn last_pick(store: &mut Store<'_>, scope: &Scope, key: &str) -> Result<Option<i64>> {
        let saved: Option<Json<Self>> = sqlx::query_scalar(
            "SELECT r.taken FROM table_connection_reviews r
             JOIN table_connections c ON c.id = r.connection_id
             WHERE c.schema_id = $1 AND c.revision = $2
             ORDER BY r.saved_at DESC LIMIT 1",
        )
        .bind(scope.schema)
        .bind(scope.definition.revision)
        .fetch_optional(&mut *store.db)
        .await
        .map_err(crate::error::database)?;
        Ok(saved.and_then(|taken| taken.rows.iter().rev().find_map(|r| r.targets.get(key).copied())))
    }

    pub async fn load(store: &mut Store<'_>, scope: &Scope, source: i64) -> Result<Self> {
        let saved: Option<(i64, i64, Json<Self>)> = sqlx::query_as(
            "SELECT r.target_table, r.target_id, r.taken FROM table_connection_reviews r
             JOIN table_connections c ON c.id = r.connection_id
             WHERE c.schema_id = $1 AND c.revision = $2 AND r.source_id = $3",
        )
        .bind(scope.schema)
        .bind(scope.definition.revision)
        .bind(source)
        .fetch_optional(&mut *store.db)
        .await
        .map_err(crate::error::database)?;
        let Some((table, id, Json(taken))) = saved else {
            return Ok(Self::default());
        };
        {
            let schema = store.relation(table).await?.source.schema_id;
            let locks =
                crate::tables_data::row_locks::list_row_locks(store.db, schema, table, id).await?;
            crate::tables_data::row_locks::reject_frozen(&locks)?;
        }
        Ok(taken)
    }

    pub async fn forget_deleted(
        &mut self,
        store: &mut Store<'_>,
        definition: &api::Connection,
    ) -> Result<()> {
        for group in &definition.groups {
            for target in &group.targets {
                let key = &target.key;
                let ids: Vec<_> = self.rows.iter().filter_map(|r| r.targets.get(key).copied()).collect();
                if ids.is_empty() {
                    continue;
                }
                let live = write::live(store.db, need(&target.table)?.id, ids).await?;
                for line in &mut self.rows {
                    if !line.targets.get(key).is_some_and(|id| !live.contains(id)) {
                        continue;
                    }
                    line.targets.remove(key);
                    if target.can_create {
                        continue;
                    }
                    // A hand edit can have replaced the old choice before it was deleted.
                    for owner in &group.targets {
                        let Some(&id) = line.targets.get(&owner.key) else { continue };
                        let Some(pair) = owner.pairs.iter().find(|p| {
                            matches!(p.value.as_ref().and_then(|v| v.kind.as_ref()), Some(api::value::Kind::Row(k)) if k == key)
                        }) else { continue };
                        let filter = data::Filter { id: Some(id), ..Default::default() };
                        if let Some(row) = store.rows(need(&owner.table)?.id, filter).await?.pop()
                            && let Some(current) = row.read(need(&pair.column)?)?.link_id()
                        {
                            line.targets.insert(key.clone(), current);
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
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
        schema: i64,
        name: &str,
        main: &str,
        table: i64,
        allowed: &api::Allowed,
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
        sqlx::query("INSERT INTO table_connection_reviews (connection_id, source_id, target_table, target_id, taken)
            VALUES ((SELECT id FROM table_connections WHERE schema_id = $1 AND name = $2), $3, $4, $5, $6)
            ON CONFLICT (connection_id, source_id) DO UPDATE SET taken = excluded.taken, saved_at = excluded.saved_at")
            .bind(schema).bind(name).bind(self.source).bind(table).bind(target).bind(Json(self))
            .execute(db).await.map_err(crate::error::database)?;
        Ok(())
    }
}

pub(in crate::modules::connect_tables) async fn record_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table: i64,
    row: i64,
    event: &mut RecordEvent<'_>,
) -> Result<()> {
    if let RecordEvent::BeforeDelete {
        pool,
        actor,
        indexer,
    } = event
    {
        let connected: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_connection_tables WHERE table_id = $1)",
        )
        .bind(table)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::database)?;
        if !connected {
            return Ok(());
        }
        let reviews: Vec<(String, String, bool, Json<Taken>)> = sqlx::query_as(
            "SELECT s.name, c.name, r.draft, r.taken
             FROM (
                 SELECT connection_id, true AS draft, taken FROM table_connection_reviews
                 WHERE target_table = $1 AND target_id = $2
                 UNION ALL
                 SELECT connection_id, false, taken FROM table_connection_reviews
                 WHERE taken->'rows' @> $3
             ) r
             JOIN table_connections c ON c.id = r.connection_id
             JOIN schemas s ON s.id = c.schema_id",
        )
        .bind(table)
        .bind(row)
        .bind(serde_json::json!([{"table":table,"source":row}]))
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::database)?;
        for (profile, name, draft, Json(taken)) in reviews {
            let actor = actor.unwrap_or(taken.actor);
            let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
                .bind(actor)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::database)?;
            let mut store = Store::new(tx, &role);
            let scope = Scope::load(&mut store, &profile, &name).await?;
            let mut plan = plan::Plan::default();
            if draft {
                plan.removals = taken.removals(&Taken::default(), &scope.definition)?;
                plan.removals.retain(|(t, id)| (t.id, *id) != (table, row));
                sqlx::query("DELETE FROM table_connection_reviews WHERE target_table = $1 AND target_id = $2")
                    .bind(table).bind(row).execute(&mut *store.db).await.map_err(crate::error::database)?;
            } else {
                for line in taken
                    .rows
                    .iter()
                    .filter(|l| l.table == table && l.source == row)
                {
                    let group = scope
                        .definition
                        .groups
                        .iter()
                        .find(|g| g.key == line.group)
                        .ok_or_else(invalid)?;
                    if let Some(back) = &group.link_back
                        && let Some(&id) = line.targets.get(&group.main)
                    {
                        plan.removals.push((need(&back.table)?.clone(), id));
                    }
                }
            }
            if plan.removals.is_empty() {
                continue;
            }
            for (t, _) in &plan.removals {
                crate::auth::rbac::authorize_catalogue_on(
                    store.db,
                    &role,
                    t.id,
                    crate::auth::rbac::action::DELETE,
                )
                .await?;
            }
            let preferences =
                crate::tables_data::grpc::load_user_table_preferences(pool, actor).await?;
            plan.apply_nested(tx, pool, indexer, &scope, actor, &preferences).await?;
        }
        return Ok(());
    }
    let found: Option<(String, String, Json<Taken>)> = sqlx::query_as(
        "SELECT s.name, c.name, r.taken FROM table_connection_reviews r
         JOIN table_connections c ON c.id = r.connection_id JOIN schemas s ON s.id = c.schema_id
         WHERE r.target_table = $1 AND r.target_id = $2",
    )
    .bind(table)
    .bind(row)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::database)?;
    let Some((profile, name, Json(taken))) = found else {
        return Ok(());
    };
    match event {
        RecordEvent::BeforeDelete { .. } => unreachable!(),
        RecordEvent::Sealed { pool, at } => {
            if taken.sealed {
                return Ok(());
            }
            let mut store = Store::new(tx, crate::auth::rbac::SUPERADMIN);
            let scope = Scope::load(&mut store, &profile, &name).await?;
            let preferences =
                crate::tables_data::grpc::load_user_table_preferences(pool, taken.actor).await?;
            let date = at
                .in_tz(&preferences.timezone)
                .map_err(crate::error::internal)?
                .date();
            let mut plan = plan::Plan::default();
            for target in scope
                .definition
                .groups
                .iter()
                .flat_map(|g| &g.targets)
                .filter(|t| !t.on_seal.is_empty() || t.seal_date.is_some())
            {
                let table = need(&target.table)?;
                let relation = store.relation(table.id).await?;
                let mut values = evaluate::Values::new();
                if let Some(c) = &target.seal_date {
                    values.insert(c.id, Cell::Temporal(date.to_string()));
                }
                for pair in &target.on_seal {
                    let c = need(&pair.column)?;
                    let api::value::Kind::Fixed(value) = need(&need(&pair.value)?.kind)? else {
                        return Err(invalid());
                    };
                    let column = relation.column(c.id)?;
                    values.insert(c.id, evaluate::fit(input(value, Some(column))?, column)?);
                }
                for line in &taken.rows {
                    if let Some(&id) = line.targets.get(&target.key)
                        && write::revision(store.db, table.id, id).await?.is_some()
                    {
                        plan.edits.push(plan::Edit {
                            table: table.clone(),
                            row: Some(id),
                            values: values.clone(),
                        });
                    }
                }
            }
            let (indexer, _receiver) = tokio::sync::mpsc::channel(1);
            plan.apply_nested(tx, pool, &indexer, &scope, taken.actor, &preferences).await?;
            sqlx::query("UPDATE table_connection_reviews SET taken = jsonb_set(taken, '{sealed}', 'true') WHERE target_table = $1 AND target_id = $2")
                .bind(table).bind(row).execute(&mut **tx).await.map_err(crate::error::database)?;
        }
        RecordEvent::Review { role, source } => {
            let mut store = Store::new(tx, role);
            let scope = Scope::load(&mut store, &profile, &name).await?;
            let request = api::ReviewRequest {
                source: taken.source,
                ..Default::default()
            };
            let source_table = need(&scope.definition.source)?.id;
            let filter = data::Filter {
                id: Some(taken.source),
                ..Default::default()
            };
            let mut plan = plan::Plan::default();
            if store.rows(source_table, filter).await?.is_empty() {
                // The whole source record was deleted, so nothing of the draft is right.
                for line in &taken.rows {
                    plan.review.rows.push(api::ReviewRow {
                        group: line.group.clone(),
                        state: api::RowState::Removed.into(),
                        source: line.removed_fields(&mut store, &scope.definition).await?,
                        ..Default::default()
                    });
                }
            } else {
                plan = plan::Plan::compute(&mut store, &scope, &request, plan::Purpose::Check(taken))
                    .await?;
            }
            for row in &plan.review.rows {
                let group = scope
                    .definition
                    .groups
                    .iter()
                    .find(|g| g.key == row.group)
                    .ok_or_else(invalid)?;
                let mut seen = BTreeSet::new();
                fn text(field: &api::Field) -> Option<&str> {
                    match field.value.as_ref()?.kind.as_ref()? {
                        common::proto::kompress::common::cell_value::Kind::Text(s) if !s.is_empty() => Some(s),
                        _ => None,
                    }
                }
                let name = row.source.iter().find_map(text).unwrap_or(&group.label);
                if row.state() == api::RowState::Removed {
                    for field in &row.source {
                        source.changes.push(SourceChange {
                            what: format!("{name}, {}", field.name),
                            before: field.value.clone(),
                            ..Default::default()
                        });
                    }
                    continue;
                }
                let line = need(&plan.taken)?
                    .rows
                    .iter()
                    .find(|r| r.group == row.group && r.source == row.source_row)
                    .ok_or_else(invalid)?;
                // A source line may have unrelated text columns before its item description.
                let name = if group.each.is_some() {
                    line.offered.values().find_map(text).unwrap_or(name)
                } else {
                    name
                };
                for target in &row.targets {
                    for cell in &target.cells {
                        let column = need(&cell.column)?;
                        let Some(field) = line.offered.get(&column.id) else {
                            continue;
                        };
                        let missing = cell.state() == api::CellState::New
                            && group.targets.iter().any(|t| t.key == target.key && t.find.is_empty());
                        if !cell.accepted && !missing && row.state() != api::RowState::Waiting {
                            continue;
                        }
                        let mut changed_column = column.id;
                        let mut change = SourceChange {
                            what: format!("{name}, {}", column.name),
                            before: cell.before.clone(),
                            after: cell.after.clone(),
                            before_display: cell.before_display.clone(),
                            after_display: cell.after_display.clone(),
                        };
                        if let Some(api::value::Kind::Row(key)) = group
                            .targets
                            .iter()
                            .flat_map(|t| &t.pairs)
                            .find(|p| p.column.as_ref() == Some(column))
                            .and_then(|p| p.value.as_ref()?.kind.as_ref())
                        {
                            let linked = group
                                .targets
                                .iter()
                                .find(|t| &t.key == key)
                                .ok_or_else(invalid)?;
                            if linked.can_create || change.after.as_ref()
                                .is_none_or(|v| input(v, None).is_ok_and(|v| v.is_empty()))
                            {
                                let key = linked
                                    .find
                                    .iter()
                                    .flat_map(|m| &m.pairs)
                                    .find(|p| {
                                        matches!(
                                            p.value.as_ref().and_then(|v| v.kind.as_ref()),
                                            Some(api::value::Kind::Source(_))
                                        )
                                    })
                                    .ok_or_else(invalid)?;
                                let key_column = need(&key.column)?;
                                let table = need(&linked.table)?.id;
                                change.after = field.value.clone();
                                let after = input(need(&change.after)?, None)?;
                                let relation = store.relation(table).await?;
                                let link = relation.links.get(&key_column.id);
                                change.after_display.clear();
                                if let Some(id) = after.link_id() {
                                    change.after_display = store.label(link.ok_or_else(invalid)?.target, id).await?;
                                }
                                if linked.can_create {
                                    changed_column = key_column.id;
                                    change.what = format!("{name}, {}", key_column.name);
                                    change.before_display.clear();
                                    if let Some(before) = &cell.before
                                        && let Some(id) = input(before, None)?.link_id()
                                    {
                                        let old = store.get(table, id).await?.read(key_column)?;
                                        if old.same_value(&after) {
                                            continue;
                                        }
                                        if let Some(id) = old.link_id() {
                                            change.before_display = store.label(link.ok_or_else(invalid)?.target, id).await?;
                                        }
                                        change.before = Some(old.to_proto());
                                    }
                                }
                            }
                        }
                        if seen.insert(changed_column) {
                            source.changes.push(change);
                        }
                    }
                }
            }
            if !source.changes.is_empty() {
                source.record = Some(SourceRecord {
                    profile,
                    table: need(&scope.definition.source)?.name.clone(),
                    row: request.source,
                    display: plan.review.display,
                });
            }
        }
    }
    Ok(())
}
