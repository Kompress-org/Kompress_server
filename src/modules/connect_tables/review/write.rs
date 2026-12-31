use super::data::{Filter, Relation, Store};
use super::plan::Plan;
use super::*;
use crate::{
    catalog::shared::{
        column_mapping::load_table_column_mappings,
        row_data::PhysicalRow,
        table_source,
    },
    tables_data::{
        grpc::UserTablePreferences,
        operations::{
            delete_table_data::DeletePurpose,
            post_table_data::{IncomingRow, TransactionalInsert},
            row_batch::{MappedLinks, MappedRow, RowBatch, TransactionScope},
        },
    },
};
use common::proto::kompress::tables_data::{DeleteTableDataRequest, PutTableDataRequest};
use sqlx::AssertSqlSafe;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

impl Plan {
    pub(super) fn apply_nested<'a>(
        self,
        tx: &'a mut TransactionScope<'_, '_>,
        pool: &'a sqlx::PgPool,
        indexer: &'a tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
        scope: &sources::Scope,
        actor: Uuid,
        preferences: UserTablePreferences,
        mut relations: HashMap<i64, Arc<Relation>>,
        path: BTreeMap<i64, taken::Following>,
    ) -> futures::future::BoxFuture<'a, Result<HashMap<i64, Arc<Relation>>>> {
        let schema = scope.schema;
        let definition = scope.definition.clone();
        Box::pin(tx.nested(pool, indexer, move |mut batch| {
            let apply = Box::pin(async move {
                self.apply(&mut batch, schema, &definition, actor, &preferences, &mut relations).await?;
                Ok((batch.finish_nested().await?, relations))
            });
            Box::pin(taken::FOLLOWING.scope(path, apply))
        }))
    }

    pub async fn apply(
        self,
        batch: &mut RowBatch<'_>,
        schema: i64,
        definition: &api::Connection,
        actor: Uuid,
        preferences: &UserTablePreferences,
        relations: &mut HashMap<i64, Arc<Relation>>,
    ) -> Result<api::Allowed> {
        let profile = definition.profile.as_str();
        let mut allowed = api::Allowed::default();
        for edit in self.edits {
            let table = edit.table;
            let loaded;
            let fields = if let Some(rel) = relations.get(&table.id) {
                rel.columns.as_slice()
            } else {
                loaded = load_table_column_mappings(batch.connection(), table.id, &[])
                    .await
                    .map_err(crate::error::database)?;
                loaded.as_slice()
            };
            let mut data = HashMap::new();
            let mut keep_empty = Vec::new();
            for (id, mut value) in edit.values {
                let col = fields.iter().find(|c| c.id == id).ok_or_else(invalid)?;
                if let Some(local) = value.link_id().filter(|id| *id < 0) {
                    let created = allowed
                        .rows
                        .get((-1 - local) as usize)
                        .ok_or_else(invalid)?;
                    value = link(created.row);
                }
                if let Cell::Text(text) = &mut value
                    && let Some(label) = crate::catalog::shared::option_aliases::program_label(&col.field_type, text)
                {
                    *text = label.to_owned();
                }
                if value.is_empty() && edit.keep_empty.contains(&id) {
                    keep_empty.push(col.physical_name.clone());
                }
                data.insert(col.physical_name.clone(), value);
            }
            let mapped = MappedRow { data: PhysicalRow::from_storage(data), sources: &edit.sources };
            let table_name = table.name.clone();
            let profile_name = if table.global { "global" } else { profile }.to_string();
            let row = if let Some(id) = edit.row {
                // Earlier writes may have refreshed derived fields of this row.
                let expected_revision =
                    revision_with(batch.connection(), table.id, id, relations.get(&table.id).map(Arc::as_ref))
                        .await?
                        .ok_or_else(missing)?;
                let writing_source = definition.follow && definition.source.as_ref() == Some(&table);
                let links = if writing_source || self.taken.as_ref().is_some_and(|taken| {
                    definition.groups.iter().flat_map(|group| &group.targets).any(|target| {
                        target.table.as_ref().is_some_and(|t| t.id == table.id)
                            && taken.created.contains(&(target.key.clone(), id))
                    })
                }) {
                    MappedLinks::AcceptedAtSource
                } else {
                    MappedLinks::RequireReview
                };
                let update = batch.update_mapped(
                    PutTableDataRequest {
                        profile_name,
                        table_name,
                        id,
                        expected_revision,
                        data: Default::default(),
                    },
                    mapped,
                    links,
                    &keep_empty,
                    actor,
                    &preferences.timezone,
                    Some(&preferences.phone_country),
                );
                if writing_source {
                    taken::WRITING_SOURCE.scope((table.id, id), update).await?;
                } else {
                    update.await?;
                }
                id
            } else {
                batch
                    .insert(TransactionalInsert {
                        profile_name,
                        table_name,
                        actor,
                        row: IncomingRow::Connected(mapped),
                        user_timezone: preferences.timezone.clone(),
                        phone_country: Some(preferences.phone_country.clone()),
                    })
                    .await?
            };
            allowed.rows.push(api::Written {
                table: Some(table),
                row,
                created: edit.row.is_none(),
            });
            self.written.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if edit.row.is_none() && let Some(taken) = &self.taken {
                let new = -(allowed.rows.len() as i64);
                let keys = taken.rows.iter().flat_map(|line| &line.targets).filter(|(_, id)| **id == new);
                self.made.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
                    .extend(keys.map(|(key, _)| (key.clone(), row)));
            }
        }
        let tracked: HashSet<_> = self.removals.iter().map(|(t, id)| (t.id, *id))
            .chain(self.shared.keys().copied()).collect();
        if !self.removals.is_empty() {
            let owners = self.removals.iter().filter(|(t, id)| !self.shared.contains_key(&(t.id, *id)));
            remove_untracked(batch, profile, actor, &tracked, owners.cloned().collect()).await?;
        }
        for (table, record_id) in self.removals {
            if self.shared.contains_key(&(table.id, record_id)) {
                // Keeping the row also keeps its hand-entered children and downstream rows.
                sqlx::query("SAVEPOINT shared_row")
                    .execute(batch.connection()).await.map_err(crate::error::database)?;
                remove_untracked(batch, profile, actor, &tracked, vec![(table.clone(), record_id)]).await?;
                if !remove(batch, table, record_id, profile, actor, DeletePurpose::IfUnused).await? {
                    sqlx::query("ROLLBACK TO SAVEPOINT shared_row")
                        .execute(batch.connection()).await.map_err(crate::error::database)?;
                }
                sqlx::query("RELEASE SAVEPOINT shared_row")
                    .execute(batch.connection()).await.map_err(crate::error::database)?;
            } else {
                remove(batch, table, record_id, profile, actor, DeletePurpose::Ordinary).await?;
            }
        }
        if let Some(mut taken) = self.taken {
            taken.actor = actor;
            let group = definition.groups.first().ok_or_else(invalid)?;
            let target = group.targets.iter().find(|t| t.key == group.main).ok_or_else(invalid)?;
            taken
                .save(
                    batch.connection(),
                    definition,
                    &group.main,
                    need(&target.table)?.id,
                    &allowed,
                    relations,
                )
                .await?;
        } else if !self.version_rows.is_empty() {
            let connection = sqlx::query_scalar(
                "SELECT id FROM table_connections WHERE schema_id = $1 AND revision = $2 FOR SHARE",
            )
            .bind(schema).bind(definition.revision)
            .fetch_optional(batch.connection()).await.map_err(crate::error::database)?.ok_or_else(missing)?;
            made::VersionRow::save(batch.connection(), connection, self.version_rows, &allowed).await?;
        }
        for (table, row) in self.left_out {
            sqlx::query("INSERT INTO connect_tables_left_out (source_table_id, source_row_id, schema_id) VALUES ($1, $2, $3)")
                .bind(table).bind(row).bind(schema).execute(batch.connection()).await.map_err(crate::error::database)?;
        }
        Ok(allowed)
    }
}

pub(super) async fn revision(db: &mut sqlx::PgConnection, table: i64, id: i64) -> Result<Option<i64>> {
    revision_with(db, table, id, None).await
}

async fn revision_with(
    db: &mut sqlx::PgConnection,
    table: i64,
    id: i64,
    cached: Option<&Relation>,
) -> Result<Option<i64>> {
    let loaded;
    let source = if let Some(rel) = cached {
        &rel.source
    } else {
        loaded = table_source::load(&mut *db, table).await?;
        &loaded
    };
    let sql = format!(
        "SELECT row_revision FROM {} WHERE id = $1 AND NOT deleted",
        source.read_sql()
    );
    sqlx::query_scalar(AssertSqlSafe(sql))
        .bind(id)
        .fetch_optional(&mut *db)
        .await
        .map_err(crate::error::database)
}

async fn remove_untracked(
    batch: &mut RowBatch<'_>,
    profile: &str,
    actor: Uuid,
    tracked: &HashSet<(i64, i64)>,
    mut owners: Vec<(api::Table, i64)>,
) -> Result<()> {
    let mut store = Store::new(batch.connection(), crate::auth::rbac::SUPERADMIN);
    let mut pending = BTreeMap::new();
    while let Some((table, record_id)) = owners.pop() {
        let source = table_source::load(&mut *store.db, table.id).await?;
        let children = crate::tables_data::row_locks::lock_owned_children(
            store.db, source.schema_id, table.id, &[record_id],
        ).await?;
        for (id, mut ids) in children {
            ids.retain(|row| !tracked.contains(&(id, *row)));
            if ids.is_empty() {
                continue;
            }
            let name = crate::catalog::repo::tables::name_by_id(&mut *store.db, id)
                .await.map_err(crate::error::database)?.ok_or_else(invalid)?;
            let child = api::Table { id, name, global: table.global };
            let links = store.links(id).await?;
            let filter = Filter { ids, include_retired: true, ..Filter::default() };
            for row in store.rows(id, filter).await? {
                let targets: Vec<_> = links.iter().filter_map(|(column, link)| {
                    Some((link.target, row.cells.get(column)?.link_id()?))
                }).collect();
                owners.push((child.clone(), row.id));
                pending.insert((id, row.id), (child.clone(), targets));
            }
        }
    }
    // Hand-entered rows can point to siblings as well as their owner.
    while !pending.is_empty() {
        let referenced: HashSet<_> = pending.values().flat_map(|(_, links)| links.iter().copied()).collect();
        let ready: Vec<_> = pending.keys().copied().filter(|key| !referenced.contains(key)).collect();
        if ready.is_empty() {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-has-lookup-references"));
        }
        for key in ready {
            let (table, _) = pending.remove(&key).ok_or_else(invalid)?;
            remove(batch, table, key.1, profile, actor, DeletePurpose::Ordinary).await?;
        }
    }
    Ok(())
}

async fn remove(
    batch: &mut RowBatch<'_>,
    table: api::Table,
    record_id: i64,
    profile: &str,
    actor: Uuid,
    purpose: DeletePurpose,
) -> Result<bool> {
    if let Some(expected_revision) = revision(batch.connection(), table.id, record_id).await? {
        return batch.delete_with(DeleteTableDataRequest {
            profile_name: if table.global { "global" } else { profile }.into(),
            table_name: table.name,
            record_id,
            expected_revision,
        }, actor, purpose).await;
    }
    Ok(false)
}
