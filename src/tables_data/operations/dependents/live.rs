//! Find read-only consumers on both sides of a reviewed edit without locking
//! or writing the receiving records. The same joins drive related aggregates.
//! An ordinary save skips this. Its change notice already tells every open
//! view to read again, however many records use the saved one.
use std::collections::{BTreeMap, BTreeSet, HashSet};

use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::AffectedRecord;
use common::relationship::RelationshipHop;
use sqlx::{Postgres, Transaction, types::Json};
use tonic::Status;
use uuid::Uuid;

use super::Record;
use crate::auth::rbac;
use crate::catalog::shared::{
    cell::Cell, column_mapping::load_table_column_mappings, row_data::PhysicalRow,
    table_source::{self, quote},
};
use crate::error::internal;
use crate::steel::snapshot::{relationship_from_sql, relationship_sources};
use crate::table_script::{live, waiting};
use crate::tables_data::operations::ledger_correction::value_change;

/// How many records that only read the change a review spells out.
const LISTED: usize = 50;

struct Reader {
    table: i64,
    query: String,
    // A replacement may move the last input to a different aggregate.
    // Read its destination before the write too, while the old total exists.
    destination: Option<(String, String)>,
}

#[derive(Default)]
pub(in crate::tables_data::operations) struct Readers {
    paths: BTreeMap<i64, Vec<Reader>>,
    changes: BTreeSet<Record>,
    edited: BTreeSet<Record>,
    before: BTreeMap<Record, live::Read>,
    consumers: BTreeSet<Record>,
}

impl Readers {
    pub(in crate::tables_data::operations) fn changed(&mut self, key: Record) {
        self.changes.insert(key);
    }

    pub(in crate::tables_data::operations) async fn before(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
        key: Record,
        changes: Option<&PhysicalRow<Cell>>,
    ) -> Result<(), Status> {
        self.changed(key);
        let readers = self.walk(tx, profile, BTreeSet::from([key]), changes).await?;
        if live::is_live(tx, key.0, None).await? {
            self.edited.insert(key);
            self.consumers.insert(key);
            if !self.before.contains_key(&key) {
                self.before.insert(key, live::current(tx, key.0, key.1).await?);
            }
        }
        for &(table, id) in &readers {
            if self.before.len() == LISTED + self.edited.len() { break }
            if !self.before.contains_key(&(table, id)) {
                self.before.insert((table, id), live::current(tx, table, id).await?);
            }
        }
        self.consumers.extend(readers);
        Ok(())
    }

    async fn walk(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
        mut frontier: BTreeSet<Record>,
        mut changes: Option<&PhysicalRow<Cell>>,
    ) -> Result<BTreeSet<Record>, Status> {
        let mut readers = BTreeSet::new();
        let mut seen = BTreeSet::new();
        while let Some(&(table, _)) = frontier.first() {
            let ids = super::rows_for(&frontier, table).into_iter().filter(|key| {
                frontier.remove(key);
                seen.insert(*key)
            }).map(|(_, id)| id).collect::<Vec<_>>();
            if ids.is_empty() { continue }
            if !self.paths.contains_key(&table) {
                self.paths.insert(table, paths(tx, profile, table).await?);
            }
            for reader in &self.paths[&table] {
                let mut found = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(reader.query.as_str()))
                    .bind(&ids).fetch_all(&mut **tx).await.map_err(internal)?;
                if let Some((link, query)) = &reader.destination
                    && let Some(next) = changes.and_then(|row| row.get(link)).and_then(Cell::link_id)
                {
                    found.extend(sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query.as_str()))
                        .bind(vec![next]).fetch_all(&mut **tx).await.map_err(internal)?);
                }
                for id in found {
                    if readers.insert((reader.table, id)) {
                        frontier.insert((reader.table, id));
                    }
                }
            }
            changes = None;
        }
        Ok(readers)
    }

    pub(super) async fn finish(
        mut self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
        actor: Option<Uuid>,
        records: &mut Vec<AffectedRecord>,
    ) -> Result<u32, Status> {
        if self.changes.is_empty() { return Ok(0) }
        let changes = std::mem::take(&mut self.changes);
        let current = self.walk(tx, profile, changes, None).await?;
        self.consumers.extend(current);
        if self.consumers.is_empty() { return Ok(0) }
        let role = if let Some(actor) = actor {
            let Some(role) = sqlx::query_scalar::<_, String>("SELECT role FROM users WHERE id = $1")
                .bind(actor).fetch_optional(&mut **tx).await.map_err(internal)? else { return Ok(0) };
            Some(role)
        } else { None };
        let mut hidden = BTreeSet::new();
        for table in self.consumers.iter().map(|key| key.0).collect::<BTreeSet<_>>() {
            if let Some(role) = &role
                && let Err(status) = rbac::authorize_catalogue_read_on(tx, role, table).await
            {
                if status.code() != tonic::Code::PermissionDenied { return Err(status) }
                hidden.insert(table);
            }
        }
        // Records with a known old value come first, so the review can show
        // what changes on them.
        let (edited, readers): (Vec<_>, Vec<_>) = self.consumers.into_iter()
            .filter(|(table, _)| !hidden.contains(table))
            .partition(|key| self.edited.contains(key));
        let unlisted = readers.len().saturating_sub(LISTED);
        let (known, new): (Vec<_>, Vec<_>) = readers.into_iter().partition(|key| self.before.contains_key(key));
        for (table, id) in edited.into_iter().chain(known.into_iter().chain(new).take(LISTED)) {
            let source = table_source::load(&mut **tx, table).await?;
            let Some(revision) = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                "SELECT row_revision FROM {} consumer_row WHERE id = $1 AND NOT deleted", source.read_sql(),
            ))).bind(id).fetch_optional(&mut **tx).await.map_err(internal)? else { continue };
            let name = crate::catalog::repo::tables::name_by_id(&mut **tx, table)
                .await.and_then(crate::catalog::repo::required).map_err(internal)?;
            let mappings = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(internal)?;
            let visibility = crate::capabilities::for_table_on(tx, table).await?.column_visibility(&name, &mappings)?;
            let current = live::current(tx, table, id).await?;
            let mut field_states = waiting::public(tx, table, &current.states).await?;
            field_states.retain(|name, _| visibility.is_visible(name));
            redact(tx, profile, table, role.as_deref(), &mut field_states).await?;
            let mut changes = Vec::new();
            if let Some(before) = self.before.get(&(table, id)) {
                for column in &mappings {
                    if !visibility.is_visible(&column.display_name) { continue }
                    let field = &column.physical_name;
                    if let (Some(old), Some(new)) = (before.values.get(field), current.values.get(field)) {
                        changes.extend(value_change(column, old, new, Default::default(), Default::default()));
                    }
                }
            }
            records.push(AffectedRecord {
                table_name: name, id, row_revision: revision, field_states, changes,
                // A record that only reads the change has no new amounts of its own.
                waiting_amounts: 0,
            });
        }
        Ok(u32::try_from(unlisted).unwrap_or(u32::MAX))
    }
}

pub(in crate::tables_data::operations) async fn redact(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table: i64,
    role: Option<&str>,
    states: &mut waiting::States,
) -> Result<(), Status> {
    let Some(role) = role else { return Ok(()) };
    if states.is_empty() { return Ok(()) }
    let mut readable = HashSet::new();
    for state in states.values() {
        let Some(source) = crate::catalog::repo::tables::find_visible(
            &mut **tx, profile, &state.source_table,
        ).await.map_err(internal)? else { continue };
        match rbac::authorize_catalogue_read_on(tx, role, source.table_definition_id).await {
            Ok(()) => { readable.insert(source.table_definition_id); }
            Err(status) if status.code() == tonic::Code::PermissionDenied => {}
            Err(status) => return Err(status),
        }
    }
    waiting::redact(tx, table, states, Some(&readable)).await
}

async fn paths(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table: i64,
) -> Result<Vec<Reader>, Status> {
    let mut result = Vec::new();
    let aggregates = sqlx::query_as::<_, (i64, String, String, Json<Vec<RelationshipHop>>)>(
        "SELECT DISTINCT t.id, t.table_name, changed.table_name, d.context_info->'path'
         FROM active_table_definitions changed
         JOIN table_scripts s ON s.schema_id = changed.schema_id
         JOIN active_table_definitions t ON t.id = s.table_definitions_id
         JOIN table_definition_columns c ON c.table_definition_id = t.id AND c.physical_name = s.target_column
         JOIN table_live_columns live ON live.column_id = c.id
         JOIN script_dependencies d ON d.script_id = s.id
         WHERE changed.id = $1 AND d.dependency_type = 'related_aggregate'
             AND EXISTS (SELECT 1 FROM jsonb_array_elements(d.context_info->'path') hop
                         WHERE hop->>'to_table' = changed.table_name)",
    ).bind(table).fetch_all(&mut **tx).await.map_err(internal)?;
    for (consumer, start, changed, Json(path)) in aggregates {
        for (index, hop) in path.iter().enumerate().filter(|(_, hop)| hop.to_table == changed) {
            let prefix = &path[..=index];
            let sources = relationship_sources(tx, profile, &start, prefix).await?;
            let from = relationship_from_sql(profile, &start, &changed, prefix, &sources)?;
            let query = format!("SELECT DISTINCT t0.id {from} WHERE NOT t0.deleted AND t{}.id = ANY($1)", index + 1);
            let destination = if hop.fk_source_table == changed {
                let from = relationship_from_sql(profile, &start, &hop.from_table, &path[..index], &sources)?;
                Some((hop.fk_column.clone(), format!(
                    "SELECT DISTINCT t0.id {from} WHERE NOT t0.deleted AND t{index}.id = ANY($1)",
                )))
            } else { None };
            result.push(Reader { table: consumer, query, destination });
        }
    }
    let links = sqlx::query_as::<_, (i64, String)>(
        "SELECT DISTINCT l.source_table_id, c.physical_name
         FROM table_definition_links l
         JOIN active_table_definitions t ON t.id = l.source_table_id
         JOIN schemas s ON s.id = t.schema_id AND s.name = $2
         JOIN table_definition_columns c ON c.id = l.column_id
         WHERE l.linked_table_id = $1 AND (
             EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.link_column_id = c.id AND p.mode = $3)
             OR (l.mode = $3 AND EXISTS (SELECT 1 FROM script_dependencies d
                                        WHERE d.link_column_id = c.id AND d.dependency_type = 'column_access'))
         )",
    ).bind(table).bind(profile).bind(LinkMode::Lookup as i16).fetch_all(&mut **tx).await.map_err(internal)?;
    for (consumer, link) in links {
        let source = table_source::load(&mut **tx, consumer).await?;
        let query = format!("SELECT id FROM {} reader WHERE NOT deleted AND {} = ANY($1)", source.read_sql(), quote(&link));
        result.push(Reader { table: consumer, query, destination: None });
    }
    Ok(result)
}
