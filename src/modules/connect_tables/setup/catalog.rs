use std::collections::{HashMap, HashSet};

use common::alias::canonical_table_name;
use common::proto::kompress::connect_tables as api;
use common::proto::kompress::table_definition::UniqueGroup;
use sqlx::{PgConnection, types::Json};
use tonic::Status;

use crate::catalog::repo::columns::{self, StoredColumn};
use crate::catalog::shared::row_data::ColumnNames;
use crate::error::internal;
use crate::table_definition::models::{ColumnDeclaration, is_ledger_backed};

use super::references::{self, Reference, Role};
use super::{button, invalid, problem};

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Mode {
    Existing,
    Put,
}

#[derive(Default)]
pub(super) struct Catalog {
    pub columns: HashMap<i64, StoredColumn>,
    pub required: HashSet<i64>,
    pub read_only: HashSet<i64>,
    pub owner_links: HashSet<i64>,
    pub lookup_links: HashSet<i64>,
    pub unique: HashMap<i64, Vec<HashSet<i64>>>,
    pub postings: Vec<button::Posting>,
    tables: HashMap<i64, api::Table>,
    names: HashMap<i64, ColumnNames>,
}

fn missing(name: &str) -> Status {
    problem("server-connect-reference", name)
}

impl Catalog {
    pub async fn resolve(
        connection: &mut PgConnection,
        schema: i64,
        def: &mut api::Connection,
        mode: Mode,
    ) -> Result<Self, Status> {
        let mut ids = Vec::new();
        let mut names = Vec::new();
        references::visit(def, &mut |mut reference, _| {
            let t = reference.table()?;
            if t.id == 0 {
                names.push(canonical_table_name(&t.name));
            } else {
                ids.push(t.id);
            }
            Ok(())
        })?;
        let mut catalog = Self::default();
        let tables: Vec<(i64, String, bool)> = sqlx::query_as(
            "SELECT id, table_name, is_global FROM active_table_definitions
             WHERE (schema_id = $1 OR is_global)
               AND (id = ANY($2) OR canonical_table_name = ANY($3))",
        )
        .bind(schema)
        .bind(ids)
        .bind(names)
        .fetch_all(&mut *connection)
        .await
        .map_err(internal)?;
        let ids = tables.iter().map(|t| t.0).collect::<Vec<_>>();
        for (id, name, global) in tables {
            catalog.tables.insert(id, api::Table { id, name, global });
            catalog.names.insert(id, ColumnNames::default());
        }
        for c in columns::by_tables(&mut *connection, &ids).await? {
            catalog
                .names
                .get_mut(&c.table_definition_id)
                .ok_or_else(invalid)?
                .insert(&c.display_name, &c.physical_name)?;
            catalog.columns.insert(c.id, c);
        }
        let policies: Vec<(i64, bool, bool, Option<i16>)> = sqlx::query_as(
            "SELECT c.id, COALESCE((v.config ->> 'required')::boolean, false),
                    COALESCE(NOT p.overridable, false), link.mode
             FROM table_definition_columns c
             LEFT JOIN table_validation_rules v ON v.table_def_id = c.table_definition_id AND v.data_key = c.physical_name
             LEFT JOIN table_definition_link_projections p ON p.output_column_id = c.id
             LEFT JOIN table_definition_links link ON link.column_id = c.id
             WHERE c.table_definition_id = ANY($1) AND c.child_link_column_id IS NULL",
        ).bind(&ids).fetch_all(&mut *connection).await.map_err(internal)?;
        for (id, required, read_only, mode) in policies {
            if mode == Some(common::proto::kompress::table_definition::LinkMode::Lookup as i16) {
                catalog.lookup_links.insert(id);
            }
            let column = catalog.columns.get(&id).ok_or_else(invalid)?;
            if read_only
                || crate::table_definition::models::column_semantics(&column.field_type, None)
                    .read_only
            {
                catalog.read_only.insert(id);
            } else if required {
                catalog.required.insert(id);
            }
        }
        references::visit(def, &mut |reference, role| {
            catalog.bind(reference, role, mode)
        })?;
        let mut targets = HashSet::new();
        for target in def.groups.iter().flat_map(|group| &group.targets) {
            if target.source_link.is_some() {
                targets.insert(super::require(&def.source)?.id);
            }
            if let Some(table) = &target.table {
                targets.insert(table.id);
            }
            if let Some(table) = target.remember.as_ref().and_then(|r| r.table.as_ref()) {
                targets.insert(table.id);
            }
        }
        if let Some(rule) = &def.button {
            let written = rule.on_success.as_ref().and_then(|pair| pair.column.as_ref()?.table.as_ref());
            targets.extend(written.map(|table| table.id));
            catalog.postings = button::postings(connection, rule).await?;
        }
        catalog
            .read_targets(connection, &Vec::from_iter(targets))
            .await?;
        Ok(catalog)
    }

    async fn read_targets(
        &mut self,
        connection: &mut PgConnection,
        ids: &[i64],
    ) -> Result<(), Status> {
        let rows: Vec<(i64, Json<Vec<ColumnDeclaration>>, Json<Vec<UniqueGroup>>, Option<String>)> = sqlx::query_as(
            "SELECT id, columns, unique_groups, lifecycle_policy->>'owner_link_column'
             FROM active_table_definitions WHERE id = ANY($1)",
        ).bind(ids).fetch_all(connection).await.map_err(internal)?;
        for (id, Json(columns), Json(groups), owner) in rows {
            if let Some(owner) = owner
                && let Some(column) = self.columns.values().find(|c| c.table_definition_id == id && c.physical_name == owner)
            {
                self.owner_links.insert(column.id);
            }
            for column in columns.iter().filter(|c| is_ledger_backed(c)) {
                let column_id = self.by_name(id, &column.name)?.id;
                self.read_only.insert(column_id);
                self.required.remove(&column_id);
            }
            let singles = columns
                .into_iter()
                .filter(|c| c.unique)
                .map(|c| vec![c.name]);
            let mut keys = Vec::new();
            for key in groups.into_iter().map(|g| g.columns).chain(singles) {
                keys.push(
                    key.iter()
                        .map(|name| self.by_name(id, name).map(|c| c.id))
                        .collect::<Result<_, _>>()?,
                );
            }
            self.unique.insert(id, keys);
        }
        Ok(())
    }

    fn by_name(&self, owner: i64, name: &str) -> Result<&StoredColumn, Status> {
        let physical = self.names[&owner]
            .physical(name)
            .map_err(|_| missing(name))?;
        self.columns
            .values()
            .find(|c| c.table_definition_id == owner && c.physical_name == physical)
            .ok_or_else(|| missing(name))
    }

    fn bind(&self, mut reference: Reference<'_>, role: Role, mode: Mode) -> Result<(), Status> {
        let t = reference.table()?;
        let found = if t.id != 0 {
            self.tables.get(&t.id)
        } else {
            self.tables.values().find(|item| {
                item.global == t.global
                    && canonical_table_name(&item.name) == canonical_table_name(&t.name)
            })
        };
        let Some(table) = found else {
            if mode != Mode::Existing
                && role == Role::Remember
                && !t.global
                && t.id == 0
                && !t.name.trim().is_empty()
            {
                if let Reference::Column(c) = reference
                    && (c.id != 0 || c.name.trim().is_empty())
                {
                    return Err(invalid());
                }
                return Ok(());
            }
            return Err(missing(&t.name));
        };
        if mode == Mode::Put
            && role == Role::Remember
            && t.id == 0
            && matches!(reference, Reference::Table(_))
        {
            return Err(invalid());
        }
        *reference.table()? = table.clone();
        let Reference::Column(c) = reference else {
            return Ok(());
        };
        let found = if c.id != 0 {
            self.columns
                .get(&c.id)
                .filter(|col| col.table_definition_id == table.id)
                .ok_or_else(|| missing(&c.name))?
        } else {
            match self.by_name(table.id, &c.name) {
                Err(_)
                    if role == Role::LinkBack
                        && mode != Mode::Existing
                        && !c.name.trim().is_empty() =>
                {
                    return Ok(());
                }
                Ok(_) if role == Role::LinkBack && mode == Mode::Put => return Err(invalid()),
                other => other?,
            }
        };
        c.id = found.id;
        c.name.clone_from(&found.display_name);
        Ok(())
    }

    pub fn column(&self, column: &api::Column, table_id: i64) -> Result<&StoredColumn, Status> {
        self.columns
            .get(&column.id)
            .filter(|c| c.table_definition_id == table_id)
            .ok_or_else(|| missing(&column.name))
    }
}
