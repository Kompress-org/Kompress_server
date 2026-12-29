//! A view of the main targets of connections, one for each link back.

mod save;
pub(crate) use save::{Changes, save};

use std::collections::{BTreeMap, BTreeSet};

use common::blueprint::ScriptEnforcement;
use common::proto::kompress::{
    connect_tables::{self as api, value::Kind},
    einvoicing::{ChecklistItemKind, MappedColumn, MappedTable, MappingValue},
};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::super::review::{Examples, OpenRows, Person, group_values};
use super::{Catalog, hidden_tables, invalid, require, storage, values::Type};
use crate::auth::rbac::guard::readable_table_definitions;
use crate::catalog::repo::columns::StoredColumn;
use crate::catalog::shared::cell::Cell;
use crate::column_types::storage::Storage;
use crate::error::database;

/// A year table's link and the path from the linked row to the document.
pub(crate) struct Link {
    pub year: String,
    pub table: i64,
    pub back: i64,
    pub document: i64,
    pub row: i64,
    pub kind: ChecklistItemKind,
    pub path: Vec<(i64, i64)>,
}

struct Year {
    catalog: Catalog,
    definitions: Vec<api::Connection>,
    columns: BTreeMap<i64, Vec<i64>>,
    hidden: BTreeSet<i64>,
    generated: BTreeSet<i64>,
}

impl Year {
    async fn load(db: &mut PgConnection, schema: i64, links: &[&Link]) -> Result<Self, Status> {
        let mut tables = BTreeSet::new();
        let mut targets = BTreeSet::new();
        for link in links {
            tables.extend([link.document, link.row, link.table]);
            tables.extend(link.path.iter().map(|(table, _)| *table));
            targets.insert(link.table);
        }
        let ids = Vec::from_iter(tables);
        let mut catalog = Catalog::load(db, schema, &ids, &[]).await?;
        catalog.read_targets(db, &Vec::from_iter(targets)).await?;
        let fields = sqlx::query_as::<_, (i64, i64, bool, bool)>(
            "SELECT c.table_definition_id, c.id, c.hidden_from_forms,
                    c.generated_from_physical_column IS NOT NULL OR c.generated_role IS NOT NULL
                    OR EXISTS (SELECT 1 FROM table_scripts s WHERE s.table_definitions_id = c.table_definition_id
                               AND s.target_column = c.physical_name AND s.enforcement = $2)
             FROM table_definition_columns c
             WHERE c.table_definition_id = ANY($1) AND c.child_link_column_id IS NULL
             ORDER BY c.table_definition_id, c.ordinal, c.id",
        )
        .bind(&ids)
        .bind(ScriptEnforcement::Strict.as_db())
        .fetch_all(&mut *db)
        .await
        .map_err(database)?;
        let mut columns = BTreeMap::<_, Vec<_>>::new();
        let mut hidden = BTreeSet::new();
        let mut generated = BTreeSet::new();
        for (table, id, hide, calculated) in fields {
            columns.entry(table).or_default().push(id);
            if hide {
                hidden.insert(id);
            }
            if calculated {
                generated.insert(id);
            }
        }
        Ok(Self {
            catalog,
            definitions: storage::read(db, schema, None).await?,
            columns,
            hidden,
            generated,
        })
    }

    fn location(&self, link: &Link) -> Option<(usize, usize)> {
        for (index, def) in self.definitions.iter().enumerate() {
            if def.follow
                || def
                    .source
                    .as_ref()
                    .is_none_or(|table| table.id != link.document)
            {
                continue;
            }
            if let Some(group) = def.groups.iter().position(|group| {
                group
                    .link_back
                    .as_ref()
                    .is_some_and(|back| back.id == link.back)
            }) {
                return Some((index, group));
            }
        }
        None
    }

    fn table(&self, id: i64) -> Result<&api::Table, Status> {
        self.catalog.tables.get(&id).ok_or_else(invalid)
    }

    fn column(&self, id: i64) -> Result<&StoredColumn, Status> {
        self.catalog.columns.get(&id).ok_or_else(invalid)
    }

    fn reference(&self, id: i64) -> Result<api::Column, Status> {
        let column = self.column(id)?;
        Ok(api::Column {
            table: Some(self.table(column.table_definition_id)?.clone()),
            id,
            name: column.display_name.clone(),
        })
    }

    fn source(&self, link: &Link, id: i64) -> bool {
        self.catalog.columns.get(&id).is_some_and(|column| {
            (column.table_definition_id == link.row || column.table_definition_id == link.document)
                && !matches!(Storage::of(&column.field_type), None | Some(Storage::Link))
        })
    }

    /// One of the values that can be picked again. Everything else is only kept.
    fn offered(&self, link: &Link, value: &api::Value) -> Option<i64> {
        plain(value).filter(|id| self.source(link, *id))
    }

    fn destination(&self, link: &Link, id: i64, mapped: bool) -> bool {
        id != link.back
            && !self.catalog.read_only.contains(&id)
            && !self.generated.contains(&id)
            && (mapped || !self.hidden.contains(&id))
    }

    fn describe(&self, link: &Link, examples: &Examples) -> Result<MappedTable, Status> {
        let mut table = MappedTable {
            table: self.table(link.table)?.name.clone(),
            link_column: self.column(link.back)?.display_name.clone(),
            kind: link.kind.into(),
            form_only: true,
            ..Default::default()
        };
        let mut assigned = BTreeMap::new();
        let mut types = Vec::new();
        if let Some((index, group)) = self.location(link) {
            let def = &self.definitions[index];
            table.connection.clone_from(&def.name);
            table.revision = def.revision;
            table.form_only = def.form_only;
            for pair in &main(&def.groups[group])?.pairs {
                let column = require(&pair.column)?;
                let value = require(&pair.value)?;
                if let Some(id) = self.offered(link, value) {
                    assigned.insert(column.id, format!("source:{id}"));
                    continue;
                }
                let key = format!("kept:{}", column.name);
                assigned.insert(column.id, key.clone());
                let example = examples.calculated.get(&(link.back, column.id));
                table.values.push(MappingValue {
                    key,
                    label: label(def, value)
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| column.name.clone()),
                    kind: link.kind.into(),
                    calculated: true,
                    example: example.map(|(cell, _)| cell.clone()),
                    example_display: example.map(|(_, name)| name.clone()).unwrap_or_default(),
                });
                types.push(Type::from(self.column(column.id)?));
            }
        }
        let mut sources = vec![(link.row, link.kind)];
        if link.document != link.row {
            sources.push((link.document, ChecklistItemKind::Document));
        }
        for (source, kind) in sources {
            for &id in self.columns.get(&source).into_iter().flatten() {
                if !self.source(link, id) {
                    continue;
                }
                let column = self.column(id)?;
                table.values.push(MappingValue {
                    key: format!("source:{id}"),
                    label: column.display_name.clone(),
                    kind: kind.into(),
                    example: examples.source.get(&id).cloned(),
                    ..Default::default()
                });
                types.push(Type::from(column));
            }
        }
        for &id in self.columns.get(&link.table).into_iter().flatten() {
            if !self.destination(link, id, assigned.contains_key(&id)) {
                continue;
            }
            let column = self.column(id)?;
            let target = Type::from(column);
            let value = assigned.remove(&id).unwrap_or_default();
            let mut fitting = Vec::new();
            for (choice, ty) in table.values.iter().zip(&types) {
                if value == choice.key || ty.fits(&target, &column.display_name).is_ok() {
                    fitting.push(choice.key.clone());
                }
            }
            table.columns.push(MappedColumn {
                column: column.display_name.clone(),
                value,
                required: !table.form_only && self.catalog.required.contains(&id),
                fitting,
            });
        }
        Ok(table)
    }
}

fn main(group: &api::Group) -> Result<&api::Target, Status> {
    group
        .targets
        .iter()
        .find(|target| target.key == group.main)
        .ok_or_else(invalid)
}

fn plain(value: &api::Value) -> Option<i64> {
    match &value.kind {
        Some(Kind::Source(column)) if value.only_when.is_empty() => Some(column.id),
        _ => None,
    }
}

fn label(def: &api::Connection, value: &api::Value) -> Option<String> {
    let kind = value.kind.as_ref()?;
    Some(match kind {
        Kind::Ask(ask) => ask.label.clone(),
        Kind::Source(column) => column.name.clone(),
        Kind::Row(key) => {
            let target = def
                .groups
                .iter()
                .flat_map(|group| &group.targets)
                .find(|target| target.key == *key)?;
            if target.label.is_empty() {
                target.table.as_ref()?.name.clone()
            } else {
                target.label.clone()
            }
        }
        Kind::Lookup(lookup) => lookup.table.as_ref()?.name.clone(),
        Kind::Child(child) => child.column.as_ref()?.name.clone(),
        Kind::First(list) => list
            .values
            .iter()
            .filter_map(|value| label(def, value))
            .collect::<Vec<_>>()
            .join(", "),
        Kind::Multiply(op) | Kind::Divide(op) => {
            let sign = if matches!(kind, Kind::Multiply(_)) {
                "×"
            } else {
                "÷"
            };
            let left = operand(def, op.left.as_deref()?)?;
            let right = operand(def, op.right.as_deref()?)?;
            format!("{left} {sign} {right}")
        }
        Kind::Fixed(value) => Cell::from_request(value.clone(), "").ok()?.to_string(),
        Kind::Reduced(reduced) => {
            let amount = &reduced.amount.as_ref()?.name;
            if reduced.label.is_empty() {
                amount.clone()
            } else {
                format!("{amount} − {}", reduced.label)
            }
        }
        Kind::Share(share) => share.amount.as_ref()?.name.clone(),
        Kind::Today(_) | Kind::ThisRecord(_) | Kind::SourceRecord(_) => return None,
    })
}

/// A calculation inside of another one stands in brackets.
fn operand(def: &api::Connection, value: &api::Value) -> Option<String> {
    let text = label(def, value)?;
    Some(match &value.kind {
        Some(Kind::Multiply(_) | Kind::Divide(_) | Kind::Reduced(_)) => format!("({text})"),
        _ => text,
    })
}

pub(crate) async fn read(
    tx: &mut Transaction<'_, Postgres>,
    person: &Person<'_>,
    profile: &str,
    schema: i64,
    links: &[Link],
    rows: Option<&OpenRows>,
    manager: bool,
) -> Result<Vec<MappedTable>, Status> {
    let mut links: Vec<_> = links.iter().filter(|link| link.year == profile).collect();
    let tables = links.iter().map(|link| link.table).collect::<Vec<_>>();
    let readable = readable_table_definitions(&mut **tx, person.role, &tables).await?;
    links.retain(|link| readable.contains(&link.table));
    let mut year = Year::load(tx, schema, &links).await?;
    let mut names = BTreeSet::new();
    let mut visible = Vec::new();
    for link in links {
        if let Some((index, _)) = year.location(link) {
            let def = &mut year.definitions[index];
            if !hidden_tables(tx, person.role, manager, def)
                .await?
                .is_empty()
            {
                continue;
            }
            names.insert(def.name.clone());
        }
        visible.push(link);
    }
    let examples = match rows {
        Some(rows) => Examples::read(tx, person, profile, rows, &names).await,
        None => Examples::default(),
    };
    visible
        .into_iter()
        .map(|link| year.describe(link, &examples))
        .collect()
}
