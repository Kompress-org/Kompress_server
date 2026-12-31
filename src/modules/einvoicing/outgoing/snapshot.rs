//! Issue captures the invoice independently of its layouts. Rendering a new
//! layout has no connection to the database.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::{Code, Status};

use crate::auth::rbac;
use crate::documents::autogenerate::frozen;
use crate::modules::xml::{self, service::{Element, Record, Template, Value}};

type Row = BTreeMap<String, String>;
type Rows = BTreeMap<i64, BTreeMap<i64, Row>>;
type Ids = BTreeSet<i64>;
type Guards = BTreeSet<(i64, Option<i64>)>;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Snapshot {
    pub(super) tables: Rows,
    currencies: Rows,
    // XML defaults are presentation values. Keep them separate so supplying
    // an attribute default cannot create a missing quantity in the XML.
    defaults: Rows,
    revisions: BTreeMap<i64, BTreeMap<i64, i64>>,
    // Looking up a parent and finding no rows is different from never
    // reading that collection. A table can also occur under several links.
    children: BTreeMap<i64, BTreeMap<String, Collection>>,
    missing_links: BTreeMap<i64, Ids>,
    parties: Vec<Party>,
}

#[derive(Serialize, Deserialize)]
struct Collection {
    parent_table: i64,
    rows: BTreeMap<i64, Vec<i64>>,
}

#[derive(Serialize, Deserialize)]
struct Party {
    owner: (i64, i64),
    link: String,
    table: i64,
    // Address-book field -> invoice field. A copied value may have an
    // invoice-specific override, even when both parties use the same row.
    projected: BTreeMap<String, String>,
}

fn unavailable() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-outgoing-frozen-field")
}

/// The physical fields each scope actually exports, including its link
/// keys. Only these fields are needed from rows outside the invoice.
#[derive(Default)]
struct Fields<'a> {
    values: BTreeSet<&'a str>,
    linked: BTreeMap<&'a str, BTreeSet<&'a str>>,
    defaults: Vec<(&'a str, &'a str, Option<&'a str>)>,
}

fn fields(template: &Template) -> Vec<Fields<'_>> {
    fn visit<'a>(node: &'a Element, scope: usize, template: &'a Template, fields: &mut [Fields<'a>]) {
        let scope = match node.repeat {
            Some(repeat) if repeat.exports => repeat.scope,
            Some(_) => return,
            None if node.parent_value => template.scopes[scope].parent.expect("parent field in a repeat"),
            None => scope,
        };
        let text_column = match node.text.export.as_ref() {
            Some(Value::Column { physical, .. }) => Some(physical.as_str()),
            _ => None,
        };
        let slots = std::iter::once((&node.text, None))
            .chain(node.attributes.iter().map(|attribute| (&attribute.slot, text_column)));
        for (slot, needs_text) in slots {
            let Some(value) = slot.export.as_ref() else { continue };
            match value {
                Value::Column { physical, default } => {
                    fields[scope].values.insert(physical);
                    if let Some(default) = default {
                        fields[scope].defaults.push((physical, default, needs_text));
                    }
                }
                Value::Linked { via, physical, .. } => {
                    fields[scope].linked.entry(via).or_default().insert(physical);
                }
                Value::Constant(_) => {}
            }
        }
        for child in &node.children {
            visit(child, scope, template, fields);
        }
    }

    let mut fields = template.scopes.iter().map(|scope| {
        let mut fields = Fields::default();
        for (via, _) in &scope.linked {
            fields.values.insert(via.as_str());
            fields.linked.entry(via.as_str()).or_default();
        }
        fields.values.extend(scope.link.as_deref());
        fields
    }).collect::<Vec<_>>();
    visit(&template.root, 0, template, &mut fields);
    fields
}

/// A link to an address book whose row takes its DIČ from the company
/// directory, with the invoice columns that show that row.
#[derive(sqlx::FromRow)]
struct PartySource {
    link: String,
    table_id: i64,
    tax_number: String,
    bank: Option<String>,
    inputs: Vec<String>,
    outputs: Vec<String>,
}

/// The two bundled address books also carry the party's original DIČ and
/// a seller's bank name, which a later text layout can request separately.
async fn party_sources(tx: &mut PgConnection, table: i64) -> Result<Vec<PartySource>, Status> {
    sqlx::query_as(
        "SELECT DISTINCT ON (link.id) link.physical_name AS link,
                linked.linked_table_id AS table_id, number.physical_name AS tax_number,
                bank.physical_name AS bank,
                array_agg(input.physical_name ORDER BY output.id) AS inputs,
                array_agg(output.physical_name ORDER BY output.id) AS outputs
         FROM table_definition_columns output
         JOIN table_definition_link_projections shown ON shown.output_column_id = output.id
         JOIN table_definition_columns input ON input.id = shown.source_column_id
         JOIN table_definition_columns link ON link.id = shown.link_column_id
         JOIN table_definition_links linked ON linked.column_id = link.id
         JOIN table_definition_columns number ON number.table_definition_id = linked.linked_table_id
         JOIN table_definition_link_projections origin ON origin.output_column_id = number.id
         JOIN table_definition_columns source ON source.id = origin.source_column_id AND source.display_name = 'tax_id'
         JOIN table_definitions directory ON directory.id = source.table_definition_id
              AND directory.canonical_table_name = $2
         LEFT JOIN table_definition_columns bank ON bank.table_definition_id = linked.linked_table_id
              AND link.display_name = 'Seller' AND bank.display_name = 'Banka'
         WHERE output.table_definition_id = $1
         GROUP BY link.id, linked.linked_table_id, number.id, bank.id
         ORDER BY link.id, number.id",
    ).bind(table).bind(common::company_registry::DIRECTORY_TABLE)
        .fetch_all(tx).await.map_err(crate::error::internal)
}

struct Capture<'a> {
    tx: &'a mut PgConnection,
    role: &'a str,
    data: Snapshot,
}

impl Capture<'_> {
    async fn read(
        &mut self, table: i64, column: &str, keys: &[i64], columns: Option<&BTreeSet<&str>>,
    ) -> Result<Vec<(i64, i64)>, Status> {
        if !self.data.tables.contains_key(&table) {
            rbac::authorize_catalogue_read_on(self.tx, self.role, table).await?;
        }
        let rows = xml::source_rows(self.tx, table, column, keys, columns).await?;
        let stored = self.data.tables.entry(table).or_default();
        let mut matches = Vec::with_capacity(rows.len());
        for row in rows {
            if let Some(revision) = row.revision {
                self.data.revisions.entry(table).or_default().insert(row.id, revision);
            }
            if !row.currencies.is_empty() {
                self.data.currencies.entry(table).or_default().entry(row.id).or_default().extend(row.currencies);
            }
            stored.entry(row.id).or_default().extend(row.values);
            matches.push((row.key, row.id));
        }
        Ok(matches)
    }

    async fn children(
        &mut self, parent: i64, keys: &Ids, table: i64, link: &str, columns: Option<&BTreeSet<&str>>,
    ) -> Result<Ids, Status> {
        let mut ids = Ids::new();
        let mut needed = Vec::new();
        let saved = self.data.children.get(&table).and_then(|links| links.get(link));
        for &key in keys {
            if let Some(rows) = saved.and_then(|collection| collection.rows.get(&key))
                && columns.is_none_or(|fields| rows.iter().all(|id| {
                    fields.iter().all(|field| self.data.tables[&table][id].contains_key(*field))
                }))
            {
                ids.extend(rows);
            } else {
                needed.push(key);
            }
        }
        let rows = self.read(table, link, &needed, columns).await?;
        let collection = self.data.children.entry(table).or_default().entry(link.to_owned())
            .or_insert_with(|| Collection { parent_table: parent, rows: BTreeMap::new() });
        for key in needed {
            collection.rows.insert(key, Vec::new());
        }
        for (key, id) in rows {
            collection.rows.get_mut(&key).expect("requested parent").push(id);
            ids.insert(id);
        }
        Ok(ids)
    }

    async fn linked(&mut self, table: i64, ids: &Ids, columns: &BTreeSet<&str>) -> Result<(), Status> {
        let needed = ids.iter().copied().filter(|id| {
            self.data.tables.get(&table).and_then(|rows| rows.get(id))
                .is_none_or(|row| columns.iter().any(|column| !row.contains_key(*column)))
        }).collect::<Vec<_>>();
        self.read(table, "id", &needed, Some(columns)).await?;
        for id in needed {
            if !self.data.tables[&table].contains_key(&id) {
                self.data.missing_links.entry(table).or_default().insert(id);
            }
        }
        Ok(())
    }

    async fn owned(&mut self, table: i64, record: i64) -> Result<(), Status> {
        if self.read(table, "id", &[record], None).await?.is_empty() {
            return Err(crate::i18n::status(Code::NotFound, "server-60de363f3674"));
        }
        // Ownership is acyclic and has one parent per table. Follow only
        // owner links in this schema, never all references to the invoice.
        let edges = sqlx::query_as::<_, (i64, i64, String)>(
            "SELECT link.linked_table_id, child.id, col.physical_name
             FROM table_definitions child
             JOIN table_definition_columns col ON col.table_definition_id = child.id
                  AND col.physical_name = child.lifecycle_policy->>'owner_link_column'
             JOIN table_definition_links link ON link.column_id = col.id AND link.source_table_id = child.id
             WHERE child.schema_id = (SELECT schema_id FROM table_definitions WHERE id = $1)
               AND NOT child.deleted AND col.child_link_column_id IS NULL
             ORDER BY child.id",
        ).bind(table).fetch_all(&mut *self.tx).await.map_err(crate::error::database)?;
        let mut stack = vec![(table, Ids::from([record]))];
        while let Some((parent, keys)) = stack.pop() {
            for (_, child, link) in edges.iter().filter(|(owner, ..)| *owner == parent) {
                let ids = self.children(parent, &keys, *child, link, None).await?;
                stack.push((*child, ids));
            }
        }
        Ok(())
    }

    async fn parties(&mut self, table: i64, record: i64) -> Result<(), Status> {
        for source in party_sources(self.tx, table).await? {
            let Some(id) = self.data.tables[&table][&record].get(&source.link)
                .and_then(|value| value.parse::<i64>().ok()) else { continue };
            let projected = source.inputs.into_iter().zip(source.outputs).collect::<BTreeMap<_, _>>();
            let fields = std::iter::once(source.tax_number.as_str()).chain(source.bank.as_deref())
                .filter(|column| !projected.contains_key(*column)).collect();
            // Without the right to read the address book, only the
            // invoice's own fields are kept.
            if let Err(error) = self.linked(source.table_id, &Ids::from([id]), &fields).await {
                if error.code() == Code::PermissionDenied { continue; }
                return Err(error);
            }
            self.data.parties.push(Party {
                owner: (table, record), link: source.link, table: source.table_id, projected,
            });
        }
        Ok(())
    }

    /// The plan can explicitly reference a non-owned collection or linked
    /// value. Capture only that route from the rows in this scope. Owned
    /// lists and columns already present in the invoice are reused.
    async fn document(&mut self, plan: &frozen::Template, record: i64) -> Result<(), Status> {
        let mut scopes = BTreeMap::<String, Ids>::new();
        for (path, scope) in &plan.scopes {
            let ids = if let Some(link) = &scope.link {
                let columns = scope.fields.iter().map(|field| field.column.as_str())
                    .chain(std::iter::once(link.as_str())).collect();
                let parent = &plan.scopes[&scope.parent];
                self.children(parent.table, &scopes[&scope.parent], scope.table, link, Some(&columns)).await?
            } else {
                Ids::from([record])
            };
            for field in scope.fields.iter().filter(|field| !field.source.is_empty()) {
                let mut table = scope.table;
                let mut via = &field.column;
                let mut parents = ids.clone();
                for (target, column) in &field.source {
                    let next = parents.iter().filter_map(|id| {
                        self.data.tables[&table].get(id)?.get(via)?.parse::<i64>().ok()
                    }).collect::<Ids>();
                    let fields = self.data.linked_fields(table, &parents, via, *target, [column.as_str()]);
                    self.linked(*target, &next, &fields).await?;
                    table = *target;
                    via = column;
                    parents = next;
                }
            }
            scopes.insert(path.clone(), ids);
        }
        Ok(())
    }

    async fn export(&mut self, template: &Template, record: i64) -> Result<(), Status> {
        let fields = fields(template);
        let mut scopes = vec![Ids::new(); template.scopes.len()];
        scopes[0].insert(record);
        // The compiler places parents before their repeats. A scope uses
        // only its own rows, even when other scopes read the same table.
        for (index, scope) in template.scopes.iter().enumerate() {
            if !scope.direction.exports() { continue; }
            if let Some(parent) = scope.parent {
                let parent_scope = &template.scopes[parent];
                let parent_table = parent_scope.table_id;
                let via_keys;
                let (owner, keys) = if let Some(via) = &scope.via {
                    let (_, target) = parent_scope.linked.iter().find(|(link, _)| link == via).ok_or_else(unavailable)?;
                    via_keys = scopes[parent].iter().filter_map(|id| {
                        self.data.tables[&parent_table][id].get(via)?.parse::<i64>().ok()
                    }).filter(|id| self.data.tables[&target.id].contains_key(id)).collect();
                    (target.id, &via_keys)
                } else {
                    (parent_table, &scopes[parent])
                };
                let link = scope.link.as_deref().ok_or_else(unavailable)?;
                scopes[index] = self.children(owner, keys, scope.table_id, link, Some(&fields[index].values)).await?;
            }
            for (via, target) in &scope.linked {
                let ids = scopes[index].iter().filter_map(|id| {
                    self.data.tables[&scope.table_id][id].get(via)?.parse::<i64>().ok()
                }).collect();
                let columns = self.data.linked_fields(scope.table_id, &scopes[index], via, target.id,
                    fields[index].linked[via.as_str()].iter().copied());
                self.linked(target.id, &ids, &columns).await?;
            }
        }
        Ok(())
    }
}

pub(super) async fn capture(
    tx: &mut Transaction<'_, Postgres>, role: &str, table: i64, record: i64,
) -> Result<Snapshot, Status> {
    let mut capture = Capture { tx, role, data: Snapshot::default() };
    capture.owned(table, record).await?;
    Ok(capture.data)
}

fn select(row: &Row, columns: &BTreeSet<&str>) -> Result<HashMap<String, String>, Status> {
    columns.iter().map(|&column| {
        Ok((column.to_owned(), row.get(column).ok_or_else(unavailable)?.clone()))
    }).collect()
}

impl frozen::Rows for Snapshot {
    fn value(&self, mut table: i64, mut id: i64, field: &frozen::Binding) -> Result<serde_json::Value, Status> {
        let mut via = &field.column;
        let mut value = self.tables.get(&table).and_then(|rows| rows.get(&id))
            .and_then(|row| row.get(via)).ok_or_else(unavailable)?.as_str();
        for (target, column) in &field.source {
            if value.is_empty() { return Ok(serde_json::Value::Null); }
            let linked = value.parse::<i64>().map_err(|_| unavailable())?;
            value = self.linked_value((table, id), via, (*target, linked), column)?;
            table = *target;
            id = linked;
            via = column;
        }
        if value.is_empty() && field.source.is_empty() {
            value = self.defaults.get(&table).and_then(|rows| rows.get(&id))
                .and_then(|row| row.get(via)).map_or(value, String::as_str);
        }
        if let Some(currency) = self.currencies.get(&table).and_then(|rows| rows.get(&id)).and_then(|row| row.get(via)) {
            if value.is_empty() { return Ok(serde_json::Value::Null); }
            let money = common::iso_money::money_from_strings(currency, value).map_err(|_| unavailable())?;
            return Ok(common::iso_money::serde::to_value(&money));
        }
        Ok(serde_json::Value::String(value.to_owned()))
    }

    fn children(&self, parent: i64, id: i64, table: i64, link: &str) -> Result<&[i64], Status> {
        self.members(parent, id, table, link)
    }
}

impl Snapshot {
    pub(super) async fn with_layouts(
        self, tx: &mut Transaction<'_, Postgres>, role: &str, table: i64, record: i64,
        mapping: Option<&Template>, print: Option<&frozen::Template>,
    ) -> Result<Self, Status> {
        let mut capture = Capture { tx, role, data: self };
        capture.parties(table, record).await?;
        if let Some(mapping) = mapping {
            if mapping.scopes[0].table_id != table { return Err(unavailable()); }
            capture.export(mapping, record).await?;
        }
        if let Some(plan) = print {
            capture.document(plan, record).await?;
        }
        Ok(capture.data)
    }

    fn projection(&self, owner: (i64, i64), via: &str, table: i64, column: &str) -> Option<&String> {
        self.parties.iter().find(|party| {
            party.owner == owner && party.link == via && party.table == table
        })?.projected.get(column)
    }

    fn linked_fields<'a>(
        &self, table: i64, ids: &Ids, via: &str, target: i64, columns: impl IntoIterator<Item = &'a str>,
    ) -> BTreeSet<&'a str> {
        columns.into_iter().filter(|column| ids.iter().any(|&id| {
            self.projection((table, id), via, target, column).is_none()
        })).collect()
    }

    fn linked_value(
        &self, owner: (i64, i64), via: &str, target: (i64, i64), column: &str,
    ) -> Result<&str, Status> {
        let ((table, id), key) = match self.projection(owner, via, target.0, column) {
            Some(projected) => (owner, projected.as_str()),
            None => (target, column),
        };
        self.tables.get(&table).and_then(|rows| rows.get(&id))
            .and_then(|row| row.get(key)).map(String::as_str).ok_or_else(unavailable)
    }

    fn members(&self, parent: i64, id: i64, table: i64, link: &str) -> Result<&[i64], Status> {
        self.children.get(&table).and_then(|links| links.get(link))
            .filter(|collection| collection.parent_table == parent)
            .and_then(|collection| collection.rows.get(&id)).map(Vec::as_slice).ok_or_else(unavailable)
    }

    fn record(
        &self, template: &Template, fields: &[Fields<'_>], scope: usize, id: i64, guards: &mut Guards,
        defaults: &mut Rows,
    ) -> Result<Record, Status> {
        let source = &template.scopes[scope];
        let row = self.tables.get(&source.table_id).and_then(|rows| rows.get(&id)).ok_or_else(unavailable)?;
        let mut record = Record { values: select(row, &fields[scope].values)?, ..Default::default() };
        // Resolve defaults for the same rows the selected XML layout uses.
        // A unit attribute is meaningful only on a quantity that was supplied.
        for &(column, default, needs_text) in &fields[scope].defaults {
            if row[column].is_empty() && needs_text.is_none_or(|text| !row[text].is_empty()) {
                defaults.entry(source.table_id).or_default().entry(id).or_default()
                    .insert(column.to_owned(), default.to_owned());
            }
        }
        for (via, target) in &source.linked {
            let key = &record.values[via];
            if key.is_empty() { continue; }
            let linked = key.parse::<i64>().map_err(|_| unavailable())?;
            if self.tables.get(&target.id).is_some_and(|rows| rows.contains_key(&linked)) {
                let mut values = HashMap::new();
                for &column in &fields[scope].linked[via.as_str()] {
                    let value = self.linked_value((source.table_id, id), via, (target.id, linked), column)?;
                    values.insert(column.to_owned(), value.to_owned());
                }
                record.linked.insert(via.clone(), values);
            } else if !self.missing_links.get(&target.id).is_some_and(|ids| ids.contains(&linked)) {
                return Err(unavailable());
            }
        }
        for (index, child) in template.scopes.iter().enumerate() {
            if child.parent != Some(scope) || !child.direction.exports() { continue; }
            let (owner, key) = if let Some(via) = &child.via {
                let (_, target) = source.linked.iter().find(|(link, _)| link == via).ok_or_else(unavailable)?;
                let key = record.linked.get(via).and_then(|_| record.values[via].parse::<i64>().ok());
                guards.insert((target.id, key));
                let Some(key) = key else { continue };
                (target.id, key)
            } else {
                (source.table_id, id)
            };
            let link = child.link.as_deref().ok_or_else(unavailable)?;
            let ids = self.members(owner, key, child.table_id, link)?;
            let mut rows = Vec::with_capacity(ids.len());
            for &id in ids {
                rows.push(self.record(template, fields, index, id, guards, defaults)?);
            }
            record.children.insert(index, rows);
        }
        Ok(record)
    }
}

pub(super) fn tree(
    data: &mut Snapshot, table: i64, record: i64, mapping: &Template,
) -> Result<(Record, Guards), Status> {
    if mapping.scopes[0].table_id != table { return Err(unavailable()); }
    let mut guards = Guards::new();
    let mut defaults = Rows::new();
    let root = data.record(mapping, &fields(mapping), 0, record, &mut guards, &mut defaults)?;
    // At issue these choices become part of the archive. When both files
    // are derived later, they share the new layout's defaults in memory.
    data.defaults = defaults;
    Ok((root, guards))
}

#[cfg(test)]
fn render(
    data: &mut Snapshot, table: i64, record: i64, mapping: &Template,
) -> Result<(String, Guards), Status> {
    let (root, guards) = tree(data, table, record, mapping)?;
    Ok((xml::service::render(mapping, &root)?, guards))
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::proto::kompress::xml::{XmlMapping, XmlMappingNode as Node};
    use crate::db::DatabaseContext;
    use crate::modules::xml::{service, tests::database::{PROFILE, create_table, insert, setup}};
    use crate::table_definition::lifecycle_policy::{TableLifecyclePolicy, set_table_lifecycle_policy};

    async fn capture(
        tx: &mut Transaction<'_, Postgres>, role: &str, table: i64, record: i64, mapping: Option<&Template>,
    ) -> Result<Snapshot, Status> {
        super::capture(tx, role, table, record).await?
            .with_layouts(tx, role, table, record, mapping, None).await
    }

    fn field(path: &str, column: &str) -> Node {
        Node { path: path.into(), column: column.into(), ..Default::default() }
    }

    async fn template(db: &DatabaseContext, nodes: Vec<Node>) -> Template {
        service::put_mapping(db, XmlMapping {
            profile_name: PROFILE.into(), table_name: "invoices".into(), name: "Layout".into(),
            root_element: "Invoice".into(), nodes, ..Default::default()
        }).await.unwrap();
        service::template(db, PROFILE, "Layout").await.unwrap()
    }

    async fn allow_read(pool: &sqlx::PgPool) {
        if rbac::init_rbac(pool).await.is_err() {
            rbac::reload(pool).await.unwrap();
        }
    }

    #[test]
    fn text_repeats_use_exactly_the_captured_parent_link_and_order() {
        let mut data = Snapshot::default();
        data.children.entry(7).or_default().insert("invoice".into(), Collection {
            parent_table: 3,
            rows: BTreeMap::from([(1, vec![28, 12]), (2, Vec::new())]),
        });
        let rows = |owner, id, link: &str| frozen::Rows::children(&data, owner, id, 7, link);
        assert_eq!(rows(3, 1, "invoice").unwrap(), &[28, 12]);
        assert!(rows(3, 2, "invoice").unwrap().is_empty());
        for missing in [rows(3, 3, "invoice"), rows(3, 1, "other"), rows(4, 1, "invoice")] {
            assert_eq!(missing.unwrap_err().code(), Code::FailedPrecondition);
        }
    }

    #[test]
    fn direct_and_linked_party_bindings_use_the_same_invoice_override() {
        let mut data = Snapshot::default();
        data.tables.entry(1).or_default().insert(8, Row::from([
            ("seller_name".into(), "Supplier on the invoice".into()),
            ("buyer_name".into(), "Customer on the invoice".into()),
        ]));
        data.tables.entry(2).or_default().insert(9, Row::from([("bank".into(), "Bank A".into())]));
        for link in ["seller", "buyer"] {
            data.parties.push(Party {
                owner: (1, 8), link: link.into(), table: 2,
                projected: BTreeMap::from([("name".into(), format!("{link}_name"))]),
            });
            assert_eq!(data.linked_value((1, 8), link, (2, 9), "name").unwrap(),
                data.tables[&1][&8][&format!("{link}_name")]);
        }
        assert_eq!(data.linked_value((1, 8), "seller", (2, 9), "bank").unwrap(), "Bank A");
        assert!(data.linked_value((1, 8), "seller", (2, 9), "private").is_err());
    }

    #[sqlx::test(migrations = false)]
    #[serial_test::serial]
    async fn issue_without_mapping_keeps_the_owned_tree_for_later_xml(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml"]).await;
        create_table(&db, "invoices", &[("Number", "text"), ("Total", "money"), ("Note", "text")]).await;
        create_table(&db, "items", &[("Invoice", "link(invoices)"), ("Name", "text")]).await;
        create_table(&db, "serials", &[("Item", "link(items)"), ("Code", "text")]).await;
        for (table, owner) in [("items", "Invoice"), ("serials", "Item")] {
            let revision = sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE table_name = $1")
                .bind(table).fetch_one(&pool).await.unwrap();
            set_table_lifecycle_policy(&db, PROFILE, table, TableLifecyclePolicy {
                owner_link_column: Some(owner.into()), ..Default::default()
            }, revision).await.unwrap();
        }
        let table = crate::catalog::shared::table_resolution::resolve_visible_table(&db, PROFILE, "invoices")
            .await.unwrap().table_definition_id;
        let id = insert(&db, "invoices", &[("Number", "F1"), ("Total", "14.5")]).await;
        let other = insert(&db, "invoices", &[("Number", "F2")]).await;
        let item = insert(&db, "items", &[("Invoice", &id.to_string()), ("Name", "Z")]).await;
        insert(&db, "items", &[("Invoice", &other.to_string()), ("Name", "Private")]).await;
        let last = insert(&db, "items", &[("Invoice", &id.to_string()), ("Name", "A")]).await;
        insert(&db, "serials", &[("Item", &item.to_string()), ("Code", "SN1")]).await;

        allow_read(&pool).await;
        let mut tx = db.begin().await.unwrap();
        sqlx::query("SET TRANSACTION READ ONLY").execute(&mut *tx).await.unwrap();
        let captured = capture(&mut tx, rbac::SUPERADMIN, table, id, None).await.unwrap();
        let bytes = serde_json::to_vec(&captured).unwrap();
        let again = capture(&mut tx, rbac::SUPERADMIN, table, id, None).await.unwrap();
        assert_eq!(bytes, serde_json::to_vec(&again).unwrap());
        tx.rollback().await.unwrap();
        let mut saved: Snapshot = serde_json::from_slice(&bytes).unwrap();
        assert!(saved.revisions[&table][&id] > 0);
        assert_eq!(saved.tables.values().map(BTreeMap::len).sum::<usize>(), 4);

        let layout = template(&db, vec![
            field("Total", "Total"),
            Node { value: "No note".into(), ..field("Note", "Note") },
            Node { repeat_table: "items".into(), ..field("Line", "Invoice") },
            field("parent::Line/Reference", "Number"),
            field("Line/Name", "Name"),
            Node { repeat_table: "serials".into(), ..field("Line/Serial", "Item") },
            field("Line/Serial/Code", "Code"),
        ]).await;
        let original = service::export(&db, PROFILE, &layout, id).await.unwrap();
        assert!(original.contains("<Total>14.50</Total>") && original.contains("<Note>No note</Note>"));
        assert!(original.contains("<Reference>F1</Reference>") && original.contains("<Code>SN1</Code>"));
        assert!(original.find("<Name>Z</Name>").unwrap() < original.find("<Name>A</Name>").unwrap());
        insert(&db, "serials", &[("Item", &last.to_string()), ("Code", "Late")]).await;
        assert_ne!(service::export(&db, PROFILE, &layout, id).await.unwrap(), original);
        assert_eq!(render(&mut saved, table, id, &layout).unwrap(), (original, Guards::new()));
        assert!(saved.defaults[&table][&id].values().any(|value| value == "No note"));

        // The last item had an empty group. Without that lookup even an
        // otherwise present serials table cannot prove the group was empty.
        let serials = &layout.scopes[2];
        let link = serials.link.as_ref().unwrap();
        let group = saved.children.get_mut(&serials.table_id).unwrap().get_mut(link).unwrap();
        assert!(group.rows.remove(&last).unwrap().is_empty());
        assert_eq!(render(&mut saved, table, id, &layout).unwrap_err().code(), Code::FailedPrecondition);
    }

    #[sqlx::test(migrations = false)]
    #[serial_test::serial]
    async fn linked_repeats_keep_original_guards_and_reject_uncaptured_fields(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml"]).await;
        create_table(&db, "originals", &[("Number", "text"), ("Private", "text")]).await;
        create_table(&db, "invoices", &[("Original", "link(originals)"), ("Note", "text")]).await;
        create_table(&db, "items", &[("Original", "link(originals)"), ("Name", "text")]).await;
        let original = insert(&db, "originals", &[("Number", "F1"), ("Private", "Hidden")]).await;
        let id = insert(&db, "invoices", &[("Original", &original.to_string())]).await;
        let blank = insert(&db, "invoices", &[("Note", "Empty link")]).await;
        insert(&db, "items", &[("Original", &original.to_string()), ("Name", "Consulting")]).await;
        let mut nodes = vec![
            Node { via_column: "Original".into(), ..field("Ref", "Number") },
            Node { via_column: "Original".into(), repeat_table: "items".into(), ..field("Line", "Original") },
            field("Line/Name", "Name"),
        ];
        let layout = template(&db, nodes.clone()).await;
        let table = layout.scopes[0].table_id;
        let target = layout.scopes[0].linked[0].1.id;
        sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('header_reader', 'data', FALSE)")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('header_reader', $1, 'read')")
            .bind(rbac::table_object(PROFILE, "invoices")).execute(&pool).await.unwrap();
        allow_read(&pool).await;
        let mut tx = db.begin().await.unwrap();
        let mut header = capture(&mut tx, "header_reader", table, id, None).await.unwrap();
        assert_eq!(header.tables.len(), 1);
        assert_eq!(render(&mut header, table, id, &layout).unwrap_err().code(), Code::FailedPrecondition);
        let denied = capture(&mut tx, "header_reader", table, id, Some(&layout)).await.err().unwrap();
        assert_eq!(denied.code(), Code::PermissionDenied);
        let mut saved = capture(&mut tx, rbac::SUPERADMIN, table, id, Some(&layout)).await.unwrap();
        let mut empty = capture(&mut tx, rbac::SUPERADMIN, table, blank, Some(&layout)).await.unwrap();
        tx.rollback().await.unwrap();
        assert_eq!(saved.tables[&target][&original].len(), 1);
        assert_eq!(render(&mut empty, table, blank, &layout).unwrap().1, Guards::from([(target, None)]));
        let xml = service::export(&db, PROFILE, &layout, id).await.unwrap();
        assert!(xml.contains("<Name>Consulting</Name>"));
        assert_eq!(render(&mut saved, table, id, &layout).unwrap(), (xml, Guards::from([(target, Some(original))])));

        nodes[0].path = "RevisedRef".into();
        let revised = template(&db, nodes.clone()).await;
        assert!(render(&mut saved, table, id, &revised).unwrap().0.contains("<RevisedRef>F1</RevisedRef>"));
        nodes[0].column = "Private".into();
        nodes[0].value = "Fallback".into();
        let missing = template(&db, nodes).await;
        assert_eq!(render(&mut saved, table, id, &missing).unwrap_err().code(), Code::FailedPrecondition);
    }

    #[sqlx::test(migrations = false)]
    #[serial_test::serial]
    async fn later_peppol_layout_uses_the_frozen_party_tax_number(pool: sqlx::PgPool) {
        use common::proto::kompress::{common::CellWrite, tables_data::PostTableDataRequest};
        use crate::catalog::shared::cell::Cell;
        use crate::modules::einvoicing::tests::database::build_preset;

        let (db, _) = setup(&pool, &[]).await;
        build_preset(&db).await;
        allow_read(&pool).await;
        let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
        let seller = crate::tables_data::post_table_data(&db, PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "einvoice_adresar".into(),
            data: HashMap::from([
                ("Stat".into(), CellWrite::manual(Cell::Text("SK".into()).to_proto())),
                ("DIC".into(), CellWrite::manual(Cell::Text("2020123456".into()).to_proto())),
                ("Banka".into(), Cell::Text("Bank A".into()).to_proto().into()),
                ("Ucet".into(), Cell::Text("Other account".into()).to_proto().into()),
                ("Currency code".into(), Cell::Text("EUR".into()).to_proto().into()),
            ]),
        }, &indexer).await.unwrap().inserted_id;
        let id = insert(&db, "einvoices", &[
            ("Number", "F1"), ("Type code", "380"), ("Seller", &seller.to_string()),
        ]).await;
        let layout = service::template(&db, PROFILE, "Peppol invoice").await.unwrap();
        let table = layout.scopes[0].table_id;
        let mut tx = db.begin().await.unwrap();
        let mut saved = capture(&mut tx, rbac::SUPERADMIN, table, id, None).await.unwrap();
        let with_xml = capture(&mut tx, rbac::SUPERADMIN, table, id, Some(&layout)).await.unwrap();
        assert_eq!(saved.tables, with_xml.tables);
        let source = party_sources(&mut tx, table).await.unwrap().into_iter()
            .find(|source| source.bank.is_some()).unwrap();
        let row = &saved.tables[&source.table_id][&seller];
        assert_eq!(row[&source.bank.unwrap()], "Bank A");
        assert_eq!(row[&source.tax_number], "2020123456");
        assert!(!row.values().any(|value| value == "Other account"));
        let header = &saved.tables[&table][&id];
        assert!(header.values().any(|value| value == "0245"));
        assert!(header.values().any(|value| value == "2020123456"));
        let schema = service::require_enabled(&mut tx, PROFILE).await.unwrap();
        let live = service::export_template_on(&mut tx, schema, &layout, id).await.unwrap();
        tx.rollback().await.unwrap();
        assert!(live.xml.contains(r#"<cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>"#));
        assert_eq!(render(&mut saved, table, id, &layout).unwrap().0, live.xml);
    }
}
