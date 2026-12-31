//! What a checklist of another module asks about one source record: what to call
//! the records that link it, and what the form of a new one starts with. Only a
//! connection that takes the record fills a form. Nothing is written here.

use super::data::Store;
use super::plan::{Plan, Purpose};
use super::sources::Scope;
use super::*;
use crate::catalog::shared::link_paths;
use crate::column_types::iban::plain_iban;
use crate::error::database;
use crate::tables_data::grpc::UserTablePreferences;
use api::value::Kind;
use sqlx::PgConnection;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

/// Who asks.
pub(crate) struct Person<'a> {
    pub role: &'a str,
    pub preferences: &'a UserTablePreferences,
}

impl Person<'_> {
    pub(super) fn store<'s>(&'s self, db: &'s mut PgConnection) -> Result<Store<'s>> {
        let mut store = Store::new(db, self.role);
        let now = jiff::Timestamp::now().in_tz(&self.preferences.timezone);
        store.today = now.map_err(crate::error::internal)?.date();
        Ok(store)
    }
}

/// One source record and its rows that nobody linked or marked yet, by table
/// and row.
pub(crate) struct OpenRows {
    pub source: (i64, i64),
    pub open: BTreeSet<(i64, i64)>,
    /// Bank accounts nobody confirmed, without spaces and in capitals. No form
    /// starts with one.
    pub unconfirmed: BTreeSet<String>,
}

/// Values of a new record by the name of its columns.
type Values = BTreeMap<String, String>;

/// These values for each open row and each link column a connection fills.
pub(crate) type Prefills = BTreeMap<(i64, i64), BTreeMap<i64, Values>>;

/// What the connections of the year that take this record know about its open
/// rows. One that is off, unfinished, not readable for this person or meant for
/// other documents fills nothing. Everything else works without it.
pub(crate) async fn prefills(
    db: &mut PgConnection,
    person: &Person<'_>,
    profile: &str,
    rows: &OpenRows,
) -> Result<Prefills> {
    let names: Vec<String> = sqlx::query_scalar(
        r#"SELECT c.name FROM table_connections c JOIN schemas s ON s.id = c.schema_id
           WHERE s.name = $1 AND c.source_id = $2 AND NOT c.definition @> '{"follow":true}' ORDER BY c.id"#,
    )
    .bind(profile)
    .bind(rows.source.0)
    .fetch_all(&mut *db)
    .await
    .map_err(database)?;
    let mut store = person.store(db)?;
    let mut prefills = Prefills::new();
    for name in names {
        let known = match known(&mut store, profile, &name, rows).await {
            Ok(known) => known,
            Err(error) => {
                doubtful(error)?;
                continue;
            }
        };
        for (row, back, values) in known {
            match prefills.entry(row).or_default().entry(back) {
                Entry::Vacant(entry) => {
                    entry.insert(values);
                }
                // What two connections tell in two ways only the person can choose.
                Entry::Occupied(mut entry) => {
                    let told = entry.get_mut();
                    told.retain(|name, value| values.get(name).is_some_and(|other| other == value));
                }
            }
        }
    }
    Ok(prefills)
}

/// What this connection writes into a new record for each open row, by the link
/// column. The review of the same connection says it, so both show the same.
async fn known(
    store: &mut Store<'_>,
    profile: &str,
    name: &str,
    rows: &OpenRows,
) -> Result<Vec<((i64, i64), i64, Values)>> {
    let scope = Scope::review(store, profile, name).await?;
    // Refuses a record that does not meet the conditions of the connection.
    let root = scope.root(store, rows.source.1, false).await?;
    let doc = scope.document(store, &root, false, None).await?;
    let mut request = api::ReviewRequest {
        source: root.id,
        ..Default::default()
    };
    let mut asked = BTreeMap::new();
    let groups = scope.definition.groups.iter();
    for group in groups.filter(|group| group.each_of.is_none()) {
        let mut targets = group.targets.iter();
        let main = targets.find(|target| target.key == group.main && target.can_create);
        let (Some(back), Some(main)) = (&group.link_back, main) else {
            continue;
        };
        for source in doc.source_path(&root, group).rows {
            let row = (source.table, source.id);
            if !rows.open.contains(&row) {
                continue;
            }
            request.answers.push(api::Answer {
                group: group.key.clone(),
                source_row: source.id,
                choice: api::Choice::Create.into(),
                ..Default::default()
            });
            asked.insert((group.key.as_str(), source.id), (row, back.id, main));
        }
    }
    if asked.is_empty() {
        return Ok(Vec::new());
    }
    let plan = Plan::compute(store, &scope, &request, Purpose::Preview).await?;
    let mut known = Vec::new();
    for shown in &plan.review.rows {
        if let Some((row, back, main)) = asked.get(&(shown.group.as_str(), shown.source_row)) {
            known.push((*row, *back, values(main, shown, &rows.unconfirmed)));
        }
    }
    Ok(known)
}

/// Only what the connection reads. A suggested number is not, and neither is a
/// row that does not exist yet or an account nobody confirmed.
fn values(main: &api::Target, shown: &api::ReviewRow, unconfirmed: &BTreeSet<String>) -> Values {
    let numbered = |id: i64| {
        main.pairs.iter().any(|pair| {
            pair.column.as_ref().is_some_and(|column| column.id == id)
                && matches!(pair.value.as_ref().and_then(|value| value.kind.as_ref()),
                    Some(Kind::Ask(ask)) if ask.suggest_next)
        })
    };
    let withheld = |value: &Cell| matches!(value, Cell::Text(text) if unconfirmed.contains(&plain_iban(text)));
    let known = |cell: &api::Cell| {
        let column = cell.column.as_ref()?;
        let value = Cell::from_request(cell.after.clone()?, &column.name).ok()?;
        let told = !value.is_empty() && !numbered(column.id) && !withheld(&value);
        told.then(|| (column.name.clone(), value.to_string()))
    };
    let mut targets = shown.targets.iter();
    let target = targets.find(|target| target.key == main.key && target.row == 0);
    target.into_iter().flat_map(|target| &target.cells).filter_map(known).collect()
}

/// What to call these records in one word, by table and row. A record without
/// a name, or in a table the person may not read, is not in it.
pub(crate) async fn labels(
    db: &mut PgConnection,
    role: &str,
    records: &BTreeMap<i64, BTreeSet<i64>>,
) -> Result<BTreeMap<(i64, i64), String>> {
    let mut store = Store::new(db, role);
    let mut labels = BTreeMap::new();
    for (&table, ids) in records {
        let names = store.names(table, ids, link_paths::MAX_DEPTH).await?;
        labels.extend(names.into_iter().map(|(id, name)| ((table, id), name)));
    }
    Ok(labels)
}
