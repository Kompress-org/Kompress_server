//! What a checklist of another module asks about one source record: whether a
//! connection of the year takes it, what is certain about each open row, and to
//! write that. The rows go the same way as those a person allows.

use super::data::{Record, Store};
use super::plan::certain::{Place, Wanted, doubtful};
use super::plan::{Edit, Plan};
use super::sources::{Document, Scope};
use super::*;
use crate::catalog::shared::link_paths;
use crate::error::database;
use crate::tables_data::grpc::UserTablePreferences;
use crate::tables_data::operations::row_batch::RowBatch;
use crate::tables_data::retry::is_retryable_transaction_failure;
use sqlx::PgConnection;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use uuid::Uuid;

/// Who asks.
pub(crate) struct Person<'a> {
    pub role: &'a str,
    pub actor: Uuid,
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

/// Which way a document goes that no connection takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    /// As the documents the connections are for.
    Same,
    /// The other way round, such as a credit note.
    Reversed,
}

/// One source record and its rows that nobody linked or marked yet, by table
/// and row. The doubts name those a person has to do, with the reason.
pub(crate) struct OpenRows {
    pub source: (i64, i64),
    /// Every item, including those a person has already finished.
    pub all: BTreeSet<(i64, i64)>,
    pub open: BTreeSet<(i64, i64)>,
    pub doubts: BTreeMap<(i64, i64), String>,
    /// When no connection takes the record, those for others still say what
    /// belongs in a form. None: they say nothing about it.
    pub form: Option<Direction>,
    /// Rows with a count that is not one of single pieces. What is in a package
    /// only a person knows.
    pub packed: BTreeSet<(i64, i64)>,
    /// Of these, the ones in a measure such as a kilogram. Nothing is packed in
    /// one, so for new goods it counts as it is.
    pub measured: BTreeSet<(i64, i64)>,
    /// The columns of the source that hold a count or an amount.
    pub measures: BTreeMap<i64, Measure>,
    /// The columns with the unit of a count.
    pub units: BTreeSet<i64>,
    /// The column with the number of the document itself.
    pub number: Option<i64>,
    /// Bank accounts nobody confirmed, without spaces and in capitals. They stay
    /// out of every new record.
    pub unconfirmed: BTreeSet<String>,
}

/// A record without a link that may be the one a row would create.
pub(crate) struct MayBe {
    /// The column of the record that would link the row.
    pub column: i64,
    pub record: i64,
    /// Empty when it has none.
    pub name: String,
}

/// What is known about one open row.
#[derive(Default)]
pub(crate) struct Known {
    /// A connection creates it without asking.
    pub certain: bool,
    /// Why it waits for a person.
    pub doubt: Option<String>,
    /// The record this doubt is about.
    pub may_be: Option<MayBe>,
    /// What a person should know before it is created.
    pub notice: Option<String>,
    /// Values of a new record by the name of its columns, for each link column
    /// a connection fills.
    pub values: BTreeMap<i64, BTreeMap<String, String>>,
}

/// What tables refused, by connection. The next try goes without it.
#[derive(Clone, Default)]
pub(crate) struct Refusals {
    places: BTreeMap<String, BTreeMap<Place, String>>,
    /// Connections whose remembered choices can not be saved now.
    forget: BTreeSet<String>,
    /// The same reasons by table and row.
    pub rows: BTreeMap<(i64, i64), String>,
}

pub(crate) enum Created {
    /// The new records, also those a row was made with, such as the supplier.
    Records(Vec<api::Written>),
    /// A table refused one row. The transaction may not be committed.
    Refused(Refusals),
}

/// The table of an edit and the dates it writes there, by column.
#[derive(PartialEq)]
struct Dates {
    table: i64,
    written: BTreeMap<i64, Cell>,
}

impl Dates {
    fn of(edit: &Edit) -> Self {
        let written = edit.values.iter();
        Self {
            table: edit.table.id,
            written: written
                .filter(|(_, value)| matches!(value, Cell::Temporal(_)))
                .map(|(column, value)| (*column, value.clone()))
                .collect(),
        }
    }

    /// Why the table takes no row with this date: its period is closed. The
    /// refusal of a row does not say it, so the module that closes them is asked.
    async fn closed(&self, db: &mut PgConnection, schema: i64) -> Option<String> {
        // After a failed statement nothing can be asked, and then it was no period.
        let mut tx = sqlx::Acquire::begin(db).await.ok()?;
        let column = sqlx::query_scalar::<_, i64>(
            "SELECT col.id FROM table_definitions own JOIN table_definition_columns col ON col.table_definition_id = own.id
             WHERE own.id = $1 AND own.schema_id = $2 AND col.physical_name = own.lifecycle_policy ->> 'closed_period_date_column'",
        )
        .bind(self.table)
        .bind(schema)
        .fetch_optional(&mut *tx)
        .await
        .ok()??;
        // Without a date to ask about, the row keeps its own reason.
        let Some(Cell::Temporal(date)) = self.written.get(&column) else {
            return None;
        };
        let dates = BTreeSet::from([Some(date.parse::<jiff::civil::Date>().ok()?)]);
        let modules = crate::capabilities::for_schema_on(&mut tx, schema).await.ok()?;
        let guard = modules.period_guard().ok()?;
        let refused = guard.ensure_dates_mutable(&mut tx, schema, &dates).await.err()?;
        (refused.code() == Code::FailedPrecondition).then(|| refused.message().to_owned())
    }
}

/// A connection that takes the record, or that only says what belongs in a form.
struct Taker {
    takes: bool,
    scope: Scope,
    doc: Document,
    doubts: BTreeMap<(i64, i64), String>,
}

/// The rows of the record this connection makes one with a link for.
fn mapped(scope: &Scope, doc: &Document, root: &Record) -> BTreeSet<(i64, i64)> {
    let groups = scope.definition.groups.iter();
    let linking = groups.filter(|group| group.link_back.is_some() && group.each_of.is_none());
    linking
        .flat_map(|group| doc.source_path(root, group).rows)
        .map(|row| (row.table, row.id))
        .collect()
}

/// A connection that is off, unfinished or not readable for this person takes
/// nothing. Everything else works without one. When none takes the record, those
/// for other documents still help with the forms, but create nothing.
async fn takers(
    store: &mut Store<'_>,
    profile: &str,
    rows: &OpenRows,
) -> Result<Option<(Record, Vec<Taker>)>> {
    let names: Vec<String> = sqlx::query_scalar(
        r#"SELECT c.name FROM table_connections c JOIN schemas s ON s.id = c.schema_id
           WHERE s.name = $1 AND c.source_id = $2 AND NOT c.definition @> '{"follow":true}'
             AND (CASE WHEN c.definition @> '{"form_only":true}' THEN $3::boolean ELSE $4::boolean END)
           ORDER BY c.id"#,
    )
    .bind(profile)
    .bind(rows.source.0)
    .bind(rows.form.is_some())
    .bind(!rows.open.is_empty())
    .fetch_all(&mut *store.db)
    .await
    .map_err(database)?;
    let mut root = None;
    let (mut takers, mut others) = (Vec::new(), Vec::new());
    for name in names {
        let scope = match Scope::load(store, profile, &name).await {
            Ok(scope) => scope,
            Err(error) => {
                doubtful(error)?;
                continue;
            }
        };
        if root.is_none() {
            root = store.get_by_id(rows.source.0, rows.source.1, false).await?;
        }
        let Some(record) = root.as_ref().filter(|record| scope.matches(record)) else {
            if !scope.definition.form_only {
                others.push(scope);
            }
            continue;
        };
        match scope.document(store, record, false, None).await {
            Ok(doc) => takers.push(Taker {
                takes: !scope.definition.form_only,
                doubts: if scope.definition.form_only {
                    rows.all.iter().map(|row| (*row, String::new())).collect()
                } else {
                    rows.doubts.clone()
                },
                scope,
                doc,
            }),
            Err(error) => {
                doubtful(error)?;
            }
        }
    }
    if let Some(record) = root.as_ref().filter(|_| !takers.iter().any(|taker| taker.takes) && rows.form.is_some()) {
        let by_hand = rows.open.iter().map(|row| (*row, String::new()));
        let by_hand = by_hand.collect::<BTreeMap<_, _>>();
        for scope in others {
            match scope.document(store, record, false, None).await {
                Ok(doc) => takers.push(Taker {
                    takes: false,
                    scope,
                    doc,
                    doubts: by_hand.clone(),
                }),
                Err(error) => {
                    doubtful(error)?;
                }
            }
        }
    }
    let Some(root) = root.filter(|_| !takers.is_empty()) else {
        return Ok(None);
    };
    let mut seen = BTreeSet::new();
    let mut several = BTreeSet::new();
    for taker in &takers {
        if !taker.takes {
            continue;
        }
        for row in mapped(&taker.scope, &taker.doc, &root) {
            if !seen.insert(row) {
                several.insert(row);
            }
        }
    }
    for taker in &mut takers {
        if !taker.takes {
            continue;
        }
        // Nobody guesses which of them the person means.
        let reason = crate::i18n::text("server-checklist-several");
        taker
            .doubts
            .extend(several.iter().map(|row| (*row, reason.clone())));
        let year = taker.doc.summary.other_year.as_ref();
        let whole = match (taker.doc.check_owner(), year) {
            (Err(error), _) => Some(doubtful(error)?),
            (_, Some(year)) if year.profile.is_empty() => Some(crate::i18n::text_args(
                "server-checklist-no-year",
                &[("date", year.date.clone())],
            )),
            (_, Some(year)) => Some(crate::i18n::text_args(
                "server-checklist-other-year",
                &[
                    ("date", year.date.clone()),
                    ("profile", year.profile.clone()),
                ],
            )),
            _ => None,
        };
        if let Some(reason) = whole {
            taker
                .doubts
                .extend(rows.open.iter().map(|row| (*row, reason.clone())));
        }
    }
    Ok(Some((root, takers)))
}

/// What the connections of the year know about the open rows. None: none of
/// them takes the record or helps with its forms.
pub(crate) async fn look(
    db: &mut PgConnection,
    person: &Person<'_>,
    profile: &str,
    rows: &OpenRows,
) -> Result<Option<BTreeMap<(i64, i64), Known>>> {
    let mut store = person.store(db)?;
    let Some((root, takers)) = takers(&mut store, profile, rows).await? else {
        return Ok(None);
    };
    let mut known = BTreeMap::<_, Known>::new();
    for taker in &takers {
        let wanted = Wanted {
            forms: !taker.takes,
            open: if taker.scope.definition.form_only { &rows.all } else { &rows.open },
            doubts: &taker.doubts,
            packed: &rows.packed,
            measured: &rows.measured,
            measures: &rows.measures,
            units: &rows.units,
            number: rows.number,
            unconfirmed: &rows.unconfirmed,
            refused: &BTreeMap::new(),
            forget: false,
        };
        let certain = Plan::certain(&mut store, &taker.scope, &root, &taker.doc, &wanted).await?;
        let reversed = !taker.takes && !taker.scope.definition.form_only && rows.form == Some(Direction::Reversed);
        for verdict in certain.verdicts {
            // A credit note takes back what the connection adds. Which sign that has
            // in these tables only a person knows.
            let mut filled = verdict.values;
            filled.retain(|value| !reversed || !value.size);
            let values = filled.into_iter().map(|value| (value.name, value.value.to_string()));
            let values = values.collect::<BTreeMap<_, _>>();
            let entry = known.entry(verdict.row).or_default();
            match entry.values.entry(verdict.back) {
                Entry::Vacant(entry) => {
                    entry.insert(values);
                }
                // What two connections tell in two ways is not certain.
                Entry::Occupied(mut entry) => {
                    let told = entry.get_mut();
                    told.retain(|name, value| values.get(name).is_some_and(|other| other == value));
                }
            }
            if !taker.takes {
                continue;
            }
            entry.certain |= verdict.doubt.is_none();
            if entry.doubt.is_none() {
                entry.doubt = verdict.doubt;
                entry.may_be = verdict.same.map(|same| MayBe {
                    column: verdict.back,
                    record: same.record,
                    name: same.name,
                });
            }
            entry.notice = entry.notice.take().or(verdict.notice);
        }
    }
    if takers.iter().any(|taker| taker.takes) {
        for row in &rows.open {
            let item = known.entry(*row).or_default();
            if !item.certain && item.doubt.is_none() {
                item.doubt = Some(crate::i18n::text("server-checklist-unmapped"));
            }
        }
    }
    Ok(Some(known))
}

/// Writes everything that is certain in the transaction of the batch. The
/// record is locked, so two people never write it twice.
pub(crate) async fn create(
    batch: &mut RowBatch<'_>,
    person: &Person<'_>,
    profile: &str,
    rows: &OpenRows,
    refusals: &Refusals,
) -> Result<Created> {
    let found = {
        let mut store = person.store(batch.connection())?;
        let mut found = takers(&mut store, profile, rows).await?;
        if let Some((_, takers)) = &mut found {
            takers.retain(|taker| taker.takes);
        }
        let found = found.filter(|(_, takers)| !takers.is_empty());
        if found.is_some() {
            store.lock(rows.source.0, rows.source.1).await?;
        }
        found
    };
    let Some((root, takers)) = found else {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-checklist-connection",
        ));
    };
    let mut records = Vec::new();
    for taker in takers {
        let name = &taker.scope.definition.name;
        let nothing = BTreeMap::new();
        let wanted = Wanted {
            forms: false,
            open: &rows.open,
            doubts: &taker.doubts,
            packed: &rows.packed,
            measured: &rows.measured,
            measures: &rows.measures,
            units: &rows.units,
            number: rows.number,
            unconfirmed: &rows.unconfirmed,
            refused: refusals.places.get(name).unwrap_or(&nothing),
            forget: refusals.forget.contains(name),
        };
        let mut store = person.store(batch.connection())?;
        let certain = Plan::certain(&mut store, &taker.scope, &root, &taker.doc, &wanted).await?;
        let mut relations = store.into_relations();
        if certain.plan.edits.is_empty() {
            continue;
        }
        let written = certain.plan.written.clone();
        let dates = certain.plan.edits.iter().map(Dates::of).collect::<Vec<_>>();
        let definition = &taker.scope.definition;
        let apply = certain.plan.apply(
            &mut *batch,
            taker.scope.schema,
            definition,
            person.actor,
            person.preferences,
            &mut relations,
        );
        // Saves that follow the created rows are not the person's own.
        let error = match taken::FOLLOWING.scope(Default::default(), apply).await {
            Ok(allowed) => {
                let targets = definition.groups.iter().flat_map(|group| &group.targets);
                let remembered = targets
                    .filter_map(|target| target.remember.as_ref()?.table.as_ref())
                    .map(|table| table.id)
                    .collect::<BTreeSet<_>>();
                records.extend(allowed.rows.into_iter().filter(|row| {
                    row.created
                        && row
                            .table
                            .as_ref()
                            .is_some_and(|table| !remembered.contains(&table.id))
                }));
                continue;
            }
            Err(error) => error,
        };
        let written = written.load(Ordering::Relaxed);
        let place = certain.places.get(written);
        let Some(place) = place.filter(|_| !is_retryable_transaction_failure(&error)) else {
            return Err(error);
        };
        let reason = doubtful(error)?;
        let mut refusals = refusals.clone();
        let Some(place) = place else {
            // Only a help for the next time, so everything else is written without it.
            refusals.forget.insert(name.clone());
            return Ok(Created::Refused(refusals));
        };
        let group = definition.groups.iter().find(|group| group.key == place.0);
        let table = match group.and_then(|group| group.each.as_ref()) {
            Some(each) => need(&each.table)?.id,
            None => rows.source.0,
        };
        let (schema, own) = (taker.scope.schema, &dates[written]);
        let closed = Box::pin(own.closed(batch.connection(), schema)).await;
        let mut refused = vec![(place, closed.clone().unwrap_or(reason))];
        // Nobody has to wait until the table said about each row that the period is
        // closed. Every other reason can be about the values of this row alone.
        if let Some(closed) = closed {
            for (other, theirs) in certain.places.iter().zip(&dates).skip(written + 1) {
                let Some(other) = other.as_ref().filter(|other| other.0 == place.0) else {
                    continue;
                };
                let reason = match theirs == own {
                    true => Some(closed.clone()),
                    false => Box::pin(theirs.closed(batch.connection(), schema)).await,
                };
                refused.extend(reason.map(|reason| (other, reason)));
            }
        }
        let known = refusals.places.entry(name.clone()).or_default();
        for (place, reason) in refused {
            known.insert(place.clone(), reason.clone());
            refusals.rows.insert((table, place.1), reason);
        }
        return Ok(Created::Refused(refusals));
    }
    Ok(Created::Records(records))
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
