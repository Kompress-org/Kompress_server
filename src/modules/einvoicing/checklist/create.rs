//! Creates what is missing and certain, by the connections of the year. What is
//! not certain stays open for the person and does not stop the rest.

use std::collections::{BTreeMap, BTreeSet};

use common::iso_money::{money_from_decimal, money_text};
use common::proto::kompress::common::{SimilarDocument, record_warning::Kind};
use common::proto::kompress::einvoicing::ChecklistItemKind as ItemKind;
use common::proto::kompress::{connect_tables as connected, einvoicing as api};
use futures::future::BoxFuture;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tokio::sync::mpsc;
use tonic::{Code, Status};

use super::super::{received, storage};
use super::accounts;
use super::items::{self, Checked, Item};
use super::links::Link;
use super::tables::Field;
use crate::auth::rbac::SUPERADMIN;
use crate::auth::rbac::guard::readable_table_definitions;
use crate::capabilities::RowOptions;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::db::DatabaseContext;
use crate::modules::connect_tables::{self, Created, Direction, OpenRows, Person, Refusals};
use crate::search::IndexCommand;
use crate::tables_data::operations::row_batch::RowBatch;
use crate::tables_data::write_transaction;

/// Units of UN/ECE recommendation 20 that measure time. Work is no goods, and
/// only the person knows where it belongs.
const TIME: [&str; 16] = [
    "SEC", "MIN", "HUR", "DAY", "WEE", "MON", "ANN", "LH", "E49", "DAD", "QAN", "SAN", "M36",
    "C26", "L95", "D42",
];

/// Units of the recommendations 20 and 21 that are one single piece. Everything
/// else, such as a box or a kilogram, can be any number of pieces.
const SINGLE: [&str; 6] = ["H87", "C62", "EA", "NAR", "PCE", "XPP"];

/// Units of the recommendation 20 that measure goods: the kilogram, gram and
/// tonne, the metre, centimetre and millimetre, the square and the cubic metre,
/// the litre and the millilitre.
const MEASURE: [&str; 10] = [
    "KGM", "GRM", "TNE", "MTR", "CMT", "MMT", "MTK", "MTQ", "LTR", "MLT",
];

fn is_one_of(unit: &str, units: &[&str]) -> bool {
    let unit = unit.trim();
    units.iter().any(|known| known.eq_ignore_ascii_case(unit))
}

/// Why nothing of this document is created by itself. A person can still create
/// every record of it.
pub(super) async fn against(
    connection: &mut PgConnection,
    person: &Person<'_>,
    checked: &Checked,
    source: (i64, i64),
    year: &str,
) -> Result<Option<String>, Status> {
    let warnings = received::warnings(&mut *connection, SUPERADMIN, source.0, &[source.1]).await?;
    let mut others = Vec::new();
    for (_, warning) in warnings {
        match warning.kind {
            Some(Kind::RejectedDocument(_)) => {
                return Ok(Some(crate::i18n::text("server-checklist-rejected")));
            }
            Some(Kind::SimilarDocument(other)) => others.push(other),
            _ => {}
        }
    }
    let twice = twice(&mut *connection, person, checked, others, source.0, year).await?;
    if twice.is_some() {
        return Ok(twice);
    }
    contradiction(connection, checked, source.1).await
}

/// The total less the advance and with the rounding is not what is left to pay.
/// Nobody but a person knows which amount is right. Once they entered or linked
/// the record of the document it is settled, and the rest can follow.
async fn contradiction(
    connection: &mut PgConnection,
    checked: &Checked,
    record: i64,
) -> Result<Option<String>, Status> {
    let mut items = checked.items.iter();
    if items.any(|item| item.kind == ItemKind::Document && item.done()) {
        return Ok(None);
    }
    let mut parts = checked.received.iter().flat_map(|received| &received.parts);
    let document = parts.find(|part| part.kind == ItemKind::Document);
    let Some(sql) = document.and_then(|part| part.payment_sql()) else {
        return Ok(None);
    };
    type Payment = (
        Option<Decimal>,
        Option<Decimal>,
        Option<String>,
        Decimal,
        Decimal,
    );
    let (total, payable, currency, advance, rounding) =
        sqlx::query_as::<_, Payment>(sqlx::AssertSqlSafe(sql))
            .bind(record)
            .fetch_one(connection)
            .await
            .map_err(crate::error::database)?;
    let (Some(total), Some(payable), Some(currency)) = (total, payable, currency) else {
        return Ok(None);
    };
    let left = total
        .checked_sub(advance)
        .and_then(|left| left.checked_add(rounding));
    if left == Some(payable) {
        return Ok(None);
    }
    let text = |amount: Decimal| {
        let amount = money_from_decimal(amount, &currency).ok()?;
        Some(format!("{} {currency}", money_text(&amount)))
    };
    Ok(text(total).zip(text(payable)).map(|(total, payable)| {
        crate::i18n::text_args(
            "server-checklist-amounts",
            &[("total", total), ("payable", payable)],
        )
    }))
}

/// Another document of the same supplier with the same number. Only a person
/// knows whether both are right, so nothing is created by itself for either.
async fn twice(
    connection: &mut PgConnection,
    person: &Person<'_>,
    checked: &Checked,
    others: Vec<SimilarDocument>,
    table: i64,
    year: &str,
) -> Result<Option<String>, Status> {
    if others.is_empty() {
        return Ok(None);
    }
    // A person already said about a rejected one that it is not right.
    let ids = others
        .iter()
        .map(|other| other.record_id)
        .collect::<Vec<_>>();
    let warnings = received::warnings(&mut *connection, SUPERADMIN, table, &ids).await?;
    let rejected = warnings
        .into_iter()
        .filter(|(_, warning)| matches!(warning.kind, Some(Kind::RejectedDocument(_))))
        .map(|(id, _)| id)
        .collect::<BTreeSet<_>>();
    // Rejecting deletes nothing. While records of the rejected one are in the
    // tables, those of the right one would be there a second time.
    let ids = rejected.iter().copied().collect::<Vec<_>>();
    let mut kept = BTreeMap::<i64, Vec<Link>>::new();
    for (record, link) in items::links_of(connection, checked, &ids).await? {
        kept.entry(record).or_default().push(link);
    }
    let Some(other) = others.into_iter().find(|other| {
        !rejected.contains(&other.record_id) || kept.contains_key(&other.record_id)
    }) else {
        return Ok(None);
    };
    if let Some(links) = kept.remove(&other.record_id) {
        let record = first_named(connection, person, checked, links, year).await?;
        return Ok(Some(match record {
            Some((name, table)) => crate::i18n::text_args(
                "server-checklist-twice-rejected",
                &[("number", other.number), ("name", name), ("table", table)],
            ),
            None => crate::i18n::text_args(
                "server-checklist-twice-rejected-here",
                &[("number", other.number)],
            ),
        }));
    }
    let timezone = &person.preferences.timezone;
    let at = other
        .received_at
        .and_then(|at| at.parse::<jiff::Timestamp>().ok());
    let day = at.and_then(|at| Some(at.in_tz(timezone).ok()?.date().to_string()));
    Ok(Some(match day {
        Some(day) => crate::i18n::text_args(
            "server-checklist-twice",
            &[("number", other.number), ("date", day)],
        ),
        None => crate::i18n::text_args("server-checklist-twice-here", &[("number", other.number)]),
    }))
}

/// One of these records that this person can find by its name, with its table.
/// The record of the whole document comes before those of its rows. The table of
/// another year says which one.
async fn first_named(
    connection: &mut PgConnection,
    person: &Person<'_>,
    checked: &Checked,
    mut links: Vec<Link>,
    year: &str,
) -> Result<Option<(String, String)>, Status> {
    let document = checked.source.map(|(table, _)| table);
    links.sort_by_key(|link| Some(link.table_id) != document);
    let tables = links
        .iter()
        .filter_map(|link| Some(checked.column(link)?.table))
        .collect::<BTreeSet<_>>();
    let tables = tables.into_iter().collect::<Vec<_>>();
    let readable = readable_table_definitions(&mut *connection, person.role, &tables).await?;
    let mut records = BTreeMap::<i64, BTreeSet<i64>>::new();
    let mut seen = Vec::new();
    for link in &links {
        if let Some(column) = checked.column(link)
            && readable.contains(&column.table)
        {
            records
                .entry(column.table)
                .or_default()
                .insert(link.record_id);
            seen.push((column, link.record_id));
        }
    }
    let names = connect_tables::labels(connection, person.role, &records).await?;
    Ok(seen.into_iter().find_map(|(column, record)| {
        let name = names.get(&(column.table, record))?;
        let table = if column.profile == year {
            column.table_name.clone()
        } else {
            format!("{} ({})", column.table_name, column.profile)
        };
        (!name.is_empty()).then(|| (name.clone(), table))
    }))
}

/// What the document itself says against creating this item without asking.
fn doubt(item: &Item) -> Option<String> {
    let amounts = [&item.amount, &item.tax]
        .into_iter()
        .flatten()
        .map(|money| *money.amount());
    if item
        .quantity
        .into_iter()
        .chain(amounts)
        .any(|value| value.is_sign_negative() && !value.is_zero())
    {
        return Some(crate::i18n::text("server-checklist-negative"));
    }
    is_one_of(&item.unit, &TIME).then(|| crate::i18n::text("server-checklist-time"))
}

/// A count in this unit is not one of single pieces. An hour has nothing packed
/// in it.
pub(super) fn is_packed(unit: &str) -> bool {
    !is_one_of(unit, &SINGLE) && !is_one_of(unit, &TIME)
}

/// The column with the number the supplier gave the document.
fn number(checked: &Checked) -> Option<i64> {
    let mut parts = checked.received.iter().flat_map(|received| &received.parts);
    let document = parts.find(|part| part.kind == ItemKind::Document)?;
    Some(document.fields.get(&Field::Title)?.id)
}

/// Finished items too, because their records are compared.
pub(super) fn packed_rows(checked: &Checked) -> BTreeSet<(i64, i64)> {
    let counted = checked.items.iter().filter(|item| item.quantity.is_some());
    let items = counted.filter(|item| is_packed(&item.unit));
    items.map(|item| item.row).collect()
}

/// `form` says how a document that no connection takes goes into the forms.
pub(super) fn open_rows(
    checked: &Checked,
    source: (i64, i64),
    against: Option<&String>,
    unconfirmed: BTreeSet<String>,
    form: Option<Direction>,
) -> OpenRows {
    let measured = checked.items.iter().filter(|item| is_one_of(&item.unit, &MEASURE));
    let parts = checked.received.iter().flat_map(|received| &received.parts);
    let units = parts.filter_map(|part| Some(part.fields.get(&Field::Unit)?.id));
    OpenRows {
        source,
        all: checked.items.iter().map(|item| item.row).collect(),
        open: checked.open().map(|item| item.row).collect(),
        doubts: checked
            .open()
            .filter_map(|item| Some((item.row, against.cloned().or_else(|| doubt(item))?)))
            .collect(),
        form,
        packed: packed_rows(checked),
        measured: measured.map(|item| item.row).collect(),
        measures: super::measures(checked),
        units: units.collect(),
        number: number(checked),
        unconfirmed,
    }
}

/// The new records, and what tables refused, with the reason.
pub(in crate::modules::einvoicing) type Written =
    (Vec<connected::Written>, BTreeMap<(i64, i64), String>);

pub(in crate::modules::einvoicing) async fn create(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    person: &Person<'_>,
    request: &api::ChecklistRequest,
) -> Result<Written, Status> {
    // Read before anything is locked, because it looks at every invoice of the
    // supplier and nobody else has to wait or start again for that.
    let unconfirmed = {
        let mut connection = db.acquire().await.map_err(crate::error::database)?;
        let asked = super::asked(&mut connection, Some(request)).await?;
        accounts::unconfirmed(&mut connection, asked.inbox).await?
    };
    let mut refusals = Refusals::default();
    loop {
        // Every refusal takes one more row out, so this ends.
        let created = write_transaction::retry(|| {
            // Boxed, or the writers below are nested too deep for the compiler.
            let running: BoxFuture<'_, Result<Created, Status>> =
                Box::pin(attempt(db, indexer, person, request, &unconfirmed, &refusals));
            running
        })
        .await?;
        match created {
            Created::Records(records) => return Ok((records, refusals.rows)),
            Created::Refused(next) => refusals = next,
        }
    }
}

/// One transaction for everything. Of two people the second one has to start
/// again after the first, and then nothing is missing any more.
async fn attempt(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    person: &Person<'_>,
    request: &api::ChecklistRequest,
    unconfirmed: &BTreeSet<String>,
    refusals: &Refusals,
) -> Result<Created, Status> {
    let options = RowOptions::new(Default::default(), vec![]);
    let mut batch = RowBatch::begin(db, indexer, options).await?;
    let connection = batch.connection();
    let asked = super::asked(connection, Some(request)).await?;
    sqlx::query("UPDATE e_inbox SET settled_at = settled_at WHERE id = $1")
        .bind(asked.inbox)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::database)?;
    let checked = items::read(connection, asked.inbox, asked.year).await?;
    let Some(source) = checked.source else {
        return Err(Status::new(Code::FailedPrecondition, checked.unavailable));
    };
    let against = against(connection, person, &checked, source, asked.year).await?;
    let rows = open_rows(&checked, source, against.as_ref(), unconfirmed.clone(), None);
    if rows.open.is_empty() {
        return Ok(Created::Records(Vec::new()));
    }
    let created = connect_tables::create(&mut batch, person, asked.year, &rows, refusals).await?;
    if matches!(created, Created::Records(_)) {
        storage::announce_received(batch.connection(), asked.schema).await?;
        batch.commit().await?;
    }
    Ok(created)
}

/// The new records as the person reads them. A shared one belongs to no year.
pub(in crate::modules::einvoicing) async fn named(
    db: &DatabaseContext,
    role: &str,
    year: &str,
    records: Vec<connected::Written>,
) -> Result<Vec<api::ChecklistLink>, Status> {
    let mut tables = BTreeMap::<i64, BTreeSet<i64>>::new();
    for record in &records {
        let table = record
            .table
            .as_ref()
            .map(|table| table.id)
            .unwrap_or_default();
        tables.entry(table).or_default().insert(record.row);
    }
    let mut connection = db.acquire().await.map_err(crate::error::database)?;
    let labels = connect_tables::labels(&mut connection, role, &tables).await?;
    let named = records.into_iter().filter_map(|record| {
        let table = record.table?;
        Some(api::ChecklistLink {
            profile: if table.global {
                GLOBAL_SCHEMA_NAME
            } else {
                year.trim()
            }
            .to_owned(),
            display: labels
                .get(&(table.id, record.row))
                .cloned()
                .unwrap_or_default(),
            table: table.name,
            record: record.row,
            quantity: String::new(),
        })
    });
    Ok(named.collect())
}
