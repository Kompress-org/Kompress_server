//! A received document as a checklist: what is on it, and where the tables of
//! a year link to it. A link counts because of what it points to, whoever made
//! it. No type of document and no name of a table or column plays a role, so a
//! document the program knows nothing about can be linked, marked and decided
//! all the same.

mod accounts;
mod create;
mod decision;
mod items;
pub(super) mod links;
pub(super) mod state;
pub(super) mod tables;
pub(super) mod telling;
#[cfg(test)]
pub(super) mod tests;

use std::collections::{BTreeMap, BTreeSet};

use common::decimal::format_decimal;
use common::iso_money::{money_to_proto, optional_money_to_proto};
use common::proto::kompress::einvoicing::{self as api, ChecklistField, ReceivedKind};
use sqlx::PgConnection;
use tonic::{Code, Status};
use uuid::Uuid;

use super::postman::inbox::warnings;
use super::{answers, service, storage};
use crate::auth::rbac::guard::readable_table_definitions;
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::db::DatabaseContext;
use crate::modules::connect_tables::{
    self, Direction, Held, Known, LinkedRow, Measure, Number, Person,
};
use items::{Checked, Item};
use tables::Field;

pub(super) use create::{create, named};
pub(super) use decision::decide;

/// The owner switched "Create everything missing" off until it was tried on real
/// invoices. Its tests go on. `true` offers it again.
pub(super) const CREATES_EVERYTHING: bool = cfg!(test);

/// The document a request names, in its profile and connection.
struct Asked<'a> {
    schema: i64,
    inbox: i64,
    year: &'a str,
}

async fn asked<'a>(
    connection: &mut PgConnection,
    request: Option<&'a api::ChecklistRequest>,
) -> Result<Asked<'a>, Status> {
    let request = request.ok_or_else(items::unknown)?;
    let document = request.document.as_ref().ok_or_else(items::unknown)?;
    let schema = service::require_enabled(connection, &document.profile_name).await?;
    let year = request.year.trim();
    if !year.is_empty() {
        require_data_scope(&mut *connection, year).await?;
    }
    let inbox = items::find(connection, schema, document).await?;
    Ok(Asked {
        schema,
        inbox,
        year,
    })
}

/// The checklist as this person sees it. `refused` says what tables did not
/// take just now, when something was created.
pub(super) async fn read(
    db: &DatabaseContext,
    person: &Person<'_>,
    request: &api::ChecklistRequest,
    refused: &BTreeMap<(i64, i64), String>,
) -> Result<api::InvoiceChecklist, Status> {
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let asked = asked(&mut tx, Some(request)).await?;
    let checked = items::read(&mut tx, asked.inbox, asked.year).await?;
    let mut documents = storage::received_documents(&mut tx, &[asked.inbox]).await?;
    let tables = checked
        .columns
        .iter()
        .map(|column| column.table)
        .collect::<BTreeSet<_>>();
    let tables = tables.into_iter().collect::<Vec<_>>();
    let readable = readable_table_definitions(&mut *tx, person.role, &tables).await?;
    let sees = |link: &links::Link| {
        checked
            .column(link)
            .filter(|column| readable.contains(&column.table))
    };

    let mut records = BTreeMap::<i64, BTreeSet<i64>>::new();
    let mut linked = Vec::new();
    for item in checked.items.iter().filter(|item| !item.links.is_empty()) {
        let seen = item
            .links
            .iter()
            .filter_map(|link| Some((sees(link)?, link.record_id)));
        let seen = seen
            .map(|(column, record)| (column.id, column.table, record))
            .collect::<Vec<_>>();
        for (_, table, record) in &seen {
            records.entry(*table).or_default().insert(*record);
        }
        // What is linked out of sight can not be added up.
        if seen.len() == item.links.len() {
            linked.push(LinkedRow {
                row: item.row,
                links: seen,
            });
        }
    }
    let labels = connect_tables::labels(&mut tx, person.role, &records).await?;
    let (mut held, mut known) = (BTreeMap::new(), None);
    if let Some(source) = checked.source {
        let (measures, packed) = (measures(&checked), create::packed_rows(&checked));
        let found = connect_tables::held(&mut tx, person, source, &measures, &packed, &linked);
        held = or_nothing(found.await);
        if !checked.items.is_empty() && !asked.year.is_empty() {
            let form = documents.first().and_then(|document| form(document.kind()));
            // Boxed, because the connections are nested deep already.
            let look = Box::pin(look(&mut tx, person, &checked, source, &asked, form));
            known = or_nothing(look.await);
        }
    }
    drop(tx);

    let mut document = documents.pop().ok_or_else(items::unknown)?;
    let summary = document.checklist.get_or_insert_default();
    let count = |rows: usize| u32::try_from(rows).unwrap_or(u32::MAX);
    summary.total = count(checked.items.len());
    summary.done = summary.total - count(checked.open().count());
    // A shortcut that would create nothing is none.
    let certain = |known: &BTreeMap<(i64, i64), Known>| {
        checked.open().any(|item| {
            known.get(&item.row).is_some_and(|known| known.certain) && !refused.contains_key(&item.row)
        })
    };
    let shown = Shown {
        checked: &checked,
        year: asked.year,
        readable: &readable,
        labels: &labels,
        held: &held,
        known: known.as_ref(),
        refused,
    };
    Ok(api::InvoiceChecklist {
        document: Some(document),
        items: checked.items.iter().map(|item| shown.item(item)).collect(),
        can_create_missing: CREATES_EVERYTHING && known.as_ref().is_some_and(certain),
        unavailable: checked.unavailable.clone(),
    })
}

pub(super) async fn example_rows(
    connection: &mut PgConnection,
    inbox: i64,
    year: &str,
) -> Result<Option<connect_tables::OpenRows>, Status> {
    let checked = items::read(connection, inbox, year).await?;
    let Some(source) = checked.source else {
        return Ok(None);
    };
    let unconfirmed = accounts::unconfirmed(connection, inbox).await?;
    Ok(Some(create::open_rows(&checked, source, None, unconfirmed, None)))
}

/// Which of these lines are counted in packages, or in anything else than single
/// pieces. The review of Connect tables asks it too.
pub(super) async fn packed(
    connection: &mut PgConnection,
    table: i64,
    ids: &[i64],
) -> Result<Vec<i64>, Status> {
    let received = tables::above(connection, table).await?;
    let mut parts = received.iter().flat_map(|received| &received.parts);
    let sql = parts
        .find(|part| part.table == table)
        .and_then(|part| part.units_sql());
    let Some(sql) = sql else {
        return Ok(Vec::new());
    };
    let units = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .fetch_all(connection)
        .await
        .map_err(crate::error::database)?;
    let packed = units
        .into_iter()
        .filter(|(_, unit)| create::is_packed(unit));
    Ok(packed.map(|(id, _)| id).collect())
}

/// How the values of a document that no connection takes go into the forms. On a
/// self-billed one we are the supplier, so nothing of it fits there.
fn form(kind: ReceivedKind) -> Option<Direction> {
    match kind {
        ReceivedKind::Invoice | ReceivedKind::DebitNote => Some(Direction::Same),
        ReceivedKind::CreditNote => Some(Direction::Reversed),
        ReceivedKind::SelfBilling | ReceivedKind::Unspecified => None,
    }
}

/// What the connections of the year know about what is still missing.
async fn look(
    connection: &mut PgConnection,
    person: &Person<'_>,
    checked: &Checked,
    source: (i64, i64),
    asked: &Asked<'_>,
    form: Option<Direction>,
) -> Result<Option<BTreeMap<(i64, i64), Known>>, Status> {
    let against = if checked.open().next().is_some() {
        create::against(connection, person, checked, source, asked.year).await?
    } else {
        None
    };
    let unconfirmed = accounts::unconfirmed(connection, asked.inbox).await?;
    let open = create::open_rows(checked, source, against.as_ref(), unconfirmed, form);
    connect_tables::look(connection, person, asked.year, &open).await
}

/// A connection only helps. One that fails may take the shortcut away, but never
/// the page. Nothing else is read in the transaction after it.
fn or_nothing<T: Default>(found: Result<T, Status>) -> T {
    found.unwrap_or_else(|error| {
        tracing::error!(
            ?error,
            "A connection could not help with a received document"
        );
        T::default()
    })
}

/// Asks the postman once more for late warnings, for a document of any type and
/// whether anybody took it into the tables or not. Its answer changes nothing
/// about a decision. Without one the document says that nobody could check it.
pub(super) async fn recheck(
    db: &DatabaseContext,
    request: &api::GetReceivedDocumentRequest,
) -> Result<api::ReceivedDocument, Status> {
    let id = {
        let mut connection = db.acquire().await.map_err(crate::error::database)?;
        let schema = service::require_enabled(&mut connection, &request.profile_name).await?;
        items::find(&mut connection, schema, request).await?
    };
    let checked = warnings::recheck_document(db, id).await?;
    let mut connection = db.acquire().await.map_err(crate::error::database)?;
    let mut documents = storage::received_documents(&mut connection, &[id]).await?;
    let mut document = documents.pop().ok_or_else(items::unknown)?;
    if !checked {
        document.warnings.push(warnings::unchecked());
    }
    Ok(document)
}

/// Which columns of the document hold a number that other tables repeat.
fn measures(checked: &Checked) -> BTreeMap<i64, Measure> {
    let fields = checked
        .received
        .iter()
        .flat_map(|received| &received.parts)
        .flat_map(|part| &part.fields);
    fields
        .filter_map(|(field, column)| {
            let measure = match field {
                Field::Quantity => Measure::Quantity,
                Field::Amount | Field::Payable => Measure::Amount,
                Field::Tax => Measure::Tax,
                Field::Title | Field::Category | Field::Unit | Field::Advance | Field::Rounding => return None,
            };
            Some((column.id, measure))
        })
        .collect()
}

/// A count as text. An amount is never told without its currency.
fn count(number: Number) -> String {
    match number {
        Number::Count(count) => format_decimal(&count),
        Number::Money(_) => String::new(),
    }
}

fn difference(held: &Held, in_tables: Number) -> api::ChecklistDifference {
    let amount = |number: Number| match number {
        Number::Money(amount) => Some(money_to_proto(&amount)),
        Number::Count(_) => None,
    };
    api::ChecklistDifference {
        field: match held.measure {
            Measure::Quantity => ChecklistField::Quantity,
            Measure::Amount => ChecklistField::Amount,
            Measure::Tax => ChecklistField::Vat,
        }
        .into(),
        on_document: count(held.on_source),
        in_tables: count(in_tables),
        amount_on_document: amount(held.on_source),
        amount_in_tables: amount(in_tables),
    }
}

/// What is known besides the items themselves.
struct Shown<'a> {
    checked: &'a Checked,
    year: &'a str,
    /// The year tables this person may read. Links elsewhere count unnamed.
    readable: &'a std::collections::HashSet<i64>,
    labels: &'a BTreeMap<(i64, i64), String>,
    held: &'a BTreeMap<(i64, i64), Vec<Held>>,
    known: Option<&'a BTreeMap<(i64, i64), Known>>,
    refused: &'a BTreeMap<(i64, i64), String>,
}

impl Shown<'_> {
    fn item(&self, item: &Item) -> api::ChecklistItem {
        let held = self
            .held
            .get(&item.row)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let mut links = Vec::<api::ChecklistLink>::new();
        let mut linked_elsewhere = false;
        let mut seen = BTreeSet::new();
        for link in &item.links {
            let Some(column) = self
                .checked
                .column(link)
                .filter(|column| self.readable.contains(&column.table))
            else {
                linked_elsewhere = true;
                continue;
            };
            let record = (column.table, link.record_id);
            // One record can link the same row in two columns.
            if !seen.insert(record) {
                continue;
            }
            let quantity = held.iter().find(|held| held.measure == Measure::Quantity);
            links.push(api::ChecklistLink {
                profile: column.profile.clone(),
                table: column.table_name.clone(),
                record: link.record_id,
                display: self.labels.get(&record).cloned().unwrap_or_default(),
                quantity: quantity
                    .and_then(|held| held.records.get(&record))
                    .map(|held| count(*held))
                    .unwrap_or_default(),
            });
        }
        let form = self.known.and_then(|known| known.get(&item.row));
        let known = form.filter(|_| !item.done());
        let differences = held.iter().flat_map(|held| {
            let different = held.different.iter();
            different.map(move |in_tables| difference(held, *in_tables))
        });
        let doubt = self.refused.get(&item.row).filter(|_| !item.done());
        // Only beside the reason that names it.
        let may_be = known.filter(|_| doubt.is_none()).and_then(|known| self.may_be(known));
        // A notice tells what creating everything would do.
        let notice = known.and_then(|known| known.notice.as_ref());
        let notice = notice.filter(|_| CREATES_EVERYTHING);
        let doubt = doubt.or(known.and_then(|known| known.doubt.as_ref())).or(notice);
        api::ChecklistItem {
            kind: item.kind.into(),
            row: item.row.1,
            title: item.title.clone(),
            quantity: item
                .quantity
                .as_ref()
                .map(format_decimal)
                .unwrap_or_default(),
            unit: item.unit.clone(),
            amount: optional_money_to_proto(item.amount.as_ref()),
            tax: optional_money_to_proto(item.tax.as_ref()),
            links,
            linked_elsewhere,
            not_needed: item.not_needed.clone(),
            differences: differences.collect(),
            targets: self.targets(item, form),
            not_certain: doubt.cloned().unwrap_or_default(),
            may_be,
        }
    }

    /// The record that may be the one the item would create. Nothing links it
    /// but a person.
    fn may_be(&self, known: &Known) -> Option<api::LinkableRecord> {
        let same = known.may_be.as_ref()?;
        let mut columns = self.checked.columns.iter();
        let column = columns
            .find(|column| column.id == same.column && self.readable.contains(&column.table))?;
        Some(api::LinkableRecord {
            profile: column.profile.clone(),
            table: column.table_name.clone(),
            column: column.name.clone(),
            record: same.record,
            display: same.name.clone(),
        })
    }

    /// The link itself is always known. The rest only when a connection fills
    /// that table from this document.
    fn targets(&self, item: &Item, known: Option<&Known>) -> Vec<api::LinkTarget> {
        let columns = self.checked.columns.iter().filter(|column| {
            column.target == item.row.0
                && column.profile == self.year
                && self.readable.contains(&column.table)
        });
        columns
            .map(|column| {
                let values = known
                    .and_then(|known| known.values.get(&column.id))
                    .into_iter()
                    .flatten();
                let link = (column.name.clone(), item.row.1.to_string());
                api::LinkTarget {
                    profile: column.profile.clone(),
                    table: column.table_name.clone(),
                    column: column.name.clone(),
                    values: values
                        .map(|(name, value)| (name.clone(), value.clone()))
                        .chain([link])
                        .collect(),
                }
            })
            .collect()
    }
}

/// Marks an item as not needed or takes the mark back, also one that was left
/// out in the review of Connect tables.
pub(super) async fn set_needed(
    db: &DatabaseContext,
    actor: Uuid,
    request: &api::SetChecklistItemNeededRequest,
) -> Result<(), Status> {
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let asked = asked(&mut tx, request.checklist.as_ref()).await?;
    let checked = items::read(&mut tx, asked.inbox, asked.year).await?;
    let mut items = checked.items.iter();
    let Some(item) = items.find(|item| item.kind == request.kind() && item.row.1 == request.row)
    else {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-checklist-item",
        ));
    };
    let (table, row) = item.row;
    if request.needed {
        for sql in [
            "DELETE FROM einvoicing_not_needed WHERE table_id = $1 AND row_id = $2",
            "DELETE FROM connect_tables_left_out WHERE source_table_id = $1 AND source_row_id = $2",
        ] {
            sqlx::query(sql)
                .bind(table)
                .bind(row)
                .execute(&mut *tx)
                .await
                .map_err(crate::error::database)?;
        }
    } else {
        let name = answers::username(&mut *tx, actor).await?;
        sqlx::query(
            "INSERT INTO einvoicing_not_needed (table_id, row_id, inbox_id, actor, marked_by)
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (table_id, row_id) DO NOTHING",
        )
        .bind(table)
        .bind(row)
        .bind(asked.inbox)
        .bind(actor)
        .bind(name)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::database)?;
    }
    storage::announce_received(&mut tx, asked.schema).await?;
    tx.commit().await.map_err(crate::error::database)
}
