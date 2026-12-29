//! One received document and what is on it, with its links as they are now.

use std::collections::{BTreeMap, BTreeSet};

use common::iso_money::{IsoMoney, money_from_decimal};
use common::proto::kompress::einvoicing::{self as api, ChecklistItemKind as Kind};
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::{Code, Status};

use super::links::{self, Link, LinkColumn};
use super::tables::{self, Received};

/// One line to tick.
pub(super) struct Item {
    pub kind: Kind,
    /// The received table and row the link columns point to.
    pub row: (i64, i64),
    pub title: String,
    pub quantity: Option<Decimal>,
    pub unit: String,
    pub amount: Option<IsoMoney>,
    pub tax: Option<IsoMoney>,
    pub links: Vec<Link>,
    pub not_needed: Option<api::NotNeeded>,
}

impl Item {
    pub fn done(&self) -> bool {
        !self.links.is_empty() || self.not_needed.is_some()
    }
}

pub(super) struct Checked {
    /// The record in the received tables, by table and row.
    pub source: Option<(i64, i64)>,
    pub received: Vec<Received>,
    /// Of every year.
    pub columns: Vec<LinkColumn>,
    pub items: Vec<Item>,
    /// Why there are no items.
    pub unavailable: String,
}

impl Checked {
    pub fn open(&self) -> impl Iterator<Item = &Item> {
        self.items.iter().filter(|item| !item.done())
    }

    pub fn column(&self, link: &Link) -> Option<&LinkColumn> {
        self.columns
            .iter()
            .find(|column| column.id == link.column_id)
    }
}

/// A document of this profile and connection.
pub(super) async fn find(
    connection: &mut PgConnection,
    schema: i64,
    request: &api::GetReceivedDocumentRequest,
) -> Result<i64, Status> {
    sqlx::query_scalar(
        "SELECT inbox.id FROM e_inbox inbox JOIN einvoicing_channels channel ON channel.id = inbox.channel_id
         WHERE inbox.schema_id = $1 AND lower(channel.name) = lower($2) AND inbox.id = $3",
    )
    .bind(schema)
    .bind(request.channel.trim())
    .bind(request.id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::database)?
    .ok_or_else(unknown)
}

pub(super) fn unknown() -> Status {
    crate::i18n::status(Code::NotFound, "server-5e2a9c7d1b84")
}

/// Reads a document. A kind without a link column in this year is left out.
pub(super) async fn read(
    connection: &mut PgConnection,
    inbox: i64,
    year: &str,
) -> Result<Checked, Status> {
    type Row = (bool, bool, String, Option<i64>, Option<i64>);
    let (fetched, settled, error, table, record) = sqlx::query_as::<_, Row>(
        "SELECT inbox.fetched, inbox.settled_at IS NOT NULL, inbox.import_error, kept.table_id, kept.record_id
         FROM e_inbox inbox LEFT JOIN xml_imports kept ON kept.id = inbox.import_id WHERE inbox.id = $1",
    )
    .bind(inbox)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    let source = table.zip(record);
    let mut checked = Checked {
        source: None,
        received: tables::load(connection, &table.into_iter().collect::<Vec<_>>()).await?,
        columns: Vec::new(),
        items: Vec::new(),
        unavailable: String::new(),
    };
    checked.columns = links::columns(connection, &checked.received).await?;
    let alive = match (source, checked.received.first()) {
        (Some((_, record)), Some(received)) => {
            let document = received
                .parts
                .iter()
                .find(|part| part.kind == Kind::Document);
            let rows = document.map(|part| part.rows_sql()).unwrap_or_default();
            sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                "SELECT EXISTS (SELECT 1 FROM ({rows}) rows WHERE rows.row_id = $1)"
            )))
            .bind(record)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::database)?
        }
        _ => false,
    };
    let Some(source) = source.filter(|_| alive && settled) else {
        checked.unavailable = if !error.is_empty() {
            error
        } else if !fetched || !settled {
            crate::i18n::text("server-checklist-unsettled")
        } else {
            crate::i18n::text("server-checklist-deleted")
        };
        return Ok(checked);
    };
    checked.source = Some(source);
    let listed = checked
        .columns
        .iter()
        .filter(|column| column.profile == year)
        .map(|column| column.target)
        .collect::<BTreeSet<_>>();
    for part in checked.received.iter().flat_map(|received| &received.parts) {
        if !listed.contains(&part.table) {
            continue;
        }
        type Row = (
            i64,
            String,
            Option<Decimal>,
            String,
            Option<Decimal>,
            Option<String>,
            Option<Decimal>,
            Option<String>,
        );
        let rows = sqlx::query_as::<_, Row>(sqlx::AssertSqlSafe(part.fields_sql()))
            .bind(source.1)
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::database)?;
        let money = |amount: Option<Decimal>, currency: Option<String>| {
            money_from_decimal(amount?, &currency?).ok()
        };
        checked.items.extend(rows.into_iter().map(
            |(row, title, quantity, unit, amount, currency, tax, tax_currency)| Item {
                kind: part.kind,
                row: (part.table, row),
                title,
                quantity,
                unit,
                amount: money(amount, currency),
                tax: money(tax, tax_currency),
                links: Vec::new(),
                not_needed: None,
            },
        ));
    }
    let rows = checked
        .items
        .iter()
        .map(|item| item.row)
        .collect::<Vec<_>>();
    let links = links::of_rows(connection, &checked.columns, &rows).await?;
    let mut not_needed = not_needed(connection, &rows).await?;
    for item in &mut checked.items {
        let of_item = links
            .iter()
            .filter(|link| (link.table_id, link.row_id) == item.row);
        item.links = of_item.copied().collect();
        item.not_needed = not_needed.remove(&item.row);
    }
    Ok(checked)
}

/// Every link to the document, of any kind and in any year.
pub(super) async fn links(
    connection: &mut PgConnection,
    checked: &Checked,
) -> Result<Vec<Link>, Status> {
    let Some((_, record)) = checked.source else {
        return Ok(Vec::new());
    };
    let links = links_of(connection, checked, &[record]).await?;
    Ok(links.into_iter().map(|(_, link)| link).collect())
}

/// The same for several documents in the received tables of this one. Each link
/// comes with the record of its document.
pub(super) async fn links_of(
    connection: &mut PgConnection,
    checked: &Checked,
    records: &[i64],
) -> Result<Vec<(i64, Link)>, Status> {
    if records.is_empty() {
        return Ok(Vec::new());
    }
    let mut owners = BTreeMap::<(i64, i64), i64>::new();
    for part in checked.received.iter().flat_map(|received| &received.parts) {
        let rows = sqlx::query_as::<_, (i64, i64)>(sqlx::AssertSqlSafe(format!(
            "SELECT rows.row_id, rows.record_id FROM ({}) rows WHERE rows.record_id = ANY($1)",
            part.rows_sql()
        )))
        .bind(records)
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::database)?;
        owners.extend(
            rows.into_iter()
                .map(|(row, record)| ((part.table, row), record)),
        );
    }
    let rows = owners.keys().copied().collect::<Vec<_>>();
    let links = links::of_rows(connection, &checked.columns, &rows).await?;
    let owned = links.into_iter().filter_map(|link| {
        let record = *owners.get(&(link.table_id, link.row_id))?;
        Some((record, link))
    });
    Ok(owned.collect())
}

/// What a person marked here, or left out in the review of Connect tables.
/// That one keeps neither who nor when.
async fn not_needed(
    connection: &mut PgConnection,
    rows: &[(i64, i64)],
) -> Result<BTreeMap<(i64, i64), api::NotNeeded>, Status> {
    let (tables, ids): (Vec<_>, Vec<_>) = rows.iter().copied().unzip();
    type Row = (i64, i64, Option<jiff_sqlx::Timestamp>, Option<String>);
    let marks = sqlx::query_as::<_, Row>(
        "WITH rows AS (SELECT * FROM unnest($1::BIGINT[], $2::BIGINT[]) AS wanted(table_id, row_id))
         SELECT rows.table_id, rows.row_id, mark.marked_at, mark.marked_by
         FROM rows LEFT JOIN einvoicing_not_needed mark USING (table_id, row_id)
         LEFT JOIN connect_tables_left_out left_out
             ON left_out.source_table_id = rows.table_id AND left_out.source_row_id = rows.row_id
         WHERE mark.row_id IS NOT NULL OR left_out.source_row_id IS NOT NULL",
    )
    .bind(&tables)
    .bind(&ids)
    .fetch_all(connection)
    .await
    .map_err(crate::error::database)?;
    Ok(marks
        .into_iter()
        .map(|(table, row, at, by)| {
            let mark = api::NotNeeded {
                marked_at: at.map(|at| at.to_jiff().to_string()).unwrap_or_default(),
                marked_by: by.unwrap_or_default(),
            };
            ((table, row), mark)
        })
        .collect())
}
