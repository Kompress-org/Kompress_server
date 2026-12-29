//! Draft safeguards for the shared warehouse address book. Resolve the parties
//! and payment fields through the XML mapping so column renames are safe.

mod vat;

use common::proto::kompress::table_definition::LinkMode;
use sqlx::PgConnection;
use tonic::{Code, Status};

use crate::{
    capabilities::{contracts::RowContext, registry},
    catalog::shared::table_source::{self, quote},
    db::DatabaseContext,
    error::database,
    modules::xml::XmlElement,
};
use super::{format::{Issue, Severity}, received::CAC, ubl::Node};

#[derive(sqlx::FromRow)]
struct Parties {
    mapping: i64,
    seller: String,
    buyer: String,
}

async fn parties(tx: &mut PgConnection, table: i64) -> Result<Option<Parties>, Status> {
    sqlx::query_as(
        "SELECT m.id AS mapping,
                max(c.physical_name) FILTER (WHERE n.path = $2) AS seller,
                max(c.physical_name) FILTER (WHERE n.path = $3) AS buyer
         FROM xml_mappings m
         JOIN xml_mapping_nodes n ON n.mapping_id = m.id
         JOIN table_definition_link_projections p ON p.output_column_id = n.column_id
         JOIN table_definition_columns c ON c.id = p.link_column_id
         JOIN table_definition_links l ON l.column_id = c.id
         JOIN table_definitions book ON book.id = l.linked_table_id
         WHERE m.table_id = $1 AND n.path IN ($2, $3) AND l.mode = $4
           AND book.is_global AND book.canonical_table_name = 'adresar'
         GROUP BY m.id HAVING count(DISTINCT n.path) = 2
         ORDER BY m.id LIMIT 1",
    )
    .bind(table)
    .bind("cac:AccountingSupplierParty/cac:Party/cbc:EndpointID")
    .bind("cac:AccountingCustomerParty/cac:Party/cbc:EndpointID")
    .bind(LinkMode::Copied as i16)
    .fetch_optional(tx).await.map_err(database)
}

/// A manual override, even a deliberate blank, belongs to one party. Never
/// discard it on a refresh or carry it over to a different party by accident.
pub(super) async fn guard_change(tx: &mut PgConnection, row: &RowContext<'_, ()>) -> Result<(), Status> {
    let (Some(id), Some(before), Some(changes)) = (row.record_id, row.previous, row.changes) else {
        return Ok(());
    };
    let changed = |key: &str| changes.get(key).is_some_and(|new| {
        new.link_id().is_some() && before.get(key).is_some_and(|old| !old.same_value(new))
    });
    if !changes.keys().any(|key| changed(key)) {
        return Ok(());
    }
    let table = row.table.table_definition_id;
    let Some(parties) = parties(tx, table).await? else { return Ok(()) };
    let replaced: Vec<_> = [&parties.seller, &parties.buyer].into_iter()
        .filter(|key| changed(key)).map(String::as_str).collect();
    if replaced.is_empty() {
        return Ok(());
    }
    let conflict: Option<String> = sqlx::query_scalar(
        "SELECT c.display_name FROM table_row_value_overrides o
         JOIN table_definition_columns c ON c.table_definition_id = o.table_definition_id AND c.physical_name = o.target_column
         JOIN table_definition_link_projections p ON p.output_column_id = c.id
         JOIN table_definition_columns link ON link.id = p.link_column_id
         WHERE o.table_definition_id = $1 AND o.row_id = $2 AND link.physical_name = ANY($3)
         ORDER BY c.ordinal LIMIT 1",
    )
    .bind(table).bind(id).bind(&replaced).fetch_optional(&mut *tx).await.map_err(database)?;
    if let Some(column) = conflict {
        return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-invoice-party-override", &[("column", column)]));
    }

    let seller = changed(&parties.seller);
    let columns: Vec<(String, i64, String)> = sqlx::query_as(
        "SELECT n.path, c.table_definition_id, c.physical_name
         FROM xml_mapping_nodes n JOIN table_definition_columns c ON c.id = n.column_id
         WHERE n.mapping_id = $1 AND (n.path LIKE 'cac:PaymentMeans%' OR n.path LIKE 'cac:PayeeParty/%'
            OR n.path = 'cac:AccountingSupplierParty/cac:Party/cac:PartyIdentification/cbc:ID')",
    ).bind(parties.mapping).fetch_all(&mut *tx).await.map_err(database)?;
    let payment_error = || crate::i18n::status(Code::FailedPrecondition, "server-invoice-party-payments");
    if seller && columns.iter().any(|(_, owner, key)| {
        *owner == table && changes.get(key).or_else(|| before.get(key)).is_some_and(|cell| !cell.is_empty())
    }) {
        return Err(payment_error());
    }
    let Some((_, accounts, link)) = columns.iter().find(|(path, ..)| path == "cac:PaymentMeans") else {
        return Ok(());
    };
    let mut details = Vec::new();
    for (path, owner, key) in &columns {
        if owner != accounts || key == link {
            continue;
        }
        let column = quote(key);
        match path.as_str() {
            "cac:PaymentMeans/cac:PayeeFinancialAccount/cbc:ID" | "cac:PaymentMeans/cbc:PaymentID" => {}
            "cac:PaymentMeans/cbc:PaymentMeansCode" => {
                details.push(format!("COALESCE({column}, '') NOT IN ('', '30', '58')"));
            }
            _ if seller || path.starts_with("cac:PaymentMeans/cac:CardAccount/")
                || path.starts_with("cac:PaymentMeans/cac:PaymentMandate/") => {
                details.push(format!("NULLIF({column}, '') IS NOT NULL"));
            }
            _ => {}
        }
    }
    if details.is_empty() {
        return Ok(());
    }
    let source = table_source::load(&mut *tx, *accounts).await?;
    let rows: Vec<(i64, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, ({}) FROM {} WHERE NOT deleted AND {} = $1",
        details.join(" OR "), source.read_sql(), quote(link),
    ))).bind(id).fetch_all(&mut *tx).await.map_err(database)?;
    if rows.iter().any(|(_, manual)| *manual) {
        return Err(payment_error());
    }
    if seller && !rows.is_empty() {
        // While following an order the old locks have been released. Ask
        // the maker, which also knows the rows being updated in this save.
        let [(account, _)] = rows.as_slice() else { return Err(payment_error()) };
        let invoices = registry().made_rows(tx, table, &[id]).await?;
        let payments = registry().made_rows(tx, *accounts, &[*account]).await?;
        if !matches!((invoices.rows.get(&id), payments.rows.get(account)),
            (Some(a), Some(b)) if a.maker == b.maker && a.source == b.source)
        {
            return Err(payment_error());
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Output {
    Electronic,
    Paper,
}

pub(super) async fn review(
    tx: &mut PgConnection,
    db: &DatabaseContext,
    table: i64,
    document: &XmlElement,
    output: Output,
    issues: &mut Vec<Issue>,
) -> Result<(), Status> {
    if parties(tx, table).await?.is_none() {
        return Ok(());
    }
    let root = Node(document);
    if root.children(CAC, "PaymentMeans").any(|means| {
        matches!(means.value("PaymentMeansCode").ok(), Some("30" | "58"))
            && means.one(CAC, "PayeeFinancialAccount").and_then(|account| account.value("ID")).is_err()
    }) {
        issues.push(Issue {
            severity: Severity::Error,
            path: "cac:PaymentMeans/cac:PayeeFinancialAccount/cbc:ID".into(),
            message: crate::i18n::text("server-invoice-transfer-account"),
        });
    }
    vat::review(db.data.as_ref(), root, output, issues).await;
    Ok(())
}
