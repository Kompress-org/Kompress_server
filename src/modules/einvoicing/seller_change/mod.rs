//! A draft that follows another record gets a new seller without anybody opening
//! it. What a person had typed into it for the former seller would then still ask
//! the customer to pay the former one, so the change is refused until it is gone.
//!
//! The XML mappings say which columns these are. Nothing depends on the names of
//! the tables and columns, which a person can change.

use std::collections::BTreeMap;

use sqlx::PgConnection;
use tonic::{Code, Status};

use crate::capabilities::contracts::Relinked;
use crate::catalog::shared::table_source::{self, quote};

const SELLER: &str = "cac:AccountingSupplierParty";

/// Everything that says who is paid, and where. A mandate allows only the former
/// seller to collect the money.
const PAID: [&str; 4] = [
    SELLER,
    "cac:PayeeParty",
    "cac:PaymentMeans/cac:PayeeFinancialAccount",
    "cac:PaymentMeans/cac:PaymentMandate/cbc:ID",
];

#[derive(sqlx::FromRow)]
struct Node {
    mapping: i64,
    path: String,
    /// The column with the value. For a value or a list read through a link it is that link.
    column_id: i64,
    table_id: i64,
    physical: String,
    name: String,
    /// The table this column links to.
    target: Option<i64>,
    /// The table of a list, whose rows link to the record above them.
    list: Option<i64>,
    through: bool,
}

/// The elements on the way. Which one of several equal ones it is makes no difference.
fn steps(path: &str) -> impl Iterator<Item = &str> {
    path.split('/').map(|step| step.split('[').next().unwrap_or_default())
}

/// Whether this is the place itself or something below it.
fn within(path: &str, place: &str) -> bool {
    let mut path = steps(path);
    steps(place).all(|step| path.next() == Some(step))
}

pub(super) async fn check(connection: &mut PgConnection, change: &Relinked<'_>) -> Result<(), Status> {
    let nodes = sqlx::query_as::<_, Node>(
        "SELECT mapping.id AS mapping, node.path, col.id AS column_id, col.table_definition_id AS table_id,
                col.physical_name AS physical, col.display_name AS name,
                link.linked_table_id AS target, node.repeat_table_id AS list, node.via_column_id IS NOT NULL AS through
         FROM xml_mappings mapping JOIN xml_mapping_nodes node ON node.mapping_id = mapping.id
         JOIN table_definition_columns col ON col.id = COALESCE(node.via_column_id, node.column_id)
         LEFT JOIN table_definition_links link ON link.column_id = col.id
         WHERE mapping.table_id = $1 ORDER BY mapping.id, node.ordinal",
    )
    .bind(change.table)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    let Some(seller) = nodes.iter().find(|node| within(&node.path, SELLER) && change.replaced.contains(&node.column_id)) else {
        return Ok(());
    };

    // Every table once, with the link that leads its rows to the invoice.
    let mut places = BTreeMap::<(i64, Option<&str>), BTreeMap<i64, &Node>>::new();
    for node in &nodes {
        if node.list.is_some() || change.replaced.contains(&node.column_id) || !PAID.iter().any(|place| within(&node.path, place)) {
            continue;
        }
        let link = if node.table_id == change.table {
            None
        } else {
            let list = nodes.iter().find(|list| {
                list.mapping == node.mapping && list.list == Some(node.table_id) && !list.through
                    && list.target == Some(change.table) && within(&node.path, &list.path)
            });
            let Some(list) = list else { continue };
            Some(list.physical.as_str())
        };
        places.entry((node.table_id, link)).or_default().insert(node.column_id, node);
    }

    let mut left = Vec::new();
    for ((table, link), columns) in places {
        let source = table_source::load(&mut *connection, table).await?;
        let filled = columns.values()
            .map(|node| format!("COALESCE(btrim(record.{}::TEXT), '') <> ''", quote(&node.physical)))
            .collect::<Vec<_>>();
        let sql = format!(
            "SELECT record.id, ARRAY[{}] FROM {} record WHERE record.{} = $1 AND NOT record.deleted ORDER BY record.id",
            filled.join(", "), source.read_sql(), quote(link.unwrap_or("id")),
        );
        let rows = sqlx::query_as::<_, (i64, Vec<bool>)>(sqlx::AssertSqlSafe(sql))
            .bind(change.row)
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::database)?;
        let mut names = Vec::new();
        for (row, filled) in rows {
            for (node, filled) in columns.values().zip(filled) {
                // The account the connection fills gets the one of the new seller.
                if filled && !change.settled.contains(&(table, row, node.column_id)) && !names.contains(&node.name.as_str()) {
                    names.push(node.name.as_str());
                }
            }
        }
        if !names.is_empty() {
            left.push(format!("{} ({})", source.relation, names.join(", ")));
        }
    }
    if left.is_empty() {
        return Ok(());
    }
    let mut number = None;
    if let Some(id) = nodes.iter().find(|node| {
        node.mapping == seller.mapping && node.table_id == change.table && !node.through && node.path == "cbc:ID"
    }) {
        let source = table_source::load(&mut *connection, change.table).await?;
        let sql = format!(
            "SELECT NULLIF(btrim({}::TEXT), '') FROM {} WHERE id = $1 AND NOT deleted",
            quote(&id.physical), source.read_sql(),
        );
        number = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
            .bind(change.row).fetch_optional(&mut *connection).await.map_err(crate::error::database)?.flatten();
    }
    Err(crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-invoice-former-seller",
        &[("number", number.unwrap_or_else(|| format!("#{}", change.row))), ("fields", left.join(", "))],
    ))
}

#[cfg(test)]
mod tests;
