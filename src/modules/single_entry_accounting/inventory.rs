//! Inventory count (inventarizácia) of the auxiliary registers. A count is
//! immutable evidence; the latest count of a period is the one compared with
//! the books at closing. Differences are settled by register movements.

use std::collections::BTreeSet;

use common::proto::kompress::single_entry_accounting as api;
use jiff_sqlx::ToSqlx;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::model;
use super::storage::{self, Operation, RequestKey};
use crate::column_types::money::{self as amounts, format_decimal};
use crate::column_types::stored_decimal::StoredDecimal;

pub(super) async fn counts(
    connection: &mut PgConnection,
    schema: i64,
    period: i64,
) -> Result<Vec<api::InventoryCount>, Status> {
    let ids: Vec<i64> = sqlx::query_scalar!(
        "SELECT id FROM se_stock_counts WHERE schema_id = $1 AND period_id = $2 ORDER BY id",
        schema,
        period,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut result = Vec::with_capacity(ids.len());
    for id in ids {
        result.push(count(connection, schema, id).await?);
    }
    Ok(result)
}

async fn count(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<api::InventoryCount, Status> {
    let accounting = storage::accounting_currency(&mut *connection, schema).await?;
    let row = sqlx::query!(
        r#"SELECT period_id, counted_on AS "counted_on: jiff_sqlx::Date", document_number,
                  responsible, note, created_at AS "created_at: jiff_sqlx::Timestamp"
           FROM se_stock_counts WHERE schema_id = $1 AND id = $2"#,
        schema,
        id,
    )
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-be29ba029838"))?;
    let lines = sqlx::query!(
        r#"SELECT item_id, book_quantity AS "book_quantity: StoredDecimal",
                  book_value_accounting AS "book_value_accounting: StoredDecimal",
                  counted_quantity AS "counted_quantity: StoredDecimal",
                  counted_value_accounting AS "counted_value_accounting: StoredDecimal"
           FROM se_count_lines WHERE schema_id = $1 AND count_id = $2 ORDER BY id"#,
        schema,
        id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(|line| {
        Ok(api::InventoryCountLine {
            item_id: line.item_id.to_string(),
            book_quantity: format_decimal(&line.book_quantity.0),
            book_value_accounting: storage::money_field(line.book_value_accounting, &accounting)?,
            counted_quantity: format_decimal(&line.counted_quantity.0),
            counted_value_accounting: storage::money_field(line.counted_value_accounting, &accounting)?,
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;
    Ok(api::InventoryCount {
        id: id.to_string(),
        period_id: row.period_id.to_string(),
        counted_on: row.counted_on.to_jiff().to_string(),
        document_number: row.document_number,
        responsible: row.responsible,
        note: row.note,
        lines,
        created_at: row.created_at.to_jiff().to_string(),
    })
}

/// Records a count. The book state of each item is taken by the server at the
/// period's closing date, so the count shows the difference it found.
pub(super) async fn save(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::SaveInventoryCountRequest,
) -> Result<api::InventoryCount, Status> {
    let key = RequestKey::new(
        &request.request_key,
        Operation::SaveInventoryCount,
        &request,
        actor,
    )?;
    if let Some(id) = key.existing(connection, schema).await? {
        return count(connection, schema, id).await;
    }
    let input = request
        .count
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-b6997a1e1acb"))?;
    if !input.id.is_empty() || !input.created_at.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-25a2d5f2f7b8",
        ));
    }
    let period =
        storage::open_period(connection, schema, model::id(&input.period_id, "period")?).await?;
    let counted_on = model::date(&input.counted_on, "count date")?;
    let document = model::text(&input.document_number, "document number", true, 256)?;
    let responsible = model::text(&input.responsible, "responsible person", true, 256)?;
    let note = model::text(&input.note, "note", false, 4096)?;
    if input.lines.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-893aadd952dd",
        ));
    }
    let accounting = storage::accounting_currency(connection, schema).await?;
    let mut items = BTreeSet::new();
    let mut lines = Vec::with_capacity(input.lines.len());
    for line in &input.lines {
        let item_id = model::id(&line.item_id, "register item")?;
        if !items.insert(item_id) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-e55ef6328c75",
            ));
        }
        let item =
            storage::register_item(connection, schema, item_id, Some(period.ends_on)).await?;
        let counted_quantity = model::decimal(&line.counted_quantity, "counted quantity")?;
        let counted_value = amounts::read_money_proto_in(line.counted_value_accounting.as_ref(), &accounting)?;
        if counted_quantity.is_sign_negative() || counted_value.is_negative() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-1bb9942031c5",
            ));
        }
        if item.quantity_unit.is_empty() && !counted_quantity.is_zero() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-fac1fa2abcb6",
            ));
        }
        lines.push((
            item_id,
            model::decimal(&item.quantity, "book quantity")?,
            amounts::read_money_proto_in(item.value_accounting.as_ref(), &accounting)?,
            counted_quantity,
            counted_value,
        ));
    }
    let id: i64 = sqlx::query_scalar!(
        "INSERT INTO se_stock_counts (schema_id, period_id, counted_on, document_number, responsible, note, created_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
        schema,
        period.id,
        counted_on.to_sqlx() as _,
        document,
        responsible,
        note,
        actor,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    for (item, book_quantity, book_value, counted_quantity, counted_value) in lines {
        sqlx::query!(
            "INSERT INTO se_count_lines
                 (schema_id, count_id, item_id, book_quantity, book_value_accounting, counted_quantity, counted_value_accounting)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
            schema,
            id,
            item,
            book_quantity,
            *book_value.amount(),
            counted_quantity,
            *counted_value.amount(),
        )
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    }
    key.complete(connection, schema, id).await?;
    count(connection, schema, id).await
}
