//! Inventory count (inventarizácia) of the auxiliary registers. A count is
//! immutable evidence; the latest count of a period is the one compared with
//! the books at closing. Differences are settled by register movements.

use std::collections::BTreeSet;

use common::proto::komp_ac::single_entry_accounting as api;
use jiff_sqlx::ToSqlx;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::model;
use super::storage::{self, Operation, RequestKey};
use crate::column_types::money::{self as amounts, format_decimal};

pub(super) async fn counts(
    connection: &mut PgConnection,
    schema: i64,
    period: i64,
) -> Result<Vec<api::InventoryCount>, Status> {
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM single_entry_inventory_counts WHERE schema_id = $1 AND period_id = $2 ORDER BY id",
    )
    .bind(schema)
    .bind(period)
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
    let row =
        sqlx::query("SELECT * FROM single_entry_inventory_counts WHERE schema_id = $1 AND id = $2")
            .bind(schema)
            .bind(id)
            .fetch_optional(&mut *connection)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| Status::not_found("Inventory count not found"))?;
    let lines = sqlx::query(
        "SELECT item_id, book_quantity, book_value_accounting, counted_quantity, counted_value_accounting
         FROM single_entry_inventory_count_lines WHERE schema_id = $1 AND count_id = $2 ORDER BY id",
    )
    .bind(schema)
    .bind(id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(|line| {
        let number = |name| Ok::<_, Status>(format_decimal(&storage::amount(line, name)?));
        Ok(api::InventoryCountLine {
            item_id: storage::field::<i64>(line, "item_id")?.to_string(),
            book_quantity: number("book_quantity")?,
            book_value_accounting: storage::money_field(line, "book_value_accounting", &accounting)?,
            counted_quantity: number("counted_quantity")?,
            counted_value_accounting: storage::money_field(
                line,
                "counted_value_accounting",
                &accounting,
            )?,
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;
    Ok(api::InventoryCount {
        id: id.to_string(),
        period_id: storage::field::<i64>(&row, "period_id")?.to_string(),
        counted_on: storage::field::<jiff_sqlx::Date>(&row, "counted_on")?
            .to_jiff()
            .to_string(),
        document_number: storage::field(&row, "document_number")?,
        responsible: storage::field(&row, "responsible")?,
        note: storage::field(&row, "note")?,
        lines,
        created_at: storage::field::<jiff_sqlx::Timestamp>(&row, "created_at")?
            .to_jiff()
            .to_string(),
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
        .ok_or_else(|| Status::invalid_argument("An inventory count is required"))?;
    if !input.id.is_empty() || !input.created_at.is_empty() {
        return Err(Status::invalid_argument(
            "Inventory counts are immutable; record a new count",
        ));
    }
    let period =
        storage::open_period(connection, schema, model::id(&input.period_id, "period")?).await?;
    let counted_on = model::date(&input.counted_on, "count date")?;
    let document = model::text(&input.document_number, "document number", true, 256)?;
    let responsible = model::text(&input.responsible, "responsible person", true, 256)?;
    let note = model::text(&input.note, "note", false, 4096)?;
    if input.lines.is_empty() {
        return Err(Status::invalid_argument(
            "An inventory count needs at least one counted item",
        ));
    }
    let accounting = storage::accounting_currency(connection, schema).await?;
    let mut items = BTreeSet::new();
    let mut lines = Vec::with_capacity(input.lines.len());
    for line in &input.lines {
        let item_id = model::id(&line.item_id, "register item")?;
        if !items.insert(item_id) {
            return Err(Status::invalid_argument(
                "A register item may appear only once per count",
            ));
        }
        let item =
            storage::register_item(connection, schema, item_id, Some(period.ends_on)).await?;
        let counted_quantity = model::decimal(&line.counted_quantity, "counted quantity")?;
        let counted_value = amounts::read_money_proto_in(line.counted_value_accounting.as_ref(), &accounting)?;
        if counted_quantity.is_sign_negative() || counted_value.is_negative() {
            return Err(Status::invalid_argument(
                "A counted quantity or value cannot be negative",
            ));
        }
        if item.quantity_unit.is_empty() && !counted_quantity.is_zero() {
            return Err(Status::invalid_argument(
                "Specify a quantity unit before counting quantities",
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
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO single_entry_inventory_counts (schema_id, period_id, counted_on, document_number, responsible, note, created_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
    )
    .bind(schema)
    .bind(period.id)
    .bind(counted_on.to_sqlx())
    .bind(document)
    .bind(responsible)
    .bind(note)
    .bind(actor)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    for (item, book_quantity, book_value, counted_quantity, counted_value) in lines {
        sqlx::query(
            "INSERT INTO single_entry_inventory_count_lines
                 (schema_id, count_id, item_id, book_quantity, book_value_accounting, counted_quantity, counted_value_accounting)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(schema)
        .bind(id)
        .bind(item)
        .bind(book_quantity)
        .bind(*book_value.amount())
        .bind(counted_quantity)
        .bind(*counted_value.amount())
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    }
    key.complete(connection, schema, id).await?;
    count(connection, schema, id).await
}
