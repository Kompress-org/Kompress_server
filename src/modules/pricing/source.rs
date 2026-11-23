use common::field_type::FieldType;
use jiff::civil::Date;
use sqlx::{PgConnection, Row, postgres::PgRow};
use tonic::Status;

use crate::catalog::repo::columns::StoredColumn;
use crate::catalog::shared::table_source::{self, TableSource};
use crate::catalog::shared::typed_column::{
    ColumnMismatch, DateColumn, LinkColumn, MoneyColumn, NumberColumn, RowReadable,
};

use super::model::{PriceEntry, RecordIdentity, Validity};

pub(super) use crate::catalog::repo::columns::by_table as columns;

fn type_error(column: &StoredColumn, expected: &[FieldType]) -> Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-1baa03e84500",
        &[
            ("v0", column.display_name.clone()),
            ("v1", expected.iter().map(ToString::to_string).collect::<Vec<_>>().join(" or ")),
        ],
    )
}

pub(super) fn link(column: &StoredColumn, table: i64) -> Result<LinkColumn, Status> {
    LinkColumn::resolve(column, table).map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-ebd7ed9d6e82",
            &[("v0", column.display_name.clone())],
        )
    })
}

pub(super) fn number(column: &StoredColumn, table: i64) -> Result<NumberColumn, Status> {
    NumberColumn::resolve(column, table)
        .map_err(|_| type_error(column, &[FieldType::Numeric, FieldType::Int, FieldType::BigInt]))
}

pub(super) fn date(column: &StoredColumn, table: i64) -> Result<DateColumn, Status> {
    DateColumn::resolve(column, table).map_err(|_| type_error(column, &[FieldType::Date]))
}

pub(super) fn money(
    column: &StoredColumn,
    table: i64,
    missing_currency: impl FnOnce() -> Status,
) -> Result<MoneyColumn, Status> {
    if column.field_type != FieldType::Money {
        return Err(type_error(column, &[FieldType::Money]));
    }
    MoneyColumn::resolve_fixed(column, table).map_err(|error| match error {
        ColumnMismatch::MissingFixedCurrency => missing_currency(),
        ColumnMismatch::InvalidCurrency(message) => Status::invalid_argument(message),
        other => other.into_internal("pricing money"),
    })
}

pub(super) fn column(columns: &[StoredColumn], id: i64) -> Result<&StoredColumn, Status> {
    columns
        .iter()
        .find(|column| column.id == id)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-cf3e907b131a"))
}

#[derive(Clone, Debug)]
pub(super) struct PriceSource {
    pub id: i64,
    pub table_id: i64,
    pub table: TableSource,
    pub list: LinkColumn,
    pub list_alias: String,
    pub item: LinkColumn,
    pub customer: Option<LinkColumn>,
    quantity: NumberColumn,
    price: MoneyColumn,
    valid_from: Option<DateColumn>,
    valid_until: Option<DateColumn>,
}

impl PriceSource {
    pub(super) fn currency(&self) -> Result<&str, Status> {
        self.price
            .fixed_currency()
            .map(|currency| currency.iso_alpha_code)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-154dfc3200ef")
            })
    }

    pub(super) async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        id: i64,
    ) -> Result<Self, Status> {
        let row = sqlx::query!(
            "SELECT entry_table_id, list_column_id, item_column_id, customer_column_id,
                    quantity_column_id, price_column_id, valid_from_column_id, valid_until_column_id
             FROM sources WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
            schema_id,
            id,
        )
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-cb151c6598a5"))?;
        let table_id = row.entry_table_id;
        let table = table_source::load(&mut *connection, table_id).await?;
        if table.schema_id != schema_id {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-4001d117b794",
            ));
        }
        let columns = columns(&mut *connection, table_id).await?;
        let required = |id| column(&columns, id);
        let optional = |id: Option<i64>| id.map(required).transpose();
        let list_meta = required(row.list_column_id)?;
        let item_meta = required(row.item_column_id)?;
        let customer_meta = optional(row.customer_column_id)?;
        let quantity_meta = required(row.quantity_column_id)?;
        let price_meta = required(row.price_column_id)?;
        let from_meta = optional(row.valid_from_column_id)?;
        let until_meta = optional(row.valid_until_column_id)?;
        let list_table = crate::catalog::repo::tables::id_in_schema(
            &mut *connection,
            schema_id,
            super::tables::LISTS,
        )
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::internal)?;
        let list = link(list_meta, table_id)?;
        if list.target_table_id() != list_table {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-acea195499cc",
            ));
        }
        let item = link(item_meta, table_id)?;
        let customer = customer_meta.map(|column| link(column, table_id)).transpose()?;
        let quantity = number(quantity_meta, table_id)?;
        let price = money(price_meta, table_id, || {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-154dfc3200ef")
        })?;
        let valid_from = from_meta.map(|column| date(column, table_id)).transpose()?;
        let valid_until = until_meta.map(|column| date(column, table_id)).transpose()?;
        let required_ids = [list_meta.id, item_meta.id, quantity_meta.id, price_meta.id];
        if required_ids
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>()
            .len()
            != required_ids.len()
            || customer_meta.is_some_and(|customer| required_ids.contains(&customer.id))
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-0823c66e591a",
            ));
        }
        Ok(Self {
            id,
            table_id,
            table,
            list,
            list_alias: list_meta.display_name.clone(),
            item,
            customer,
            quantity,
            price,
            valid_from,
            valid_until,
        })
    }

    pub(super) async fn entries(
        &self,
        connection: &mut PgConnection,
        list_id: i64,
    ) -> Result<Vec<PriceEntry>, Status> {
        let date = |column: &Option<DateColumn>| {
            column.as_ref().map_or_else(
                || "NULL::DATE".to_owned(),
                |column| format!("{}::DATE", column.qualified("entry")),
            )
        };
        let query = format!(
            "SELECT entry.id, {item} AS item_id, {customer} AS customer_id,
                    {quantity} AS minimum_quantity, {price} AS unit_price,
                    {valid_from} AS valid_from, {valid_until} AS valid_until
             FROM {source} entry WHERE entry.deleted = FALSE AND {list} = $1 ORDER BY entry.id",
            item = self.item.qualified("entry"),
            customer = self.customer.as_ref().map_or_else(
                || "NULL::BIGINT".to_owned(),
                |column| format!("{}::BIGINT", column.qualified("entry")),
            ),
            quantity = self.quantity.qualified("entry"),
            price = self.price.qualified("entry"),
            valid_from = date(&self.valid_from),
            valid_until = date(&self.valid_until),
            source = self.table.read_sql(),
            list = self.list.qualified("entry"),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(list_id)
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        let customer_table = self.customer.as_ref().map(LinkColumn::target_table_id);
        let mut entries = Vec::with_capacity(rows.len());
        for row in &rows {
            let customer_id = match &self.customer {
                Some(column) => column.read_from_row(row, "customer_id")?,
                None => row.try_get("customer_id").map_err(crate::error::internal)?,
            };
            let mut entry = PriceEntry {
                id: row.try_get("id").map_err(crate::error::internal)?,
                item: RecordIdentity::new(
                    self.item.target_table_id(),
                    read_required(&self.item, row, "item_id")?,
                )?,
                customer: customer_id
                    .map(|id| {
                        RecordIdentity::new(
                            customer_table.ok_or_else(|| {
                                crate::i18n::status(tonic::Code::DataLoss, "server-1e0f51c19c0d")
                            })?,
                            id,
                        )
                    })
                    .transpose()?,
                minimum_quantity: read_required(&self.quantity, row, "minimum_quantity")?,
                unit_price: read_required(&self.price, row, "unit_price")?,
                validity: Validity {
                    from: read_date(self.valid_from.as_ref(), row, "valid_from")?,
                    until: read_date(self.valid_until.as_ref(), row, "valid_until")?,
                },
            };
            if let Some(customer) = entry.customer {
                entry.customer =
                    Some(super::identity::canonical(&mut *connection, customer).await?);
            }
            entries.push(entry);
        }
        Ok(entries)
    }
}

pub(super) fn read_date(
    column: Option<&DateColumn>,
    row: &PgRow,
    alias: &str,
) -> Result<Option<Date>, Status> {
    column
        .map(|column| column.read_from_row(row, alias))
        .transpose()
        .map(Option::flatten)
}

pub(super) fn read_required<T>(
    column: &impl RowReadable<Value = Option<T>>,
    row: &PgRow,
    alias: &str,
) -> Result<T, Status> {
    column.read_from_row(row, alias)?.ok_or_else(|| {
        crate::error::internal(format!("Unexpected NULL in pricing column '{alias}'"))
    })
}
