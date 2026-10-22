use common::field_type::FieldType;
use jiff::civil::Date;
use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::catalog::shared::table_source::{self, TableSource, quote};
use crate::column_types::{stored_decimal, stored_money};

use super::model::{PriceEntry, RecordIdentity, Validity};

#[derive(Clone, Debug)]
pub(super) struct SourceColumn {
    pub id: i64,
    pub physical: String,
    pub alias: String,
    pub field_type: FieldType,
    pub currency: Option<String>,
    pub target_table: Option<i64>,
    pub version_column: Option<String>,
}

impl SourceColumn {
    pub(super) fn require_link(&self) -> Result<i64, Status> {
        self.target_table.ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-ebd7ed9d6e82",
                &[("v0", format!("{}", self.alias))],
            )
        })
    }

    pub(super) fn require_type(&self, expected: &[FieldType]) -> Result<(), Status> {
        if expected
            .iter()
            .any(|kind| self.field_type == *kind)
        {
            Ok(())
        } else {
            Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-1baa03e84500",
                &[
                    ("v0", format!("{}", self.alias)),
                    ("v1", format!("{}", expected.iter().map(ToString::to_string).collect::<Vec<_>>().join(" or "))),
                ],
            ))
        }
    }
}

pub(super) async fn columns(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<Vec<SourceColumn>, Status> {
    sqlx::query(
        "SELECT column_meta.id, column_meta.physical_name, column_meta.display_name,
                column_meta.field_type, column_meta.currency, link.linked_table_id, link.version_column_name
         FROM table_definition_columns column_meta
         LEFT JOIN table_definition_links link ON link.column_id = column_meta.id
         WHERE column_meta.table_definition_id = $1 ORDER BY column_meta.ordinal",
    )
    .bind(table_id)
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)?
    .iter()
    .map(|row| {
        Ok(SourceColumn {
            id: row.try_get("id").map_err(crate::error::internal)?,
            physical: row
                .try_get("physical_name")
                .map_err(crate::error::internal)?,
            alias: row
                .try_get("display_name")
                .map_err(crate::error::internal)?,
            field_type: crate::table_definition::models::read_field_type(&row, "field_type").map_err(crate::error::internal)?,
            currency: row.try_get("currency").map_err(crate::error::internal)?,
                target_table: row
                .try_get("linked_table_id")
                    .map_err(crate::error::internal)?,
                version_column: row.try_get("version_column_name").map_err(crate::error::internal)?,
        })
    })
    .collect()
}

pub(super) fn column(columns: &[SourceColumn], id: i64) -> Result<SourceColumn, Status> {
    columns
        .iter()
        .find(|column| column.id == id)
        .cloned()
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-cf3e907b131a"))
}

#[derive(Clone, Debug)]
pub(super) struct PriceSource {
    pub id: i64,
    pub table_id: i64,
    pub table: TableSource,
    pub list: SourceColumn,
    pub item: SourceColumn,
    pub customer: Option<SourceColumn>,
    pub quantity: SourceColumn,
    pub price: SourceColumn,
    pub valid_from: Option<SourceColumn>,
    pub valid_until: Option<SourceColumn>,
}

impl PriceSource {
    pub(super) fn currency(&self) -> Result<&str, Status> {
        let currency = self.price.currency.as_deref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-154dfc3200ef")
        })?;
        crate::column_types::money::require_iso_currency_code(currency)
            .map_err(Status::invalid_argument)?;
        Ok(currency)
    }

    pub(super) async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        id: i64,
    ) -> Result<Self, Status> {
        let row = sqlx::query(
            "SELECT entry_table_id, list_column_id, item_column_id, customer_column_id,
                    quantity_column_id, price_column_id, valid_from_column_id, valid_until_column_id
             FROM pricing_sources WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
        )
        .bind(schema_id)
        .bind(id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-cb151c6598a5"))?;
        let table_id = row
            .try_get("entry_table_id")
            .map_err(crate::error::internal)?;
        let table = table_source::load(&mut *connection, table_id).await?;
        if table.schema_id != schema_id {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-4001d117b794",
            ));
        }
        let columns = columns(&mut *connection, table_id).await?;
        let required = |name: &str| -> Result<SourceColumn, Status> {
            column(&columns, row.try_get(name).map_err(crate::error::internal)?)
        };
        let optional = |name: &str| -> Result<Option<SourceColumn>, Status> {
            row.try_get::<Option<i64>, _>(name)
                .map_err(crate::error::internal)?
                .map(|id| column(&columns, id))
                .transpose()
        };
        let source = Self {
            id,
            table_id,
            table,
            list: required("list_column_id")?,
            item: required("item_column_id")?,
            customer: optional("customer_column_id")?,
            quantity: required("quantity_column_id")?,
            price: required("price_column_id")?,
            valid_from: optional("valid_from_column_id")?,
            valid_until: optional("valid_until_column_id")?,
        };
        let list_table = sqlx::query_scalar::<_, i64>(
            "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE",
        )
        .bind(schema_id)
        .bind(super::tables::LISTS)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if source.list.require_link()? != list_table {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-acea195499cc",
            ));
        }
        source.item.require_link()?;
        if let Some(customer) = &source.customer {
            customer.require_link()?;
        }
        source
            .quantity
            .require_type(&[FieldType::Numeric, FieldType::Int, FieldType::BigInt])?;
        source.price.require_type(&[FieldType::Money])?;
        source.currency()?;
        for date in [&source.valid_from, &source.valid_until]
            .into_iter()
            .flatten()
        {
            date.require_type(&[FieldType::Date])?;
        }
        let required_ids = [
            source.list.id,
            source.item.id,
            source.quantity.id,
            source.price.id,
        ];
        if required_ids
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>()
            .len()
            != required_ids.len()
            || source
                .customer
                .as_ref()
                .is_some_and(|customer| required_ids.contains(&customer.id))
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-0823c66e591a",
            ));
        }
        Ok(source)
    }

    pub(super) async fn entries(
        &self,
        connection: &mut PgConnection,
        list_id: i64,
    ) -> Result<Vec<PriceEntry>, Status> {
        let optional = |column: &Option<SourceColumn>, cast: &str| {
            column.as_ref().map_or_else(
                || format!("NULL::{cast}"),
                |column| format!("entry.{}::{cast}", quote(&column.physical)),
            )
        };
        let query = format!(
            "SELECT entry.id, entry.{item} AS item_id, {customer} AS customer_id,
                    entry.{quantity}::NUMERIC AS minimum_quantity, entry.{price} AS unit_price,
                    {valid_from} AS valid_from, {valid_until} AS valid_until
             FROM {source} entry WHERE entry.deleted = FALSE AND entry.{list} = $1 ORDER BY entry.id",
            item = quote(&self.item.physical),
            customer = optional(&self.customer, "BIGINT"),
            quantity = quote(&self.quantity.physical),
            price = quote(&self.price.physical),
            valid_from = optional(&self.valid_from, "DATE"),
            valid_until = optional(&self.valid_until, "DATE"),
            source = self.table.read_sql(),
            list = quote(&self.list.physical),
        );
        let currency = self.currency()?;
        let item_table = self.item.require_link()?;
        let customer_table = self
            .customer
            .as_ref()
            .map(SourceColumn::require_link)
            .transpose()?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(list_id)
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in &rows {
            let customer_id: Option<i64> =
                row.try_get("customer_id").map_err(crate::error::internal)?;
            let mut entry = PriceEntry {
                id: row.try_get("id").map_err(crate::error::internal)?,
                item: RecordIdentity::new(
                    item_table,
                    row.try_get("item_id").map_err(crate::error::internal)?,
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
                minimum_quantity: stored_decimal::read(row, "minimum_quantity")
                    .map_err(crate::error::internal)?,
                unit_price: stored_money::read_money(row, "unit_price", currency)?,
                validity: Validity {
                    from: read_date(row, "valid_from")?,
                    until: read_date(row, "valid_until")?,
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

pub(super) fn read_date(row: &sqlx::postgres::PgRow, column: &str) -> Result<Option<Date>, Status> {
    row.try_get::<Option<jiff_sqlx::Date>, _>(column)
        .map(|value| value.map(|date| date.to_jiff()))
        .map_err(crate::error::internal)
}
