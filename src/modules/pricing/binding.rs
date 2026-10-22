use common::field_type::FieldType;
use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_source;

use super::model::{ManualPricePolicy, MissingPricePolicy, Policy, SelectionStrategy};
use super::source::{self, PriceSource, SourceColumn};
use super::{records, tables};

#[derive(Clone, Debug)]
pub(super) struct FieldPath {
    pub via: Option<SourceColumn>,
    pub column: SourceColumn,
}

impl FieldPath {
    async fn load(
        connection: &mut PgConnection,
        own_columns: &[SourceColumn],
        via: Option<i64>,
        column_id: i64,
    ) -> Result<Self, Status> {
        match via {
            None => Ok(Self {
                via: None,
                column: source::column(own_columns, column_id)?,
            }),
            Some(via) => {
                let link = source::column(own_columns, via)?;
                let target = link.require_link()?;
                let columns = source::columns(connection, target).await?;
                Ok(Self {
                    via: Some(link),
                    column: source::column(&columns, column_id)?,
                })
            }
        }
    }

    pub(super) async fn value(
        &self,
        connection: &mut PgConnection,
        row: &PhysicalRow<String>,
    ) -> Result<String, Status> {
        let Some(link) = &self.via else {
            return Ok(row.get(&self.column.physical).cloned().unwrap_or_default());
        };
        let Some(row_id) = records::optional_id(row, &link.physical)? else {
            return Ok(String::new());
        };
        let version_column = link
            .version_column
            .as_deref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-f055af7a4c94"))?;
        let version = records::id(row, version_column)?;
        let target = records::read(connection, link.require_link()?, row_id, Some(version)).await?;
        Ok(target
            .get(&self.column.physical)
            .cloned()
            .unwrap_or_default())
    }
}

#[derive(Clone, Debug)]
pub(super) struct Binding {
    pub id: i64,
    pub revision: i64,
    pub name: String,
    pub table_id: i64,
    pub source: PriceSource,
    pub policy_id: i64,
    pub policy_version: i64,
    pub policy: Policy,
    pub default_list: Option<i64>,
    pub item: SourceColumn,
    pub customer: Option<FieldPath>,
    pub quantity: SourceColumn,
    pub date: FieldPath,
    pub price: SourceColumn,
}

impl Binding {
    pub(super) async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        id: i64,
    ) -> Result<Self, Status> {
        let row = sqlx::query(
            "SELECT name, row_revision, source_id, policy_id, policy_version, default_list_id,
                    sale_table_id, item_column_id, customer_link_column_id, customer_column_id,
                    quantity_column_id, date_link_column_id, date_column_id, price_column_id
             FROM pricing_bindings WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
        )
        .bind(schema_id)
        .bind(id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-a64818b9f6bc"))?;
        let table_id = row
            .try_get("sale_table_id")
            .map_err(crate::error::internal)?;
        let table = table_source::load(&mut *connection, table_id).await?;
        if table.schema_id != schema_id || tables::ALL.contains(&table.relation.as_str()) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-340b103b35f3",
            ));
        }
        let columns = source::columns(&mut *connection, table_id).await?;
        let own_column = |field: &str| {
            source::column(
                &columns,
                row.try_get(field).map_err(crate::error::internal)?,
            )
        };
        let source = PriceSource::load(
            &mut *connection,
            schema_id,
            row.try_get("source_id").map_err(crate::error::internal)?,
        )
        .await?;
        if source.table_id == table_id {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-2fdfe002b66e",
            ));
        }
        let item = own_column("item_column_id")?;
        if item.require_link()? != source.item.require_link()? {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-dba4ffc87cc4",
            ));
        }
        let quantity = own_column("quantity_column_id")?;
        quantity.require_type(&[FieldType::Numeric, FieldType::Int, FieldType::BigInt])?;
        let price = own_column("price_column_id")?;
        price.require_type(&[FieldType::Money])?;
        let currency = price.currency.as_deref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-d3e46e30c32d")
        })?;
        crate::column_types::money::require_iso_currency_code(currency)
            .map_err(Status::invalid_argument)?;
        let customer_id: Option<i64> = row
            .try_get("customer_column_id")
            .map_err(crate::error::internal)?;
        let via_customer: Option<i64> = row
            .try_get("customer_link_column_id")
            .map_err(crate::error::internal)?;
        let customer = match customer_id {
            Some(column) => {
                Some(FieldPath::load(&mut *connection, &columns, via_customer, column).await?)
            }
            None if via_customer.is_some() => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-d4925e301344",
                ));
            }
            None => None,
        };
        if let Some(customer) = &customer {
            let target = customer.column.require_link()?;
            if source
                .customer
                .as_ref()
                .is_some_and(|column| column.target_table != Some(target))
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-e5ad85aa000c",
                ));
            }
        } else if source.customer.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f6cbe9aad57a",
            ));
        }
        if let Some(assignments) =
            super::assignments::AssignmentSource::load(&mut *connection, schema_id, &source).await?
        {
            if customer.as_ref().map(|path| path.column.target_table)
                != Some(assignments.customer.target_table)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-2a961eb6628e",
                ));
            }
        }
        let date = FieldPath::load(
            &mut *connection,
            &columns,
            row.try_get("date_link_column_id")
                .map_err(crate::error::internal)?,
            row.try_get("date_column_id")
                .map_err(crate::error::internal)?,
        )
        .await?;
        date.column.require_type(&[FieldType::Date])?;
        let policy_id = row.try_get("policy_id").map_err(crate::error::internal)?;
        let policy_version = row
            .try_get("policy_version")
            .map_err(crate::error::internal)?;
        let policy =
            load_policy(&mut *connection, schema_id, policy_id, Some(policy_version)).await?;
        let default_list: Option<i64> = row
            .try_get("default_list_id")
            .map_err(crate::error::internal)?;
        if let Some(list_id) = default_list {
            let valid: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM price_lists WHERE schema_id = $1 AND id = $2 AND source_id = $3 AND deleted = FALSE)")
                .bind(schema_id).bind(list_id).bind(source.id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
            if !valid {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-fb350f0b20b4",
                ));
            }
        }
        let calculated: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $1 AND target_column = $2)
                 OR EXISTS (SELECT 1 FROM table_definition_link_projections WHERE output_column_id = $3)",
        ).bind(table_id).bind(&price.physical).bind(price.id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if calculated {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-15ba96dc6626",
            ));
        }
        Ok(Self {
            id,
            revision: row
                .try_get("row_revision")
                .map_err(crate::error::internal)?,
            name: row.try_get("name").map_err(crate::error::internal)?,
            table_id,
            source,
            policy_id,
            policy_version,
            policy,
            default_list,
            item,
            customer,
            quantity,
            date,
            price,
        })
    }
}

pub(super) async fn load_policy(
    connection: &mut PgConnection,
    schema_id: i64,
    policy_id: i64,
    version: Option<i64>,
) -> Result<Policy, Status> {
    let table: i64 = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE")
        .bind(schema_id).bind(tables::POLICIES).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    let row = records::read(connection, table, policy_id, version).await?;
    let required = records::text(&row, "require_manual_reason")?
        .parse::<bool>()
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-b9483a4ab27b"))?;
    Ok(Policy {
        selection: SelectionStrategy::parse(records::text(&row, "selection_strategy")?)?,
        missing: MissingPricePolicy::parse(records::text(&row, "missing_price")?)?,
        manual: ManualPricePolicy::parse(records::text(&row, "manual_price")?)?,
        require_manual_reason: required,
        rounding: records::text(&row, "rounding")?.parse().map_err(
            |error: serde::de::value::Error| Status::invalid_argument(error.to_string()),
        )?,
    })
}
