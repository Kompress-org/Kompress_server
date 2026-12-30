use sqlx::PgConnection;
use tonic::Status;

use crate::catalog::repo::columns::StoredColumn;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_source;
use crate::catalog::shared::typed_column::{
    DateKind, LinkMeta, MoneyMeta, NumberKind, TypedColumn,
};

use super::model::{ManualPricePolicy, MissingPricePolicy, Policy, SelectionStrategy};
use super::source::{self, PriceSource};
use super::{records, tables};

#[derive(Clone, Debug)]
pub(super) struct BoundColumn<K> {
    pub id: i64,
    pub alias: String,
    pub handle: TypedColumn<K>,
}

impl<K> BoundColumn<K> {
    fn new(meta: &StoredColumn, handle: TypedColumn<K>) -> Self {
        Self {
            id: meta.id,
            alias: meta.display_name.clone(),
            handle,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct FieldPath<K> {
    pub via: Option<BoundColumn<LinkMeta>>,
    pub column: BoundColumn<K>,
}

impl<K> FieldPath<K> {
    async fn load(
        connection: &mut PgConnection,
        table: i64,
        own_columns: &[StoredColumn],
        via: Option<i64>,
        column_id: i64,
        resolve: impl FnOnce(&StoredColumn, i64) -> Result<TypedColumn<K>, Status>,
    ) -> Result<Self, Status> {
        match via {
            None => {
                let meta = source::column(own_columns, column_id)?;
                Ok(Self {
                    via: None,
                    column: BoundColumn::new(meta, resolve(meta, table)?),
                })
            }
            Some(via) => {
                let link = source::column(own_columns, via)?;
                let handle = source::link(link, table)?;
                let target = handle.target_table_id();
                let columns = source::columns(connection, target).await?;
                let meta = source::column(&columns, column_id)?;
                Ok(Self {
                    via: Some(BoundColumn::new(link, handle)),
                    column: BoundColumn::new(meta, resolve(meta, target)?),
                })
            }
        }
    }

    pub(super) fn input_physical(&self) -> &str {
        self.via
            .as_ref()
            .map_or(self.column.handle.physical(), |link| link.handle.physical())
    }

    pub(super) async fn value(
        &self,
        connection: &mut PgConnection,
        row: &PhysicalRow<String>,
        selections: &[(String, Option<i64>)],
    ) -> Result<String, Status> {
        let physical = self.column.handle.physical();
        let Some(link) = &self.via else {
            return Ok(row.get(physical).cloned().unwrap_or_default());
        };
        let Some(target) = records::read_link_target(connection, row, &link.handle, selections).await? else {
            return Ok(String::new());
        };
        Ok(target.get(physical).cloned().unwrap_or_default())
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
    pub item: BoundColumn<LinkMeta>,
    pub customer: Option<FieldPath<LinkMeta>>,
    pub quantity: BoundColumn<NumberKind>,
    pub date: FieldPath<DateKind>,
    pub price: BoundColumn<MoneyMeta>,
}

impl Binding {
    pub(super) fn currency(&self) -> Result<&'static rusty_money::iso::Currency, Status> {
        self.price.handle.fixed_currency().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-391b57fd0f11")
        })
    }

    pub(super) async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        id: i64,
    ) -> Result<Self, Status> {
        let row = sqlx::query!(
            "SELECT name, row_revision, source_id, policy_id, policy_version, default_list_id,
                    sale_table_id, item_column_id, customer_link_column_id, customer_column_id,
                    quantity_column_id, date_link_column_id, date_column_id, price_column_id
             FROM price_links WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
            schema_id,
            id,
        )
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-a64818b9f6bc"))?;
        let table_id = row.sale_table_id;
        let table = table_source::load(&mut *connection, table_id).await?;
        if table.schema_id != schema_id || tables::ALL.contains(&table.relation.as_str()) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-340b103b35f3",
            ));
        }
        let columns = source::columns(&mut *connection, table_id).await?;
        let own_column = |id| source::column(&columns, id);
        let source = PriceSource::load(
            &mut *connection,
            schema_id,
            row.source_id,
        )
        .await?;
        if source.table_id == table_id {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-2fdfe002b66e",
            ));
        }
        let item_meta = own_column(row.item_column_id)?;
        let item = source::link(item_meta, table_id)?;
        if item.target_table_id() != source.item.target_table_id() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-dba4ffc87cc4",
            ));
        }
        let quantity_meta = own_column(row.quantity_column_id)?;
        let quantity = source::number(quantity_meta, table_id)?;
        let price_meta = own_column(row.price_column_id)?;
        let price = source::money(price_meta, table_id, || {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-d3e46e30c32d")
        })?;
        let customer_id: Option<i64> = row.customer_column_id;
        let via_customer: Option<i64> = row.customer_link_column_id;
        let customer = match customer_id {
            Some(column) => Some(
                FieldPath::load(
                    &mut *connection,
                    table_id,
                    &columns,
                    via_customer,
                    column,
                    source::link,
                )
                .await?,
            ),
            None if via_customer.is_some() => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-d4925e301344",
                ));
            }
            None => None,
        };
        if let Some(customer) = &customer {
            let target = customer.column.handle.target_table_id();
            if source
                .customer
                .as_ref()
                .is_some_and(|column| column.target_table_id() != target)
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
            if customer.as_ref().map(|path| path.column.handle.target_table_id())
                != Some(assignments.customer.target_table_id())
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-2a961eb6628e",
                ));
            }
        }
        let date = FieldPath::load(
            &mut *connection,
            table_id,
            &columns,
            row.date_link_column_id,
            row.date_column_id,
            source::date,
        )
        .await?;
        let policy_id = row.policy_id;
        let policy_version = row.policy_version;
        let binding_table = crate::catalog::repo::tables::id_in_schema(
            &mut *connection, schema_id, tables::BINDINGS,
        ).await.and_then(crate::catalog::repo::required).map_err(crate::error::internal)?;
        let accepted = accepted_policy(connection, binding_table, id, policy_id, policy_version).await?;
        let policy = parse_policy(&accepted)?;
        let default_list: Option<i64> = row.default_list_id;
        if let Some(list_id) = default_list {
            let valid: bool = sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM price_lists WHERE schema_id = $1 AND id = $2 AND source_id = $3 AND deleted = FALSE) AS "exists!""#,
                schema_id, list_id, source.id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
            if !valid {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-fb350f0b20b4",
                ));
            }
        }
        let calculated: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $1 AND target_column = $2)
                 OR EXISTS (SELECT 1 FROM table_definition_link_projections WHERE output_column_id = $3) AS "exists!""#, table_id, price.physical(), price_meta.id,
        ).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if calculated {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-15ba96dc6626",
            ));
        }
        Ok(Self {
            id,
            revision: row.row_revision,
            name: row.name,
            table_id,
            source,
            policy_id,
            policy_version,
            policy,
            default_list,
            item: BoundColumn::new(item_meta, item),
            customer,
            quantity: BoundColumn::new(quantity_meta, quantity),
            date,
            price: BoundColumn::new(price_meta, price),
        })
    }
}

pub(super) async fn accepted_policy(
    connection: &mut PgConnection,
    table: i64,
    binding: i64,
    policy: i64,
    version: i64,
) -> Result<PhysicalRow<String>, Status> {
    let positions = crate::tables_data::operations::link_positions::stored(connection, table, binding).await?;
    let pin = positions.get("policy_version")
        .filter(|pin| pin.id == policy && pin.revision == version)
        .ok_or_else(|| crate::error::data_loss("Missing accepted pricing policy"))?;
    records::accepted(connection, pin).await
}

pub(super) async fn load_policy(
    connection: &mut PgConnection,
    schema_id: i64,
    policy_id: i64,
    version: Option<i64>,
) -> Result<Policy, Status> {
    let table: i64 =
        crate::catalog::repo::tables::id_in_schema(&mut *connection, schema_id, tables::POLICIES)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(crate::error::internal)?;
    let row = records::read(connection, table, policy_id, version).await?;
    parse_policy(&row)
}

pub(super) fn parse_policy(row: &PhysicalRow<String>) -> Result<Policy, Status> {
    let required = records::text(row, "require_manual_reason")?
        .parse::<bool>()
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-b9483a4ab27b"))?;
    Ok(Policy {
        selection: SelectionStrategy::parse(records::text(row, "selection_strategy")?)?,
        missing: MissingPricePolicy::parse(records::text(row, "missing_price")?)?,
        manual: ManualPricePolicy::parse(records::text(row, "manual_price")?)?,
        require_manual_reason: required,
        rounding: records::text(row, "rounding")?.parse().map_err(
            |error: serde::de::value::Error| Status::invalid_argument(error.to_string()),
        )?,
    })
}
