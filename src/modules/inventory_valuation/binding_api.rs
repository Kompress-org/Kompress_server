use common::field_type::FieldType;
use common::proto::komp_ac::{inventory_valuation as api, table_definition as td};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::auth::rbac;
use crate::column_types::money::format_decimal;

use super::binding::{Binding, Column};
use super::configuration_model::{AmountSemantics, BindingEffect, Ownership, PostingTrigger};

macro_rules! wire_enum {
    ($to:ident, $wire:ty, $domain:ty, {$($wire_variant:ident => $domain_variant:ident),+ $(,)?}) => {
        fn $to(value: $domain) -> i32 {
            match value { $(<$domain>::$domain_variant => <$wire>::$wire_variant as i32,)+ }
        }
    };
}

wire_enum!(effect_value, api::DocumentEffect, BindingEffect, {
    Opening => Opening, Receipt => Receipt, Delivery => Delivery, Scrap => Scrap, CustomerReturn => CustomerReturn,
    SupplierReturn => SupplierReturn, Transfer => Transfer, Dispatch => Dispatch, Arrival => Arrival,
    StockCount => StockCount, AcquisitionInvoice => AcquisitionInvoice, SalesInvoice => SalesInvoice,
    SalesCredit => SalesCredit, NoInventoryEffect => NoInventoryEffect,
});
wire_enum!(trigger_value, api::DocumentTrigger, PostingTrigger, { PostingFlag => BooleanTransition, RowWrite => RowWrite, QuantityContribution => QuantityContribution });
wire_enum!(basis_value, api::CostBasis, AmountSemantics, { LineTotal => LineTotal, UnitCost => UnitCost });
wire_enum!(ownership_value, api::StockOwnership, Ownership, { Profile => ProfileOwned, Flag => RequireOwnedFlag });

fn column_id(column: &Option<Column>) -> String {
    column
        .as_ref()
        .map(|column| column.id.to_string())
        .unwrap_or_default()
}

pub(super) async fn read(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    role: &str,
    id: i64,
) -> Result<api::DocumentBinding, Status> {
    let binding = Binding::load(&mut **tx, schema, id).await?;
    for table in std::iter::once(binding.source_table_id)
        .chain(binding.header_table_id)
        .chain(binding.item.target_table_id)
    {
        rbac::authorize_catalogue_read_on(&mut **tx, role, table).await?;
    }
    let (name, revision): (String, i64) = sqlx::query_as("SELECT name, row_revision FROM inventory_bindings WHERE schema_id = $1 AND id = $2 AND deleted = FALSE")
        .bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(api::DocumentBinding {
        id: id.to_string(),
        revision: revision.to_string(),
        name,
        source_table_id: binding.source_table_id.to_string(),
        header_table_id: binding
            .header_table_id
            .map(|id| id.to_string())
            .unwrap_or_default(),
        header_link_column_id: column_id(&binding.header_link),
        item_column_id: binding.item.id.to_string(),
        quantity_column_id: binding.quantity.id.to_string(),
        date_column_id: binding.date.id.to_string(),
        location_column_id: column_id(&binding.location),
        destination_column_id: column_id(&binding.destination),
        amount_column_id: column_id(&binding.amount),
        original_column_id: column_id(&binding.original),
        posting_column_id: column_id(&binding.posting),
        ownership_column_id: column_id(&binding.owned),
        provisional_column_id: column_id(&binding.provisional),
        estimate_reason_column_id: column_id(&binding.estimate_reason),
        estimate_date_column_id: column_id(&binding.estimate_date),
        accounting_date_column_id: column_id(&binding.accounting_date),
        effect: effect_value(binding.effect),
        trigger: trigger_value(binding.trigger),
        cost_basis: basis_value(binding.amount_semantics),
        ownership: ownership_value(binding.ownership),
        base_unit: binding.units.base,
        input_unit: binding.units.input,
        unit_numerator: format_decimal(&binding.units.numerator),
        unit_denominator: format_decimal(&binding.units.denominator),
        enabled: binding.enabled,
    })
}

pub(super) async fn fields(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
) -> Result<Vec<api::DocumentField>, Status> {
    let metadata: serde_json::Value =
        sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1")
            .bind(table)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    let definitions = serde_json::from_value::<Vec<td::ColumnDefinition>>(metadata)
        .map_err(crate::error::internal)?
        .into_iter()
        .map(crate::table_definition::models::ColumnDeclaration::from_request)
        .collect::<Result<Vec<_>, _>>()?;
    let rows = sqlx::query("SELECT column_meta.id, column_meta.display_name, column_meta.field_type, column_meta.currency, link.linked_table_id FROM table_definition_columns column_meta LEFT JOIN table_definition_links link ON link.column_id = column_meta.id WHERE column_meta.table_definition_id = $1 ORDER BY column_meta.id")
        .bind(table).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut fields = Vec::new();
    for row in rows {
        let name: String = row
            .try_get("display_name")
            .map_err(crate::error::internal)?;
        let linked: Option<i64> = row
            .try_get("linked_table_id")
            .map_err(crate::error::internal)?;
        let stored = crate::table_definition::models::read_field_type(&row, "field_type").map_err(crate::error::internal)?;
        let kind = if linked.is_some() {
            api::FieldKind::Link
        } else {
            match stored {
                FieldType::Text => api::FieldKind::Text,
                FieldType::Int | FieldType::BigInt => api::FieldKind::Integer,
                FieldType::Numeric => api::FieldKind::Decimal,
                FieldType::Money => api::FieldKind::Money,
                FieldType::Date => api::FieldKind::Date,
                FieldType::Instant(_) => api::FieldKind::Instant,
                FieldType::Boolean => api::FieldKind::Boolean,
                _ => continue,
            }
        };
        let ledger = definitions
            .iter()
            .find(|column| column.name == name)
            .map(|column| td::BooleanLedgerOperator::try_from(column.boolean_ledger))
            .transpose()
            .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-8a44d44ddaec"))?
            .is_some_and(|kind| kind != td::BooleanLedgerOperator::Unspecified);
        let quantity_ledger = definitions
            .iter()
            .find(|column| column.name == name)
            .is_some_and(|column| column.quantity_ledger);
        fields.push(api::DocumentField {
            id: row
                .try_get::<i64, _>("id")
                .map_err(crate::error::internal)?
                .to_string(),
            name,
            kind: kind as i32,
            linked_table_id: linked.map(|id| id.to_string()).unwrap_or_default(),
            currency: row
                .try_get::<Option<String>, _>("currency")
                .map_err(crate::error::internal)?
                .unwrap_or_default(),
            boolean_ledger: ledger,
            quantity_ledger,
        });
    }
    Ok(fields)
}
