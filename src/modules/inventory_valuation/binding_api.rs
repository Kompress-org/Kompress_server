use common::proto::komp_ac::{inventory_valuation as api, table_definition as td};
use sha2::{Digest, Sha256};
use sqlx::{Postgres, QueryBuilder, Row, Transaction};
use tonic::Status;

use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::{
    OperationContext, RowContext, RowMutation, RowPhase, TableContext,
};
use crate::catalog::shared::table_source;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};

use super::api_contract as contract;
use super::binding::{Binding, Column};
use super::configuration_model::{AmountSemantics, BindingEffect, Ownership, PostingTrigger};
use super::{configuration, operations, tables};

macro_rules! wire_enum {
    ($from:ident, $to:ident, $wire:ty, $domain:ty, {$($wire_variant:ident => $domain_variant:ident),+ $(,)?}) => {
        fn $from(value: i32) -> Result<$domain, Status> {
            match <$wire>::try_from(value) {
                $(Ok(<$wire>::$wire_variant) => Ok(<$domain>::$domain_variant),)+
                _ => Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-a9267162355d")),
            }
        }
        fn $to(value: $domain) -> i32 {
            match value { $(<$domain>::$domain_variant => <$wire>::$wire_variant as i32,)+ }
        }
    };
}

wire_enum!(effect, effect_value, api::DocumentEffect, BindingEffect, {
    Opening => Opening, Receipt => Receipt, Delivery => Delivery, Scrap => Scrap, CustomerReturn => CustomerReturn,
    SupplierReturn => SupplierReturn, Transfer => Transfer, Dispatch => Dispatch, Arrival => Arrival,
    StockCount => StockCount, AcquisitionInvoice => AcquisitionInvoice, SalesInvoice => SalesInvoice,
    SalesCredit => SalesCredit, NoInventoryEffect => NoInventoryEffect,
});
wire_enum!(trigger, trigger_value, api::DocumentTrigger, PostingTrigger, { PostingFlag => BooleanTransition, RowWrite => RowWrite, QuantityContribution => QuantityContribution });
wire_enum!(basis, basis_value, api::CostBasis, AmountSemantics, { LineTotal => LineTotal, UnitCost => UnitCost });
wire_enum!(ownership, ownership_value, api::StockOwnership, Ownership, { Profile => ProfileOwned, Flag => RequireOwnedFlag });

fn optional_id(value: &str) -> Result<Option<i64>, Status> {
    if value.is_empty() {
        Ok(None)
    } else {
        contract::id(value).map(Some)
    }
}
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
        unit_numerator: binding.units.numerator.normalize().to_string(),
        unit_denominator: binding.units.denominator.normalize().to_string(),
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
    let definitions: Vec<td::ColumnDefinition> =
        serde_json::from_value(metadata).map_err(crate::error::internal)?;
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
        let stored: String = row.try_get("field_type").map_err(crate::error::internal)?;
        let kind = if linked.is_some() {
            api::FieldKind::Link
        } else {
            match stored.to_ascii_lowercase().as_str() {
                "text" => api::FieldKind::Text,
                "int" | "bigint" => api::FieldKind::Integer,
                "numeric" => api::FieldKind::Decimal,
                "money" => api::FieldKind::Money,
                "date" => api::FieldKind::Date,
                "instant" => api::FieldKind::Instant,
                "boolean" => api::FieldKind::Boolean,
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

pub(super) async fn save(
    pool: &sqlx::PgPool,
    context: &OperationContext<'_>,
    input: api::SaveBindingRequest,
) -> Result<api::DocumentBinding, Status> {
    operations::authorize(pool, context, None).await?;
    let key = contract::key(&input.request_key)?;
    let input = input
        .binding
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-857cc47a12cb"))?;
    let mutation = if input.id.is_empty() {
        RowMutation::Insert
    } else {
        RowMutation::Update
    };
    rbac::authorize_table_for_role(
        pool,
        context.role,
        context.profile_name,
        tables::BINDINGS,
        if mutation == RowMutation::Insert {
            action::INSERT
        } else {
            action::UPDATE
        },
    )
    .await?;
    rbac::authorize_table_for_role(
        pool,
        context.role,
        context.profile_name,
        tables::BINDINGS,
        action::READ,
    )
    .await?;
    let effect = effect(input.effect)?;
    let trigger = trigger(input.trigger)?;
    let basis = basis(input.cost_basis)?;
    let ownership = ownership(input.ownership)?;
    let source = contract::id(&input.source_table_id)?;
    let header = optional_id(&input.header_table_id)?;
    let numerator = contract::decimal(&input.unit_numerator)?;
    let denominator = contract::decimal(&input.unit_denominator)?;
    let ids = [
        (
            "header_link_column_id",
            optional_id(&input.header_link_column_id)?,
        ),
        ("item_column_id", Some(contract::id(&input.item_column_id)?)),
        (
            "quantity_column_id",
            Some(contract::id(&input.quantity_column_id)?),
        ),
        ("date_column_id", Some(contract::id(&input.date_column_id)?)),
        (
            "location_column_id",
            optional_id(&input.location_column_id)?,
        ),
        (
            "destination_column_id",
            optional_id(&input.destination_column_id)?,
        ),
        ("amount_column_id", optional_id(&input.amount_column_id)?),
        (
            "original_column_id",
            optional_id(&input.original_column_id)?,
        ),
        ("posting_column_id", optional_id(&input.posting_column_id)?),
        (
            "ownership_column_id",
            optional_id(&input.ownership_column_id)?,
        ),
        (
            "provisional_column_id",
            optional_id(&input.provisional_column_id)?,
        ),
        (
            "estimate_reason_column_id",
            optional_id(&input.estimate_reason_column_id)?,
        ),
        (
            "estimate_date_column_id",
            optional_id(&input.estimate_date_column_id)?,
        ),
        (
            "accounting_date_column_id",
            optional_id(&input.accounting_date_column_id)?,
        ),
    ];
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema = operations::scope(&mut tx, context.profile_name).await?;
    for table in std::iter::once(source).chain(header) {
        rbac::authorize_catalogue_read_on(&mut *tx, context.role, table).await?;
    }
    let mut hasher = Sha256::new();
    hasher.update(b"inventory-save-binding-v1:");
    hasher.update(serde_json::to_vec(&input).map_err(crate::error::internal)?);
    let hash = hasher.finalize().to_vec();
    let reserved = sqlx::query("INSERT INTO table_data_post_idempotency (actor_id, idempotency_key, profile_name, table_name, request_hash) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (actor_id, idempotency_key) DO NOTHING")
        .bind(context.actor_id).bind(key).bind(context.profile_name).bind(tables::BINDINGS).bind(&hash).execute(&mut *tx).await.map_err(crate::error::internal)?.rows_affected() == 1;
    if !reserved {
        let (profile, table, previous, id): (String, String, Vec<u8>, Option<i64>) = sqlx::query_as("SELECT profile_name, table_name, request_hash, inserted_id FROM table_data_post_idempotency WHERE actor_id = $1 AND idempotency_key = $2")
            .bind(context.actor_id).bind(key).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
        if profile != context.profile_name || table != tables::BINDINGS || previous != hash {
            return Err(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-980f674b0edb",
            ));
        }
        let result = read(
            &mut tx,
            schema,
            context.role,
            id.ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-b424dca8e7ae"))?,
        )
        .await?;
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(result);
    }
    let table_id: i64 = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE")
        .bind(schema).bind(tables::BINDINGS).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    let mut query = if mutation == RowMutation::Insert {
        if !input.revision.is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-a7aaaf903233",
            ));
        }
        let mut query = QueryBuilder::<Postgres>::new(
            "INSERT INTO inventory_bindings (schema_id, name, source_table_id, header_table_id, effect, posting_trigger, amount_semantics, ownership, base_unit, input_unit, unit_numerator, unit_denominator, enabled",
        );
        for (name, _) in &ids {
            query.push(", ").push(*name);
        }
        query
            .push(") VALUES (")
            .push_bind(schema)
            .push(", ")
            .push_bind(&input.name)
            .push(", ")
            .push_bind(source)
            .push(", ")
            .push_bind(header)
            .push(", ")
            .push_bind(effect.storage())
            .push(", ")
            .push_bind(trigger.storage())
            .push(", ")
            .push_bind(basis.storage())
            .push(", ")
            .push_bind(ownership.storage())
            .push(", ")
            .push_bind(&input.base_unit)
            .push(", ")
            .push_bind(&input.input_unit)
            .push(", ")
            .push_bind(numerator)
            .push(", ")
            .push_bind(denominator)
            .push(", ")
            .push_bind(input.enabled);
        for (_, value) in &ids {
            query.push(", ").push_bind(*value);
        }
        query.push(")");
        query
    } else {
        let mut query = QueryBuilder::<Postgres>::new("UPDATE inventory_bindings SET name = ");
        query
            .push_bind(&input.name)
            .push(", source_table_id = ")
            .push_bind(source)
            .push(", header_table_id = ")
            .push_bind(header)
            .push(", effect = ")
            .push_bind(effect.storage())
            .push(", posting_trigger = ")
            .push_bind(trigger.storage())
            .push(", amount_semantics = ")
            .push_bind(basis.storage())
            .push(", ownership = ")
            .push_bind(ownership.storage())
            .push(", base_unit = ")
            .push_bind(&input.base_unit)
            .push(", input_unit = ")
            .push_bind(&input.input_unit)
            .push(", unit_numerator = ")
            .push_bind(numerator)
            .push(", unit_denominator = ")
            .push_bind(denominator)
            .push(", enabled = ")
            .push_bind(input.enabled);
        for (name, value) in &ids {
            query.push(", ").push(*name).push(" = ").push_bind(*value);
        }
        query
            .push(" WHERE schema_id = ")
            .push_bind(schema)
            .push(" AND id = ")
            .push_bind(contract::id(&input.id)?)
            .push(" AND row_revision = ")
            .push_bind(contract::id(&input.revision)?)
            .push(" AND deleted = FALSE");
        query
    };
    query.push(" RETURNING id, row_revision");
    let (id, revision): (i64, i64) = query
        .build_query_as()
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::Aborted, "server-af1351790127"))?;
    let table_source = table_source::load(&mut *tx, table_id).await?;
    let qualified = table_source.physical_relation();
    configuration::row(
        &mut tx,
        RowPhase::AfterWrite,
        &RowContext {
            table: TableContext {
                schema_id: schema,
                profile_name: context.profile_name,
                table_definition_id: table_id,
                table_name: tables::BINDINGS,
                qualified_table: &qualified,
            },
            mutation,
            record_id: Some(id),
            revision,
            actor_id: Some(context.actor_id),
            previous: None,
            changes: None,
            options: None,
        },
    )
    .await?;
    let result = read(&mut tx, schema, context.role, id).await?;
    enqueue_search_index_job(
        &mut tx,
        context.profile_name,
        tables::BINDINGS,
        id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(crate::error::internal)?;
    sqlx::query("UPDATE table_data_post_idempotency SET inserted_id = $1, row_revision = $2 WHERE actor_id = $3 AND idempotency_key = $4")
        .bind(id).bind(contract::id(&result.revision)?).bind(context.actor_id).bind(key).execute(&mut *tx).await.map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}
