use common::field_type::FieldType;
use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::PgConnection;
use tonic::Status;

use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::catalog::shared::table_source;
use crate::column_types::money::require_iso_currency_code;
use crate::column_types::stored_decimal;

use super::configuration_model::*;
use common::decimal::serde as decimal;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ColumnKind {
    Text,
    Integer,
    Decimal,
    Money,
    Date,
    Instant,
    Boolean,
    Link,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct Column {
    pub id: i64,
    pub table_id: i64,
    pub physical: String,
    pub kind: ColumnKind,
    pub currency: Option<String>,
    pub target_table_id: Option<i64>,
}

impl Column {
    fn require(&self, allowed: &[ColumnKind]) -> Result<(), Status> {
        if !allowed.contains(&self.kind) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-6f10bab34efe",
                &[("v0", format!("{}", self.id))],
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct UnitConversion {
    pub base: String,
    pub input: String,
    #[serde(with = "decimal")]
    pub numerator: Decimal,
    #[serde(with = "decimal")]
    pub denominator: Decimal,
}

impl UnitConversion {
    pub fn validate(&self) -> Result<(), Status> {
        for unit in [&self.base, &self.input] {
            if unit.is_empty()
                || unit != unit.trim()
                || unit.chars().count() > 32
                || unit.chars().any(char::is_control)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-90c2d846f42b",
                ));
            }
        }
        if self.numerator <= Decimal::ZERO || self.denominator <= Decimal::ZERO {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-4b1e5e3c8799",
            ));
        }
        if self.base == self.input && self.numerator != self.denominator {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-e2e51c426d0d",
            ));
        }
        Ok(())
    }

    pub fn convert(&self, quantity: Decimal) -> Result<Decimal, Status> {
        use num_bigint::BigInt;

        self.validate()?;
        if quantity < Decimal::ZERO {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-36235a5b1946",
            ));
        }
        quantity
            .checked_mul(self.numerator)
            .and_then(|value| value.checked_div(self.denominator))
            .filter(|result| {
                let left = BigInt::from(quantity.mantissa())
                    * BigInt::from(self.numerator.mantissa())
                    * BigInt::from(10).pow(result.scale() + self.denominator.scale());
                let right = BigInt::from(result.mantissa())
                    * BigInt::from(self.denominator.mantissa())
                    * BigInt::from(10).pow(quantity.scale() + self.numerator.scale());
                left == right
            })
            .ok_or_else(|| Status::out_of_range("Converted quantity exceeds Decimal precision"))
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct Binding {
    pub id: i64,
    pub schema_id: i64,
    pub source_table_id: i64,
    pub header_table_id: Option<i64>,
    pub header_link: Option<Column>,
    pub item: Column,
    pub quantity: Column,
    pub date: Column,
    pub location: Option<Column>,
    pub destination: Option<Column>,
    pub amount: Option<Column>,
    pub original: Option<Column>,
    pub posting: Option<Column>,
    pub owned: Option<Column>,
    pub provisional: Option<Column>,
    pub estimate_reason: Option<Column>,
    pub estimate_date: Option<Column>,
    pub accounting_date: Option<Column>,
    pub effect: BindingEffect,
    pub trigger: PostingTrigger,
    pub amount_semantics: AmountSemantics,
    pub ownership: Ownership,
    pub units: UnitConversion,
    #[serde(skip)]
    pub enabled: bool,
    #[serde(skip)]
    pub preflight_fingerprint: Option<String>,
}

pub(super) fn parse_stored_field_type(value: &str) -> Result<FieldType, sqlx::Error> {
    FieldType::parse(value).map_err(|error| sqlx::Error::ColumnDecode {
        index: "field_type".to_string(),
        source: Box::new(error),
    })
}

impl Binding {
    pub async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        id: i64,
    ) -> Result<Self, Status> {
        let row = sqlx::query!(
            "SELECT source_table_id, header_table_id, header_link_column_id, item_column_id, quantity_column_id,
                    date_column_id, location_column_id, destination_column_id, amount_column_id, original_column_id,
                    posting_column_id, ownership_column_id, provisional_column_id, estimate_reason_column_id,
                    estimate_date_column_id, accounting_date_column_id, effect, posting_trigger, amount_semantics,
                    ownership, base_unit, input_unit, unit_numerator AS \"unit_numerator: stored_decimal::StoredDecimal\",
                    unit_denominator AS \"unit_denominator: stored_decimal::StoredDecimal\", enabled, preflight_fingerprint
             FROM stock_inputs WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
            schema_id,
            id,
        )
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-4abc9cd74965"))?;
        let source_table_id: i64 = row.source_table_id;
        let header_table_id: Option<i64> = row.header_table_id;
        let mut tables = vec![source_table_id];
        tables.extend(header_table_id);
        tables.sort_unstable();
        tables.dedup();
        let available: Vec<i64> = sqlx::query_scalar!(
            "SELECT id AS \"id!\" FROM active_table_definitions WHERE id = ANY($1) ORDER BY id",
            tables.as_slice(),
        )
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        if available != tables {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-1e033ac50a27",
            ));
        }
        for table_id in &tables {
            let source = table_source::load(&mut *connection, *table_id).await?;
            if source.schema_id != schema_id {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-956f2a908584",
                ));
            }
        }
        let rows = sqlx::query!(
            r#"SELECT column_meta.id, column_meta.table_definition_id, column_meta.physical_name,
                    column_meta.field_type, column_meta.currency, link.linked_table_id AS "linked_table_id?"
             FROM table_definition_columns column_meta
             LEFT JOIN table_definition_links link ON link.column_id = column_meta.id
             WHERE column_meta.table_definition_id = ANY($1) AND column_meta.child_link_column_id IS NULL ORDER BY column_meta.id"#,
            tables.as_slice(),
        )
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        let ids = [
            row.header_link_column_id,
            Some(row.item_column_id),
            Some(row.quantity_column_id),
            Some(row.date_column_id),
            row.location_column_id,
            row.destination_column_id,
            row.amount_column_id,
            row.original_column_id,
            row.posting_column_id,
            row.ownership_column_id,
            row.provisional_column_id,
            row.estimate_reason_column_id,
            row.estimate_date_column_id,
            row.accounting_date_column_id,
        ]
        .into_iter()
        .flatten()
        .collect::<BTreeSet<_>>();
        let mut columns = BTreeMap::new();
        for row in rows {
            let id = row.id;
            if !ids.contains(&id) {
                continue;
            }
            let target_table_id: Option<i64> = row.linked_table_id;
            let field_type = parse_stored_field_type(&row.field_type).map_err(crate::error::internal)?;
            let declared_link = field_type.link_target().is_some();
            if declared_link != target_table_id.is_some() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-1c69d6c1f668",
                ));
            }
            let kind = if target_table_id.is_some() {
                ColumnKind::Link
            } else {
                match field_type {
                    FieldType::Text => ColumnKind::Text,
                    FieldType::Int | FieldType::BigInt => ColumnKind::Integer,
                    FieldType::Numeric => ColumnKind::Decimal,
                    FieldType::Money => ColumnKind::Money,
                    FieldType::Date => ColumnKind::Date,
                    FieldType::Instant(_) => ColumnKind::Instant,
                    FieldType::Boolean => ColumnKind::Boolean,
                    _ => {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-83d36ace0536",
                            &[("v0", format!("{}", id))],
                        ));
                    }
                }
            };
            columns.insert(
                id,
                Column {
                    id,
                    table_id: row.table_definition_id,
                    physical: row.physical_name,
                    kind,
                    currency: row.currency,
                    target_table_id,
                },
            );
        }
        let required = |id: i64| -> Result<Column, Status> {
            columns.get(&id).cloned().ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-81e07ceb01ae")
            })
        };
        let optional = |id: Option<i64>| id.map(required).transpose();
        let binding = Self {
            id,
            schema_id,
            source_table_id,
            header_table_id,
            header_link: optional(row.header_link_column_id)?,
            item: required(row.item_column_id)?,
            quantity: required(row.quantity_column_id)?,
            date: required(row.date_column_id)?,
            location: optional(row.location_column_id)?,
            destination: optional(row.destination_column_id)?,
            amount: optional(row.amount_column_id)?,
            original: optional(row.original_column_id)?,
            posting: optional(row.posting_column_id)?,
            owned: optional(row.ownership_column_id)?,
            provisional: optional(row.provisional_column_id)?,
            estimate_reason: optional(row.estimate_reason_column_id)?,
            estimate_date: optional(row.estimate_date_column_id)?,
            accounting_date: optional(row.accounting_date_column_id)?,
            effect: BindingEffect::parse(&row.effect)?,
            trigger: PostingTrigger::parse(&row.posting_trigger)?,
            amount_semantics: AmountSemantics::parse(&row.amount_semantics)?,
            ownership: Ownership::parse(&row.ownership)?,
            units: UnitConversion {
                base: row.base_unit,
                input: row.input_unit,
                numerator: row.unit_numerator.0,
                denominator: row.unit_denominator.0,
            },
            enabled: row.enabled,
            preflight_fingerprint: row.preflight_fingerprint,
        };
        binding.validate()?;
        for column in columns
            .values()
            .filter(|column| column.kind == ColumnKind::Link)
        {
            let target = column.target_table_id.ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-594feb546cdd")
            })?;
            let linked = table_source::load(&mut *connection, target).await?;
            if linked.schema_id != schema_id
                && !(column.id == binding.item.id && linked.schema == GLOBAL_SCHEMA_NAME)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-1c94169ef249",
                ));
            }
        }
        Ok(binding)
    }

    pub fn validate(&self) -> Result<(), Status> {
        self.units.validate()?;
        if self.source_table_id <= 0 || self.schema_id <= 0 || self.id <= 0 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-da1e3b8137df",
            ));
        }
        self.item.require(&[ColumnKind::Link])?;
        self.quantity
            .require(&[ColumnKind::Integer, ColumnKind::Decimal])?;
        self.date
            .require(&[ColumnKind::Date, ColumnKind::Instant])?;
        for column in [&self.item, &self.quantity]
            .into_iter()
            .chain(self.amount.iter())
            .chain(self.original.iter())
        {
            if column.table_id != self.source_table_id {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-44dde2d6746b",
                ));
            }
        }
        match (self.header_table_id, &self.header_link) {
            (None, None) => {}
            (Some(header), Some(link))
                if header != self.source_table_id
                    && link.table_id == self.source_table_id
                    && link.target_table_id == Some(header) => {}
            _ => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-b754b93df8f7",
                ));
            }
        }
        for column in self
            .location
            .iter()
            .chain(self.destination.iter())
            .chain(self.original.iter())
        {
            column.require(&[ColumnKind::Link])?;
        }
        if let Some(amount) = &self.amount {
            amount.require(&[ColumnKind::Money])?;
            require_iso_currency_code(amount.currency.as_deref().ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-1d8785dbd00d")
            })?)
            .map_err(Status::invalid_argument)?;
        }
        if self.effect.requires_amount() && self.amount.is_none() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-e5e63f6b10c8",
            ));
        }
        if self.effect.requires_original() && self.original.is_none() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-6b0ee9240879",
            ));
        }
        match (
            &self.provisional,
            &self.estimate_reason,
            &self.estimate_date,
        ) {
            (None, None, None) => {}
            (Some(flag), Some(reason), Some(date))
                if matches!(self.effect, BindingEffect::Opening | BindingEffect::Receipt) =>
            {
                flag.require(&[ColumnKind::Boolean])?;
                reason.require(&[ColumnKind::Text])?;
                date.require(&[ColumnKind::Date])?;
            }
            _ => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-e96ee0335b42",
                ));
            }
        }
        if let Some(date) = &self.accounting_date {
            date.require(&[ColumnKind::Date])?;
        }
        if matches!(
            self.effect,
            BindingEffect::Transfer | BindingEffect::Dispatch
        ) && (self.location.is_none() || self.destination.is_none())
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-2b6e3de9db72",
            ));
        }
        if let (Some(from), Some(to)) = (&self.location, &self.destination) {
            if from.id == to.id || from.target_table_id != to.target_table_id {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-ee92953e9fba",
                ));
            }
        }
        match (self.trigger, &self.posting) {
            (PostingTrigger::RowWrite | PostingTrigger::QuantityContribution, None) => {}
            (PostingTrigger::BooleanTransition, Some(column)) => {
                column.require(&[ColumnKind::Boolean])?;
                if column.table_id != self.header_table_id.unwrap_or(self.source_table_id) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-06b5f971b9e6",
                    ));
                }
            }
            _ => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-cec1c9dfe007",
                ));
            }
        }
        match (self.ownership, &self.owned) {
            (Ownership::ProfileOwned, None) => {}
            (Ownership::RequireOwnedFlag, Some(column)) => {
                column.require(&[ColumnKind::Boolean])?
            }
            _ => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-671d70405259",
                ));
            }
        }
        let roles = [&self.item, &self.quantity, &self.date]
            .into_iter()
            .chain(self.header_link.iter())
            .chain(self.location.iter())
            .chain(self.destination.iter())
            .chain(self.amount.iter())
            .chain(self.original.iter())
            .chain(self.posting.iter())
            .chain(self.owned.iter());
        let roles = roles
            .chain(self.provisional.iter())
            .chain(self.estimate_reason.iter())
            .chain(self.estimate_date.iter())
            .chain(self.accounting_date.iter());
        let mut ids = BTreeSet::new();
        for column in roles {
            if column.id <= 0
                || column.physical.is_empty()
                || (column.table_id != self.source_table_id
                    && Some(column.table_id) != self.header_table_id)
                || (column.kind == ColumnKind::Link
                    && column.target_table_id.is_none_or(|id| id <= 0))
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-c14ef00544a4",
                ));
            }
            if !ids.insert(column.id) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-b97b2eb9308c",
                ));
            }
        }
        Ok(())
    }

    pub fn fingerprint(&self) -> Result<String, Status> {
        let bytes = serde_json::to_vec(self).map_err(crate::error::internal)?;
        Ok(crate::digest::sha256_hex(&bytes))
    }
}
