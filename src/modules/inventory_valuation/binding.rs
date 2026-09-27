use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::catalog::shared::table_source;
use crate::column_types::money::require_iso_currency_code;
use crate::column_types::money_calculation::{exact_decimal, rational};
use crate::column_types::stored_decimal;

use super::configuration_model::*;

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
            return Err(Status::invalid_argument(format!(
                "Inventory column {} has an incompatible type for its role",
                self.id
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct UnitConversion {
    pub base: String,
    pub input: String,
    pub numerator: Decimal,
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
                return Err(Status::invalid_argument(
                    "Stock units must contain 1 to 32 printable characters without surrounding whitespace",
                ));
            }
        }
        if self.numerator <= Decimal::ZERO || self.denominator <= Decimal::ZERO {
            return Err(Status::invalid_argument(
                "Unit conversion requires positive numerator and denominator",
            ));
        }
        if self.base == self.input && self.numerator != self.denominator {
            return Err(Status::invalid_argument(
                "The base unit cannot have a nonidentity conversion to itself",
            ));
        }
        Ok(())
    }

    pub fn convert(&self, quantity: Decimal) -> Result<Decimal, Status> {
        self.validate()?;
        if quantity < Decimal::ZERO {
            return Err(Status::invalid_argument(
                "Stock quantity cannot be negative",
            ));
        }
        exact_decimal(&(rational(quantity) * rational(self.numerator) / rational(self.denominator)))
            .map_err(Status::out_of_range)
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

impl Binding {
    pub async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        id: i64,
    ) -> Result<Self, Status> {
        let row = sqlx::query(
            "SELECT * FROM inventory_bindings WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
        )
        .bind(schema_id)
        .bind(id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Inventory binding not found"))?;
        let source_table_id: i64 = row
            .try_get("source_table_id")
            .map_err(crate::error::internal)?;
        let header_table_id: Option<i64> = row
            .try_get("header_table_id")
            .map_err(crate::error::internal)?;
        let mut tables = vec![source_table_id];
        tables.extend(header_table_id);
        tables.sort_unstable();
        tables.dedup();
        let locked: Vec<i64> = sqlx::query_scalar("SELECT id FROM table_definitions WHERE id = ANY($1) AND deleted = FALSE ORDER BY id FOR SHARE")
            .bind(&tables).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        if locked != tables {
            return Err(Status::invalid_argument(
                "Inventory source/header table is unavailable",
            ));
        }
        for table_id in &tables {
            let source = table_source::load(&mut *connection, *table_id).await?;
            if source.schema_id != schema_id {
                return Err(Status::invalid_argument(
                    "Inventory documents must belong to their valuation profile",
                ));
            }
        }
        let rows = sqlx::query(
            "SELECT column_meta.id, column_meta.table_definition_id, column_meta.physical_name,
                    column_meta.field_type, column_meta.currency, link.linked_table_id
             FROM table_definition_columns column_meta
             LEFT JOIN table_definition_links link ON link.column_id = column_meta.id
             WHERE column_meta.table_definition_id = ANY($1) ORDER BY column_meta.id",
        )
        .bind(&tables)
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        let ids = super::tables::BINDING_COLUMNS
            .iter()
            .map(|name| {
                row.try_get::<Option<i64>, _>(*name)
                    .map_err(crate::error::internal)
            })
            .collect::<Result<Vec<_>, Status>>()?
            .into_iter()
            .flatten()
            .collect::<BTreeSet<_>>();
        let mut columns = BTreeMap::new();
        for row in rows {
            let id = row.try_get("id").map_err(crate::error::internal)?;
            if !ids.contains(&id) {
                continue;
            }
            let target_table_id: Option<i64> = row
                .try_get("linked_table_id")
                .map_err(crate::error::internal)?;
            let field_type: String = row.try_get("field_type").map_err(crate::error::internal)?;
            let declared_link = crate::table_definition::models::link_target(&field_type).is_some();
            if declared_link != target_table_id.is_some() {
                return Err(Status::invalid_argument(
                    "Inventory link type and catalog target metadata disagree",
                ));
            }
            let kind = if target_table_id.is_some() {
                ColumnKind::Link
            } else {
                match field_type.to_ascii_lowercase().as_str() {
                    "text" => ColumnKind::Text,
                    "int" | "bigint" => ColumnKind::Integer,
                    "numeric" => ColumnKind::Decimal,
                    "money" => ColumnKind::Money,
                    "date" => ColumnKind::Date,
                    "instant" => ColumnKind::Instant,
                    "boolean" => ColumnKind::Boolean,
                    _ => {
                        return Err(Status::invalid_argument(format!(
                            "Column {id} cannot be used for the selected inventory role"
                        )));
                    }
                }
            };
            columns.insert(
                id,
                Column {
                    id,
                    table_id: row
                        .try_get("table_definition_id")
                        .map_err(crate::error::internal)?,
                    physical: row
                        .try_get("physical_name")
                        .map_err(crate::error::internal)?,
                    kind,
                    currency: row.try_get("currency").map_err(crate::error::internal)?,
                    target_table_id,
                },
            );
        }
        let required = |name: &str| -> Result<Column, Status> {
            let id: i64 = row.try_get(name).map_err(crate::error::internal)?;
            columns.get(&id).cloned().ok_or_else(|| {
                Status::invalid_argument(
                    "Inventory column is not in the configured source/header tables",
                )
            })
        };
        let optional = |name: &str| -> Result<Option<Column>, Status> {
            row.try_get::<Option<i64>, _>(name)
                .map_err(crate::error::internal)?
                .map(|id| {
                    columns.get(&id).cloned().ok_or_else(|| {
                        Status::invalid_argument(
                            "Inventory column is not in the configured source/header tables",
                        )
                    })
                })
                .transpose()
        };
        let text = |name: &str| {
            row.try_get::<String, _>(name)
                .map_err(crate::error::internal)
        };
        let binding = Self {
            id,
            schema_id,
            source_table_id,
            header_table_id,
            header_link: optional("header_link_column_id")?,
            item: required("item_column_id")?,
            quantity: required("quantity_column_id")?,
            date: required("date_column_id")?,
            location: optional("location_column_id")?,
            destination: optional("destination_column_id")?,
            amount: optional("amount_column_id")?,
            original: optional("original_column_id")?,
            posting: optional("posting_column_id")?,
            owned: optional("ownership_column_id")?,
            provisional: optional("provisional_column_id")?,
            estimate_reason: optional("estimate_reason_column_id")?,
            estimate_date: optional("estimate_date_column_id")?,
            accounting_date: optional("accounting_date_column_id")?,
            effect: BindingEffect::parse(&text("effect")?)?,
            trigger: PostingTrigger::parse(&text("posting_trigger")?)?,
            amount_semantics: AmountSemantics::parse(&text("amount_semantics")?)?,
            ownership: Ownership::parse(&text("ownership")?)?,
            units: UnitConversion {
                base: text("base_unit")?,
                input: text("input_unit")?,
                numerator: stored_decimal::read(&row, "unit_numerator")
                    .map_err(crate::error::internal)?,
                denominator: stored_decimal::read(&row, "unit_denominator")
                    .map_err(crate::error::internal)?,
            },
            enabled: row.try_get("enabled").map_err(crate::error::internal)?,
            preflight_fingerprint: row
                .try_get("preflight_fingerprint")
                .map_err(crate::error::internal)?,
        };
        binding.validate()?;
        if let Some(posting) = &binding.posting {
            let (definition, alias): (serde_json::Value, String) = sqlx::query_as(
                "SELECT definition.columns, column_meta.display_name FROM table_definitions definition
                 JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
                 WHERE definition.id = $1 AND column_meta.id = $2",
            ).bind(posting.table_id).bind(posting.id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
            let columns: Vec<common::proto::komp_ac::table_definition::ColumnDefinition> =
                serde_json::from_value(definition).map_err(crate::error::internal)?;
            if columns.iter().find(|column| column.name == alias).is_none_or(|column| !matches!(
                common::proto::komp_ac::table_definition::BooleanLedgerOperator::try_from(column.boolean_ledger),
                Ok(common::proto::komp_ac::table_definition::BooleanLedgerOperator::Unspecified)
            )) {
                return Err(Status::failed_precondition(
                    "Inventory posting requires an ordinary boolean field; a boolean-ledger projection cannot post a stock document",
                ));
            }
        }
        for column in columns
            .values()
            .filter(|column| column.kind == ColumnKind::Link)
        {
            let target = column
                .target_table_id
                .ok_or_else(|| Status::invalid_argument("Inventory link has no catalog target"))?;
            let linked = table_source::load(&mut *connection, target).await?;
            if linked.schema_id != schema_id
                && !(column.id == binding.item.id && linked.schema == GLOBAL_SCHEMA_NAME)
            {
                return Err(Status::invalid_argument(
                    "Only item directories may be shared; other inventory references must remain in this profile",
                ));
            }
        }
        Ok(binding)
    }

    pub fn validate(&self) -> Result<(), Status> {
        self.units.validate()?;
        if self.source_table_id <= 0 || self.schema_id <= 0 || self.id <= 0 {
            return Err(Status::invalid_argument(
                "Invalid inventory binding identity",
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
                return Err(Status::invalid_argument(
                    "Item, quantity, amount and original movement must come from the source line",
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
                return Err(Status::invalid_argument(
                    "Document lines require a valid link to a distinct header table",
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
                Status::invalid_argument("Inventory amount requires currency metadata")
            })?)
            .map_err(Status::invalid_argument)?;
        }
        if self.effect.requires_amount() && self.amount.is_none() {
            return Err(Status::invalid_argument(
                "This inventory document role requires an accepted amount column",
            ));
        }
        if self.effect.requires_original() && self.original.is_none() {
            return Err(Status::invalid_argument(
                "This inventory document role requires an original-movement link",
            ));
        }
        match (&self.provisional, &self.estimate_reason, &self.estimate_date) {
            (None, None, None) => {}
            (Some(flag), Some(reason), Some(date)) if self.effect == BindingEffect::Receipt => {
                flag.require(&[ColumnKind::Boolean])?;
                reason.require(&[ColumnKind::Text])?;
                date.require(&[ColumnKind::Date])?;
            }
            _ => return Err(Status::invalid_argument("Provisional receipts require a boolean flag, estimate reason and estimate date mapping")),
        }
        if let Some(date) = &self.accounting_date { date.require(&[ColumnKind::Date])?; }
        if matches!(
            self.effect,
            BindingEffect::Transfer | BindingEffect::Dispatch
        ) && (self.location.is_none() || self.destination.is_none())
        {
            return Err(Status::invalid_argument(
                "Transfers require source and destination location links",
            ));
        }
        if let (Some(from), Some(to)) = (&self.location, &self.destination) {
            if from.id == to.id || from.target_table_id != to.target_table_id {
                return Err(Status::invalid_argument(
                    "Transfer locations require distinct columns into the same location directory",
                ));
            }
        }
        match (self.trigger, &self.posting) {
            (PostingTrigger::Explicit, None) => {}
            (PostingTrigger::BooleanTransition, Some(column)) => {
                column.require(&[ColumnKind::Boolean])?;
                if column.table_id != self.header_table_id.unwrap_or(self.source_table_id) {
                    return Err(Status::invalid_argument(
                        "Posting state must belong to the document header when one is configured",
                    ));
                }
            }
            _ => {
                return Err(Status::invalid_argument(
                    "Boolean posting transitions require a posting column; explicit operations do not",
                ));
            }
        }
        match (self.ownership, &self.owned) {
            (Ownership::ProfileOwned, None) => {}
            (Ownership::RequireOwnedFlag, Some(column)) => {
                column.require(&[ColumnKind::Boolean])?
            }
            _ => {
                return Err(Status::invalid_argument(
                    "Ownership flag mapping must match the selected ownership policy",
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
        let roles = roles.chain(self.provisional.iter()).chain(self.estimate_reason.iter())
            .chain(self.estimate_date.iter()).chain(self.accounting_date.iter());
        let mut ids = BTreeSet::new();
        for column in roles {
            if column.id <= 0
                || column.physical.is_empty()
                || (column.table_id != self.source_table_id
                    && Some(column.table_id) != self.header_table_id)
                || (column.kind == ColumnKind::Link
                    && column.target_table_id.is_none_or(|id| id <= 0))
            {
                return Err(Status::invalid_argument(
                    "Inventory role has an invalid catalog identity",
                ));
            }
            if !ids.insert(column.id) {
                return Err(Status::invalid_argument(
                    "An inventory column cannot serve conflicting roles",
                ));
            }
        }
        Ok(())
    }

    pub fn fingerprint(&self) -> Result<String, Status> {
        let bytes = serde_json::to_vec(self).map_err(crate::error::internal)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
}
