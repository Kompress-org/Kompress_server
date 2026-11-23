//! Typed handles and declarations for dynamic `table_definitions` columns.
//!
//! Dynamic tables cannot be checked by `sqlx::query!`, because their schemas
//! live in `table_definitions` rather than SQL migrations. This module preserves
//! the column-type proof established at metadata resolution time:
//!
//! - [`TypedColumn<K>`] can only be constructed by validating a [`StoredColumn`]
//!   (or resolving a module-owned [`ColumnSpec<K>`]) against the catalog.
//! - [`read_cell`], [`read_existing_cell`], [`distinct_values`],
//!   [`any_column_is_null`], and [`has_broken_link`] check table ownership,
//!   quote identifiers, enforce explicit [`RowVisibility`] and [`RowLock`], and
//!   decode values into typed Rust domain values (`IsoMoney`, `jiff`, `Decimal`,
//!   etc.).
//! - Complex multi-table SQL queries can format [`TypedColumn::quoted`] /
//!   [`TypedColumn::qualified`] and decode columns via
//!   [`TypedColumn::read_from_row`] or [`MoneyColumn::read_from_row_in`].

use std::marker::PhantomData;

use common::field_type::FieldType;
use jiff::Timestamp;
use jiff::civil::Date;
use rust_decimal::Decimal;
use rusty_money::iso::Currency;
use sqlx::postgres::PgRow;
use sqlx::{PgExecutor, Row};
use tonic::Status;

use crate::capabilities::contracts::TableContext;
use crate::catalog::repo::columns::StoredColumn;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::table_source::TableSource;
use crate::column_types::money::{IsoMoney, require_iso_currency_code};
use crate::column_types::{stored_decimal, stored_money};

/// Why a stored catalog column failed validation against an expected typed role.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnMismatch {
    WrongTable {
        expected: i64,
        actual: i64,
    },
    WrongFieldType {
        expected: &'static str,
        actual: FieldType,
    },
    MissingLinkTarget,
    WrongLinkTarget {
        expected: i64,
        actual: i64,
    },
    MissingFixedCurrency,
    InvalidCurrency(String),
}

impl ColumnMismatch {
    pub fn into_internal(self, role: &str) -> Status {
        crate::error::internal(format!("Column mismatch for {role}: {self:?}"))
    }
}

/// Whether a dynamic table read filters out soft-deleted rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowVisibility {
    /// Only live rows (`deleted = FALSE`).
    Live,
    /// All rows, regardless of `deleted`.
    Any,
}

/// Row-level lock clause on a dynamic table read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowLock {
    None,
    ForShare,
    ForUpdate,
}

impl RowLock {
    fn sql(self) -> &'static str {
        match self {
            Self::None => "",
            Self::ForShare => " FOR SHARE",
            Self::ForUpdate => " FOR UPDATE",
        }
    }
}

/// A resolved physical table target for typed dynamic queries.
#[derive(Clone, Debug)]
pub struct ResolvedTable {
    table_id: i64,
    relation: String,
    scope_predicate: Option<String>,
}

impl ResolvedTable {
    pub fn from_source(table_id: i64, source: &TableSource) -> Self {
        let scope = source.scope_predicate();
        Self {
            table_id,
            relation: source.physical_relation(),
            scope_predicate: (scope != "TRUE").then_some(scope),
        }
    }

    pub(crate) fn from_context(table: &TableContext<'_>) -> Self {
        Self {
            table_id: table.table_definition_id,
            relation: table.qualified_table.to_string(),
            scope_predicate: None,
        }
    }

    pub fn table_id(&self) -> i64 {
        self.table_id
    }

    pub fn relation(&self) -> &str {
        &self.relation
    }

    fn require_owner(&self, column: ColumnRef<'_>) -> Result<(), Status> {
        if column.table_id != self.table_id {
            return Err(crate::error::internal(format!(
                "Typed column '{}' belongs to table {}, not table {}",
                column.physical_name, column.table_id, self.table_id
            )));
        }
        Ok(())
    }

    fn where_predicates(&self, visibility: RowVisibility) -> Vec<String> {
        let mut predicates = Vec::new();
        if let Some(scope) = &self.scope_predicate {
            predicates.push(format!("({scope})"));
        }
        if visibility == RowVisibility::Live {
            predicates.push("deleted = FALSE".to_string());
        }
        predicates
    }
}

/// Untyped reference to a validated [`TypedColumn`], for column-existence/null checks.
#[derive(Clone, Copy, Debug)]
pub struct ColumnRef<'a> {
    table_id: i64,
    physical_name: &'a str,
}

impl<'a> ColumnRef<'a> {
    pub fn quoted(self) -> String {
        quote_identifier(self.physical_name)
    }
}

/// Where a [`MoneyColumn`] gets its ISO currency from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MoneyCurrency {
    /// Fixed ISO currency on `table_definition_columns.currency`.
    Fixed(&'static Currency),
    /// Row-level currency stored in a sibling physical column on the same row.
    RowColumn(String),
    /// Currency supplied by a linked record (e.g. account denomination currency).
    External,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TextKind;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IntegerKind {
    is_bigint: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecimalKind;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DateKind;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimestampKind;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BooleanKind;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumberStorage {
    Numeric,
    Int,
    BigInt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NumberKind {
    storage: NumberStorage,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkMeta {
    target_table_id: i64,
    version_column: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoneyMeta {
    currency: MoneyCurrency,
}

/// A validated dynamic column handle. Constructors are private to this module
/// so handles only come from catalog metadata or verified module specs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypedColumn<K> {
    table_id: i64,
    column_id: Option<i64>,
    physical_name: String,
    meta: K,
}

pub type TextColumn = TypedColumn<TextKind>;
pub type LinkColumn = TypedColumn<LinkMeta>;
pub type IntegerColumn = TypedColumn<IntegerKind>;
pub type DecimalColumn = TypedColumn<DecimalKind>;
pub type NumberColumn = TypedColumn<NumberKind>;
pub type MoneyColumn = TypedColumn<MoneyMeta>;
pub type DateColumn = TypedColumn<DateKind>;
pub type TimestampColumn = TypedColumn<TimestampKind>;
pub type BooleanColumn = TypedColumn<BooleanKind>;

impl<K> TypedColumn<K> {
    pub fn table_id(&self) -> i64 {
        self.table_id
    }

    pub fn column_id(&self) -> Option<i64> {
        self.column_id
    }

    pub fn physical(&self) -> &str {
        &self.physical_name
    }

    pub fn quoted(&self) -> String {
        quote_identifier(&self.physical_name)
    }

    pub fn qualified(&self, table_alias: &str) -> String {
        format!("{table_alias}.{}", self.quoted())
    }

    pub fn as_ref(&self) -> ColumnRef<'_> {
        ColumnRef {
            table_id: self.table_id,
            physical_name: &self.physical_name,
        }
    }
}

fn check_table(meta: &StoredColumn, expected_table_id: i64) -> Result<(), ColumnMismatch> {
    if meta.table_definition_id != expected_table_id {
        return Err(ColumnMismatch::WrongTable {
            expected: expected_table_id,
            actual: meta.table_definition_id,
        });
    }
    Ok(())
}

impl TextColumn {
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        if meta.field_type != FieldType::Text {
            return Err(ColumnMismatch::WrongFieldType {
                expected: "TEXT",
                actual: meta.field_type.clone(),
            });
        }
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: TextKind,
        })
    }
}

impl IntegerColumn {
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        let is_bigint = match meta.field_type {
            FieldType::Int => false,
            FieldType::BigInt => true,
            _ => {
                return Err(ColumnMismatch::WrongFieldType {
                    expected: "INT or BIGINT",
                    actual: meta.field_type.clone(),
                });
            }
        };
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: IntegerKind { is_bigint },
        })
    }
}

impl DecimalColumn {
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        if meta.field_type != FieldType::Numeric {
            return Err(ColumnMismatch::WrongFieldType {
                expected: "NUMERIC",
                actual: meta.field_type.clone(),
            });
        }
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: DecimalKind,
        })
    }
}

impl DateColumn {
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        if meta.field_type != FieldType::Date {
            return Err(ColumnMismatch::WrongFieldType {
                expected: "DATE",
                actual: meta.field_type.clone(),
            });
        }
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: DateKind,
        })
    }
}

impl TimestampColumn {
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        if !matches!(meta.field_type, FieldType::Instant(_)) {
            return Err(ColumnMismatch::WrongFieldType {
                expected: "INSTANT",
                actual: meta.field_type.clone(),
            });
        }
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: TimestampKind,
        })
    }
}

impl BooleanColumn {
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        if meta.field_type != FieldType::Boolean {
            return Err(ColumnMismatch::WrongFieldType {
                expected: "BOOLEAN",
                actual: meta.field_type.clone(),
            });
        }
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: BooleanKind,
        })
    }
}

impl NumberColumn {
    /// Resolves a `NUMERIC`, `INT`, or `BIGINT` column, decoding into `Decimal`.
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        let storage = match meta.field_type {
            FieldType::Numeric => NumberStorage::Numeric,
            FieldType::Int => NumberStorage::Int,
            FieldType::BigInt => NumberStorage::BigInt,
            _ => {
                return Err(ColumnMismatch::WrongFieldType {
                    expected: "NUMERIC, INT, or BIGINT",
                    actual: meta.field_type.clone(),
                });
            }
        };
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: NumberKind { storage },
        })
    }
}

/// A validated column holding either a calendar `DATE` or a UTC `INSTANT`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TemporalColumn {
    Date(DateColumn),
    Instant(TimestampColumn),
}

impl TemporalColumn {
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        match meta.field_type {
            FieldType::Date => DateColumn::resolve(meta, expected_table_id).map(Self::Date),
            FieldType::Instant(_) => {
                TimestampColumn::resolve(meta, expected_table_id).map(Self::Instant)
            }
            _ => Err(ColumnMismatch::WrongFieldType {
                expected: "DATE or INSTANT",
                actual: meta.field_type.clone(),
            }),
        }
    }

    pub fn table_id(&self) -> i64 {
        match self {
            Self::Date(column) => column.table_id(),
            Self::Instant(column) => column.table_id(),
        }
    }

    pub fn column_id(&self) -> Option<i64> {
        match self {
            Self::Date(column) => column.column_id(),
            Self::Instant(column) => column.column_id(),
        }
    }

    pub fn physical(&self) -> &str {
        match self {
            Self::Date(column) => column.physical(),
            Self::Instant(column) => column.physical(),
        }
    }

    pub fn quoted(&self) -> String {
        match self {
            Self::Date(column) => column.quoted(),
            Self::Instant(column) => column.quoted(),
        }
    }

    pub fn qualified(&self, table_alias: &str) -> String {
        match self {
            Self::Date(column) => column.qualified(table_alias),
            Self::Instant(column) => column.qualified(table_alias),
        }
    }

    pub fn is_instant(&self) -> bool {
        matches!(self, Self::Instant(_))
    }
}

impl LinkColumn {
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        let target_table_id = meta
            .linked_table_id
            .ok_or(ColumnMismatch::MissingLinkTarget)?;
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: LinkMeta {
                target_table_id,
                version_column: meta.link_version_column.clone(),
            },
        })
    }

    pub fn resolve_to(
        meta: &StoredColumn,
        expected_table_id: i64,
        expected_target_table_id: i64,
    ) -> Result<Self, ColumnMismatch> {
        let column = Self::resolve(meta, expected_table_id)?;
        if column.meta.target_table_id != expected_target_table_id {
            return Err(ColumnMismatch::WrongLinkTarget {
                expected: expected_target_table_id,
                actual: column.meta.target_table_id,
            });
        }
        Ok(column)
    }

    pub fn target_table_id(&self) -> i64 {
        self.meta.target_table_id
    }

    pub fn version_column(&self) -> Option<&str> {
        self.meta.version_column.as_deref()
    }
}

impl MoneyColumn {
    /// Resolves a `MONEY` column that must carry a valid fixed ISO currency.
    pub fn resolve_fixed(
        meta: &StoredColumn,
        expected_table_id: i64,
    ) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        if !meta.field_type.is_money() {
            return Err(ColumnMismatch::WrongFieldType {
                expected: "MONEY",
                actual: meta.field_type.clone(),
            });
        }
        let code = meta
            .currency
            .as_deref()
            .ok_or(ColumnMismatch::MissingFixedCurrency)?;
        let currency = require_iso_currency_code(code).map_err(ColumnMismatch::InvalidCurrency)?;
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: MoneyMeta {
                currency: MoneyCurrency::Fixed(currency),
            },
        })
    }

    /// Resolves any `MONEY` column (fixed currency, row currency column, or
    /// linked-source currency).
    pub fn resolve(meta: &StoredColumn, expected_table_id: i64) -> Result<Self, ColumnMismatch> {
        check_table(meta, expected_table_id)?;
        if !meta.field_type.is_money() {
            return Err(ColumnMismatch::WrongFieldType {
                expected: "MONEY",
                actual: meta.field_type.clone(),
            });
        }
        let currency = if let Some(code) = meta.currency.as_deref() {
            MoneyCurrency::Fixed(
                require_iso_currency_code(code).map_err(ColumnMismatch::InvalidCurrency)?,
            )
        } else if meta.currency_source_link.is_some() {
            MoneyCurrency::External
        } else if let Some(column) = meta.currency_column.as_ref() {
            MoneyCurrency::RowColumn(column.clone())
        } else {
            MoneyCurrency::External
        };
        Ok(Self {
            table_id: meta.table_definition_id,
            column_id: Some(meta.id),
            physical_name: meta.physical_name.clone(),
            meta: MoneyMeta { currency },
        })
    }

    pub fn currency(&self) -> &MoneyCurrency {
        &self.meta.currency
    }

    pub fn fixed_currency(&self) -> Option<&'static Currency> {
        match self.meta.currency {
            MoneyCurrency::Fixed(currency) => Some(currency),
            _ => None,
        }
    }

    /// Decodes a money column from `row` under `alias` in an externally resolved
    /// ISO currency (for row-currency columns backed by a joined source row).
    pub fn read_from_row_in(
        &self,
        row: &PgRow,
        alias: &str,
        currency: &str,
    ) -> Result<Option<IsoMoney>, Status> {
        if let MoneyCurrency::Fixed(fixed) = self.meta.currency {
            let expected = require_iso_currency_code(currency).map_err(crate::error::internal)?;
            if fixed != expected {
                return Err(crate::error::data_loss(format!(
                    "Money column '{}' uses {}, expected {}",
                    self.physical_name, fixed.iso_alpha_code, expected.iso_alpha_code
                )));
            }
        }
        stored_money::read_optional_money(row, alias, currency)
    }
}

/// Decodes a single typed column from a `PgRow` under `alias`.
pub trait RowReadable {
    type Value;

    fn select_sql(&self) -> Result<String, Status>;
    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Self::Value, Status>;
}

impl RowReadable for TextColumn {
    type Value = Option<String>;

    fn select_sql(&self) -> Result<String, Status> {
        Ok(format!("{} AS value", self.quoted()))
    }

    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Option<String>, Status> {
        row.try_get(alias).map_err(|error| {
            crate::error::internal(format!("Failed to read text '{alias}': {error}"))
        })
    }
}

impl RowReadable for LinkColumn {
    type Value = Option<i64>;

    fn select_sql(&self) -> Result<String, Status> {
        Ok(format!("{} AS value", self.quoted()))
    }

    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Option<i64>, Status> {
        row.try_get(alias).map_err(|error| {
            crate::error::internal(format!("Failed to read link '{alias}': {error}"))
        })
    }
}

impl RowReadable for IntegerColumn {
    type Value = Option<i64>;

    fn select_sql(&self) -> Result<String, Status> {
        Ok(format!("{} AS value", self.quoted()))
    }

    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Option<i64>, Status> {
        if self.meta.is_bigint {
            row.try_get(alias)
        } else {
            row.try_get::<Option<i32>, _>(alias)
                .map(|value| value.map(i64::from))
        }
        .map_err(|error| {
            crate::error::internal(format!("Failed to read integer '{alias}': {error}"))
        })
    }
}

impl RowReadable for DecimalColumn {
    type Value = Option<Decimal>;

    fn select_sql(&self) -> Result<String, Status> {
        Ok(format!("{} AS value", self.quoted()))
    }

    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Option<Decimal>, Status> {
        stored_decimal::read_optional(row, alias).map_err(|error| {
            crate::error::internal(format!("Failed to read decimal '{alias}': {error}"))
        })
    }
}

impl RowReadable for NumberColumn {
    type Value = Option<Decimal>;

    fn select_sql(&self) -> Result<String, Status> {
        Ok(format!("{} AS value", self.quoted()))
    }

    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Option<Decimal>, Status> {
        match self.meta.storage {
            NumberStorage::Numeric => stored_decimal::read_optional(row, alias),
            NumberStorage::Int => row
                .try_get::<Option<i32>, _>(alias)
                .map(|value| value.map(Decimal::from)),
            NumberStorage::BigInt => row
                .try_get::<Option<i64>, _>(alias)
                .map(|value| value.map(Decimal::from)),
        }
        .map_err(|error| {
            crate::error::internal(format!("Failed to read numeric '{alias}': {error}"))
        })
    }
}

impl RowReadable for DateColumn {
    type Value = Option<Date>;

    fn select_sql(&self) -> Result<String, Status> {
        Ok(format!("{} AS value", self.quoted()))
    }

    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Option<Date>, Status> {
        row.try_get::<Option<jiff_sqlx::Date>, _>(alias)
            .map(|value| value.map(jiff_sqlx::Date::to_jiff))
            .map_err(|error| {
                crate::error::internal(format!("Failed to read date '{alias}': {error}"))
            })
    }
}

impl RowReadable for TimestampColumn {
    type Value = Option<Timestamp>;

    fn select_sql(&self) -> Result<String, Status> {
        Ok(format!("{} AS value", self.quoted()))
    }

    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Option<Timestamp>, Status> {
        row.try_get::<Option<jiff_sqlx::Timestamp>, _>(alias)
            .map(|value| value.map(jiff_sqlx::Timestamp::to_jiff))
            .map_err(|error| {
                crate::error::internal(format!("Failed to read timestamp '{alias}': {error}"))
            })
    }
}

impl RowReadable for BooleanColumn {
    type Value = Option<bool>;

    fn select_sql(&self) -> Result<String, Status> {
        Ok(format!("{} AS value", self.quoted()))
    }

    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Option<bool>, Status> {
        row.try_get(alias).map_err(|error| {
            crate::error::internal(format!("Failed to read boolean '{alias}': {error}"))
        })
    }
}

impl RowReadable for MoneyColumn {
    type Value = Option<IsoMoney>;

    fn select_sql(&self) -> Result<String, Status> {
        match &self.meta.currency {
            MoneyCurrency::Fixed(_) => Ok(format!("{} AS value", self.quoted())),
            MoneyCurrency::RowColumn(currency_column) => Ok(format!(
                "{} AS value, {}",
                self.quoted(),
                quote_identifier(currency_column),
            )),
            MoneyCurrency::External => Err(crate::error::internal(format!(
                "Money column '{}' uses an external currency; call read_from_row_in",
                self.physical_name
            ))),
        }
    }

    fn read_from_row(&self, row: &PgRow, alias: &str) -> Result<Option<IsoMoney>, Status> {
        match &self.meta.currency {
            MoneyCurrency::Fixed(currency) => {
                stored_money::read_optional_money(row, alias, currency.iso_alpha_code)
            }
            MoneyCurrency::RowColumn(currency_column) => {
                stored_money::read_optional_money_pair(row, alias, currency_column)
            }
            MoneyCurrency::External => Err(crate::error::internal(format!(
                "Money column '{}' uses an external currency; call read_from_row_in",
                self.physical_name
            ))),
        }
    }
}

/// Static column specification for a module-owned dynamic column (Idea 2).
///
/// The same constant drives both column declaration/expansion (`schema.rs`) and
/// catalog resolution into a [`TypedColumn<K>`].
#[derive(Clone, Copy, Debug)]
pub struct ColumnSpec<K> {
    default_name: &'static str,
    link_target: Option<&'static str>,
    _kind: PhantomData<K>,
}

pub type TextColumnSpec = ColumnSpec<TextKind>;
pub type DateColumnSpec = ColumnSpec<DateKind>;
pub type MoneyColumnSpec = ColumnSpec<MoneyMeta>;
pub type LinkColumnSpec = ColumnSpec<LinkMeta>;

impl<K> ColumnSpec<K> {
    pub const fn name(&self) -> &'static str {
        self.default_name
    }
}

impl TextColumnSpec {
    pub const fn new(default_name: &'static str) -> Self {
        Self {
            default_name,
            link_target: None,
            _kind: PhantomData,
        }
    }

    pub fn field_type(&self) -> FieldType {
        FieldType::Text
    }

    pub fn resolve(
        &self,
        meta: &StoredColumn,
        expected_table_id: i64,
    ) -> Result<TextColumn, ColumnMismatch> {
        TextColumn::resolve(meta, expected_table_id)
    }
}

impl DateColumnSpec {
    pub const fn new(default_name: &'static str) -> Self {
        Self {
            default_name,
            link_target: None,
            _kind: PhantomData,
        }
    }

    pub fn field_type(&self) -> FieldType {
        FieldType::Date
    }

    pub fn resolve(
        &self,
        meta: &StoredColumn,
        expected_table_id: i64,
    ) -> Result<DateColumn, ColumnMismatch> {
        DateColumn::resolve(meta, expected_table_id)
    }
}

impl MoneyColumnSpec {
    pub const fn new(default_name: &'static str) -> Self {
        Self {
            default_name,
            link_target: None,
            _kind: PhantomData,
        }
    }

    pub fn field_type(&self) -> FieldType {
        FieldType::Money
    }

    pub fn resolve(
        &self,
        meta: &StoredColumn,
        expected_table_id: i64,
    ) -> Result<MoneyColumn, ColumnMismatch> {
        MoneyColumn::resolve(meta, expected_table_id)
    }
}

impl LinkColumnSpec {
    pub const fn new(default_name: &'static str, target_table: &'static str) -> Self {
        Self {
            default_name,
            link_target: Some(target_table),
            _kind: PhantomData,
        }
    }

    pub fn field_type(&self) -> FieldType {
        FieldType::Link(self.link_target.unwrap_or_default().into())
    }

    pub fn resolve(
        &self,
        meta: &StoredColumn,
        expected_table_id: i64,
    ) -> Result<LinkColumn, ColumnMismatch> {
        LinkColumn::resolve(meta, expected_table_id)
    }
}

fn select_column_sql<K>(
    target: &ResolvedTable,
    column: &TypedColumn<K>,
    visibility: RowVisibility,
    lock: RowLock,
) -> Result<String, Status>
where
    TypedColumn<K>: RowReadable,
{
    target.require_owner(column.as_ref())?;
    let mut predicates = vec!["id = $1".to_string()];
    predicates.extend(target.where_predicates(visibility));
    Ok(format!(
        "SELECT {} FROM {} WHERE {}{}",
        column.select_sql()?,
        target.relation(),
        predicates.join(" AND "),
        lock.sql(),
    ))
}

/// Reads a single typed column for `row_id`, returning `Ok(None)` when no row
/// matches `(row_id, visibility)`.
pub async fn read_cell<K>(
    executor: impl PgExecutor<'_>,
    target: &ResolvedTable,
    row_id: i64,
    column: &TypedColumn<K>,
    visibility: RowVisibility,
    lock: RowLock,
) -> Result<Option<<TypedColumn<K> as RowReadable>::Value>, Status>
where
    TypedColumn<K>: RowReadable,
{
    let sql = select_column_sql(target, column, visibility, lock)?;
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(row_id)
        .fetch_optional(executor)
        .await
        .map_err(crate::error::internal)?;
    row.map(|row| column.read_from_row(&row, "value"))
        .transpose()
}

/// Reads a single typed column for a row that must exist.
pub async fn read_existing_cell<K>(
    executor: impl PgExecutor<'_>,
    target: &ResolvedTable,
    row_id: i64,
    column: &TypedColumn<K>,
    visibility: RowVisibility,
    lock: RowLock,
) -> Result<<TypedColumn<K> as RowReadable>::Value, Status>
where
    TypedColumn<K>: RowReadable,
{
    let sql = select_column_sql(target, column, visibility, lock)?;
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(row_id)
        .fetch_one(executor)
        .await
        .map_err(crate::error::internal)?;
    column.read_from_row(&row, "value")
}

/// Returns every distinct value stored in `column` under `visibility`.
pub async fn distinct_values<K>(
    executor: impl PgExecutor<'_>,
    target: &ResolvedTable,
    column: &TypedColumn<K>,
    visibility: RowVisibility,
) -> Result<Vec<<TypedColumn<K> as RowReadable>::Value>, Status>
where
    TypedColumn<K>: RowReadable,
{
    target.require_owner(column.as_ref())?;
    let predicates = target.where_predicates(visibility);
    let where_clause = if predicates.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", predicates.join(" AND "))
    };
    let sql = format!(
        "SELECT DISTINCT {} FROM {}{}",
        column.select_sql()?,
        target.relation(),
        where_clause,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .fetch_all(executor)
        .await
        .map_err(crate::error::internal)?;
    rows.iter()
        .map(|row| column.read_from_row(row, "value"))
        .collect()
}

/// Whether any row in `target` (under `visibility`) has `NULL` in any of `columns`.
pub async fn any_column_is_null(
    executor: impl PgExecutor<'_>,
    target: &ResolvedTable,
    columns: &[ColumnRef<'_>],
    visibility: RowVisibility,
) -> Result<bool, Status> {
    if columns.is_empty() {
        return Ok(false);
    }
    let mut null_checks = Vec::with_capacity(columns.len());
    for &column in columns {
        target.require_owner(column)?;
        null_checks.push(format!("{} IS NULL", column.quoted()));
    }
    let mut predicates = target.where_predicates(visibility);
    predicates.push(format!("({})", null_checks.join(" OR ")));
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM {} WHERE {})",
        target.relation(),
        predicates.join(" AND "),
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_one(executor)
        .await
        .map_err(crate::error::internal)
}

/// Whether a row with `row_id` exists in `target` under `visibility`.
pub async fn row_exists(
    executor: impl PgExecutor<'_>,
    target: &ResolvedTable,
    row_id: i64,
    visibility: RowVisibility,
) -> Result<bool, Status> {
    let mut predicates = vec!["id = $1".to_string()];
    predicates.extend(target.where_predicates(visibility));
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM {} WHERE {})",
        target.relation(),
        predicates.join(" AND "),
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(row_id)
        .fetch_one(executor)
        .await
        .map_err(crate::error::internal)
}

/// Whether any live row in `source` has a [`LinkColumn`] pointing to a missing
/// or soft-deleted row in `target`.
pub async fn has_broken_link(
    executor: impl PgExecutor<'_>,
    source: &ResolvedTable,
    link: &LinkColumn,
    target: &ResolvedTable,
) -> Result<bool, Status> {
    source.require_owner(link.as_ref())?;
    if link.target_table_id() != target.table_id() {
        return Err(crate::error::internal(format!(
            "Link column '{}' targets table {}, not table {}",
            link.physical(),
            link.target_table_id(),
            target.table_id(),
        )));
    }
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM {} child LEFT JOIN {} parent ON parent.id = child.{} WHERE child.deleted = FALSE AND (parent.id IS NULL OR parent.deleted = TRUE))",
        source.relation(),
        target.relation(),
        link.quoted(),
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_one(executor)
        .await
        .map_err(crate::error::internal)
}
