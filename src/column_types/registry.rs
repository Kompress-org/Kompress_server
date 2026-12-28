//! Client-facing catalog of table-definition column types.
//!
//! This module connects the column types enforced by [`crate::table_definition::models`] to the
//! metadata returned by the `ListColumnTypes` endpoint.

use common::field_type::{EnumLedgerOptions, FieldPrecision, FieldType};
use tonic::Status;

/// Stored values and their public names, owned together by the column type.
pub(crate) type ProgramOptions = &'static [(&'static str, &'static str)];

pub(crate) fn program_options(field_type: &FieldType) -> Option<ProgramOptions> {
    static TYPES: std::sync::LazyLock<Vec<&ColumnTypeSpec>> = std::sync::LazyLock::new(|| {
        column_type_catalog().into_iter().filter(|spec| spec.program_options.is_some()).collect()
    });
    TYPES.iter().find(|spec| spec.describes(field_type))?.program_options.as_deref()
}

/// One entry of the client-facing column-type vocabulary.
#[derive(Debug)]
pub struct ColumnTypeSpec {
    /// The type with its arguments left at their defaults: precision 0, and
    /// no table for a link. A spec describes every column of its type
    /// whatever the arguments; see [`ColumnTypeSpec::describes`].
    pub kind: FieldType,
    program_options: Option<Vec<(&'static str, &'static str)>>,
    pub required_modules: &'static [&'static str],
    /// False for companion types generated and managed by the server.
    pub declarable: bool,
    /// A definition row that expands into companion columns and leaves no
    /// column of its own name behind.
    pub compound: bool,
    /// A column the server describes but never stores: it has no PostgreSQL
    /// column, so it has no SQL type either.
    pub virtual_column: bool,
    /// Safe to copy as one logical value into one projection column.
    pub projection_atomic: bool,
    pub requires_currency: bool,
    pub creation_only: bool,
    pub allows_quantity_ledger: bool,
    pub allows_boolean_ledger: bool,
    /// A column of this type can be declared unique: its values identify a
    /// row, so two active rows holding the same one are a mistake.
    pub allows_unique: bool,
    /// Groups several types a client offers behind one choice; empty when the
    /// type stands on its own.
    pub group: &'static str,
}

// The builders assign fields one by one instead of using struct update
// syntax, which a `const fn` cannot use on a type that owns a `String`.
impl ColumnTypeSpec {
    pub(crate) const fn declarable(kind: FieldType) -> Self {
        Self {
            kind,
            program_options: None,
            required_modules: &[],
            declarable: true,
            compound: false,
            virtual_column: false,
            projection_atomic: false,
            requires_currency: false,
            creation_only: false,
            allows_quantity_ledger: false,
            allows_boolean_ledger: false,
            allows_unique: false,
            group: "",
        }
    }

    pub(crate) const fn generated(kind: FieldType) -> Self {
        let mut spec = Self::declarable(kind);
        spec.declarable = false;
        spec
    }

    pub(crate) const fn virtual_generated(kind: FieldType) -> Self {
        let mut spec = Self::generated(kind);
        spec.virtual_column = true;
        spec
    }

    pub(crate) const fn compound(kind: FieldType) -> Self {
        let mut spec = Self::declarable(kind);
        spec.compound = true;
        spec.creation_only = true;
        spec
    }

    pub(crate) const fn requiring_modules(
        mut self,
        required_modules: &'static [&'static str],
    ) -> Self {
        self.required_modules = required_modules;
        self
    }

    pub(crate) fn with_program_options(mut self, options: Vec<(&'static str, &'static str)>) -> Self {
        self.program_options = Some(options);
        self
    }

    pub(crate) const fn in_group(mut self, group: &'static str) -> Self {
        self.group = group;
        self
    }

    pub(crate) const fn quantity_ledger(mut self) -> Self {
        self.allows_quantity_ledger = true;
        self
    }

    pub(crate) const fn boolean_ledger(mut self) -> Self {
        self.allows_boolean_ledger = true;
        self
    }

    pub(crate) const fn unique(mut self) -> Self {
        self.allows_unique = true;
        self
    }

    pub(crate) const fn projection_atomic(mut self) -> Self {
        self.projection_atomic = true;
        self
    }

    pub(crate) const fn creation_only(mut self) -> Self {
        self.creation_only = true;
        self
    }

    pub(crate) const fn with_currency(mut self) -> Self {
        self.requires_currency = true;
        self
    }

    /// Whether a client spells this type with a table: `link(adresar)`.
    pub fn takes_table(&self) -> bool {
        matches!(self.kind, FieldType::Link(_))
    }

    /// Whether a client spells this type with options:
    /// `enum_ledger(received, shipped)`.
    pub fn takes_options(&self) -> bool {
        matches!(self.kind, FieldType::EnumLedger(_))
    }

    /// Returns the PostgreSQL type used by the table-definition
    /// implementation, empty for a compound or virtual type.
    pub fn sql_type(&self) -> Result<String, Status> {
        if self.compound || self.virtual_column {
            return Ok(String::new());
        }
        crate::table_definition::models::field_type_sql(&self.kind).ok_or_else(|| {
            crate::error::internal(format!("Column type '{}' has no SQL mapping", self.kind))
        })
    }

    /// Whether this catalogue entry explains a column of this type. Types
    /// with arguments are catalogued by their head, while table schemas
    /// retain the arguments that make the concrete type useful.
    pub fn describes(&self, field_type: &FieldType) -> bool {
        self.kind.same_type(field_type)
    }
}

/// Platform types; `column_type_catalog` adds registered domain types.
pub(crate) const CORE_COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::declarable(FieldType::Text)
        .projection_atomic()
        .unique(),
    ColumnTypeSpec::declarable(FieldType::Boolean)
        .projection_atomic()
        .boolean_ledger(),
    ColumnTypeSpec::declarable(FieldType::Phone).unique(),
    ColumnTypeSpec::declarable(FieldType::Iban).unique(),
    ColumnTypeSpec::declarable(FieldType::CreditCard).projection_atomic(),
    ColumnTypeSpec::declarable(FieldType::EmailAddress)
        .projection_atomic()
        .unique(),
    ColumnTypeSpec::declarable(FieldType::Duration(FieldPrecision::ZERO)).projection_atomic(),
    ColumnTypeSpec::declarable(FieldType::Period).projection_atomic(),
    ColumnTypeSpec::declarable(FieldType::Numeric)
        .projection_atomic()
        .quantity_ledger(),
    ColumnTypeSpec::declarable(FieldType::Int)
        .projection_atomic()
        .quantity_ledger()
        .unique(),
    ColumnTypeSpec::declarable(FieldType::BigInt)
        .projection_atomic()
        .quantity_ledger()
        .unique(),
    ColumnTypeSpec::declarable(FieldType::Money)
        .projection_atomic()
        .with_currency()
        .quantity_ledger(),
    ColumnTypeSpec::declarable(FieldType::Link(String::new())).unique(),
    ColumnTypeSpec::declarable(FieldType::EnumLedger(EnumLedgerOptions::NONE)).projection_atomic(),
    ColumnTypeSpec::declarable(FieldType::Date)
        .projection_atomic()
        .in_group("temporal")
        .unique(),
    ColumnTypeSpec::declarable(FieldType::Time(FieldPrecision::ZERO))
        .projection_atomic()
        .in_group("temporal"),
    ColumnTypeSpec::declarable(FieldType::Instant(FieldPrecision::ZERO))
        .projection_atomic()
        .in_group("temporal"),
    ColumnTypeSpec::declarable(FieldType::RawDateTime(FieldPrecision::ZERO))
        .projection_atomic()
        .in_group("temporal"),
    ColumnTypeSpec::declarable(FieldType::Gtin8)
        .projection_atomic()
        .in_group("gtin")
        .unique(),
    ColumnTypeSpec::declarable(FieldType::Gtin12)
        .projection_atomic()
        .in_group("gtin")
        .unique(),
    ColumnTypeSpec::declarable(FieldType::Gtin13)
        .projection_atomic()
        .in_group("gtin")
        .unique(),
    ColumnTypeSpec::declarable(FieldType::Gtin14)
        .projection_atomic()
        .in_group("gtin")
        .unique(),
    ColumnTypeSpec::declarable(FieldType::Currency).projection_atomic(),
    ColumnTypeSpec::generated(FieldType::PhoneExtension),
    ColumnTypeSpec::generated(FieldType::PhoneType),
    ColumnTypeSpec::generated(FieldType::PhoneCountry),
    ColumnTypeSpec::generated(FieldType::PhoneCallingCode),
    ColumnTypeSpec::generated(FieldType::IbanCountry),
    ColumnTypeSpec::generated(FieldType::IbanBban),
    ColumnTypeSpec::generated(FieldType::IbanBankIdentifier),
    ColumnTypeSpec::generated(FieldType::IbanBranchIdentifier),
    ColumnTypeSpec::virtual_generated(FieldType::ChildReference),
];

pub(crate) fn column_type_catalog() -> Vec<&'static ColumnTypeSpec> {
    CORE_COLUMN_TYPES
        .iter()
        .chain(crate::capabilities::registry().column_types())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{ColumnTypeSpec, column_type_catalog};
    use crate::table_definition::models::{
        ColumnDeclaration, GeneratedAliases, expand_generated_columns,
        validate_ledger_configuration, validate_unique_configuration,
    };
    use common::field_type::FieldType;
    use common::proto::kompress::table_definition::BooleanLedgerOperator;

    #[test]
    fn every_catalogued_type_has_a_sql_mapping() {
        for spec in column_type_catalog() {
            let sql_type = spec.sql_type().unwrap();
            assert_eq!(sql_type.is_empty(), spec.compound || spec.virtual_column, "{}", spec.kind);
        }
    }

    /// A column of this type as a client declares it.
    fn declared(spec: &ColumnTypeSpec) -> ColumnDeclaration {
        let mut column = ColumnDeclaration::new(spec.kind.name(), spec.kind.clone());
        column.exchange_rate = (spec.kind == crate::column_types::exchange_rate::KIND).then(Default::default);
        column
    }

    #[test]
    fn declarable_is_the_negation_of_what_expansion_refuses() {
        for spec in column_type_catalog() {
            let expanded = expand_generated_columns(
                vec![declared(spec)],
                &GeneratedAliases::default(),
            );
            assert_eq!(expanded.is_ok(), spec.declarable, "{}", spec.kind);
        }
    }

    #[test]
    fn ledger_flags_agree_with_the_validator() {
        for spec in column_type_catalog() {
            let mut candidate = ColumnDeclaration::new("balance", spec.kind.clone());
            candidate.quantity_ledger = true;
            assert_eq!(
                validate_ledger_configuration(&candidate).is_ok(),
                spec.allows_quantity_ledger,
                "{}", spec.kind,
            );
            candidate.quantity_ledger = false;
            candidate.boolean_ledger = BooleanLedgerOperator::Any.into();
            assert_eq!(
                validate_ledger_configuration(&candidate).is_ok(),
                spec.allows_boolean_ledger,
                "{}", spec.kind,
            );
        }
    }

    #[test]
    fn unique_flag_agrees_with_the_validator() {
        for spec in column_type_catalog() {
            let mut candidate = ColumnDeclaration::new("code", spec.kind.clone());
            candidate.unique = true;
            assert_eq!(
                validate_unique_configuration(&candidate).is_ok(),
                spec.allows_unique,
                "{}", spec.kind,
            );
        }
    }

    #[test]
    fn compound_types_leave_no_column_of_their_own_name() {
        for spec in column_type_catalog().iter().filter(|spec| spec.compound) {
            let expanded = expand_generated_columns(
                vec![declared(spec)],
                &GeneratedAliases::default(),
            ).unwrap();
            assert!(expanded.iter().all(|column| column.definition.name != spec.kind.name()));
            assert!(expanded.len() > 1);
        }
    }

    #[test]
    fn every_enabled_field_type_is_catalogued_exactly_once() {
        let catalog = column_type_catalog();
        let names = FieldType::names()
            .filter(|name| cfg!(feature = "custom_eshop") || !matches!(FieldType::parse(name), Ok(FieldType::Eshop(_))))
            .collect::<Vec<_>>();
        for name in &names {
            assert_eq!(catalog.iter().filter(|spec| spec.kind.name() == *name).count(), 1, "{name}");
        }
        assert_eq!(catalog.len(), names.len());
    }

    #[test]
    fn decimal_types_agree_with_storage() {
        for spec in column_type_catalog() {
            assert_eq!(spec.kind.is_decimal(), spec.sql_type().unwrap().starts_with("NUMERIC"));
        }
    }
}
