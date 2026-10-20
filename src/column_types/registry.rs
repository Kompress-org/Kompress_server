//! Client-facing catalog of table-definition column types.
//!
//! This module connects the column types enforced by [`crate::table_definition::models`] to the
//! metadata returned by the `ListColumnTypes` endpoint.

use tonic::Status;

use crate::table_definition::models::{LINK_FIELD_TYPE, LINK_SQL_TYPE, map_field_type};

/// How a column type is spelled when a client declares it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeSpelling {
    /// The name is the whole spelling: `text`, `gtin_13`.
    Bare,
    /// The name takes another table in the same profile: `link(adresar)`. The
    /// column holds that table's id and the server creates the foreign key.
    Link,
}

/// One entry of the client-facing column-type vocabulary.
#[derive(Clone, Copy, Debug)]
pub struct ColumnTypeSpec {
    pub name: &'static str,
    pub required_modules: &'static [&'static str],
    /// False for companion types generated and managed by the server.
    pub declarable: bool,
    /// A definition row that expands into companion columns and leaves no
    /// column of its own name behind.
    pub compound: bool,
    /// Safe to copy as one logical value into one projection column.
    pub projection_atomic: bool,
    pub spelling: TypeSpelling,
    pub requires_currency: bool,
    pub creation_only: bool,
    pub allows_quantity_ledger: bool,
    pub allows_boolean_ledger: bool,
    /// Groups several types a client offers behind one choice; empty when the
    /// type stands on its own.
    pub group: &'static str,
}

impl ColumnTypeSpec {
    pub(crate) const fn declarable(name: &'static str) -> Self {
        Self {
            name,
            required_modules: &[],
            declarable: true,
            compound: false,
            projection_atomic: false,
            spelling: TypeSpelling::Bare,
            requires_currency: false,
            creation_only: false,
            allows_quantity_ledger: false,
            allows_boolean_ledger: false,
            group: "",
        }
    }

    pub(crate) const fn generated(name: &'static str) -> Self {
        Self {
            declarable: false,
            ..Self::declarable(name)
        }
    }

    pub(crate) const fn requiring_modules(self, required_modules: &'static [&'static str]) -> Self {
        Self {
            required_modules,
            ..self
        }
    }

    pub(crate) const fn in_group(self, group: &'static str) -> Self {
        Self { group, ..self }
    }

    pub(crate) const fn quantity_ledger(self) -> Self {
        Self {
            allows_quantity_ledger: true,
            ..self
        }
    }

    pub(crate) const fn boolean_ledger(self) -> Self {
        Self {
            allows_boolean_ledger: true,
            ..self
        }
    }

    pub(crate) const fn projection_atomic(self) -> Self {
        Self {
            projection_atomic: true,
            ..self
        }
    }

    pub(crate) const fn creation_only(self) -> Self {
        Self {
            creation_only: true,
            ..self
        }
    }

    pub(crate) const fn compound(name: &'static str) -> Self {
        Self {
            compound: true,
            creation_only: true,
            ..Self::declarable(name)
        }
    }

    pub(crate) const fn with_currency(self) -> Self {
        Self {
            requires_currency: true,
            ..self
        }
    }

    /// Returns the PostgreSQL type used by the table-definition implementation.
    pub fn sql_type(&self) -> Result<String, Status> {
        if self.compound {
            return Ok(String::new());
        }
        match self.spelling {
            TypeSpelling::Link => Ok(LINK_SQL_TYPE.to_string()),
            TypeSpelling::Bare => map_field_type(self.name),
        }
    }

    /// Whether this catalogue entry explains a concrete field-type spelling.
    /// Parameterised types are catalogued by their head, while table schemas
    /// retain the arguments that make the concrete type useful.
    pub fn describes(&self, field_type: &str) -> bool {
        let normalized = field_type.trim().to_ascii_lowercase();
        match self.spelling {
            TypeSpelling::Bare => normalized == self.name,
            TypeSpelling::Link => normalized
                .strip_prefix(self.name)
                .is_some_and(|arguments| arguments.starts_with('(') && arguments.ends_with(')')),
        }
    }
}

/// Platform types; `column_type_catalog` adds registered domain types.
pub(crate) const CORE_COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::declarable("text").projection_atomic(),
    ColumnTypeSpec::declarable("boolean")
        .projection_atomic()
        .boolean_ledger(),
    ColumnTypeSpec::declarable("phone"),
    ColumnTypeSpec::declarable("iban"),
    ColumnTypeSpec::declarable("credit_card").projection_atomic(),
    ColumnTypeSpec::declarable("email_address").projection_atomic(),
    ColumnTypeSpec::declarable("duration").projection_atomic(),
    ColumnTypeSpec::declarable("period").projection_atomic(),
    ColumnTypeSpec::declarable("numeric")
        .projection_atomic()
        .quantity_ledger(),
    ColumnTypeSpec::declarable("int")
        .projection_atomic()
        .quantity_ledger(),
    ColumnTypeSpec::declarable("bigint")
        .projection_atomic()
        .quantity_ledger(),
    ColumnTypeSpec::declarable("money")
        .projection_atomic()
        .with_currency()
        .quantity_ledger(),
    ColumnTypeSpec {
        spelling: TypeSpelling::Link,
        ..ColumnTypeSpec::declarable(LINK_FIELD_TYPE)
    },
    ColumnTypeSpec::declarable("date")
        .projection_atomic()
        .in_group("temporal"),
    ColumnTypeSpec::declarable("time")
        .projection_atomic()
        .in_group("temporal"),
    ColumnTypeSpec::declarable("instant")
        .projection_atomic()
        .in_group("temporal"),
    ColumnTypeSpec::declarable("raw_datetime")
        .projection_atomic()
        .in_group("temporal"),
    ColumnTypeSpec::declarable("gtin_8")
        .projection_atomic()
        .in_group("gtin"),
    ColumnTypeSpec::declarable("gtin_12")
        .projection_atomic()
        .in_group("gtin"),
    ColumnTypeSpec::declarable("gtin_13")
        .projection_atomic()
        .in_group("gtin"),
    ColumnTypeSpec::declarable("gtin_14")
        .projection_atomic()
        .in_group("gtin"),
    ColumnTypeSpec::generated("phone_extension"),
    ColumnTypeSpec::generated("phone_type"),
    ColumnTypeSpec::generated("phone_country"),
    ColumnTypeSpec::generated("phone_calling_code"),
    ColumnTypeSpec::generated("iban_country"),
    ColumnTypeSpec::generated("iban_bban"),
    ColumnTypeSpec::generated("iban_bank_identifier"),
    ColumnTypeSpec::generated("iban_branch_identifier"),
];

pub(crate) fn column_type_catalog() -> Vec<&'static ColumnTypeSpec> {
    CORE_COLUMN_TYPES
        .iter()
        .chain(crate::capabilities::registry().column_types())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{ColumnTypeSpec, TypeSpelling, column_type_catalog};
    use crate::table_definition::models::{
        GeneratedAliases, PREDEFINED_FIELD_TYPES, expand_generated_columns,
        validate_ledger_configuration,
    };
    use common::proto::komp_ac::table_definition::{
        BooleanLedgerOperator, ColumnDefinition, MoneyRounding,
    };

    fn column(name: &str, field_type: &str) -> ColumnDefinition {
        ColumnDefinition {
            name: name.to_string(),
            field_type: field_type.to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
            required: false,
            linked_value: None,
        }
    }

    fn spelled(spec: &ColumnTypeSpec) -> String {
        match spec.spelling {
            TypeSpelling::Bare => spec.name.to_string(),
            TypeSpelling::Link => format!("{}(adresar)", spec.name),
        }
    }

    #[test]
    fn every_catalogued_type_has_a_sql_mapping() {
        for spec in column_type_catalog() {
            let sql_type = spec.sql_type();
            assert!(
                sql_type.is_ok(),
                "`{}` has no SQL mapping: {sql_type:?}",
                spec.name
            );
            assert_eq!(
                sql_type.unwrap().is_empty(),
                spec.compound,
                "`{}` has a SQL type exactly when it is not compound",
                spec.name
            );
        }
    }

    #[test]
    fn declarable_is_the_negation_of_what_expansion_refuses() {
        for spec in column_type_catalog() {
            let field_type = spelled(spec);
            let expanded = expand_generated_columns(
                vec![column(&field_type, &field_type)],
                &GeneratedAliases::default(),
            );
            assert_eq!(
                expanded.is_ok(),
                spec.declarable,
                "`{}` is declarable exactly when expansion accepts it",
                spec.name
            );
        }
    }

    #[test]
    fn allows_quantity_ledger_agrees_with_its_validator() {
        for spec in column_type_catalog() {
            let mut candidate = column("balance", &spelled(spec));
            candidate.quantity_ledger = true;
            assert_eq!(
                validate_ledger_configuration(&candidate).is_ok(),
                spec.allows_quantity_ledger,
                "`{}` allows a quantity ledger exactly when the validator does",
                spec.name
            );
        }
    }

    #[test]
    fn allows_boolean_ledger_agrees_with_its_validator() {
        for spec in column_type_catalog() {
            let mut candidate = column("enabled", &spelled(spec));
            candidate.boolean_ledger = BooleanLedgerOperator::Any.into();
            assert_eq!(
                validate_ledger_configuration(&candidate).is_ok(),
                spec.allows_boolean_ledger,
                "`{}` allows a Boolean ledger exactly when the validator does",
                spec.name
            );
        }
    }

    #[test]
    fn compound_types_leave_no_column_of_their_own_name() {
        for spec in column_type_catalog().iter().filter(|spec| spec.compound) {
            let expanded = expand_generated_columns(
                vec![column(spec.name, spec.name)],
                &GeneratedAliases::default(),
            )
            .unwrap();
            assert!(
                !expanded
                    .iter()
                    .any(|column| column.definition.name == spec.name)
            );
            assert!(expanded.len() > 1);
        }
    }

    #[test]
    fn the_catalog_covers_the_sql_map() {
        for (name, _) in PREDEFINED_FIELD_TYPES {
            assert!(
                column_type_catalog().iter().any(|spec| spec.name == *name),
                "`{name}` maps to a SQL type but is missing from the catalog"
            );
        }
    }

    #[test]
    fn no_type_is_catalogued_twice() {
        let mut names = column_type_catalog()
            .iter()
            .map(|spec| spec.name)
            .collect::<Vec<_>>();
        let total = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), total, "the catalog repeats a type");
    }

    #[test]
    fn search_treats_exactly_the_numeric_types_as_decimals() {
        for spec in column_type_catalog() {
            let Ok(sql_type) = crate::table_definition::models::map_field_type(spec.name) else {
                continue;
            };
            assert_eq!(
                common::search::is_decimal_field_type(spec.name),
                sql_type.starts_with("NUMERIC"),
                "search and storage disagree on whether `{}` is a decimal",
                spec.name
            );
        }
    }
}
