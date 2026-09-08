use common::alias::canonical_alias;
use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use common::system_column::ACCOUNT_API_COLUMN;
use tonic::Status;

use crate::capabilities::contracts::ExpansionContext;
use crate::column_types::registry::ColumnTypeSpec;
use crate::table_definition::models::{ColumnSemantics, ExpandedColumn};

/// A user-owned account path. The value is stored as text in the dynamic
/// account catalogue and materialized into the internal ledger hierarchy.
pub const ACCOUNT_FIELD_TYPE: &str = "account";

/// A user-defined grouping key used to select accounts for balance calculations.
pub const ACCOUNT_GROUP_FIELD_TYPE: &str = "account_group";

/// The debit/credit applicability of an account-group membership.
pub const ACCOUNT_BALANCE_SIDE_FIELD_TYPE: &str = "account_balance_side";

/// The financial-statement classification of an account: A, P, N, or V.
pub const ACCOUNT_STATEMENT_CLASS_FIELD_TYPE: &str = "account_statement_class";

pub const ACCOUNTING_FIELD_TYPE: &str = "accounting";

pub fn has_account_column(columns: &[ColumnDefinition]) -> bool {
    columns
        .iter()
        .any(|column| column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE))
}
pub const ACCOUNTING_NAME_COLUMN: &str = "name";
pub const ACCOUNTING_TAX_POINT_DATE_COLUMN: &str = "tax_point_date";
pub const ACCOUNTING_DEBIT_COLUMN: &str = "debit";
pub const ACCOUNTING_CREDIT_COLUMN: &str = "credit";
pub const ACCOUNTING_TRANSFER_FIELD_TYPE: &str = "accounting_transfer";
pub const TRANSFER_SOURCE_PERIOD_COLUMN: &str = "source_period_id";
pub const TRANSFER_SOURCE_ACCOUNT_COLUMN: &str = "source_account_segments";
pub const TRANSFER_SOURCE_BOOK_BALANCE_COLUMN: &str = "source_book_balance";
pub const TRANSFER_SOURCE_BOOK_CURRENCY_COLUMN: &str = "source_book_currency";
pub const TRANSFER_SOURCE_DENOMINATION_QUANTITY_COLUMN: &str = "source_denomination_quantity";
pub const TRANSFER_SOURCE_DENOMINATION_CURRENCY_COLUMN: &str = "source_denomination_currency";
pub const TRANSFER_TARGET_PERIOD_COLUMN: &str = "target_period_id";
pub const TRANSFER_TARGET_ACCOUNT_COLUMN: &str = "target_account_segments";
pub const TRANSFER_TARGET_BOOK_BALANCE_COLUMN: &str = "target_book_balance";
pub const TRANSFER_TARGET_BOOK_CURRENCY_COLUMN: &str = "target_book_currency";
pub const TRANSFER_TARGET_DENOMINATION_QUANTITY_COLUMN: &str = "target_denomination_quantity";
pub const TRANSFER_TARGET_DENOMINATION_CURRENCY_COLUMN: &str = "target_denomination_currency";

pub(crate) const TRANSFER_SOURCE_PERIOD_TYPE: &str = "accounting_transfer_source_period";
pub(crate) const TRANSFER_SOURCE_ACCOUNT_TYPE: &str = "accounting_transfer_source_account";
pub(crate) const TRANSFER_SOURCE_NUMBER_TYPE: &str = "accounting_transfer_source_number";
pub(crate) const TRANSFER_SOURCE_CURRENCY_TYPE: &str = "accounting_transfer_source_currency";
pub(crate) const TRANSFER_TARGET_PERIOD_TYPE: &str = "accounting_transfer_target_period";
pub(crate) const TRANSFER_TARGET_ACCOUNT_TYPE: &str = "accounting_transfer_target_account";
pub(crate) const TRANSFER_TARGET_NUMBER_TYPE: &str = "accounting_transfer_target_number";
pub(crate) const TRANSFER_TARGET_CURRENCY_TYPE: &str = "accounting_transfer_target_currency";

pub(crate) fn is_transfer_money_type(field_type: &str) -> bool {
    matches!(
        field_type,
        TRANSFER_SOURCE_NUMBER_TYPE | TRANSFER_TARGET_NUMBER_TYPE
    )
}

pub const ACCOUNTING_TRANSFER_COLUMNS: [&str; 12] = [
    TRANSFER_SOURCE_PERIOD_COLUMN,
    TRANSFER_SOURCE_ACCOUNT_COLUMN,
    TRANSFER_SOURCE_BOOK_BALANCE_COLUMN,
    TRANSFER_SOURCE_BOOK_CURRENCY_COLUMN,
    TRANSFER_SOURCE_DENOMINATION_QUANTITY_COLUMN,
    TRANSFER_SOURCE_DENOMINATION_CURRENCY_COLUMN,
    TRANSFER_TARGET_PERIOD_COLUMN,
    TRANSFER_TARGET_ACCOUNT_COLUMN,
    TRANSFER_TARGET_BOOK_BALANCE_COLUMN,
    TRANSFER_TARGET_BOOK_CURRENCY_COLUMN,
    TRANSFER_TARGET_DENOMINATION_QUANTITY_COLUMN,
    TRANSFER_TARGET_DENOMINATION_CURRENCY_COLUMN,
];

pub fn has_accounting_column(columns: &[ColumnDefinition]) -> bool {
    columns.iter().any(|column| {
        column
            .field_type
            .eq_ignore_ascii_case(ACCOUNTING_FIELD_TYPE)
    })
}

pub fn has_accounting_transfer_column(columns: &[ColumnDefinition]) -> bool {
    columns.iter().any(|column| {
        column
            .field_type
            .eq_ignore_ascii_case(ACCOUNTING_TRANSFER_FIELD_TYPE)
    })
}

pub fn is_accounting_transfer_generated_type(field_type: &str) -> bool {
    field_type
        .to_ascii_lowercase()
        .starts_with("accounting_transfer_")
}

pub fn is_accounting_transfer_source_type(field_type: &str) -> bool {
    field_type
        .to_ascii_lowercase()
        .starts_with("accounting_transfer_source_")
}

const FIELD_TYPES: &[(&str, &str)] = &[
    (ACCOUNT_FIELD_TYPE, "BIGINT"),
    ("account_currency", "TEXT"),
    ("account_revaluation_mode", "TEXT"),
    ("account_revaluation_adjustment", "TEXT"),
    ("account_revaluation_gain", "TEXT"),
    ("account_revaluation_loss", "TEXT"),
    ("account_revaluation_policy", "TEXT"),
    ("account_revaluation_source", "TEXT"),
    ("account_revaluation_period", "TEXT"),
    (ACCOUNT_GROUP_FIELD_TYPE, "TEXT"),
    (ACCOUNT_BALANCE_SIDE_FIELD_TYPE, "TEXT"),
    (ACCOUNT_STATEMENT_CLASS_FIELD_TYPE, "TEXT"),
];

pub(crate) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::declarable(ACCOUNT_FIELD_TYPE).creation_only(),
    ColumnTypeSpec::declarable("account_currency"),
    ColumnTypeSpec::generated("account_revaluation_mode"),
    ColumnTypeSpec::generated("account_revaluation_adjustment"),
    ColumnTypeSpec::generated("account_revaluation_gain"),
    ColumnTypeSpec::generated("account_revaluation_loss"),
    ColumnTypeSpec::generated("account_revaluation_policy"),
    ColumnTypeSpec::generated("account_revaluation_source"),
    ColumnTypeSpec::generated("account_revaluation_period"),
    ColumnTypeSpec::declarable(ACCOUNT_GROUP_FIELD_TYPE).projection_atomic(),
    ColumnTypeSpec::declarable(ACCOUNT_BALANCE_SIDE_FIELD_TYPE).projection_atomic(),
    ColumnTypeSpec::declarable(ACCOUNT_STATEMENT_CLASS_FIELD_TYPE).projection_atomic(),
    ColumnTypeSpec::compound(ACCOUNTING_FIELD_TYPE).with_currency(),
    ColumnTypeSpec::compound(ACCOUNTING_TRANSFER_FIELD_TYPE),
    ColumnTypeSpec::generated(TRANSFER_SOURCE_PERIOD_TYPE),
    ColumnTypeSpec::generated(TRANSFER_SOURCE_ACCOUNT_TYPE),
    ColumnTypeSpec::generated(TRANSFER_SOURCE_NUMBER_TYPE),
    ColumnTypeSpec::generated(TRANSFER_SOURCE_CURRENCY_TYPE),
    ColumnTypeSpec::generated(TRANSFER_TARGET_PERIOD_TYPE),
    ColumnTypeSpec::generated(TRANSFER_TARGET_ACCOUNT_TYPE),
    ColumnTypeSpec::generated(TRANSFER_TARGET_NUMBER_TYPE),
    ColumnTypeSpec::generated(TRANSFER_TARGET_CURRENCY_TYPE),
];

pub(crate) fn validate_declarations(columns: &[ColumnDefinition]) -> Result<(), Status> {
    if has_account_column(&columns)
        && columns
            .iter()
            .any(|column| column.field_type.eq_ignore_ascii_case("account_currency"))
    {
        return Err(Status::invalid_argument(
            "ACCOUNT automatically creates its currency column; use a generated alias to rename it instead of declaring another account_currency column",
        ));
    }
    Ok(())
}

pub(crate) fn expand_column(
    column: &ColumnDefinition,
    context: &mut ExpansionContext<'_>,
) -> Result<Option<Vec<ExpandedColumn>>, Status> {
    let aliases = context.aliases;
    let requested_names = context.requested_names;
    let generated_names = &mut *context.generated_names;
    let claimed = &mut *context.claimed_aliases;
    let field_type = column.field_type.to_ascii_lowercase();
    let source_name = column.name.clone();
    let mut expanded = Vec::new();
    if field_type == ACCOUNTING_FIELD_TYPE {
        if source_name != ACCOUNTING_FIELD_TYPE {
            return Err(Status::invalid_argument(
                "The ACCOUNTING definition row must be named 'accounting'",
            ));
        }
        for (generated_name, companion_type, rounding) in [
            (ACCOUNTING_NAME_COLUMN, "text", MoneyRounding::None.into()),
            (
                ACCOUNTING_TAX_POINT_DATE_COLUMN,
                "date",
                MoneyRounding::None.into(),
            ),
            (ACCOUNTING_DEBIT_COLUMN, "money", column.rounding),
            (ACCOUNTING_CREDIT_COLUMN, "money", column.rounding),
            (
                ACCOUNT_API_COLUMN,
                "link(ledger_accounts)",
                MoneyRounding::None.into(),
            ),
        ] {
            claimed.insert(generated_name.to_string());
            // Two names, and which one is meant differs per line below: the
            // column is *created* under its alias, but what it *is* -- the
            // account link, which is the one companion a row must have --
            // is fixed by the generated name an alias only renamed.
            let name = aliases.of(generated_name);
            if requested_names.contains(&canonical_alias(name))
                || !generated_names.insert(canonical_alias(name))
            {
                return Err(Status::invalid_argument(format!(
                    "Column '{}' conflicts with a column generated for ACCOUNTING",
                    name
                )));
            }
            // ACCOUNTING records its own relationships in
            // `table_accounting_definitions`, by physical column, so its
            // columns need no provenance here.
            expanded.push(ExpandedColumn::declared(ColumnDefinition {
                name: name.to_string(),
                field_type: companion_type.to_string(),
                rounding,
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: if companion_type == "money" {
                    column.currency.clone()
                } else {
                    String::new()
                },
                required: generated_name == ACCOUNT_API_COLUMN,
                linked_value: None,
            }));
        }
        return Ok(Some(expanded));
    }
    if field_type == ACCOUNTING_TRANSFER_FIELD_TYPE {
        if source_name != ACCOUNTING_TRANSFER_FIELD_TYPE {
            return Err(Status::invalid_argument(
                "The ACCOUNTING_TRANSFER definition row must be named 'accounting_transfer'",
            ));
        }
        for (name, companion_type) in [
            (TRANSFER_SOURCE_PERIOD_COLUMN, TRANSFER_SOURCE_PERIOD_TYPE),
            (TRANSFER_SOURCE_ACCOUNT_COLUMN, TRANSFER_SOURCE_ACCOUNT_TYPE),
            (
                TRANSFER_SOURCE_BOOK_BALANCE_COLUMN,
                TRANSFER_SOURCE_NUMBER_TYPE,
            ),
            (
                TRANSFER_SOURCE_BOOK_CURRENCY_COLUMN,
                TRANSFER_SOURCE_CURRENCY_TYPE,
            ),
            (
                TRANSFER_SOURCE_DENOMINATION_QUANTITY_COLUMN,
                TRANSFER_SOURCE_NUMBER_TYPE,
            ),
            (
                TRANSFER_SOURCE_DENOMINATION_CURRENCY_COLUMN,
                TRANSFER_SOURCE_CURRENCY_TYPE,
            ),
            (TRANSFER_TARGET_PERIOD_COLUMN, TRANSFER_TARGET_PERIOD_TYPE),
            (TRANSFER_TARGET_ACCOUNT_COLUMN, TRANSFER_TARGET_ACCOUNT_TYPE),
            (
                TRANSFER_TARGET_BOOK_BALANCE_COLUMN,
                TRANSFER_TARGET_NUMBER_TYPE,
            ),
            (
                TRANSFER_TARGET_BOOK_CURRENCY_COLUMN,
                TRANSFER_TARGET_CURRENCY_TYPE,
            ),
            (
                TRANSFER_TARGET_DENOMINATION_QUANTITY_COLUMN,
                TRANSFER_TARGET_NUMBER_TYPE,
            ),
            (
                TRANSFER_TARGET_DENOMINATION_CURRENCY_COLUMN,
                TRANSFER_TARGET_CURRENCY_TYPE,
            ),
        ] {
            // These are the connectors a transfer is posted through, and
            // they are refused an alias for the same reason
            // `set_column_presentation` refuses to rename one.
            if aliases.is_aliased(name) {
                return Err(Status::invalid_argument(format!(
                    "Generated accounting transfer column '{name}' cannot be renamed"
                )));
            }
            if requested_names.contains(&canonical_alias(name))
                || !generated_names.insert(canonical_alias(name))
            {
                return Err(Status::invalid_argument(format!(
                    "Column '{}' conflicts with a column generated for ACCOUNTING_TRANSFER",
                    name
                )));
            }
            expanded.push(ExpandedColumn::declared(ColumnDefinition {
                name: name.to_string(),
                field_type: companion_type.to_string(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
                required: false,
                linked_value: None,
            }));
        }
        return Ok(Some(expanded));
    }
    if field_type == ACCOUNT_FIELD_TYPE {
        let generated_name = "Account currency";
        claimed.insert(generated_name.to_string());
        let name = aliases.of(generated_name).to_string();
        if requested_names.contains(&canonical_alias(&name))
            || !generated_names.insert(canonical_alias(&name))
        {
            return Err(Status::invalid_argument(format!(
                "Column '{}' conflicts with a companion generated for ACCOUNT column '{}'",
                name, source_name,
            )));
        }
        expanded.push(ExpandedColumn::declared(column.clone()));
        expanded.push(ExpandedColumn::declared(ColumnDefinition {
            name,
            field_type: "account_currency".to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
            required: false,
            linked_value: None,
        }));
        return Ok(Some(expanded));
    }
    Ok(None)
}

pub(crate) fn storage_type(field_type: &str) -> Option<&'static str> {
    let lower_field_type = field_type.to_ascii_lowercase();
    if matches!(
        lower_field_type.as_str(),
        TRANSFER_SOURCE_PERIOD_TYPE | TRANSFER_TARGET_PERIOD_TYPE
    ) {
        return Some("BIGINT");
    }
    if matches!(
        lower_field_type.as_str(),
        TRANSFER_SOURCE_ACCOUNT_TYPE
            | TRANSFER_SOURCE_CURRENCY_TYPE
            | TRANSFER_TARGET_ACCOUNT_TYPE
            | TRANSFER_TARGET_CURRENCY_TYPE
    ) {
        return Some("TEXT");
    }
    if is_transfer_money_type(lower_field_type.as_str()) {
        return Some("NUMERIC");
    }

    FIELD_TYPES
        .iter()
        .find(|(name, _)| *name == lower_field_type)
        .map(|(_, sql_type)| *sql_type)
}

pub(crate) fn column_semantics(field_type: &str) -> Option<ColumnSemantics> {
    if !is_accounting_transfer_generated_type(field_type) {
        return None;
    }
    Some(ColumnSemantics {
        generated: true,
        read_only: is_accounting_transfer_source_type(field_type),
        // A generated column is renameable once something other than its name
        // records what it is. The PHONE and IBAN companions carry that now, so
        // they may be renamed like any other column; the ACCOUNTING_TRANSFER
        // connectors still may not, and `set_column_presentation` agrees.
        renameable: false,
        generated_from: ACCOUNTING_TRANSFER_FIELD_TYPE.to_string(),
    })
}
