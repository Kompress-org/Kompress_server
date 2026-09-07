// src/table_definition/models.rs
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use std::collections::{HashMap, HashSet};
use tonic::Status;

use crate::column_types::temporal::{TemporalKind, TemporalType};
use crate::table_definition::operations::post_table_definition::{
    validate_column_alias, validate_table_identifier,
};
use common::proto::komp_ac::table_definition::{
    BooleanLedgerOperator, ColumnDefinition, GeneratedColumnAlias, MoneyRounding,
};
use common::alias::canonical_alias;
use common::system_column::ACCOUNT_API_COLUMN;

/// Predefined static field mappings
pub const PREDEFINED_FIELD_TYPES: &[(&str, &str)] = &[
    ("text", "TEXT"),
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
    ("boolean", "BOOLEAN"),
    ("instant", "TIMESTAMPTZ(0)"),
    // ("user_datetime", "TIMESTAMPTZ(0)"),
    ("raw_datetime", "TIMESTAMP(0)"),
    ("phone", "TEXT"),
    ("phone_extension", "TEXT"),
    ("phone_type", "TEXT"),
    ("phone_country", "TEXT"),
    ("phone_calling_code", "INTEGER"),
    ("iban", "TEXT"),
    ("iban_country", "TEXT"),
    ("iban_bban", "TEXT"),
    ("iban_bank_identifier", "TEXT"),
    ("iban_branch_identifier", "TEXT"),
    ("credit_card", "TEXT"),
    ("email_address", "TEXT"),
    ("gtin_8", "TEXT"),
    ("gtin_12", "TEXT"),
    ("gtin_13", "TEXT"),
    ("gtin_14", "TEXT"),
    ("money", "NUMERIC"),
    ("numeric", "NUMERIC"),
    ("int", "INTEGER"),
    ("bigint", "BIGINT"),
    ("date", "DATE"),
    ("time", "TIME(0)"),
    ("duration", "INTERVAL(0)"),
    ("period", "INTERVAL"),
];

/// Field type of a link column, spelled `link(<table>)`. The column holds the
/// id of a row in that table; the foreign key and its index are the server's
/// to create.
pub const LINK_FIELD_TYPE: &str = "link";

/// The type `link(<table>)` maps to.
pub(crate) const LINK_SQL_TYPE: &str = "BIGINT";

/// A user-owned account path. The value is stored as text in the dynamic
/// account catalogue and materialized into the internal ledger hierarchy.
pub const ACCOUNT_FIELD_TYPE: &str = "account";

/// A user-defined grouping key used to select accounts for balance calculations.
pub const ACCOUNT_GROUP_FIELD_TYPE: &str = "account_group";

/// The debit/credit applicability of an account-group membership.
pub const ACCOUNT_BALANCE_SIDE_FIELD_TYPE: &str = "account_balance_side";

/// The financial-statement classification of an account: A, P, N, or V.
pub const ACCOUNT_STATEMENT_CLASS_FIELD_TYPE: &str = "account_statement_class";

/// The table a `link(<table>)` column points at, or `None` for anything else.
///
/// Only the spelling is checked here. Whether the table exists is settled where
/// the profile is known, which is inside the writing transaction.
pub fn link_target(field_type: &str) -> Option<String> {
    let field_type = field_type.trim();
    let open = field_type.find('(')?;
    if !field_type[..open].eq_ignore_ascii_case(LINK_FIELD_TYPE) {
        return None;
    }
    let target = field_type[open + 1..].strip_suffix(')')?;
    Some(target.trim().to_string())
}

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
pub const TRANSFER_SOURCE_DENOMINATION_QUANTITY_COLUMN: &str =
    "source_denomination_quantity";
pub const TRANSFER_SOURCE_DENOMINATION_CURRENCY_COLUMN: &str =
    "source_denomination_currency";
pub const TRANSFER_TARGET_PERIOD_COLUMN: &str = "target_period_id";
pub const TRANSFER_TARGET_ACCOUNT_COLUMN: &str = "target_account_segments";
pub const TRANSFER_TARGET_BOOK_BALANCE_COLUMN: &str = "target_book_balance";
pub const TRANSFER_TARGET_BOOK_CURRENCY_COLUMN: &str = "target_book_currency";
pub const TRANSFER_TARGET_DENOMINATION_QUANTITY_COLUMN: &str =
    "target_denomination_quantity";
pub const TRANSFER_TARGET_DENOMINATION_CURRENCY_COLUMN: &str =
    "target_denomination_currency";

pub(crate) const TRANSFER_SOURCE_PERIOD_TYPE: &str = "accounting_transfer_source_period";
pub(crate) const TRANSFER_SOURCE_ACCOUNT_TYPE: &str = "accounting_transfer_source_account";
pub(crate) const TRANSFER_SOURCE_NUMBER_TYPE: &str = "accounting_transfer_source_number";
pub(crate) const TRANSFER_SOURCE_CURRENCY_TYPE: &str = "accounting_transfer_source_currency";
pub(crate) const TRANSFER_TARGET_PERIOD_TYPE: &str = "accounting_transfer_target_period";
pub(crate) const TRANSFER_TARGET_ACCOUNT_TYPE: &str = "accounting_transfer_target_account";
pub(crate) const TRANSFER_TARGET_NUMBER_TYPE: &str = "accounting_transfer_target_number";
pub(crate) const TRANSFER_TARGET_CURRENCY_TYPE: &str = "accounting_transfer_target_currency";

pub(crate) fn is_transfer_money_type(field_type: &str) -> bool {
    matches!(field_type, TRANSFER_SOURCE_NUMBER_TYPE | TRANSFER_TARGET_NUMBER_TYPE)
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

pub fn validate_ledger_configuration(column: &ColumnDefinition) -> Result<(), Status> {
    let field_type = column.field_type.to_ascii_lowercase();
    let boolean_ledger = BooleanLedgerOperator::try_from(column.boolean_ledger).map_err(|_| {
        Status::invalid_argument(format!(
            "Column '{}' has an invalid Boolean ledger setting",
            column.name
        ))
    })?;
    let has_boolean_ledger = matches!(
        boolean_ledger,
        BooleanLedgerOperator::Any | BooleanLedgerOperator::All
    );

    if column.quantity_ledger && has_boolean_ledger {
        return Err(Status::invalid_argument(format!(
            "Column '{}' cannot use quantity and Boolean ledgers together",
            column.name
        )));
    }
    if column.quantity_ledger
        && !matches!(field_type.as_str(), "int" | "bigint" | "numeric" | "money")
    {
        return Err(Status::invalid_argument(format!(
            "Quantity-ledger column '{}' must use INT, BIGINT, NUMERIC, or MONEY",
            column.name
        )));
    }
    if has_boolean_ledger && field_type != "boolean" {
        return Err(Status::invalid_argument(format!(
            "Boolean-ledger column '{}' must use BOOLEAN",
            column.name
        )));
    }
    Ok(())
}

pub fn has_boolean_ledger(column: &ColumnDefinition) -> bool {
    matches!(
        BooleanLedgerOperator::try_from(column.boolean_ledger),
        Ok(BooleanLedgerOperator::Any | BooleanLedgerOperator::All)
    )
}

pub fn is_ledger_backed(column: &ColumnDefinition) -> bool {
    column.quantity_ledger || has_boolean_ledger(column)
}

pub fn is_generated_phone_field_type(field_type: &str) -> bool {
    matches!(
        field_type.to_ascii_lowercase().as_str(),
        "phone_extension" | "phone_type" | "phone_country" | "phone_calling_code"
    )
}

pub fn is_generated_iban_field_type(field_type: &str) -> bool {
    matches!(
        field_type.to_ascii_lowercase().as_str(),
        "iban_country" | "iban_bban" | "iban_bank_identifier" | "iban_branch_identifier"
    )
}

/// How a client should treat one column, independent of its stored identity.
///
/// `generated_from` is the column this one was generated from, which the caller
/// reads from what the table recorded. It is passed in rather than worked out
/// here: a companion's name no longer has to contain its parent's, so there is
/// nothing in the name to work it out from.
pub struct ColumnSemantics {
    pub generated: bool,
    pub read_only: bool,
    pub renameable: bool,
    pub generated_from: String,
}

pub fn column_semantics(
    field_type: &str,
    generated_from: Option<&str>,
) -> ColumnSemantics {
    let normalized = field_type.to_ascii_lowercase();
    let transfer_generated = is_accounting_transfer_generated_type(&normalized);
    let generated = is_generated_phone_field_type(&normalized)
        || is_generated_iban_field_type(&normalized)
        || transfer_generated;
    let read_only = matches!(
        normalized.as_str(),
        "phone_type"
            | "phone_country"
            | "phone_calling_code"
            | "iban_country"
            | "iban_bban"
            | "iban_bank_identifier"
            | "iban_branch_identifier"
    );
    let read_only = read_only || is_accounting_transfer_source_type(&normalized);
    ColumnSemantics {
        generated,
        read_only,
        // A generated column is renameable once something other than its name
        // records what it is. The PHONE and IBAN companions carry that now, so
        // they may be renamed like any other column; the ACCOUNTING_TRANSFER
        // connectors still may not, and `set_column_presentation` agrees.
        renameable: !transfer_generated,
        generated_from: if transfer_generated {
            ACCOUNTING_TRANSFER_FIELD_TYPE.to_string()
        } else {
            generated_from.unwrap_or_default().to_string()
        },
    }
}

/// What a companion *is* to the column that generated it.
///
/// A companion's name is the user's to choose, so the name cannot say which
/// companion it is; the role does, and it is stored next to the column.
/// Everything that has to find a companion asks for a role, never for a name.
pub mod companion_role {
    pub const EXTENSION: &str = "extension";
    pub const TYPE: &str = "type";
    pub const COUNTRY: &str = "country";
    pub const CALLING_CODE: &str = "calling_code";
    pub const BBAN: &str = "bban";
    pub const BANK_IDENTIFIER: &str = "bank_identifier";
    pub const BRANCH_IDENTIFIER: &str = "branch_identifier";
}

/// The companions a PHONE column brings: the name each one takes by default,
/// its type, and the role it plays for its parent.
///
/// The default name is still built from the parent's, because a default has to
/// be called something and that is the name these columns have always had. It
/// is only a default now: the role is what identifies the column afterwards.
pub fn phone_companion_fields(phone_name: &str) -> [(String, &'static str, &'static str); 4] {
    [
        (
            format!("{}_ext", phone_name),
            "phone_extension",
            companion_role::EXTENSION,
        ),
        (
            format!("{}_type", phone_name),
            "phone_type",
            companion_role::TYPE,
        ),
        (
            format!("{}_country", phone_name),
            "phone_country",
            companion_role::COUNTRY,
        ),
        (
            format!("{}_calling_code", phone_name),
            "phone_calling_code",
            companion_role::CALLING_CODE,
        ),
    ]
}

pub fn iban_companion_fields(iban_name: &str) -> [(String, &'static str, &'static str); 4] {
    [
        (
            format!("{}_country", iban_name),
            "iban_country",
            companion_role::COUNTRY,
        ),
        (
            format!("{}_bban", iban_name),
            "iban_bban",
            companion_role::BBAN,
        ),
        (
            format!("{}_bank_identifier", iban_name),
            "iban_bank_identifier",
            companion_role::BANK_IDENTIFIER,
        ),
        (
            format!("{}_branch_identifier", iban_name),
            "iban_branch_identifier",
            companion_role::BRANCH_IDENTIFIER,
        ),
    ]
}

/// The names a request asks the generated columns to be known by.
///
/// A generated column's name is a display name over a physical column, the same
/// as any other column's, so it can be chosen freely. What it cannot be is
/// chosen in the column list: the definition row must be named after its own
/// type, and what it expands into is decided here. This is the way to say
/// "call the debit column `md`" while the table is being created, instead of
/// creating it and renaming it afterwards.
///
/// Every alias is resolved through here, so nothing downstream has to know
/// whether a generated column kept its default name.
///
/// # Which generated columns may be renamed
///
/// Every one whose relationship to what generated it is recorded, which is now
/// all of them but the ACCOUNTING_TRANSFER connectors. ACCOUNTING has always
/// had `table_accounting_definitions`, naming its columns by physical column;
/// the PHONE and IBAN companions now carry `generated_from_physical_column` and
/// `generated_role` on the column itself, so the write path asks for "this
/// phone's country" rather than for a name it assembled.
///
/// The ACCOUNTING_TRANSFER connectors are still refused: nothing records them
/// per column, and `set_column_presentation` refuses them for the same reason.
#[derive(Debug, Default)]
pub struct GeneratedAliases {
    by_generated_name: HashMap<String, String>,
}

impl GeneratedAliases {
    /// Validates the aliases a request carries, as names.
    ///
    /// Whether each one names a column the request actually generates is not
    /// known yet -- that is the expansion's answer, and
    /// [`expand_generated_columns`] gives it.
    pub fn new(aliases: &[GeneratedColumnAlias]) -> Result<Self, Status> {
        let mut by_generated_name = HashMap::new();
        for alias in aliases {
            let generated_name = alias.generated_name.trim();
            if generated_name.is_empty() {
                return Err(Status::invalid_argument(
                    "A generated-column alias must say which generated column it renames",
                ));
            }
            // The display spelling is broad Unicode; its canonical lookup key
            // still may not claim a system column.
            let name = validate_column_alias(&alias.alias)?;
            if by_generated_name
                .insert(generated_name.to_string(), name)
                .is_some()
            {
                return Err(Status::invalid_argument(format!(
                    "Generated column '{generated_name}' was given more than one alias"
                )));
            }
        }
        Ok(Self { by_generated_name })
    }

    /// The name a generated column will be known by: its alias if it was given
    /// one, otherwise the name the backend gives it.
    pub fn of<'a>(&'a self, generated_name: &'a str) -> &'a str {
        self.by_generated_name
            .get(generated_name)
            .map(String::as_str)
            .unwrap_or(generated_name)
    }

    fn is_aliased(&self, generated_name: &str) -> bool {
        self.by_generated_name.contains_key(generated_name)
    }

    /// Rejects an alias for a column this request never generates, so a typo
    /// fails loudly instead of being dropped.
    fn reject_unclaimed(&self, claimed: &HashSet<String>) -> Result<(), Status> {
        for generated_name in self.by_generated_name.keys() {
            if !claimed.contains(generated_name) {
                return Err(Status::invalid_argument(format!(
                    "No column named '{generated_name}' is generated by this table"
                )));
            }
        }
        Ok(())
    }
}

/// One column the expansion produces, and where it came from.
///
/// A column the user declared carries no provenance. A generated one carries
/// the name of the column that generated it and the role it plays for it --
/// the relationship stored with the generated column.
#[derive(Debug, Clone)]
pub struct ExpandedColumn {
    pub definition: ColumnDefinition,
    /// Display name of the column this was generated from.
    pub generated_from: Option<String>,
    /// Which companion of that column this is. See [`companion_role`].
    pub generated_role: Option<&'static str>,
}

impl ExpandedColumn {
    fn declared(definition: ColumnDefinition) -> Self {
        Self {
            definition,
            generated_from: None,
            generated_role: None,
        }
    }
}

pub fn expand_generated_columns(
    columns: Vec<ColumnDefinition>,
    aliases: &GeneratedAliases,
) -> Result<Vec<ExpandedColumn>, Status> {
    if has_account_column(&columns) && columns.iter().any(|column| column.field_type.eq_ignore_ascii_case("account_currency")) {
        return Err(Status::invalid_argument(
            "ACCOUNT automatically creates its currency column; use a generated alias to rename it instead of declaring another account_currency column",
        ));
    }
    let requested_names = columns
        .iter()
        .map(|column| canonical_alias(&column.name))
        .collect::<HashSet<_>>();
    let mut generated_names = HashSet::new();
    let mut expanded = Vec::with_capacity(columns.len());
    // The generated columns this request really produces, under the names the
    // backend gives them. An alias for anything not in here is a mistake.
    let mut claimed = HashSet::new();

    for column in columns {
        if (is_generated_phone_field_type(&column.field_type)
            || is_generated_iban_field_type(&column.field_type)
            || is_accounting_transfer_generated_type(&column.field_type))
            && column.linked_value.is_none()
        {
            return Err(Status::invalid_argument(format!(
                "Field type '{}' is generated automatically",
                column.field_type
            )));
        }
        let field_type = column.field_type.to_ascii_lowercase();
        let source_name = column.name.clone();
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
                (ACCOUNT_API_COLUMN, "link(ledger_accounts)", MoneyRounding::None.into()),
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
            continue;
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
            continue;
        }
        expanded.push(ExpandedColumn::declared(column));
        let companions = match field_type.as_str() {
            "account" => Some(vec![("Account currency".to_string(), "account_currency", "account_currency")]),
            "phone" => Some(phone_companion_fields(&source_name).to_vec()),
            "iban" => Some(iban_companion_fields(&source_name).to_vec()),
            _ => None,
        };
        let Some(companions) = companions else {
            continue;
        };

        for (generated_name, companion_type, role) in companions {
            claimed.insert(generated_name.clone());
            // The default name is only a default: what this column is to its
            // parent is the role, which travels with it into storage.
            let name = aliases.of(&generated_name).to_string();
            if requested_names.contains(&canonical_alias(&name))
                || !generated_names.insert(canonical_alias(&name))
            {
                return Err(Status::invalid_argument(format!(
                    "Column '{}' conflicts with a companion generated for {} column '{}'",
                    name,
                    field_type.to_ascii_uppercase(),
                    source_name
                )));
            }
            expanded.push(ExpandedColumn {
                definition: ColumnDefinition {
                    name,
                    field_type: companion_type.to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: String::new(),
                    required: false,
                    linked_value: None,
                },
                generated_from: (field_type != ACCOUNT_FIELD_TYPE).then(|| source_name.clone()),
                generated_role: (field_type != ACCOUNT_FIELD_TYPE).then_some(role),
            });
        }
    }

    aliases.reject_unclaimed(&claimed)?;
    Ok(expanded)
}

/// reusable field type mapper
pub fn map_field_type(field_type: &str) -> Result<String, Status> {
    let lower_field_type = field_type.to_lowercase();

    if matches!(
        lower_field_type.as_str(),
        TRANSFER_SOURCE_PERIOD_TYPE | TRANSFER_TARGET_PERIOD_TYPE
    ) {
        return Ok("BIGINT".to_string());
    }
    if matches!(
        lower_field_type.as_str(),
        TRANSFER_SOURCE_ACCOUNT_TYPE
            | TRANSFER_SOURCE_CURRENCY_TYPE
            | TRANSFER_TARGET_ACCOUNT_TYPE
            | TRANSFER_TARGET_CURRENCY_TYPE
    ) {
        return Ok("TEXT".to_string());
    }
    if is_transfer_money_type(lower_field_type.as_str()) {
        return Ok("NUMERIC".to_string());
    }

    let possible_temporal_kind = lower_field_type
        .split_once('(')
        .map(|(kind, _)| kind)
        .unwrap_or(lower_field_type.as_str());
    if possible_temporal_kind == "user_datetime" {
        return Err(Status::invalid_argument(
            "USER_DATETIME is temporarily disabled; use INSTANT, which resolves local input in \
             the authenticated user's timezone",
        ));
    }
    if TemporalKind::parse(possible_temporal_kind).is_ok() {
        return TemporalType::parse(&lower_field_type).map(TemporalType::sql_type);
    }

    if let Some(target) = link_target(&lower_field_type) {
        validate_table_identifier(&target, TableIdentifierKind::Reference { label: "Linked table name" })?;
        return Ok(LINK_SQL_TYPE.to_string());
    }

    PREDEFINED_FIELD_TYPES
        .iter()
        .find(|(key, _)| *key == lower_field_type.as_str())
        .map(|(_, sql_type)| sql_type.to_string())
        .ok_or_else(|| Status::invalid_argument(format!("Invalid field type: {}", field_type)))
}

#[cfg(test)]
mod tests {
    #[test]
    fn transfer_money_classification_matches_numeric_storage() {
        for field_type in [super::TRANSFER_SOURCE_NUMBER_TYPE, super::TRANSFER_TARGET_NUMBER_TYPE] {
            assert!(super::is_transfer_money_type(field_type));
            assert_eq!(super::map_field_type(field_type).unwrap(), "NUMERIC");
        }
        for field_type in [super::TRANSFER_SOURCE_CURRENCY_TYPE, super::TRANSFER_TARGET_CURRENCY_TYPE,
            super::TRANSFER_SOURCE_PERIOD_TYPE, super::TRANSFER_TARGET_ACCOUNT_TYPE, "money", "unknown"] {
            assert!(!super::is_transfer_money_type(field_type));
        }
    }

    use super::{
        ACCOUNT_API_COLUMN, ACCOUNTING_CREDIT_COLUMN, ACCOUNTING_DEBIT_COLUMN,
        ACCOUNTING_TRANSFER_COLUMNS, ACCOUNT_BALANCE_SIDE_FIELD_TYPE,
        ACCOUNT_GROUP_FIELD_TYPE, ExpandedColumn, GeneratedAliases,
        ACCOUNT_STATEMENT_CLASS_FIELD_TYPE, TRANSFER_SOURCE_PERIOD_COLUMN, column_semantics,
        companion_role, expand_generated_columns, map_field_type, validate_ledger_configuration,
    };
    use common::proto::komp_ac::table_definition::{
        BooleanLedgerOperator, ColumnDefinition, GeneratedColumnAlias, MoneyRounding,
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

    fn alias(generated_name: &str, alias: &str) -> GeneratedColumnAlias {
        GeneratedColumnAlias {
            generated_name: generated_name.to_string(),
            alias: alias.to_string(),
        }
    }

    #[test]
    fn account_expands_to_an_editable_currency_companion() {
        let expanded = expand_generated_columns(vec![column("C.Uctu", "ACCOUNT")], &GeneratedAliases::default()).unwrap();
        assert_eq!(expanded.len(), 2);
        assert_eq!(expanded[0].definition.name, "C.Uctu");
        assert_eq!(expanded[1].definition.name, "Account currency");
        assert_eq!(expanded[1].definition.field_type, "account_currency");
        assert!(!expanded[1].definition.required);
        assert!(expanded[1].generated_from.is_none());
        assert!(expanded[1].generated_role.is_none());
    }

    #[test]
    fn account_currency_companion_supports_aliases_and_rejects_collisions() {
        let aliases = GeneratedAliases::new(&[alias("Account currency", "Mena")]).unwrap();
        let expanded = expand_generated_columns(vec![column("C.Uctu", "account")], &aliases).unwrap();
        assert_eq!(expanded[1].definition.name, "Mena");
        assert!(expand_generated_columns(vec![column("C.Uctu", "account"), column("Mena", "text")], &aliases).is_err());
        assert!(expand_generated_columns(vec![column("C.Uctu", "account"), column("Other currency", "account_currency")], &GeneratedAliases::default()).is_err());
    }

    fn aliases(list: &[GeneratedColumnAlias]) -> GeneratedAliases {
        GeneratedAliases::new(list).expect("aliases should be valid")
    }

    fn names(columns: &[ExpandedColumn]) -> Vec<&str> {
        columns
            .iter()
            .map(|column| column.definition.name.as_str())
            .collect()
    }

    /// A generated column is created under the name the request asked for. The
    /// same expansion, the same columns -- only the names differ.
    #[test]
    fn accounting_generates_its_columns_under_the_names_the_request_asked_for() {
        let expanded = expand_generated_columns(
            vec![column("accounting", "accounting")],
            &aliases(&[
                alias(ACCOUNTING_DEBIT_COLUMN, "md"),
                alias(ACCOUNTING_CREDIT_COLUMN, "dal"),
                alias(ACCOUNT_API_COLUMN, "ucet"),
            ]),
        )
        .unwrap();

        assert_eq!(
            names(&expanded),
            ["name", "tax_point_date", "md", "dal", "ucet"]
        );
        // What a column *is* does not move with its name: the account link is
        // still the link, and is still the one companion a row must have.
        let account = &expanded.last().unwrap().definition;
        assert_eq!(account.field_type, "link(ledger_accounts)");
        assert!(account.required, "the account link stays required");
        assert!(
            !expanded[0].definition.required,
            "renaming nothing here should not make a column required"
        );
    }

    /// The money companions keep the definition row's currency and rounding
    /// under any name.
    #[test]
    fn an_aliased_money_companion_keeps_its_currency() {
        let mut definition_row = column("accounting", "accounting");
        definition_row.currency = "EUR".to_string();
        definition_row.rounding = MoneyRounding::HalfUp.into();

        let expanded = expand_generated_columns(
            vec![definition_row],
            &aliases(&[alias(ACCOUNTING_DEBIT_COLUMN, "md")]),
        )
        .unwrap();

        let debit = &expanded
            .iter()
            .find(|column| column.definition.name == "md")
            .expect("the debit column is created under its alias")
            .definition;
        assert_eq!(debit.currency, "EUR");
        assert_eq!(debit.rounding, i32::from(MoneyRounding::HalfUp));
    }

    /// A companion may be named by the request, and carries the role it plays
    /// for its parent -- which is how the write path finds it afterwards,
    /// whatever it ended up being called.
    #[test]
    fn a_companion_can_be_named_and_remembers_what_it_is() {
        let expanded = expand_generated_columns(
            vec![column("work_phone", "phone")],
            &aliases(&[
                alias("work_phone_country", "krajina"),
                alias("work_phone_ext", "klapka"),
            ]),
        )
        .unwrap();

        assert_eq!(
            names(&expanded),
            [
                "work_phone",
                "klapka",
                "work_phone_type",
                "krajina",
                "work_phone_calling_code",
            ]
        );

        let country = expanded
            .iter()
            .find(|column| column.definition.name == "krajina")
            .expect("the country companion is created under its alias");
        assert_eq!(country.generated_from.as_deref(), Some("work_phone"));
        assert_eq!(country.generated_role, Some(companion_role::COUNTRY));

        // The parent is nobody's companion.
        let parent = &expanded[0];
        assert!(parent.generated_from.is_none());
        assert!(parent.generated_role.is_none());
    }

    /// IBAN records the same way.
    #[test]
    fn an_iban_companion_records_its_role_too() {
        let expanded = expand_generated_columns(
            vec![column("bank_account", "iban")],
            &aliases(&[alias("bank_account_bban", "cislo_uctu")]),
        )
        .unwrap();

        let bban = expanded
            .iter()
            .find(|column| column.definition.name == "cislo_uctu")
            .expect("the BBAN companion is created under its alias");
        assert_eq!(bban.generated_from.as_deref(), Some("bank_account"));
        assert_eq!(bban.generated_role, Some(companion_role::BBAN));
    }

    /// The companions are still created, under the names the write path
    /// expects. Refusing the alias must not disturb the expansion itself.
    #[test]
    fn refusing_a_companion_alias_leaves_the_expansion_alone() {
        let expanded = expand_generated_columns(
            vec![column("work_phone", "phone")],
            &GeneratedAliases::default(),
        )
        .unwrap();

        assert_eq!(
            names(&expanded),
            [
                "work_phone",
                "work_phone_ext",
                "work_phone_type",
                "work_phone_country",
                "work_phone_calling_code",
            ]
        );
    }

    /// The transfer connectors are resolved by name by the posting engine, so
    /// they are refused here exactly as `set_column_presentation` refuses them.
    #[test]
    fn accounting_transfer_connectors_refuse_an_alias() {
        let error = expand_generated_columns(
            vec![column("accounting_transfer", "accounting_transfer")],
            &aliases(&[alias(TRANSFER_SOURCE_PERIOD_COLUMN, "start")]),
        )
        .unwrap_err();

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(
            error.message().contains("cannot be renamed"),
            "{}",
            error.message()
        );
    }

    /// An alias for a column the request never generates is a mistake -- most
    /// likely a typo -- and is refused rather than dropped.
    #[test]
    fn an_alias_must_name_a_column_the_request_generates() {
        let error = expand_generated_columns(
            vec![column("accounting", "accounting")],
            &aliases(&[alias("dbit", "md")]),
        )
        .unwrap_err();

        assert!(
            error.message().contains("No column named 'dbit'"),
            "{}",
            error.message()
        );
    }

    /// The alias is the name the column really takes, so it is what the
    /// conflict checks are run against.
    #[test]
    fn an_alias_cannot_collide_with_another_column() {
        let error = expand_generated_columns(
            vec![column("accounting", "accounting"), column("md", "text")],
            &aliases(&[alias(ACCOUNTING_DEBIT_COLUMN, "md")]),
        )
        .unwrap_err();

        assert!(
            error.message().contains("conflicts with a column generated"),
            "{}",
            error.message()
        );

        let error = expand_generated_columns(
            vec![column("accounting", "accounting")],
            &aliases(&[
                alias(ACCOUNTING_DEBIT_COLUMN, "amount"),
                alias(ACCOUNTING_CREDIT_COLUMN, "amount"),
            ]),
        )
        .unwrap_err();

        assert!(
            error.message().contains("conflicts with a column generated"),
            "{}",
            error.message()
        );
    }

    #[test]
    fn an_alias_is_readable_unicode_but_still_has_safe_boundaries() {
        for bad in ["id", "ID🙂", "", "🙂", " md", "md\n"] {
            assert!(
                GeneratedAliases::new(&[alias(ACCOUNTING_DEBIT_COLUMN, bad)]).is_err(),
                "`{bad}` should not be a legal alias"
            );
        }

        for good in ["Md", "1 md", "Číslo (€)", "amount🙂"] {
            assert!(
                GeneratedAliases::new(&[alias(ACCOUNTING_DEBIT_COLUMN, good)]).is_ok(),
                "`{good}` should be a legal alias"
            );
        }

        assert!(GeneratedAliases::new(&[alias("", "md")]).is_err());
        assert!(
            GeneratedAliases::new(&[
                alias(ACCOUNTING_DEBIT_COLUMN, "md"),
                alias(ACCOUNTING_DEBIT_COLUMN, "dal"),
            ])
            .is_err(),
            "one generated column cannot be given two names"
        );
    }

    #[test]
    fn quantity_ledger_columns_require_supported_numeric_types() {
        for field_type in ["int", "bigint", "numeric", "money"] {
            let mut column = column("balance", field_type);
            column.quantity_ledger = true;
            assert!(validate_ledger_configuration(&column).is_ok());
        }

        let mut column = column("balance", "text");
        column.quantity_ledger = true;
        assert!(validate_ledger_configuration(&column).is_err());
    }

    #[test]
    fn boolean_ledger_is_enabled_independently_from_quantity_ledger() {
        for operator in [BooleanLedgerOperator::Any, BooleanLedgerOperator::All] {
            let mut column = column("approved", "boolean");
            column.boolean_ledger = operator.into();
            assert!(validate_ledger_configuration(&column).is_ok());
            assert!(!column.quantity_ledger);
        }

        let mut numeric = column("balance", "numeric");
        numeric.boolean_ledger = BooleanLedgerOperator::Any.into();
        assert!(validate_ledger_configuration(&numeric).is_err());

        let mut both = column("approved", "boolean");
        both.quantity_ledger = true;
        both.boolean_ledger = BooleanLedgerOperator::Any.into();
        assert!(validate_ledger_configuration(&both).is_err());
    }

    #[test]
    fn accounting_expands_to_posting_columns_and_an_account_link() {
        let expanded = expand_generated_columns(vec![column("accounting", "accounting")], &GeneratedAliases::default()).unwrap();
        let fields = expanded
            .iter()
            .map(|column| {
                (
                    column.definition.name.as_str(),
                    column.definition.field_type.as_str(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            fields,
            vec![
                ("name", "text"),
                ("tax_point_date", "date"),
                ("debit", "money"),
                ("credit", "money"),
                ("account", "link(ledger_accounts)"),
            ]
        );
    }

    #[test]
    fn accounting_rejects_conflicting_generated_columns() {
        assert!(
            expand_generated_columns(vec![
                column("accounting", "accounting"),
                column("name", "text"),
            ], &GeneratedAliases::default())
            .is_err()
        );
    }

    #[test]
    fn accounting_transfer_expands_to_source_and_target_connectors() {
        let expanded =
            expand_generated_columns(vec![column("accounting_transfer", "accounting_transfer")], &GeneratedAliases::default())
                .unwrap();

        assert_eq!(
            expanded
                .iter()
                .map(|column| column.definition.name.as_str())
                .collect::<Vec<_>>(),
            ACCOUNTING_TRANSFER_COLUMNS
        );

        for column in &expanded[..6] {
            let behavior = column_semantics(&column.definition.field_type, None);
            assert!(behavior.generated);
            assert!(behavior.read_only);
            assert!(!behavior.renameable);
            assert_eq!(behavior.generated_from, "accounting_transfer");
        }

        for column in &expanded[6..] {
            let behavior = column_semantics(&column.definition.field_type, None);
            assert!(behavior.generated);
            assert!(!behavior.read_only);
            assert!(!behavior.renameable);
            assert_eq!(behavior.generated_from, "accounting_transfer");
        }
    }

    #[test]
    fn accounting_transfer_must_use_its_reserved_name() {
        assert!(
            expand_generated_columns(vec![column("carry_forward", "accounting_transfer")], &GeneratedAliases::default())
                .is_err()
        );
    }

    #[test]
    fn credit_card_maps_to_text() {
        assert_eq!(map_field_type("credit_card").unwrap(), "TEXT");
    }

    #[test]
    fn email_address_maps_to_text() {
        assert_eq!(map_field_type("email_address").unwrap(), "TEXT");
    }

    #[test]
    fn numeric_maps_to_unconstrained_numeric() {
        assert_eq!(map_field_type("numeric").unwrap(), "NUMERIC");
        assert_eq!(map_field_type("NUMERIC").unwrap(), "NUMERIC");
    }

    #[test]
    fn gtin_formats_map_to_text() {
        for field_type in ["gtin_8", "gtin_12", "gtin_13", "gtin_14"] {
            assert_eq!(map_field_type(field_type).unwrap(), "TEXT");
        }
    }

    #[test]
    fn account_grouping_types_map_to_text() {
        for field_type in [
            ACCOUNT_GROUP_FIELD_TYPE,
            ACCOUNT_BALANCE_SIDE_FIELD_TYPE,
            ACCOUNT_STATEMENT_CLASS_FIELD_TYPE,
        ] {
            assert_eq!(map_field_type(field_type).unwrap(), "TEXT");
        }
    }

    #[test]
    fn phone_column_expands_to_separate_companions() {
        let columns = expand_generated_columns(vec![column("work_phone", "phone")], &GeneratedAliases::default()).unwrap();
        let fields = columns
            .iter()
            .map(|column| {
                (
                    column.definition.name.as_str(),
                    column.definition.field_type.as_str(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            fields,
            vec![
                ("work_phone", "phone"),
                ("work_phone_ext", "phone_extension"),
                ("work_phone_type", "phone_type"),
                ("work_phone_country", "phone_country"),
                ("work_phone_calling_code", "phone_calling_code"),
            ]
        );
    }

    #[test]
    fn iban_column_expands_to_read_only_companions() {
        let columns = expand_generated_columns(vec![column("bank_account", "iban")], &GeneratedAliases::default()).unwrap();
        let fields = columns
            .iter()
            .map(|column| {
                (
                    column.definition.name.as_str(),
                    column.definition.field_type.as_str(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            fields,
            vec![
                ("bank_account", "iban"),
                ("bank_account_country", "iban_country"),
                ("bank_account_bban", "iban_bban"),
                ("bank_account_bank_identifier", "iban_bank_identifier"),
                ("bank_account_branch_identifier", "iban_branch_identifier"),
            ]
        );

        for (_, field_type) in fields.into_iter().skip(1) {
            let behavior = column_semantics(field_type, Some("bank_account"));
            assert!(behavior.generated);
            assert!(behavior.read_only);
            assert!(behavior.renameable, "a companion may be renamed");
            assert_eq!(behavior.generated_from, "bank_account");
        }
    }

    #[test]
    fn phone_column_behaviors_identify_editable_and_detected_values() {
        let phone = column_semantics("phone", None);
        assert!(!phone.generated);
        assert!(!phone.read_only);
        assert!(phone.renameable);
        assert_eq!(phone.generated_from, "");

        let extension = column_semantics("phone_extension", Some("work_phone"));
        assert!(extension.generated);
        assert!(!extension.read_only);
        assert!(extension.renameable);
        assert_eq!(extension.generated_from, "work_phone");

        for field_type in [
            "phone_type",
            "phone_country",
            "phone_calling_code",
        ] {
            let behavior = column_semantics(field_type, Some("work_phone"));
            assert!(behavior.generated);
            assert!(behavior.read_only);
            assert_eq!(behavior.generated_from, "work_phone");
        }
    }

    /// The recorded parent is the answer, even when the column's name says
    /// nothing about it -- which is the whole point of recording it.
    #[test]
    fn a_renamed_companion_still_reports_what_it_came_from() {
        let behavior = column_semantics("phone_country", Some("mobil"));

        assert!(behavior.generated);
        assert!(behavior.renameable);
        assert_eq!(behavior.generated_from, "mobil");
    }

    #[test]
    fn phone_companion_name_collision_is_rejected() {
        assert!(
            expand_generated_columns(vec![
                column("work_phone", "phone"),
                column("work_phone_type", "text"),
            ], &GeneratedAliases::default())
            .is_err()
        );
    }

    #[test]
    fn iban_companion_name_collision_is_rejected() {
        assert!(
            expand_generated_columns(vec![
                column("bank_account", "iban"),
                column("bank_account_bban", "text"),
            ], &GeneratedAliases::default())
            .is_err()
        );
    }
}
