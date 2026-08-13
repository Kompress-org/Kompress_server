// src/table_definition/models.rs
use std::collections::{HashMap, HashSet};
use tonic::Status;

use crate::column_types::temporal::{TemporalKind, TemporalType};
use crate::table_definition::operations::post_table_definition::{
    validate_column_identifier, validate_identifier_format,
};
use common::proto::komp_ac::table_definition::{
    ColumnBehavior, ColumnDefinition, GeneratedColumnAlias, MoneyRounding,
};
use common::system_column::ACCOUNT_API_COLUMN;

/// Predefined static field mappings
pub const PREDEFINED_FIELD_TYPES: &[(&str, &str)] = &[
    ("text", "TEXT"),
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

/// The type `decimal(p,s)` maps to before its arguments are appended.
pub(crate) const DECIMAL_SQL_TYPE: &str = "NUMERIC";

/// Field type of a link column, spelled `link(<table>)`. The column holds the
/// id of a row in that table; the foreign key and its index are the server's
/// to create.
pub const LINK_FIELD_TYPE: &str = "link";

/// The type `link(<table>)` maps to.
pub(crate) const LINK_SQL_TYPE: &str = "BIGINT";

/// The table a `link(<table>)` column points at, or `None` for anything else.
///
/// Only the spelling is checked here. Whether the table exists is settled where
/// the profile is known, which is inside the writing transaction.
pub fn link_target(field_type: &str) -> Option<String> {
    let lower = field_type.trim().to_ascii_lowercase();
    let target = lower
        .strip_prefix("link(")
        .and_then(|rest| rest.strip_suffix(')'))?;
    Some(target.trim().to_string())
}

pub const ACCOUNTING_FIELD_TYPE: &str = "accounting";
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

pub fn validate_quantity_ledger_column(column: &ColumnDefinition) -> Result<(), Status> {
    if !column.quantity_ledger {
        return Ok(());
    }

    let field_type = column.field_type.to_ascii_lowercase();
    if matches!(field_type.as_str(), "int" | "bigint" | "money")
        || (field_type.starts_with("decimal(") && field_type.ends_with(')'))
    {
        return Ok(());
    }

    Err(Status::invalid_argument(format!(
        "Quantity-ledger column '{}' must use INT, BIGINT, DECIMAL, or MONEY",
        column.name
    )))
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

pub fn column_behavior(column_name: &str, field_type: &str) -> ColumnBehavior {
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
    let suffix = match normalized.as_str() {
        "phone_extension" => "_ext",
        "phone_type" => "_type",
        "phone_country" => "_country",
        "phone_calling_code" => "_calling_code",
        "iban_country" => "_country",
        "iban_bban" => "_bban",
        "iban_bank_identifier" => "_bank_identifier",
        "iban_branch_identifier" => "_branch_identifier",
        _ => "",
    };

    ColumnBehavior {
        generated,
        read_only,
        renameable: !generated,
        generated_from: if transfer_generated {
            ACCOUNTING_TRANSFER_FIELD_TYPE.to_string()
        } else {
            generated
                .then(|| {
                column_name
                    .strip_suffix(suffix)
                    .unwrap_or_default()
                    .to_string()
            })
                .unwrap_or_default()
        },
    }
}

pub fn phone_companion_fields(phone_name: &str) -> [(String, &'static str); 4] {
    [
        (format!("{}_ext", phone_name), "phone_extension"),
        (format!("{}_type", phone_name), "phone_type"),
        (format!("{}_country", phone_name), "phone_country"),
        (format!("{}_calling_code", phone_name), "phone_calling_code"),
    ]
}

pub fn iban_companion_fields(iban_name: &str) -> [(String, &'static str); 4] {
    [
        (format!("{}_country", iban_name), "iban_country"),
        (format!("{}_bban", iban_name), "iban_bban"),
        (
            format!("{}_bank_identifier", iban_name),
            "iban_bank_identifier",
        ),
        (
            format!("{}_branch_identifier", iban_name),
            "iban_branch_identifier",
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
            // The alias is a column name like any other, and is held to the
            // same rules -- including that it may not be a system column.
            let name = validate_column_identifier(&alias.alias, "Column alias")?;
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

pub fn expand_generated_columns(
    columns: Vec<ColumnDefinition>,
    aliases: &GeneratedAliases,
) -> Result<Vec<ColumnDefinition>, Status> {
    let requested_names = columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<HashSet<_>>();
    let mut generated_names = HashSet::new();
    let mut expanded = Vec::with_capacity(columns.len());
    // The generated columns this request really produces, under the names the
    // backend gives them. An alias for anything not in here is a mistake.
    let mut claimed = HashSet::new();

    for column in columns {
        if is_generated_phone_field_type(&column.field_type)
            || is_generated_iban_field_type(&column.field_type)
            || is_accounting_transfer_generated_type(&column.field_type)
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
                (ACCOUNT_API_COLUMN, "link(accounts)", MoneyRounding::None.into()),
            ] {
                claimed.insert(generated_name.to_string());
                // Two names, and which one is meant differs per line below: the
                // column is *created* under its alias, but what it *is* -- the
                // account link, which is the one companion a row must have --
                // is fixed by the generated name an alias only renamed.
                let name = aliases.of(generated_name);
                if requested_names.contains(name) || !generated_names.insert(name.to_string()) {
                    return Err(Status::invalid_argument(format!(
                        "Column '{}' conflicts with a column generated for ACCOUNTING",
                        name
                    )));
                }
                expanded.push(ColumnDefinition {
                    name: name.to_string(),
                    field_type: companion_type.to_string(),
                    rounding,
                    quantity_ledger: false,
                    currency: if companion_type == "money" {
                        column.currency.clone()
                    } else {
                        String::new()
                    },
                    required: generated_name == ACCOUNT_API_COLUMN,
                });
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
                // `rename_column_alias` refuses to rename one.
                if aliases.is_aliased(name) {
                    return Err(Status::invalid_argument(format!(
                        "Generated accounting transfer column '{name}' cannot be renamed"
                    )));
                }
                if requested_names.contains(name) || !generated_names.insert(name.to_string()) {
                    return Err(Status::invalid_argument(format!(
                        "Column '{}' conflicts with a column generated for ACCOUNTING_TRANSFER",
                        name
                    )));
                }
                expanded.push(ColumnDefinition {
                    name: name.to_string(),
                    field_type: companion_type.to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    currency: String::new(),
                    required: false,
                });
            }
            continue;
        }
        expanded.push(column);
        let companions = match field_type.as_str() {
            "phone" => Some(phone_companion_fields(&source_name)),
            "iban" => Some(iban_companion_fields(&source_name)),
            _ => None,
        };
        let Some(companions) = companions else {
            continue;
        };

        for (generated_name, companion_type) in companions {
            claimed.insert(generated_name.clone());
            let name = aliases.of(&generated_name).to_string();
            if requested_names.contains(name.as_str()) || !generated_names.insert(name.clone()) {
                return Err(Status::invalid_argument(format!(
                    "Column '{}' conflicts with a companion generated for {} column '{}'",
                    name,
                    field_type.to_ascii_uppercase(),
                    source_name
                )));
            }
            expanded.push(ColumnDefinition {
                name,
                field_type: companion_type.to_string(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                currency: String::new(),
                required: false,
            });
        }
    }

    aliases.reject_unclaimed(&claimed)?;
    Ok(expanded)
}

/// reusable decimal number validation
pub fn validate_decimal_number_format(num_str: &str, param_name: &str) -> Result<(), Status> {
    if num_str.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{} cannot be empty",
            param_name
        )));
    }
    if num_str.starts_with('+') || num_str.starts_with('-') {
        return Err(Status::invalid_argument(format!(
            "{} cannot have explicit positive/negative signs",
            param_name
        )));
    }
    if num_str.contains('.') {
        return Err(Status::invalid_argument(format!(
            "{} must be a whole number (no decimal point)",
            param_name
        )));
    }
    if num_str.len() > 1 && num_str.starts_with('0') {
        let trimmed = num_str.trim_start_matches('0');
        let suggestion = if trimmed.is_empty() { "0" } else { trimmed };
        return Err(Status::invalid_argument(format!(
            "{} cannot have leading zeros (use '{}' instead of '{}')",
            param_name, suggestion, num_str
        )));
    }
    if !num_str.chars().all(|c| c.is_ascii_digit()) {
        return Err(Status::invalid_argument(format!(
            "{} contains invalid characters. Only digits allowed",
            param_name
        )));
    }
    Ok(())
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
    if matches!(
        lower_field_type.as_str(),
        TRANSFER_SOURCE_NUMBER_TYPE | TRANSFER_TARGET_NUMBER_TYPE
    ) {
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
        validate_identifier_format(&target, "Linked table name")?;
        return Ok(LINK_SQL_TYPE.to_string());
    }

    if lower_field_type.starts_with("decimal(") && lower_field_type.ends_with(')') {
        let args = lower_field_type
            .strip_prefix("decimal(")
            .and_then(|s| s.strip_suffix(')'))
            .ok_or_else(|| Status::invalid_argument("Invalid decimal format"))?;

        if let Some((p_str, s_str)) = args.split_once(',') {
            let precision_str = p_str.trim();
            let scale_str = s_str.trim();

            validate_decimal_number_format(precision_str, "precision")?;
            validate_decimal_number_format(scale_str, "scale")?;

            let precision = precision_str
                .parse::<u32>()
                .map_err(|_| Status::invalid_argument("Invalid precision"))?;
            let scale = scale_str
                .parse::<u32>()
                .map_err(|_| Status::invalid_argument("Invalid scale"))?;

            if precision < 1 {
                return Err(Status::invalid_argument("Precision must be >= 1"));
            }
            if scale > precision {
                return Err(Status::invalid_argument("Scale cannot be > precision"));
            }
            return Ok(format!("{}({}, {})", DECIMAL_SQL_TYPE, precision, scale));
        } else {
            return Err(Status::invalid_argument(
                "Invalid decimal format. Expected decimal(precision, scale)",
            ));
        }
    }
    PREDEFINED_FIELD_TYPES
        .iter()
        .find(|(key, _)| *key == lower_field_type.as_str())
        .map(|(_, sql_type)| sql_type.to_string())
        .ok_or_else(|| Status::invalid_argument(format!("Invalid field type: {}", field_type)))
}

#[cfg(test)]
mod tests {
    use super::{
        ACCOUNT_API_COLUMN, ACCOUNTING_CREDIT_COLUMN, ACCOUNTING_DEBIT_COLUMN,
        ACCOUNTING_TRANSFER_COLUMNS, GeneratedAliases, TRANSFER_SOURCE_PERIOD_COLUMN,
        column_behavior, expand_generated_columns, map_field_type,
        validate_quantity_ledger_column,
    };
    use common::proto::komp_ac::table_definition::{
        ColumnDefinition, GeneratedColumnAlias, MoneyRounding,
    };

    fn column(name: &str, field_type: &str) -> ColumnDefinition {
        ColumnDefinition {
            name: name.to_string(),
            field_type: field_type.to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            currency: String::new(),
        required: false,
        }
    }

    fn alias(generated_name: &str, alias: &str) -> GeneratedColumnAlias {
        GeneratedColumnAlias {
            generated_name: generated_name.to_string(),
            alias: alias.to_string(),
        }
    }

    fn aliases(list: &[GeneratedColumnAlias]) -> GeneratedAliases {
        GeneratedAliases::new(list).expect("aliases should be valid")
    }

    fn names(columns: &[ColumnDefinition]) -> Vec<&str> {
        columns.iter().map(|column| column.name.as_str()).collect()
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
        let account = expanded.last().unwrap();
        assert_eq!(account.field_type, "link(accounts)");
        assert!(account.required, "the account link stays required");
        assert!(
            !expanded[0].required,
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

        let debit = expanded
            .iter()
            .find(|column| column.name == "md")
            .expect("the debit column is created under its alias");
        assert_eq!(debit.currency, "EUR");
        assert_eq!(debit.rounding, i32::from(MoneyRounding::HalfUp));
    }

    #[test]
    fn a_phone_companion_can_be_aliased_too() {
        let expanded = expand_generated_columns(
            vec![column("work_phone", "phone")],
            &aliases(&[alias("work_phone_ext", "klapka")]),
        )
        .unwrap();

        assert!(names(&expanded).contains(&"klapka"));
        assert!(!names(&expanded).contains(&"work_phone_ext"));
    }

    /// The transfer connectors are resolved by name by the posting engine, so
    /// they are refused here exactly as `rename_column_alias` refuses them.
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
    fn an_alias_is_held_to_the_rules_every_column_name_is() {
        for bad in ["Md", "1md", "_md", "id", ""] {
            assert!(
                GeneratedAliases::new(&[alias(ACCOUNTING_DEBIT_COLUMN, bad)]).is_err(),
                "`{bad}` should not be a legal alias"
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
        for field_type in ["int", "bigint", "decimal(12,3)", "money"] {
            let mut column = column("balance", field_type);
            column.quantity_ledger = true;
            assert!(validate_quantity_ledger_column(&column).is_ok());
        }

        let mut column = column("balance", "text");
        column.quantity_ledger = true;
        assert!(validate_quantity_ledger_column(&column).is_err());
    }

    #[test]
    fn accounting_expands_to_posting_columns_and_an_account_link() {
        let expanded = expand_generated_columns(vec![column("accounting", "accounting")], &GeneratedAliases::default()).unwrap();
        let fields = expanded
            .iter()
            .map(|column| (column.name.as_str(), column.field_type.as_str()))
            .collect::<Vec<_>>();

        assert_eq!(
            fields,
            vec![
                ("name", "text"),
                ("tax_point_date", "date"),
                ("debit", "money"),
                ("credit", "money"),
                ("account", "link(accounts)"),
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
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ACCOUNTING_TRANSFER_COLUMNS
        );

        for column in &expanded[..6] {
            let behavior = column_behavior(&column.name, &column.field_type);
            assert!(behavior.generated);
            assert!(behavior.read_only);
            assert!(!behavior.renameable);
            assert_eq!(behavior.generated_from, "accounting_transfer");
        }

        for column in &expanded[6..] {
            let behavior = column_behavior(&column.name, &column.field_type);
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
    fn phone_column_expands_to_separate_companions() {
        let columns = expand_generated_columns(vec![column("work_phone", "phone")], &GeneratedAliases::default()).unwrap();
        let fields = columns
            .iter()
            .map(|column| (column.name.as_str(), column.field_type.as_str()))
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
            .map(|column| (column.name.as_str(), column.field_type.as_str()))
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

        for (name, field_type) in fields.into_iter().skip(1) {
            let behavior = column_behavior(name, field_type);
            assert!(behavior.generated);
            assert!(behavior.read_only);
            assert_eq!(behavior.generated_from, "bank_account");
        }
    }

    #[test]
    fn phone_column_behaviors_identify_editable_and_detected_values() {
        let phone = column_behavior("work_phone", "phone");
        assert!(!phone.generated);
        assert!(!phone.read_only);
        assert!(phone.renameable);
        assert_eq!(phone.generated_from, "");

        let extension = column_behavior("work_phone_ext", "phone_extension");
        assert!(extension.generated);
        assert!(!extension.read_only);
        assert!(!extension.renameable);
        assert_eq!(extension.generated_from, "work_phone");

        for (name, field_type) in [
            ("work_phone_type", "phone_type"),
            ("work_phone_country", "phone_country"),
            ("work_phone_calling_code", "phone_calling_code"),
        ] {
            let behavior = column_behavior(name, field_type);
            assert!(behavior.generated);
            assert!(behavior.read_only);
            assert_eq!(behavior.generated_from, "work_phone");
        }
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
