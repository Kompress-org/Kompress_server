use common::field_type::{AccountingField, FieldType};
use common::alias::canonical_alias;
use common::proto::kompress::common::CurrencyFill;
use common::proto::kompress::table_definition::{MoneyRounding, RowCurrencyDefinition};
use common::system_column::ACCOUNT_API_COLUMN;
use tonic::Status;

use crate::capabilities::contracts::ExpansionContext;
use crate::catalog::shared::typed_column::{
    DateColumnSpec, LinkColumnSpec, MoneyColumnSpec, TextColumnSpec,
};
use crate::column_types::registry::ColumnTypeSpec;
use crate::table_definition::models::{
    ColumnDeclaration, DEFAULT_CURRENCY_COLUMN, ExpandedColumn, companion_role,
};

/// The column of `ledger_accounts` holding an account's currency.
const ACCOUNT_DENOMINATION_COLUMN: &str = "denomination_currency";

pub fn has_account_column(columns: &[ColumnDeclaration]) -> bool {
    columns
        .iter()
        .any(|column| column.field_type == FieldType::Accounting(AccountingField::Account))
}
pub(crate) const ACCOUNTING_NAME_SPEC: TextColumnSpec = TextColumnSpec::new("name");
pub(crate) const ACCOUNTING_TAX_POINT_DATE_SPEC: DateColumnSpec =
    DateColumnSpec::new("tax_point_date");
pub(crate) const ACCOUNTING_DEBIT_SPEC: MoneyColumnSpec = MoneyColumnSpec::new("debit");
pub(crate) const ACCOUNTING_CREDIT_SPEC: MoneyColumnSpec = MoneyColumnSpec::new("credit");
pub(crate) const ACCOUNTING_ACCOUNT_SPEC: LinkColumnSpec =
    LinkColumnSpec::new(ACCOUNT_API_COLUMN, super::LEDGER_ACCOUNTS_TABLE_NAME);

pub const ACCOUNTING_NAME_COLUMN: &str = ACCOUNTING_NAME_SPEC.name();
pub const ACCOUNTING_TAX_POINT_DATE_COLUMN: &str = ACCOUNTING_TAX_POINT_DATE_SPEC.name();
pub const ACCOUNTING_DEBIT_COLUMN: &str = ACCOUNTING_DEBIT_SPEC.name();
pub const ACCOUNTING_CREDIT_COLUMN: &str = ACCOUNTING_CREDIT_SPEC.name();
/// The link to the conversion behind the row's posted amount.
pub const ACCOUNTING_CONVERSION_COLUMN: &str = "conversion";
pub const ACCOUNTING_RATE_MODE_COLUMN: &str = "rate mode";
pub const ACCOUNTING_RATE_DATE_COLUMN: &str = "rate date";
pub const ACCOUNTING_RATE_COLUMN: &str = "rate";
pub fn has_accounting_column(columns: &[ColumnDeclaration]) -> bool {
    columns.iter().any(|column| {
        column.field_type == FieldType::Accounting(AccountingField::Accounting)
    })
}

pub(crate) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::declarable(FieldType::Accounting(AccountingField::PaymentMethod))
        .projection_atomic(),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::TableRef)),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::ColumnRef)),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::InventoryAccountRef))
        .requiring_modules(&["inventory_valuation"]),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::InventoryAccountingEffect))
        .requiring_modules(&["inventory_valuation"]),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::InventoryRecognitionTrigger))
        .requiring_modules(&["inventory_valuation"]),
    ColumnTypeSpec::declarable(FieldType::Accounting(AccountingField::Account)).creation_only(),
    ColumnTypeSpec::declarable(FieldType::Accounting(AccountingField::AccountCurrency))
        .requiring_modules(&["exchange_rates"]),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::RevaluationMode))
        .requiring_modules(&["exchange_rates"]),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::RevaluationAdjustment))
        .requiring_modules(&["exchange_rates"]),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::RevaluationGain))
        .requiring_modules(&["exchange_rates"]),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::RevaluationLoss))
        .requiring_modules(&["exchange_rates"]),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::RevaluationPolicy))
        .requiring_modules(&["exchange_rates"]),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::RevaluationSource))
        .requiring_modules(&["exchange_rates"]),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::RevaluationPeriod))
        .requiring_modules(&["exchange_rates"]),
    ColumnTypeSpec::declarable(FieldType::Accounting(AccountingField::AccountGroup))
        .projection_atomic(),
    ColumnTypeSpec::declarable(FieldType::Accounting(AccountingField::BalanceSide))
        .projection_atomic(),
    ColumnTypeSpec::declarable(FieldType::Accounting(AccountingField::StatementClass))
        .projection_atomic(),
    ColumnTypeSpec::compound(FieldType::Accounting(AccountingField::Accounting)),
];

pub(crate) fn validate_declarations(columns: &[ColumnDeclaration]) -> Result<(), Status> {
    if has_account_column(&columns)
        && columns
            .iter()
            .any(|column| column.field_type == FieldType::Accounting(AccountingField::AccountCurrency))
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a1295c9e266f",
        ));
    }
    Ok(())
}

pub(crate) fn expand_column(
    column: &ColumnDeclaration,
    context: &mut ExpansionContext<'_>,
) -> Result<Option<Vec<ExpandedColumn>>, Status> {
    let aliases = context.aliases;
    let requested_names = context.requested_names;
    let generated_names = &mut *context.generated_names;
    let claimed = &mut *context.claimed_aliases;
    let field_type = &column.field_type;
    let source_name = column.name.clone();
    let mut expanded = Vec::new();
    if *field_type == FieldType::Accounting(AccountingField::Accounting) {
        if source_name != "accounting" {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-b4f815b7807e",
            ));
        }
        let name_bound = column
            .accounting
            .as_ref()
            .is_some_and(|binding| !binding.name_column.is_empty());
        let tax_point_date_bound = column
            .accounting
            .as_ref()
            .is_some_and(|binding| !binding.tax_point_date_column.is_empty());
        for (generated_name, companion_type, rounding) in [
            (
                ACCOUNTING_NAME_SPEC.name(),
                ACCOUNTING_NAME_SPEC.field_type(),
                MoneyRounding::None.into(),
            ),
            (
                ACCOUNTING_TAX_POINT_DATE_SPEC.name(),
                ACCOUNTING_TAX_POINT_DATE_SPEC.field_type(),
                MoneyRounding::None.into(),
            ),
            (
                ACCOUNTING_DEBIT_SPEC.name(),
                ACCOUNTING_DEBIT_SPEC.field_type(),
                column.rounding,
            ),
            (
                ACCOUNTING_CREDIT_SPEC.name(),
                ACCOUNTING_CREDIT_SPEC.field_type(),
                column.rounding,
            ),
            (
                ACCOUNTING_ACCOUNT_SPEC.name(),
                ACCOUNTING_ACCOUNT_SPEC.field_type(),
                MoneyRounding::None.into(),
            ),
        ] {
            if (generated_name == ACCOUNTING_NAME_SPEC.name() && name_bound)
                || (generated_name == ACCOUNTING_TAX_POINT_DATE_SPEC.name() && tax_point_date_bound)
            {
                continue;
            }
            claimed.insert(generated_name.to_string());
            // Two names, and which one is meant differs per line below: the
            // column is *created* under its alias, but what it *is* -- the
            // account link, which is the one companion a row must have --
            // is fixed by the generated name an alias only renamed.
            let name = aliases.of(generated_name);
            if requested_names.contains(&canonical_alias(name))
                || !generated_names.insert(canonical_alias(name))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-34c320955266",
                    &[("v0", format!("{}", name))],
                ));
            }
            // ACCOUNTING records its own relationships in
            // `table_accounting_definitions`, by physical column, so its
            // columns need no provenance here.
            let mut declaration = ColumnDeclaration::new(name, companion_type.clone());
            declaration.rounding = rounding;
            // An account has one currency, so the debit and the credit of a row
            // are always in the currency of the row's account.
            declaration.row_currency = (companion_type == FieldType::Money).then(|| {
                RowCurrencyDefinition {
                    column: DEFAULT_CURRENCY_COLUMN.to_string(),
                    fill: CurrencyFill::LockedToSource as i32,
                    source_link_column: aliases.of(ACCOUNT_API_COLUMN).to_string(),
                    source_column: ACCOUNT_DENOMINATION_COLUMN.to_string(),
                }
            });
            declaration.required = generated_name == ACCOUNT_API_COLUMN;
            expanded.push(ExpandedColumn::declared(declaration));
        }
        // Only a profile with exchange rates can post through a conversion.
        if context.selected_modules.contains(&"exchange_rates") {
            claimed.insert(ACCOUNTING_CONVERSION_COLUMN.to_string());
            let name = aliases.of(ACCOUNTING_CONVERSION_COLUMN);
            if requested_names.contains(&canonical_alias(name))
                || !generated_names.insert(canonical_alias(name))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-34c320955266",
                    &[("v0", format!("{}", name))],
                ));
            }
            let mut conversion = ColumnDeclaration::new(
                name,
                FieldType::Link(crate::column_types::conversion::CONVERSIONS_TABLE.into()),
            );
            conversion.link_mode = common::proto::kompress::table_definition::LinkMode::Copied;
            expanded.push(ExpandedColumn {
                definition: conversion,
                generated_from: Some(aliases.of(ACCOUNTING_DEBIT_COLUMN).to_string()),
                generated_role: Some(companion_role::CONVERSION),
            });
            for (default_name, field_type, role) in [
                (ACCOUNTING_RATE_MODE_COLUMN, FieldType::ExchangeRates(common::field_type::ExchangeRatesField::RateMode), companion_role::RATE_MODE),
                (ACCOUNTING_RATE_DATE_COLUMN, FieldType::Date, companion_role::RATE_DATE),
                (ACCOUNTING_RATE_COLUMN, FieldType::Link(crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME.into()), companion_role::RATE),
            ] {
                claimed.insert(default_name.to_string());
                let name = aliases.of(default_name);
                if requested_names.contains(&canonical_alias(name)) || !generated_names.insert(canonical_alias(name)) {
                    return Err(crate::i18n::status_args(tonic::Code::InvalidArgument, "server-template-34c320955266", &[("v0", name.to_string())]));
                }
                let mut definition = ColumnDeclaration::new(name, field_type);
                if matches!(definition.field_type, FieldType::Link(_)) {
                    definition.link_mode = common::proto::kompress::table_definition::LinkMode::Copied;
                }
                definition.required = role == companion_role::RATE_MODE;
                expanded.push(ExpandedColumn {
                    definition,
                    generated_from: Some(aliases.of(ACCOUNTING_DEBIT_COLUMN).to_string()),
                    generated_role: Some(role),
                });
            }
        }
        return Ok(Some(expanded));
    }
    if *field_type == FieldType::Accounting(AccountingField::Account) {
        if !context.selected_modules.contains(&"exchange_rates") {
            return Ok(Some(vec![ExpandedColumn::declared(column.clone())]));
        }
        let generated_name = "Account currency";
        claimed.insert(generated_name.to_string());
        let name = aliases.of(generated_name).to_string();
        if requested_names.contains(&canonical_alias(&name))
            || !generated_names.insert(canonical_alias(&name))
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-8dfc565f2696",
                &[
                    ("v0", format!("{}", name)),
                    ("v1", format!("{}", source_name)),
                ],
            ));
        }
        expanded.push(ExpandedColumn::declared(column.clone()));
        expanded.push(ExpandedColumn::declared(ColumnDeclaration::new(
            name,
            AccountingField::AccountCurrency,
        )));
        return Ok(Some(expanded));
    }
    Ok(None)
}
