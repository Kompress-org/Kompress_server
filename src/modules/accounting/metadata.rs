use common::field_type::{AccountingField, FieldType};
use sqlx::PgPool;
use tonic::Status;

use crate::capabilities::contracts::{
    ColumnPresentation, ColumnPresentationContext, SystemTablePolicy,
};
use crate::table_definition::models::ColumnSemantics;

pub(super) const SYSTEM_TABLES: &[SystemTablePolicy] = &[
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::cash_rounding::ACCOUNTS,
        user_maintained: true,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::cash_rounding::RULES,
        user_maintained: true,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::transfer_policy::LEGACY_TABLE,
        user_maintained: false,
        write_error: Some("The old transfer policy is read-only; use Settings > Accounting"),
        delete_error: Some("Historical transfer policies cannot be deleted"),
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::periods::profit_loss::CLOSING_ACCOUNTS,
        user_maintained: true,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::transfer_policy::TABLE,
        user_maintained: true,
        write_error: None,
        delete_error: Some("Change the accounting transfer policy instead of deleting it"),
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::periods::profit_loss_setup::TABLE,
        user_maintained: true,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::LEDGER_ACCOUNTS_TABLE_NAME,
        user_maintained: false,
        write_error: Some("Accounts are generated from saved ACCOUNT table rows"),
        delete_error: Some("Account rows cannot be deleted"),
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::periods::revaluation_setup::TABLE,
        user_maintained: true,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::periods::balance_carry_forward::CARRY_FORWARD_TRANSFERS,
        user_maintained: true,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::periods::balance_carry_forward::CARRY_FORWARD_LINES,
        user_maintained: true,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::periods::balance_carry_forward::CARRY_FORWARD_CONDITIONS,
        user_maintained: true,
        write_error: None,
        delete_error: None,
    },
];

pub(super) fn column_presentation(context: &ColumnPresentationContext<'_>) -> ColumnPresentation {
    let text = context.physical_name == common::system_column::ACCOUNT_REFERENCE_COLUMN
        || (context.table_name == super::JOURNAL_LINES_TABLE_NAME
            && context.physical_name == super::relations::JOURNAL_ACCOUNT_COLUMN)
        || context.logical_type.is_some_and(|field_type| {
            *field_type == FieldType::Accounting(AccountingField::Account)
        });
    let requires_conversion = match context.table_name {
        super::JOURNAL_LINES_TABLE_NAME => matches!(
            context.physical_name,
            "original_amount"
                | "original_currency"
                | "conversion_evidence_id"
                | "conversion_table_definition_id"
        ),
        super::LEDGER_ACCOUNTS_TABLE_NAME => matches!(
            context.physical_name,
            "denomination_currency" | "denomination_balance"
        ),
        super::periods::revaluation_setup::TABLE => matches!(
            context.physical_name,
            "account"
                | "mode"
                | "reason"
                | "adjustment_account"
                | "gain_account"
                | "loss_account"
                | "policy"
                | "rate_source"
                | "period"
        ),
        _ => false,
    } || context.logical_type.is_some_and(|field_type| {
        matches!(field_type, FieldType::Accounting(
            AccountingField::AccountCurrency | AccountingField::RevaluationMode | AccountingField::RevaluationAdjustment | AccountingField::RevaluationGain | AccountingField::RevaluationLoss | AccountingField::RevaluationPolicy | AccountingField::RevaluationSource | AccountingField::RevaluationPeriod
        ))
    });
    ColumnPresentation {
        required_capability: requires_conversion
            .then_some(crate::capabilities::contracts::ColumnCapability::CurrencyConversion),
        data_type: text.then_some("TEXT"),
        read_only: context.table_name == super::transfer_policy::LEGACY_TABLE
            || context.table_name == super::LEDGER_ACCOUNTS_TABLE_NAME
            || context.table_name
                == super::periods::balance_carry_forward::CARRY_FORWARD_ALLOCATIONS,
    }
}

pub(super) async fn column_metadata(
    pool: &PgPool,
    table_definition_ids: &[i64],
) -> Result<Vec<(i64, String, ColumnSemantics)>, Status> {
    let columns = sqlx::query_as::<_, (i64, String)>(
        r#"
        SELECT column_definition.table_definition_id, column_definition.physical_name
        FROM table_accounting_definitions accounting
        JOIN table_definition_columns column_definition
          ON column_definition.table_definition_id = accounting.table_definition_id
         AND column_definition.physical_name IN (
             accounting.name_physical_column,
             accounting.account_physical_column,
             accounting.tax_point_date_physical_column,
             accounting.debit_physical_column,
             accounting.credit_physical_column
         )
        WHERE accounting.table_definition_id = ANY($1)
        "#,
    )
    .bind(table_definition_ids)
    .fetch_all(pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load accounting column behavior: {error}"
        ))
    })?;
    Ok(columns
        .into_iter()
        .map(|(table_id, physical)| {
            (
                table_id,
                physical,
                ColumnSemantics {
                    generated: true,
                    read_only: false,
                    generated_from: "accounting".to_string(),
                    renameable: true,
                },
            )
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_columns_expose_their_string_input_instead_of_bigint_storage() {
        for (physical_name, logical_type, expected) in [
            ("1", Some(FieldType::Accounting(AccountingField::Account)), Some("TEXT")),
            ("2", Some(FieldType::BigInt), None),
            ("account_id", None, Some("TEXT")),
        ] {
            let presentation = column_presentation(&ColumnPresentationContext {
                table_name: "entries",
                physical_name,
                public_name: "Renamed Account",
                logical_type: logical_type.as_ref(),
            });
            assert_eq!(presentation.data_type, expected);
            assert!(!presentation.read_only);
        }
    }
    #[test]
    fn registered_system_table_policy_preserves_account_and_revaluation_write_rules() {
        use crate::catalog::shared::system_table::{
            is_user_maintained_system_table, validate_user_maintained_system_table_write,
        };

        assert!(!is_user_maintained_system_table("LEDGER_ACCOUNTS"));
        let error = validate_user_maintained_system_table_write(
            "ledger_accounts",
            std::iter::empty(),
            true,
        )
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            "Accounts are generated from saved ACCOUNT table rows"
        );
        assert!(is_user_maintained_system_table(
            super::super::periods::revaluation_setup::TABLE
        ));
        assert!(
            validate_user_maintained_system_table_write(
                super::super::periods::revaluation_setup::TABLE,
                std::iter::empty(),
                true,
            )
            .is_ok()
        );
        assert!(!is_user_maintained_system_table("ordinary_table"));
        assert_eq!(
            crate::capabilities::registry()
                .system_table_policy("ledger_accounts")
                .unwrap()
                .delete_error,
            Some("Account rows cannot be deleted")
        );
    }

    #[test]
    fn account_hierarchy_fields_are_read_only_in_registered_metadata() {
        for (public_name, expected) in [
            ("account", true),
            ("parent", true),
            ("Renamed Parent", true),
        ] {
            let presentation = crate::capabilities::registry()
                .column_presentation(&ColumnPresentationContext {
                    table_name: super::super::LEDGER_ACCOUNTS_TABLE_NAME,
                    physical_name: "parent",
                    public_name,
                    logical_type: None,
                })
                .unwrap();
            assert_eq!(presentation.read_only, expected);
        }
    }

    #[test]
    fn conversion_column_visibility_uses_physical_names_and_domain_types() {
        let installed = crate::capabilities::registry();
        let accounting = installed.selected(&["accounting".into()]).unwrap();
        let with_exchange = installed
            .selected(&["accounting".into(), "exchange_rates".into()])
            .unwrap();
        for (table_name, physical_name, public_name, logical_type, requires_conversion) in [
            (
                "journal_lines",
                "original_amount",
                "Renamed amount",
                "NUMERIC",
                true,
            ),
            (
                "journal_lines",
                "original_currency",
                "Denomination",
                "TEXT",
                true,
            ),
            (
                "journal_lines",
                "conversion_evidence_id",
                "Evidence",
                "BIGINT",
                true,
            ),
            (
                "journal_lines",
                "conversion_table_definition_id",
                "Evidence table",
                "BIGINT",
                true,
            ),
            (
                "journal_lines",
                "amount",
                "original_amount",
                "NUMERIC",
                false,
            ),
            ("general_ledger", "currency", "Currency", "TEXT", false),
            (
                "ledger_accounts",
                "denomination_balance",
                "Foreign balance",
                "NUMERIC",
                true,
            ),
            ("ledger_accounts", "debit", "Debit", "NUMERIC", false),
            ("accounts", "7", "Denomination", "ACCOUNT_CURRENCY", true),
            ("accounts", "8", "Code", "ACCOUNT", false),
            (
                "currency_revaluation_rules",
                "gain_account",
                "Gain",
                "LINK(ledger_accounts)",
                true,
            ),
            ("notes", "original_amount", "original_amount", "TEXT", false),
            ("notes", "7", "Account currency", "TEXT", false),
        ] {
            let logical_type = FieldType::parse(logical_type).unwrap();
            let context = ColumnPresentationContext {
                table_name,
                physical_name,
                public_name,
                logical_type: Some(&logical_type),
            };
            assert_eq!(
                accounting.column_visible(&context).unwrap(),
                !requires_conversion
            );
            assert!(with_exchange.column_visible(&context).unwrap());
        }
    }
}
