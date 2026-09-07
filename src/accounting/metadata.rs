use sqlx::PgPool;
use tonic::Status;

use crate::capabilities::{ColumnPresentation, ColumnPresentationContext, SystemTablePolicy};
use crate::table_definition::models::ColumnSemantics;

pub(super) const SYSTEM_TABLES: &[SystemTablePolicy] = &[
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::LEDGER_ACCOUNTS_TABLE_NAME,
        user_maintained: true,
        write_error: Some(
            "Accounts can only be created from parsed segments through the accounting API",
        ),
        delete_error: Some("Account rows cannot be deleted"),
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::periods::revaluation_setup::TABLE,
        user_maintained: true,
        write_error: None,
        delete_error: None,
    },
];

pub(super) fn column_presentation(context: &ColumnPresentationContext<'_>) -> ColumnPresentation {
    let text = context.physical_name == common::system_column::ACCOUNT_REFERENCE_COLUMN
        || context.logical_type.is_some_and(|field_type| {
            field_type.eq_ignore_ascii_case(super::schema::ACCOUNT_FIELD_TYPE)
        });
    ColumnPresentation {
        data_type: text.then_some("TEXT"),
        read_only: context.table_name == super::LEDGER_ACCOUNTS_TABLE_NAME
            && context.public_name != common::system_column::ACCOUNT_API_COLUMN,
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
            ("1", Some("account"), Some("TEXT")),
            ("2", Some("bigint"), None),
            ("account_id", None, Some("TEXT")),
        ] {
            let presentation = column_presentation(&ColumnPresentationContext {
                table_name: "entries",
                physical_name,
                public_name: "Renamed Account",
                logical_type,
            });
            assert_eq!(presentation.data_type, expected);
            assert!(!presentation.read_only);
        }
    }
    #[test]
    fn registered_system_table_policy_preserves_account_and_revaluation_write_rules() {
        use crate::catalog::system_table::{
            is_user_maintained_system_table, validate_user_maintained_system_table_write,
        };

        assert!(is_user_maintained_system_table("LEDGER_ACCOUNTS"));
        let error = validate_user_maintained_system_table_write(
            "ledger_accounts",
            std::iter::empty(),
            true,
        )
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            "Accounts can only be created from parsed segments through the accounting API"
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
            ("account", false),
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
}
