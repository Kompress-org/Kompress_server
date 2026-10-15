use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::account_values::StatementClass;
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

pub(crate) const TABLE: &str = "accounting_transfer_settings";
pub(crate) const COLUMNS: &[&str] = &["unrestricted_transfers"];
pub(crate) const LEGACY_TABLE: &str = "accounting_transfer_policy";
// Preserve the old table's contents and blueprint column identities as read-only history.
pub(crate) const LEGACY_COLUMNS: &[&str] = &[
    "automatic_closing",
    "allow_same_account",
    "allow_different_account",
    "close_assets",
    "close_liabilities",
    "close_expenses",
    "close_revenue",
    "close_unclassified",
    "destination_assets",
    "destination_liabilities",
    "destination_expenses",
    "destination_revenue",
    "destination_unclassified",
    "carry_source_assets",
    "carry_source_liabilities",
    "carry_source_expenses",
    "carry_source_revenue",
    "carry_source_unclassified",
    "carry_destination_assets",
    "carry_destination_liabilities",
    "carry_destination_expenses",
    "carry_destination_revenue",
    "carry_destination_unclassified",
];

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TransferPolicy {
    pub unrestricted_transfers: bool,
}

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Close,
    Destination,
}

impl TransferPolicy {
    pub(crate) fn allows(&self, operation: Operation, class: Option<StatementClass>) -> bool {
        self.unrestricted_transfers
            || match operation {
                Operation::Close => matches!(
                    class,
                    Some(StatementClass::Expenses | StatementClass::Revenue)
                ),
                Operation::Destination => {
                    matches!(class, None | Some(StatementClass::EquityAndLiabilities))
                }
            }
    }

    pub(crate) fn selects_for_closing(
        &self,
        class: Option<StatementClass>,
        selected: bool,
    ) -> bool {
        matches!(
            class,
            Some(StatementClass::Expenses | StatementClass::Revenue)
        ) || (self.unrestricted_transfers && selected)
    }
}

pub(crate) fn class(value: Option<&str>) -> Result<Option<StatementClass>, Status> {
    match value {
        None | Some("") => Ok(None),
        Some(value) => StatementClass::parse(value).map(Some).ok_or_else(|| {
            Status::failed_precondition("An account has an invalid statement classification")
        }),
    }
}

pub(crate) fn fill_defaults(
    data: &mut crate::catalog::shared::row_data::PhysicalRow<prost_types::Value>,
) -> Result<(), Status> {
    data.entry("unrestricted_transfers".into())
        .or_insert(prost_types::Value {
            kind: Some(prost_types::value::Kind::BoolValue(false)),
        });
    Ok(())
}

pub(crate) async fn load(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
) -> Result<TransferPolicy, Status> {
    let unrestricted_transfers: Option<bool> = sqlx::query_scalar(
        "SELECT unrestricted_transfers FROM accounting_transfer_settings WHERE schema_id = $1 AND NOT deleted",
    ).bind(schema).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(TransferPolicy {
        unrestricted_transfers: unrestricted_transfers.unwrap_or(false),
    })
}

pub(crate) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    source_schema: i64,
    target_schema: i64,
) -> Result<(), Status> {
    super::periods::lifecycle::lock_schema_periods_shared(tx, source_schema).await?;
    sqlx::query("INSERT INTO accounting_transfer_settings (schema_id, unrestricted_transfers) SELECT $2, unrestricted_transfers FROM accounting_transfer_settings WHERE schema_id = $1 AND NOT deleted")
        .bind(source_schema).bind(target_schema).execute(&mut **tx).await.map_err(crate::error::internal)?;
    sqlx::query("INSERT INTO accounting_transfer_policy_history (schema_id, policy, changed_by, changed_at) SELECT $2, policy, changed_by, changed_at FROM accounting_transfer_policy_history WHERE schema_id = $1 ORDER BY id")
        .bind(source_schema).bind(target_schema).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

fn require_superadmin(role: Option<&str>) -> Result<(), Status> {
    if role != Some(crate::auth::rbac::SUPERADMIN) {
        return Err(Status::permission_denied(
            "Only the superadmin may change the accounting transfer policy",
        ));
    }
    Ok(())
}

pub(crate) async fn row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    if phase == RowPhase::BeforeWrite {
        let role: Option<String> = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
            .bind(context.actor_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        require_superadmin(role.as_deref())?;
        if context.mutation == RowMutation::Delete {
            return Err(Status::failed_precondition(
                "Change the accounting transfer policy settings instead of deleting the policy",
            ));
        }
        super::periods::lifecycle::lock_schema_periods_exclusive(tx, context.table.schema_id)
            .await?;
        super::periods::lifecycle::ensure_profile_unapproved(
            tx,
            context.table.schema_id,
            "reconfigured",
        )
        .await?;
        let closed: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1 AND status = 'closed')")
            .bind(context.table.schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if closed {
            return Err(Status::failed_precondition(
                "Reopen the profile's closed periods before changing its accounting transfer policy",
            ));
        }
    } else {
        let policy = load(tx, context.table.schema_id).await?;
        sqlx::query("INSERT INTO accounting_transfer_policy_history (schema_id, policy, changed_by) VALUES ($1, $2, $3)")
            .bind(context.table.schema_id).bind(serde_json::to_value(policy).map_err(crate::error::internal)?)
            .bind(context.actor_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn off_preserves_previous_closing_rules() {
        let policy = TransferPolicy::default();
        assert!(!policy.unrestricted_transfers);
        for class in [StatementClass::Assets, StatementClass::EquityAndLiabilities] {
            assert!(!policy.allows(Operation::Close, Some(class)));
            assert!(!policy.selects_for_closing(Some(class), true));
        }
        for class in [StatementClass::Expenses, StatementClass::Revenue] {
            assert!(policy.selects_for_closing(Some(class), false));
            assert!(!policy.allows(Operation::Destination, Some(class)));
        }
        assert!(!policy.allows(Operation::Destination, Some(StatementClass::Assets)));
        assert!(policy.allows(Operation::Destination, None));
        assert!(policy.allows(
            Operation::Destination,
            Some(StatementClass::EquityAndLiabilities)
        ));
    }

    #[test]
    fn unlock_permits_all_classes_without_selecting_all_accounts() {
        let policy = TransferPolicy {
            unrestricted_transfers: true,
        };
        for class in [
            Some(StatementClass::Assets),
            Some(StatementClass::EquityAndLiabilities),
            None,
        ] {
            assert!(policy.allows(Operation::Close, class));
            assert!(policy.allows(Operation::Destination, class));
            assert!(!policy.selects_for_closing(class, false));
            assert!(policy.selects_for_closing(class, true));
        }
        assert!(policy.selects_for_closing(Some(StatementClass::Expenses), false));
        assert!(policy.selects_for_closing(Some(StatementClass::Revenue), false));
    }

    #[test]
    fn only_superadmin_can_change_policy_even_with_table_write_permission() {
        for role in [None, Some("admin"), Some("accountant")] {
            assert!(require_superadmin(role).is_err());
        }
        assert!(require_superadmin(Some("superadmin")).is_ok());
        assert!(class(Some("unknown")).is_err());
    }
}
