use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use super::account_values::StatementClass;

pub(crate) const TABLE: &str = "accounting_transfer_policy";
pub(crate) const COLUMNS: &[&str] = &[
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TransferPolicy {
    pub automatic_closing: bool,
    pub allow_same_account: bool,
    pub allow_different_account: bool,
    pub close_assets: bool,
    pub close_liabilities: bool,
    pub close_expenses: bool,
    pub close_revenue: bool,
    pub close_unclassified: bool,
    pub destination_assets: bool,
    pub destination_liabilities: bool,
    pub destination_expenses: bool,
    pub destination_revenue: bool,
    pub destination_unclassified: bool,
    pub carry_source_assets: bool,
    pub carry_source_liabilities: bool,
    pub carry_source_expenses: bool,
    pub carry_source_revenue: bool,
    pub carry_source_unclassified: bool,
    pub carry_destination_assets: bool,
    pub carry_destination_liabilities: bool,
    pub carry_destination_expenses: bool,
    pub carry_destination_revenue: bool,
    pub carry_destination_unclassified: bool,
}

impl Default for TransferPolicy {
    fn default() -> Self {
        Self {
            automatic_closing: true,
            allow_same_account: true,
            allow_different_account: true,
            close_assets: false,
            close_liabilities: false,
            close_expenses: true,
            close_revenue: true,
            close_unclassified: false,
            destination_assets: false,
            destination_liabilities: true,
            destination_expenses: false,
            destination_revenue: false,
            destination_unclassified: true,
            carry_source_assets: true,
            carry_source_liabilities: true,
            carry_source_expenses: true,
            carry_source_revenue: true,
            carry_source_unclassified: true,
            carry_destination_assets: true,
            carry_destination_liabilities: true,
            carry_destination_expenses: true,
            carry_destination_revenue: true,
            carry_destination_unclassified: true,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Close,
    Destination,
    CarrySource,
    CarryDestination,
}

impl TransferPolicy {
    pub(crate) fn allows(&self, operation: Operation, class: Option<StatementClass>) -> bool {
        let choices = match operation {
            Operation::Close => [self.close_assets, self.close_liabilities, self.close_expenses, self.close_revenue, self.close_unclassified],
            Operation::Destination => [self.destination_assets, self.destination_liabilities, self.destination_expenses, self.destination_revenue, self.destination_unclassified],
            Operation::CarrySource => [self.carry_source_assets, self.carry_source_liabilities, self.carry_source_expenses, self.carry_source_revenue, self.carry_source_unclassified],
            Operation::CarryDestination => [self.carry_destination_assets, self.carry_destination_liabilities, self.carry_destination_expenses, self.carry_destination_revenue, self.carry_destination_unclassified],
        };
        choices[match class {
            Some(StatementClass::Assets) => 0,
            Some(StatementClass::EquityAndLiabilities) => 1,
            Some(StatementClass::Expenses) => 2,
            Some(StatementClass::Revenue) => 3,
            None => 4,
        }]
    }

    pub(crate) fn require_mapping(&self, same: bool, source: Option<StatementClass>, destination: Option<StatementClass>) -> Result<(), Status> {
        if !(if same { self.allow_same_account } else { self.allow_different_account })
            || !self.allows(Operation::CarrySource, source)
            || !self.allows(Operation::CarryDestination, destination)
        {
            return Err(Status::failed_precondition("This opening-balance transfer is disabled by the profile's accounting transfer policy. Ask the superadmin to review the policy."));
        }
        Ok(())
    }
}

pub(crate) fn class(value: Option<&str>) -> Result<Option<StatementClass>, Status> {
    match value {
        None | Some("") => Ok(None),
        Some(value) => StatementClass::parse(value).map(Some)
            .ok_or_else(|| Status::failed_precondition("An account has an invalid statement classification")),
    }
}

pub(crate) fn fill_defaults(data: &mut crate::catalog::shared::row_data::PhysicalRow<prost_types::Value>) -> Result<(), Status> {
    let defaults = serde_json::to_value(TransferPolicy::default()).map_err(crate::error::internal)?;
    let defaults = defaults.as_object().ok_or_else(|| crate::error::internal("Invalid transfer policy defaults"))?;
    for (physical, value) in defaults {
        let value = value.as_bool().ok_or_else(|| crate::error::internal("Invalid transfer policy flag"))?;
        data.entry(physical.clone()).or_insert(prost_types::Value { kind: Some(prost_types::value::Kind::BoolValue(value)) });
    }
    Ok(())
}

pub(crate) async fn load(tx: &mut Transaction<'_, Postgres>, schema: i64) -> Result<TransferPolicy, Status> {
    let value: Option<serde_json::Value> = sqlx::query_scalar(
        "SELECT to_jsonb(policy) FROM accounting_transfer_policy policy WHERE schema_id = $1 AND NOT deleted",
    ).bind(schema).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    value.map(serde_json::from_value).transpose().map_err(crate::error::internal)
        .map(|policy| policy.unwrap_or_default())
}

pub(crate) async fn copy(tx: &mut Transaction<'_, Postgres>, source_schema: i64, target_schema: i64) -> Result<(), Status> {
    super::periods::lifecycle::lock_schema_periods_shared(tx, source_schema).await?;
    let columns = COLUMNS.join(", ");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO accounting_transfer_policy (schema_id, {columns}) SELECT $2, {columns} FROM accounting_transfer_policy WHERE schema_id = $1 AND NOT deleted",
    ))).bind(source_schema).bind(target_schema).execute(&mut **tx).await.map_err(crate::error::internal)?;
    sqlx::query("INSERT INTO accounting_transfer_policy_history (schema_id, policy, changed_by, changed_at) SELECT $2, policy, changed_by, changed_at FROM accounting_transfer_policy_history WHERE schema_id = $1 ORDER BY id")
        .bind(source_schema).bind(target_schema).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

fn require_superadmin(role: Option<&str>) -> Result<(), Status> {
    if role != Some(crate::auth::rbac::SUPERADMIN) {
        return Err(Status::permission_denied("Only the superadmin may change the accounting transfer policy"));
    }
    Ok(())
}

pub(crate) async fn row<O>(tx: &mut Transaction<'_, Postgres>, phase: RowPhase, context: &RowContext<'_, O>) -> Result<(), Status> {
    if phase == RowPhase::BeforeWrite {
        let role: Option<String> = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
            .bind(context.actor_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        require_superadmin(role.as_deref())?;
        if context.mutation == RowMutation::Delete {
            return Err(Status::failed_precondition("Change the accounting transfer policy settings instead of deleting the policy"));
        }
        super::periods::lifecycle::lock_schema_periods_exclusive(tx, context.table.schema_id).await?;
        super::periods::lifecycle::ensure_profile_unapproved(tx, context.table.schema_id, "reconfigured").await?;
        let closed: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1 AND status = 'closed')")
            .bind(context.table.schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if closed {
            return Err(Status::failed_precondition("Reopen the profile's closed periods before changing its accounting transfer policy"));
        }
    } else {
        let policy = load(tx, context.table.schema_id).await?;
        sqlx::query("INSERT INTO accounting_transfer_policy_history (schema_id, policy, changed_by) VALUES ($1, $2, $3)")
            .bind(context.table.schema_id).bind(serde_json::to_value(policy).map_err(crate::error::internal)?)
            .bind(context.actor_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(crate) async fn account_classes(tx: &mut Transaction<'_, Postgres>, profile: &str) -> Result<BTreeMap<Vec<String>, Option<StatementClass>>, Status> {
    let classes = super::periods::profit_loss::catalogue_accounts(tx, profile).await?;
    let tracking = super::accounts::tracking::resolve_account_tracking_relation(&mut **tx, profile).await?;
    super::accounts::tracking::load_account_paths(&mut **tx, &tracking).await?.into_iter()
        .map(|(id, path)| Ok((path, class(classes.get(&id).and_then(|value| value.as_deref()))?)))
        .collect()
}

pub(crate) struct CarryPolicy {
    policy: TransferPolicy,
    source_classes: BTreeMap<Vec<String>, Option<StatementClass>>,
    target_classes: BTreeMap<Vec<String>, Option<StatementClass>>,
}

impl CarryPolicy {
    pub(crate) async fn load(tx: &mut Transaction<'_, Postgres>, target_schema: i64, source_profile: Option<&str>, target_profile: &str) -> Result<Self, Status> {
        let policy = load(tx, target_schema).await?;
        let classes = [Some(StatementClass::Assets), Some(StatementClass::EquityAndLiabilities), Some(StatementClass::Expenses), Some(StatementClass::Revenue), None];
        let source_classes = if classes.iter().all(|class| policy.allows(Operation::CarrySource, *class)) {
            BTreeMap::new()
        } else if let Some(profile) = source_profile {
            account_classes(tx, profile).await?
        } else {
            BTreeMap::new()
        };
        let target_classes = if classes.iter().all(|class| policy.allows(Operation::CarryDestination, *class)) {
            BTreeMap::new()
        } else {
            account_classes(tx, target_profile).await?
        };
        Ok(Self { policy, source_classes, target_classes })
    }

    pub(crate) fn require_mapping(&self, source: &[String], target: &[String]) -> Result<(), Status> {
        self.policy.require_mapping(source == target, self.source_classes.get(source).copied().flatten(), self.target_classes.get(target).copied().flatten())
    }

    pub(crate) fn require_destination(&self, target: &[String]) -> Result<(), Status> {
        if !self.policy.allows(Operation::CarryDestination, self.target_classes.get(target).copied().flatten()) {
            return Err(Status::failed_precondition("The opening account's class is disabled by the accounting transfer policy"));
        }
        Ok(())
    }
}

pub(crate) async fn require_carry(tx: &mut Transaction<'_, Postgres>, target_schema: i64, source_profile: &str, target_profile: &str, source: &[String], target: &[String]) -> Result<(), Status> {
    CarryPolicy::load(tx, target_schema, Some(source_profile), target_profile).await?.require_mapping(source, target)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_preserve_closing_and_allow_both_carry_routes() {
        let policy = TransferPolicy::default();
        assert!(policy.automatic_closing);
        for class in [StatementClass::Assets, StatementClass::EquityAndLiabilities] {
            assert!(!policy.allows(Operation::Close, Some(class)));
            assert!(policy.require_mapping(true, Some(class), Some(class)).is_ok());
            assert!(policy.require_mapping(false, Some(class), Some(class)).is_ok());
        }
        assert!(policy.allows(Operation::Close, Some(StatementClass::Expenses)));
        assert!(policy.allows(Operation::Close, Some(StatementClass::Revenue)));
        assert!(!policy.allows(Operation::Destination, Some(StatementClass::Assets)));
        assert!(policy.allows(Operation::Destination, None));
    }

    #[test]
    fn closing_classes_and_destinations_can_be_unlocked_independently() {
        let mut policy = TransferPolicy::default();
        policy.close_assets = true;
        policy.destination_assets = true;
        assert!(policy.allows(Operation::Close, Some(StatementClass::Assets)));
        assert!(policy.allows(Operation::Destination, Some(StatementClass::Assets)));
        assert!(!policy.allows(Operation::Close, Some(StatementClass::EquityAndLiabilities)));
    }

    #[test]
    fn forbidden_routes_and_classes_are_rejected_not_silently_dropped() {
        let mut policy = TransferPolicy::default();
        policy.allow_different_account = false;
        assert!(policy.require_mapping(false, None, None).is_err());
        assert!(policy.require_mapping(true, None, None).is_ok());
        policy.carry_source_assets = false;
        assert!(policy.require_mapping(true, Some(StatementClass::Assets), None).is_err());
        policy.carry_destination_liabilities = false;
        assert!(policy.require_mapping(true, None, Some(StatementClass::EquityAndLiabilities)).is_err());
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
