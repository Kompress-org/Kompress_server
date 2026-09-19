pub(crate) mod balance_carry_forward;
mod balances;
pub(crate) mod profit_loss;
pub(crate) mod profit_loss_setup;
pub(crate) mod closing;
pub(crate) mod revaluation;
pub(crate) mod revaluation_setup;
pub(crate) mod lifecycle;

pub use balance_carry_forward::{
    clone_accounting_transfer_definitions, generate_accounting_transfer,
    list_opening_balance_accounts, map_opening_balance_account,
    register_accounting_transfer_definition, unmap_opening_balance_account,
};
pub use closing::{configure_closing_period, list_closing_periods};
pub use lifecycle::{
    approve_profile, close_accounting_period, configure_accounting_period, get_accounting_period,
    get_profile_approval, list_accounting_periods, list_period_balances, reopen_accounting_period,
};

pub(crate) use crate::modules::accounting::accounts::AccountPath;
pub(crate) use balances::{JournalScope, CalculatedAccountBalance, calculate_period_balances};

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
pub(crate) enum PeriodStatus {
    Open,
    Closed,
}

impl std::fmt::Display for PeriodStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Open => "open",
            Self::Closed => "closed",
        })
    }
}

impl From<PeriodStatus> for common::proto::komp_ac::accounting::AccountingPeriodStatus {
    fn from(status: PeriodStatus) -> Self {
        match status {
            PeriodStatus::Open => Self::Open,
            PeriodStatus::Closed => Self::Closed,
        }
    }
}
