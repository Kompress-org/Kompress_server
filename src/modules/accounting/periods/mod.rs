pub(crate) mod approval_archive;
pub(crate) mod balance_carry_forward;
mod balances;
pub(crate) mod closing;
pub(crate) mod lifecycle;
pub(crate) mod profit_loss;
pub(crate) mod profit_loss_setup;
pub(crate) mod revaluation;
pub(crate) mod revaluation_setup;

pub use approval_archive::archive_profile_approval;
pub use balance_carry_forward::list_carry_forward;
pub use closing::{configure_closing_period, list_closing_periods};
pub use lifecycle::{
    approve_profile, close_accounting_period, configure_accounting_period, get_accounting_period,
    get_profile_approval, list_accounting_periods, list_period_balances, reopen_accounting_period,
};

pub(crate) use crate::modules::accounting::accounts::AccountNumber;
pub(crate) use balances::{CalculatedAccountBalance, JournalScope, calculate_period_balances};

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

impl From<PeriodStatus> for common::proto::kompress::accounting::AccountingPeriodStatus {
    fn from(status: PeriodStatus) -> Self {
        match status {
            PeriodStatus::Open => Self::Open,
            PeriodStatus::Closed => Self::Closed,
        }
    }
}
