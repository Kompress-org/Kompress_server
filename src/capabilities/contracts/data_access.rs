use common::proto::komp_ac::table_definition::ModuleDataPermission;
use tonic::Status;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum DataPermission {
    AccountingPeriodBalances,
}

impl DataPermission {
    pub(crate) fn from_proto(value: i32) -> Result<Self, Status> {
        match ModuleDataPermission::try_from(value) {
            Ok(ModuleDataPermission::AccountingPeriodBalances) => {
                Ok(Self::AccountingPeriodBalances)
            }
            _ => Err(Status::invalid_argument("Unknown module data permission")),
        }
    }

    pub(crate) fn to_proto(self) -> i32 {
        match self {
            Self::AccountingPeriodBalances => ModuleDataPermission::AccountingPeriodBalances.into(),
        }
    }

    pub(crate) fn provider(self) -> &'static str {
        match self {
            Self::AccountingPeriodBalances => "accounting",
        }
    }

    pub(crate) fn description(self) -> &'static str {
        match self {
            Self::AccountingPeriodBalances => "read accounting period balances",
        }
    }
}
