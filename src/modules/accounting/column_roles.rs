use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{ColumnRole, ModuleColumnRole};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum AccountingColumnRole {
    Name,
    TaxPointDate,
    AccountingAmount,
    Account,
    Debit,
    Credit,
}

impl AccountingColumnRole {
    pub(crate) fn parse(name: &str) -> Result<Self, Status> {
        match name {
            "name" => Ok(Self::Name),
            "tax_point_date" => Ok(Self::TaxPointDate),
            "accounting_amount" => Ok(Self::AccountingAmount),
            "account" => Ok(Self::Account),
            "debit" => Ok(Self::Debit),
            "credit" => Ok(Self::Credit),
            _ => Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-a4703463f542",
                &[("v0", name.to_string())],
            )),
        }
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Name => "name",
            Self::TaxPointDate => "tax_point_date",
            Self::AccountingAmount => "accounting_amount",
            Self::Account => "account",
            Self::Debit => "debit",
            Self::Credit => "credit",
        }
    }
}

pub(super) const ROLES: &[ColumnRole] = &[
    ColumnRole {
        role: ModuleColumnRole::Accounting(AccountingColumnRole::Name),
        field_type: common::field_type::FieldType::Accounting(common::field_type::AccountingField::Accounting),
    },
    ColumnRole {
        role: ModuleColumnRole::Accounting(AccountingColumnRole::TaxPointDate),
        field_type: common::field_type::FieldType::Accounting(common::field_type::AccountingField::Accounting),
    },
    ColumnRole {
        role: ModuleColumnRole::Accounting(AccountingColumnRole::AccountingAmount),
        field_type: common::field_type::FieldType::Accounting(common::field_type::AccountingField::Accounting),
    },
    ColumnRole {
        role: ModuleColumnRole::Accounting(AccountingColumnRole::Account),
        field_type: common::field_type::FieldType::Accounting(common::field_type::AccountingField::Accounting),
    },
    ColumnRole {
        role: ModuleColumnRole::Accounting(AccountingColumnRole::Debit),
        field_type: common::field_type::FieldType::Accounting(common::field_type::AccountingField::Accounting),
    },
    ColumnRole {
        role: ModuleColumnRole::Accounting(AccountingColumnRole::Credit),
        field_type: common::field_type::FieldType::Accounting(common::field_type::AccountingField::Accounting),
    },
];

pub(super) async fn resolve(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    role: AccountingColumnRole,
) -> Result<String, Status> {
    let columns = super::accounting_columns(tx, table_definition_id).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-b7919d1516ed"))?;
    Ok(match role {
        AccountingColumnRole::Name => columns.name,
        AccountingColumnRole::TaxPointDate => columns.tax_point_date,
        AccountingColumnRole::AccountingAmount => columns.accounting_amount
            .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-accounting-amount-column"))?,
        AccountingColumnRole::Account => columns.account,
        AccountingColumnRole::Debit => columns.debit,
        AccountingColumnRole::Credit => columns.credit,
    })
}
