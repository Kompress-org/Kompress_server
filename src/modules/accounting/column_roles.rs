use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{ColumnRole, ModuleColumnRole};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum AccountingColumnRole {
    Name,
    TaxPointDate,
    Account,
    Debit,
    Credit,
}

impl AccountingColumnRole {
    pub(crate) fn parse(name: &str) -> Result<Self, Status> {
        match name {
            "name" => Ok(Self::Name),
            "tax_point_date" => Ok(Self::TaxPointDate),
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
    let columns = sqlx::query!(
        r#"
        SELECT name_physical_column, tax_point_date_physical_column,
               account_physical_column, debit_physical_column, credit_physical_column
        FROM table_accounting_definitions
        WHERE table_definition_id = $1
        "#,
        table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve ACCOUNTING columns: {error}"))
    })?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-b7919d1516ed"))?;
    Ok(match role {
        AccountingColumnRole::Name => columns.name_physical_column,
        AccountingColumnRole::TaxPointDate => columns.tax_point_date_physical_column,
        AccountingColumnRole::Account => columns.account_physical_column,
        AccountingColumnRole::Debit => columns.debit_physical_column,
        AccountingColumnRole::Credit => columns.credit_physical_column,
    })
}
