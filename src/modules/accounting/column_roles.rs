use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::ColumnRole;

pub(super) const ROLES: &[ColumnRole] = &[
    ColumnRole {
        name: "name",
        field_type: super::schema::ACCOUNTING_FIELD_TYPE,
    },
    ColumnRole {
        name: "tax_point_date",
        field_type: super::schema::ACCOUNTING_FIELD_TYPE,
    },
    ColumnRole {
        name: "account",
        field_type: super::schema::ACCOUNTING_FIELD_TYPE,
    },
    ColumnRole {
        name: "debit",
        field_type: super::schema::ACCOUNTING_FIELD_TYPE,
    },
    ColumnRole {
        name: "credit",
        field_type: super::schema::ACCOUNTING_FIELD_TYPE,
    },
];

pub(super) async fn resolve(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    role: &str,
) -> Result<String, Status> {
    let columns = sqlx::query_as::<_, (String, String, String, String, String)>(
        r#"
        SELECT name_physical_column, tax_point_date_physical_column,
               account_physical_column, debit_physical_column, credit_physical_column
        FROM table_accounting_definitions
        WHERE table_definition_id = $1
        "#,
    )
    .bind(table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve ACCOUNTING columns: {error}"))
    })?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-b7919d1516ed"))?;
    match role {
        "name" => Ok(columns.0),
        "tax_point_date" => Ok(columns.1),
        "account" => Ok(columns.2),
        "debit" => Ok(columns.3),
        "credit" => Ok(columns.4),
        _ => Err(crate::i18n::status_args(tonic::Code::InvalidArgument, "server-template-a4703463f542", &[("v0", format!("{}", role))])),
    }
}
