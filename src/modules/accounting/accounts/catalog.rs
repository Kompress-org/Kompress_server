use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::modules::accounting::accounts::AccountNumber;

pub(crate) async fn require_account_catalog(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM profile_account_definitions WHERE schema_id = $1)",
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Account catalogue lookup failed: {error}")))?;
    if !exists {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-55fdb6f805c3",
        ));
    }
    Ok(())
}

pub(crate) async fn register_account_catalog(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
    table_definition_id: i64,
    table_name: &str,
    account_display_name: &str,
) -> Result<(), Status> {
    let row = sqlx::query(
        r#"SELECT id, physical_name
           FROM table_definition_columns
           WHERE table_definition_id = $1 AND child_link_column_id IS NULL AND display_name = $2"#,
    )
    .bind(table_definition_id)
    .bind(account_display_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Account column lookup failed: {error}")))?
    .ok_or_else(|| crate::error::internal("ACCOUNT column mapping is missing"))?;
    let account_column_id: i64 = row
        .try_get("id")
        .map_err(|error| crate::error::internal(format!("Invalid account column id: {error}")))?;
    let physical_name: String = row.try_get("physical_name").map_err(|error| {
        crate::error::internal(format!("Invalid account physical column: {error}"))
    })?;

    sqlx::query(
        r#"INSERT INTO profile_account_definitions
           (schema_id, table_definition_id, account_column_id)
           VALUES ($1, $2, $3)"#,
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(account_column_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        if error.as_database_error().is_some_and(|database_error| {
            database_error.constraint() == Some("profile_account_definitions_pkey")
        }) {
            return crate::i18n::status(tonic::Code::AlreadyExists, "server-8d8526553c7a");
        }
        crate::error::internal(format!("Failed to register account catalogue: {error}"))
    })?;

    let account_table = format!("{}.{}", quote(profile_name), quote(table_name));
    let tracking = super::resolve_account_tracking_relation(&mut **tx, profile_name).await?;
    let ledger_table = tracking.storage();
    let account_constraints_ddl = format!(
        "ALTER TABLE {account_table} ALTER COLUMN {column} SET NOT NULL, \
         ADD CONSTRAINT account_catalog_ledger_account_fk \
         FOREIGN KEY ({column}) REFERENCES {ledger_table}(id)",
        column = quote(&physical_name),
    );
    sqlx::query(sqlx::AssertSqlSafe(account_constraints_ddl))
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to constrain ACCOUNT column: {error}"))
        })?;
    let active_account_unique_ddl = crate::table_definition::managed_table::active_unique_index_sql(
        "account_catalog_account_unique",
        profile_name,
        table_name,
        &[&physical_name],
        None,
    );
    sqlx::query(sqlx::AssertSqlSafe(active_account_unique_ddl))
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to constrain active ACCOUNT rows: {error}"))
        })?;
    crate::modules::accounting::periods::revaluation_setup::provision_currency(
        tx,
        schema_id,
        profile_name,
    )
    .await?;
    Ok(())
}

pub(crate) async fn account_column_physical_name(
    executor: impl sqlx::PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<Option<String>, Status> {
    sqlx::query_scalar(
        r#"SELECT column_definition.physical_name
           FROM profile_account_definitions account_definition
           JOIN table_definition_columns column_definition
             ON column_definition.id = account_definition.account_column_id
           WHERE account_definition.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Account column lookup failed: {error}")))
}

pub(crate) async fn resolve_account_definition_input(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    data: &mut crate::catalog::shared::row_data::PhysicalRow<Cell>,
) -> Result<Option<String>, Status> {
    let metadata = sqlx::query(
        r#"SELECT column_definition.physical_name, profile.accounting_currency
           FROM profile_account_definitions account_definition
           JOIN schemas profile ON profile.id = account_definition.schema_id
           JOIN table_definition_columns column_definition
             ON column_definition.id = account_definition.account_column_id
           WHERE account_definition.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Account catalogue metadata lookup failed: {error}"))
    })?;
    let Some(metadata) = metadata else {
        return Ok(None);
    };
    let physical_name: String = metadata.try_get("physical_name").map_err(row_error)?;
    let currency: Option<String> = metadata.try_get("accounting_currency").map_err(row_error)?;
    let currency =
        currency.ok_or_else(|| crate::error::internal("Profile accounting currency is missing"))?;
    let currency = crate::modules::accounting::periods::revaluation::input_currency(
        tx,
        table_definition_id,
        data,
        &currency,
    )
    .await?;
    let value = data.get(&physical_name).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-17595f67ece2",
            &[("v0", format!("{}", physical_name))],
        )
    })?;
    let not_text = |key| {
        Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            key,
            &[("v0", format!("{}", physical_name))],
        ))
    };
    let path = match value {
        Cell::Text(value) => AccountNumber::parse(value).map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-8a49c5713ef9",
                &[
                    ("v0", format!("{}", physical_name)),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?,
        Cell::Empty => return not_text("server-template-5368eaae9f47"),
        Cell::Integer(_) | Cell::Decimal(_) | Cell::Money(_) => {
            return not_text("server-template-2b5837fe08a5");
        }
        Cell::Boolean(_) => return not_text("server-template-2fc1ad2cc16c"),
        Cell::Temporal(_) | Cell::Link { .. } => return not_text("server-template-b19be6e3079b"),
    };
    let accounting =
        crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
            tx,
            profile_name,
        )
        .await?;
    crate::modules::accounting::periods::lifecycle::lock_schema_periods_exclusive(
        tx,
        accounting.schema_id(),
    )
    .await?;
    crate::modules::accounting::periods::revaluation::guard_config_creation(
        tx,
        accounting.schema_id(),
        table_definition_id,
        data,
    )
    .await?;
    let account_id = super::ensure_account_number(tx, &accounting, &path, &currency).await?;
    let external_path = path.to_string();
    data.insert(physical_name, Cell::Integer(account_id));
    Ok(Some(external_path))
}

pub(crate) async fn account_source_for_profile(
    executor: impl sqlx::PgExecutor<'_>,
    profile_name: &str,
) -> Result<Option<(String, String)>, Status> {
    sqlx::query_as(
        r#"SELECT definition.table_name, column_definition.physical_name
           FROM profile_account_definitions account_definition
           JOIN schemas profile ON profile.id = account_definition.schema_id
           JOIN table_definitions definition
             ON definition.id = account_definition.table_definition_id
           JOIN table_definition_columns column_definition
             ON column_definition.id = account_definition.account_column_id
           WHERE profile.name = $1 AND definition.deleted = FALSE"#,
    )
    .bind(profile_name)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Account source lookup failed: {error}")))
}

/// Keeps a chart-of-accounts edit from contradicting what is already posted.
///
/// Once an account has journal lines, its currency and statement class (APNV)
/// are fixed: lines posted in one currency or reported as one class must not be
/// relabelled. Accounts without lines stay editable, and a currency change is
/// carried over to the ledger account. Other columns, such as the name, are free.
pub(crate) async fn guard_account_edit(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    row_id: i64,
    previous: &crate::catalog::shared::row_data::PhysicalRow<Cell>,
    changes: &crate::catalog::shared::row_data::PhysicalRow<Cell>,
) -> Result<(), Status> {
    use common::field_type::{AccountingField, FieldType};

    if account_column_physical_name(&mut **tx, table_definition_id).await?.is_none() {
        return Ok(());
    }
    let columns = sqlx::query(
        "SELECT field_type, physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
    )
    .bind(table_definition_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(row_error)?;
    let mut changed = false;
    let mut currency = None;
    for column in columns {
        let kind = crate::table_definition::models::read_field_type(&column, "field_type")
            .map_err(row_error)?;
        if !matches!(
            kind,
            FieldType::Accounting(AccountingField::AccountCurrency | AccountingField::StatementClass)
        ) {
            continue;
        }
        let physical: String = column.try_get("physical_name").map_err(row_error)?;
        let Some(value) = changes.get(&physical) else {
            continue;
        };
        if value.same_value(previous.get(&physical).unwrap_or(&Cell::Empty)) {
            continue;
        }
        changed = true;
        if kind == FieldType::Accounting(AccountingField::AccountCurrency) {
            let Cell::Text(value) = value else {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-21a7d0868413",
                ));
            };
            currency = Some(crate::column_types::money::normalize_currency_code(value)?);
        }
    }
    if !changed {
        return Ok(());
    }
    let (source_table, account_column) = account_source_for_profile(&mut **tx, profile_name)
        .await?
        .ok_or_else(|| crate::error::internal("Account catalogue is missing"))?;
    let account_id_sql = format!(
        "SELECT {} FROM {}.{} WHERE id = $1",
        quote(&account_column),
        quote(profile_name),
        quote(&source_table),
    );
    let account_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(account_id_sql))
        .bind(row_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(row_error)?;
    let relations = crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
        tx,
        profile_name,
    )
    .await?;
    crate::modules::accounting::periods::lifecycle::lock_schema_periods_exclusive(
        tx,
        relations.schema_id(),
    )
    .await?;
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM {} WHERE account_ref = $1)",
        relations.journal_lines(),
    );
    let posted = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
        .bind(account_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(row_error)?;
    if posted {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-7f934dab6021",
        ));
    }
    if let Some(currency) = currency {
        let tracking = super::resolve_account_tracking_relation(&mut **tx, profile_name).await?;
        let sql = format!(
            "UPDATE {} SET denomination_currency = $1 WHERE id = $2 AND schema_id = $3",
            tracking.storage(),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(currency)
            .bind(account_id)
            .bind(relations.schema_id())
            .execute(&mut **tx)
            .await
            .map_err(row_error)?;
    }
    Ok(())
}

pub(crate) async fn remove_account_row(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    row_id: i64,
) -> Result<(), Status> {
    let metadata = sqlx::query_as::<_, (String, String)>(
        r#"SELECT definition.table_name, column_definition.physical_name
           FROM profile_account_definitions account_definition
           JOIN table_definitions definition
             ON definition.id = account_definition.table_definition_id
           JOIN table_definition_columns column_definition
             ON column_definition.id = account_definition.account_column_id
           WHERE account_definition.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Account source lookup failed: {error}")))?;
    let Some((table_name, physical_name)) = metadata else {
        return Ok(());
    };
    let source = format!("{}.{}", quote(profile_name), quote(&table_name));
    let account_id_sql = format!(
        "SELECT {} FROM {} WHERE id = $1 AND deleted = FALSE FOR UPDATE",
        quote(&physical_name),
        source,
    );
    let account_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(account_id_sql))
        .bind(row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to load account source row: {error}"))
        })?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-9ae703ba55ee"))?;
    crate::modules::accounting::periods::revaluation::ensure_account_not_configured(
        tx,
        profile_name,
        account_id,
    )
    .await?;
    crate::modules::accounting::periods::profit_loss::ensure_account_not_configured(
        tx,
        profile_name,
        account_id,
    )
    .await?;
    crate::modules::accounting::cash_rounding::guard_account_removal(tx, profile_name, account_id)
        .await?;
    let accounting =
        crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
            tx,
            profile_name,
        )
        .await?;
    let sql = format!(
        "SELECT NOT EXISTS (SELECT 1 FROM {journal_lines} line WHERE line.account_ref = $1)",
        journal_lines = accounting.journal_lines(),
    );
    let removable = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
        .bind(account_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to validate ledger account removal: {error}"
            ))
        })?;
    if !removable {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-46507d012292",
        ));
    }
    Ok(())
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid account catalogue metadata: {error}"))
}
