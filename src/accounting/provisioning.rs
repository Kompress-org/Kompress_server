//! Accounting storage provisioning.

use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::column_types::money::normalize_currency_code;
use crate::ecb::{EcbCurrency, EcbError, pin_native_currency_rate_source};
use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};

use super::relations::{GENERAL_LEDGER_TABLE_NAME, JOURNAL_LINES_TABLE_NAME};

const LEDGER_COLUMNS: [(&str, &str); 10] = [
    ("journal_name", "TEXT"),
    ("currency", "TEXT"),
    ("description", "TEXT"),
    ("accounting_date", "DATE"),
    ("total_debit", "NUMERIC"),
    ("total_credit", "NUMERIC"),
    ("active_line_count", "BIGINT"),
    ("balance", "NUMERIC"),
    ("closed", "BOOLEAN"),
    ("closed_at", "INSTANT"),
];

const LINE_COLUMNS: [(&str, &str); 13] = [
    ("journal_entry_id", "BIGINT"),
    ("line_number", "INT"),
    ("source_table_definition_id", "BIGINT"),
    ("source_record_id", "BIGINT"),
    ("source_row_revision", "BIGINT"),
    ("account_id", "BIGINT"),
    ("side", "TEXT"),
    ("amount", "NUMERIC"),
    ("description", "TEXT"),
    ("deleted_at", "INSTANT"),
    ("original_amount", "NUMERIC"),
    ("original_currency", "TEXT"),
    ("conversion_evidence_id", "BIGINT"),
];

/// A profile keeps one set of books in one currency, the way a legal entity does.
/// Any ISO-4217 currency may be chosen: conversion of a foreign accounting case
/// relies on ECB reference rates, which are always quoted against the euro, so a
/// non-EUR native currency is reached by an extra euro hop rather than a direct
/// rate. Whether ECB actually publishes a rate for a given currency (and for a
/// given foreign currency the books need to convert from) is a per-date data
/// question, not a provisioning-time one -- it is checked the same way for every
/// currency, native or foreign, the moment a conversion is actually needed.
fn require_supported_accounting_currency(
    accounting_currency: Option<&str>,
    profile_name: &str,
) -> Result<String, Status> {
    let accounting_currency = accounting_currency.ok_or_else(|| {
        Status::invalid_argument(format!(
            "Profile '{profile_name}' must state the currency its books are kept in before \
             accounting can be provisioned"
        ))
    })?;
    normalize_currency_code(accounting_currency)
}

pub async fn provision_journal_system_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
    accounting_currency: Option<&str>,
) -> Result<(), Status> {
    let profile = sqlx::query_as::<_, (String, String, Option<String>)>(
        r#"SELECT profile.name, namespace.nspname, profile.accounting_currency
           FROM schemas profile
           JOIN pg_class relation ON relation.oid = profile.tableoid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           WHERE profile.id = $1
           FOR UPDATE OF profile"#,
    )
    .bind(schema_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock profile metadata: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Profile ID {schema_id} was not found")))?;
    if profile.0 != profile_name {
        return Err(Status::failed_precondition(format!(
            "Profile ID {schema_id} is named '{}', not '{profile_name}'",
            profile.0
        )));
    }

    let existing = sqlx::query_as::<_, (String, String)>(
        r#"SELECT table_name, table_kind
           FROM table_definitions
           WHERE schema_id = $1 AND table_name IN ($2, $3)
           ORDER BY table_name"#,
    )
    .bind(schema_id)
    .bind(GENERAL_LEDGER_TABLE_NAME)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect accounting metadata: {error}")))?;
    if !existing.is_empty() {
        let complete = existing.len() == 2
            && existing
                .iter()
                .all(|(_, table_kind)| table_kind == "system");
        if complete {
            return Ok(());
        }
        return Err(Status::failed_precondition(format!(
            "Profile '{profile_name}' contains an incomplete or conflicting accounting bundle"
        )));
    }
    let accounting_currency = require_supported_accounting_currency(
        accounting_currency.or(profile.2.as_deref()),
        profile_name,
    )?;
    let native_currency = EcbCurrency::from_stored_code(&accounting_currency).map_err(|_| {
        crate::error::internal(format!(
            "Accounting currency '{accounting_currency}' is not a valid stored currency code"
        ))
    })?;
    // Pin which rate source prices this profile's native currency before anything
    // else is provisioned: a currency no source is registered for must fail here,
    // not later at the first foreign-currency posting.
    pin_native_currency_rate_source(tx, schema_id, profile_name, native_currency)
        .await
        .map_err(rate_source_error)?;
    sqlx::query("UPDATE schemas SET accounting_currency = $1 WHERE id = $2")
        .bind(&accounting_currency)
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store accounting currency: {error}"))
        })?;

    let profile_schema = quote_identifier(profile_name);
    let control_schema = quote_identifier(&profile.1);
    // Foreign-key DDL later upgrades the lock on this shared table. Acquire the
    // stronger lock before inserting metadata so concurrent provisioning queues here.
    execute_ddl(
        tx,
        format!("LOCK TABLE {control_schema}.table_definitions IN SHARE ROW EXCLUSIVE MODE"),
        "lock accounting metadata for provisioning",
    )
    .await?;
    let ledger = format!(
        "{profile_schema}.{}",
        quote_identifier(GENERAL_LEDGER_TABLE_NAME)
    );
    let lines = format!(
        "{profile_schema}.{}",
        quote_identifier(JOURNAL_LINES_TABLE_NAME)
    );
    create_managed_table(
        tx,
        &managed_accounting_table(
            schema_id,
            profile_name,
            GENERAL_LEDGER_TABLE_NAME,
            &["journal_name".to_string()],
            &LEDGER_COLUMNS,
        )?,
    )
    .await?;
    create_managed_table(
        tx,
        &managed_accounting_table(
            schema_id,
            profile_name,
            JOURNAL_LINES_TABLE_NAME,
            &["account_id".to_string()],
            &LINE_COLUMNS,
        )?,
    )
    .await?;
    execute_ddl(
        tx,
        format!(
            r#"ALTER TABLE {ledger}
                   DROP COLUMN balance,
                   DROP COLUMN closed,
                   ADD COLUMN balance NUMERIC GENERATED ALWAYS AS (total_credit - total_debit) STORED,
                   ADD COLUMN closed BOOLEAN GENERATED ALWAYS AS (closed_at IS NOT NULL) STORED,
                   ADD COLUMN closed_by_user_id UUID REFERENCES {control_schema}.users(id),
                   ALTER COLUMN journal_name SET NOT NULL,
                   ALTER COLUMN currency SET NOT NULL,
                   ALTER COLUMN description SET DEFAULT '',
                   ALTER COLUMN description SET NOT NULL,
                   ALTER COLUMN accounting_date SET NOT NULL,
                   ALTER COLUMN total_debit SET DEFAULT 0,
                   ALTER COLUMN total_debit SET NOT NULL,
                   ALTER COLUMN total_credit SET DEFAULT 0,
                   ALTER COLUMN total_credit SET NOT NULL,
                   ALTER COLUMN active_line_count SET DEFAULT 0,
                   ALTER COLUMN active_line_count SET NOT NULL,
                   ALTER COLUMN created_at SET NOT NULL,
                   ADD CONSTRAINT general_ledger_deleted_false CHECK (deleted = FALSE),
                   ADD CONSTRAINT general_ledger_name_valid CHECK (
                       journal_name <> ''
                       AND journal_name = btrim(journal_name)
                       AND char_length(journal_name) <= 10
                   ),
                   ADD CONSTRAINT general_ledger_currency_format CHECK (currency ~ '^[A-Z]{{3}}$'),
                   ADD CONSTRAINT general_ledger_active_line_count_nonnegative CHECK (active_line_count >= 0),
                   ADD CONSTRAINT general_ledger_close_metadata_consistent CHECK (
                       (closed_at IS NULL AND closed_by_user_id IS NULL)
                       OR (closed_at IS NOT NULL AND closed_by_user_id IS NOT NULL)
                   ),
                   ADD CONSTRAINT general_ledger_closed_balance_zero CHECK (
                       closed_at IS NULL OR total_debit = total_credit
                   ),
                   ADD CONSTRAINT general_ledger_name_unique UNIQUE (journal_name)"#
        ),
        "apply general ledger accounting behavior",
    )
    .await?;
    execute_ddl(
        tx,
        format!(
            r#"ALTER TABLE {lines}
                   ALTER COLUMN journal_entry_id SET NOT NULL,
                   ALTER COLUMN line_number SET NOT NULL,
                   ALTER COLUMN account_id SET NOT NULL,
                   ALTER COLUMN side SET NOT NULL,
                   ALTER COLUMN amount SET NOT NULL,
                   ALTER COLUMN description SET DEFAULT '',
                   ALTER COLUMN description SET NOT NULL,
                   ALTER COLUMN created_at SET NOT NULL,
                   ADD CONSTRAINT journal_lines_journal_entry_fk
                       FOREIGN KEY (journal_entry_id) REFERENCES {ledger}(id),
                   ADD CONSTRAINT journal_lines_source_table_definition_fk
                       FOREIGN KEY (source_table_definition_id)
                       REFERENCES {control_schema}.table_definitions(id),
                   ADD CONSTRAINT journal_lines_conversion_evidence_fk
                       FOREIGN KEY (conversion_evidence_id)
                       REFERENCES {control_schema}.ecb_conversion_evidence(id)
                       ON DELETE RESTRICT,
                   ADD CONSTRAINT journal_lines_conversion_complete CHECK (
                       (original_amount IS NULL
                           AND original_currency IS NULL
                           AND conversion_evidence_id IS NULL)
                       OR
                       (original_amount IS NOT NULL
                           AND original_currency IS NOT NULL
                           AND conversion_evidence_id IS NOT NULL)
                   ),
                   ADD CONSTRAINT journal_lines_original_currency_format CHECK (
                       original_currency IS NULL OR original_currency ~ '^[A-Z]{{3}}$'
                   ),
                   ADD CONSTRAINT journal_lines_line_number_positive CHECK (line_number > 0),
                   ADD CONSTRAINT journal_lines_source_record_positive CHECK (source_record_id > 0),
                   ADD CONSTRAINT journal_lines_source_revision_positive CHECK (source_row_revision > 0),
                   ADD CONSTRAINT journal_lines_side_valid CHECK (side IN ('debit', 'credit')),
                   ADD CONSTRAINT journal_lines_number_unique UNIQUE (journal_entry_id, line_number),
                   ADD CONSTRAINT journal_lines_source_complete CHECK (
                       (source_table_definition_id IS NULL
                           AND source_record_id IS NULL
                           AND source_row_revision IS NULL)
                       OR
                       (source_table_definition_id IS NOT NULL
                           AND source_record_id IS NOT NULL
                           AND source_row_revision IS NOT NULL)
                   )"#
        ),
        "apply journal line accounting behavior",
    )
    .await?;
    for (sql, action) in [
        (
            format!("CREATE INDEX general_ledger_created_at ON {ledger} (created_at, id)"),
            "index general ledger creation time",
        ),
        (
            format!(
                "CREATE INDEX general_ledger_accounting_date ON {ledger} (accounting_date, id)"
            ),
            "index general ledger accounting dates",
        ),
        (
            format!(
                "CREATE INDEX general_ledger_unbalanced_id ON {ledger} (id) WHERE balance <> 0"
            ),
            "index unbalanced journals",
        ),
        (
            format!(
                "CREATE INDEX journal_lines_account_id ON {lines} (account_id, journal_entry_id)"
            ),
            "index journal account codes",
        ),
        (
            format!(
                "CREATE INDEX journal_lines_source_record ON {lines} (source_table_definition_id, source_record_id) WHERE source_table_definition_id IS NOT NULL"
            ),
            "index journal source records",
        ),
        (
            format!(
                "CREATE UNIQUE INDEX journal_lines_active_source_record ON {lines} (source_table_definition_id, source_record_id) WHERE source_table_definition_id IS NOT NULL AND deleted = FALSE"
            ),
            "protect active source journal lines",
        ),
        (
            format!(
                "CREATE TRIGGER general_ledger_enforce_closed_state BEFORE INSERT OR UPDATE OR DELETE ON {ledger} FOR EACH ROW EXECUTE FUNCTION {control_schema}.enforce_journal_entry_closed_state()"
            ),
            "protect closed journal state",
        ),
        (
            format!(
                "CREATE TRIGGER journal_lines_enforce_mutable_journal BEFORE INSERT OR UPDATE OR DELETE ON {lines} FOR EACH ROW EXECUTE FUNCTION {control_schema}.enforce_journal_line_mutable()"
            ),
            "protect closed journal lines",
        ),
        (
            format!(
                "CREATE TRIGGER general_ledger_no_truncate BEFORE TRUNCATE ON {ledger} FOR EACH STATEMENT EXECUTE FUNCTION {control_schema}.prevent_accounting_audit_truncation()"
            ),
            "protect general ledger truncation",
        ),
        (
            format!(
                "CREATE TRIGGER journal_lines_no_truncate BEFORE TRUNCATE ON {lines} FOR EACH STATEMENT EXECUTE FUNCTION {control_schema}.prevent_accounting_audit_truncation()"
            ),
            "protect journal-line truncation",
        ),
    ] {
        execute_ddl(tx, sql, action).await?;
    }

    Ok(())
}

fn managed_accounting_table(
    schema_id: i64,
    profile_name: &str,
    table_name: &str,
    row_display_columns: &[String],
    columns: &[(&str, &str)],
) -> Result<ManagedTableDefinition, Status> {
    let stored_columns = columns
        .iter()
        .map(|(name, field_type)| ColumnDefinition {
            name: (*name).to_string(),
            field_type: (*field_type).to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            currency: String::new(),
            required: false,
        })
        .collect::<Vec<_>>();
    let columns = columns
        .iter()
        .enumerate()
        .map(|(index, (name, field_type))| {
            Ok(ManagedColumnDefinition {
                ordinal: i32::try_from(index + 1)
                    .map_err(|_| crate::error::internal("Accounting column ordinal overflow"))?,
                display_name: (*name).to_string(),
                physical_name: (*name).to_string(),
                field_type: (*field_type).to_string(),
                rounding: MoneyRounding::None,
                currency: None,
                required: false,
                quantity_ledger: false,
                            // A system table's columns are declared, not generated.
                generated_from_display_name: None,
                generated_role: None,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;

    Ok(ManagedTableDefinition {
        schema_id,
        global: false,
        profile_name: profile_name.to_string(),
        table_name: table_name.to_string(),
        stored_columns,
        columns,
        indexes: Vec::new(),
        links: Vec::new(),
        accounting_transfer: false,
        row_display_columns: row_display_columns.to_vec(),
        table_kind: ManagedTableKind::System,
    })
}

async fn execute_ddl(
    tx: &mut Transaction<'_, Postgres>,
    sql: String,
    action: &str,
) -> Result<(), Status> {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to {action}: {error}")))?;
    Ok(())
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

fn rate_source_error(error: EcbError) -> Status {
    match error {
        EcbError::NoRateSourceForCurrency { .. } => Status::invalid_argument(error.to_string()),
        EcbError::RateSourcePolicyConflict { .. } => Status::failed_precondition(error.to_string()),
        other => crate::error::internal(format!("Failed to pin rate-source policy: {other}")),
    }
}
