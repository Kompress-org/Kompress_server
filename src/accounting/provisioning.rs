//! Accounting storage provisioning.

use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::ecb::ACTIVE_RATE_INDEX;
use crate::column_types::money::normalize_currency_code;
use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};

use super::relations::{
    CUSTOM_EXCHANGE_RATES_TABLE_NAME, GENERAL_LEDGER_TABLE_NAME, JOURNAL_LINES_TABLE_NAME,
};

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

/// A hand-entered rate is quoted exactly the way an ECB observation is, so that the same
/// publication-date rule can select either one without a second convention to remember.
const CUSTOM_RATE_COLUMNS: [(&str, &str); 4] = [
    ("rate_date", "DATE"),
    ("currency", "TEXT"),
    ("units_per_eur", "NUMERIC"),
    ("note", "TEXT"),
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

/// The only currency a set of books can currently be kept in. Conversion of foreign
/// accounting cases relies on ECB reference rates, which are quoted against the euro.
pub const SUPPORTED_ACCOUNTING_CURRENCY: &str = "EUR";

/// A profile keeps one set of books in one currency, the way a legal entity does.
/// Conversion of foreign accounting cases relies on ECB reference rates, which are
/// quoted against the euro, so euro books are the only ones that can be served today.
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
    let accounting_currency = normalize_currency_code(accounting_currency)?;
    if accounting_currency != SUPPORTED_ACCOUNTING_CURRENCY {
        return Err(Status::failed_precondition(format!(
            "Accounting is supported only for profiles keeping books in {SUPPORTED_ACCOUNTING_CURRENCY}, \
             because currency conversion uses ECB reference rates; '{accounting_currency}' would \
             require a different reference-rate authority"
        )));
    }
    Ok(accounting_currency)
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
           WHERE schema_id = $1 AND table_name IN ($2, $3, $4)
           ORDER BY table_name"#,
    )
    .bind(schema_id)
    .bind(GENERAL_LEDGER_TABLE_NAME)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .bind(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect accounting metadata: {error}")))?;
    if !existing.is_empty() {
        let complete = existing.len() == 3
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
    let custom_rates = format!(
        "{profile_schema}.{}",
        quote_identifier(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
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
    create_managed_table(
        tx,
        &managed_accounting_table(
            schema_id,
            profile_name,
            CUSTOM_EXCHANGE_RATES_TABLE_NAME,
            &["currency".to_string()],
            &CUSTOM_RATE_COLUMNS,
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
                   ADD CONSTRAINT general_ledger_total_debit_nonnegative CHECK (total_debit >= 0),
                   ADD CONSTRAINT general_ledger_total_credit_nonnegative CHECK (total_credit >= 0),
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
                   ADD CONSTRAINT journal_lines_original_amount_positive CHECK (
                       original_amount IS NULL OR original_amount > 0
                   ),
                   ADD CONSTRAINT journal_lines_original_currency_format CHECK (
                       original_currency IS NULL OR original_currency ~ '^[A-Z]{{3}}$'
                   ),
                   ADD CONSTRAINT journal_lines_line_number_positive CHECK (line_number > 0),
                   ADD CONSTRAINT journal_lines_source_record_positive CHECK (source_record_id > 0),
                   ADD CONSTRAINT journal_lines_source_revision_positive CHECK (source_row_revision > 0),
                   ADD CONSTRAINT journal_lines_side_valid CHECK (side IN ('debit', 'credit')),
                   ADD CONSTRAINT journal_lines_amount_positive CHECK (amount > 0),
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
    execute_ddl(
        tx,
        format!(
            r#"ALTER TABLE {custom_rates}
                   ALTER COLUMN rate_date SET NOT NULL,
                   ALTER COLUMN currency SET NOT NULL,
                   ALTER COLUMN units_per_eur SET NOT NULL,
                   ALTER COLUMN note SET DEFAULT '',
                   ALTER COLUMN note SET NOT NULL,
                   ALTER COLUMN created_at SET NOT NULL"#
        ),
        "apply custom exchange rate behavior",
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
        // Two active rows for the same day and currency would make the selected rate
        // depend on row order. Uniqueness is left to the database because concurrent
        // inserts through the data API cannot be serialized in Rust.
        (
            format!(
                "CREATE UNIQUE INDEX {ACTIVE_RATE_INDEX} ON {custom_rates} (rate_date, currency) WHERE deleted = FALSE"
            ),
            "protect duplicate custom exchange rates",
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
            required: table_name == CUSTOM_EXCHANGE_RATES_TABLE_NAME && *name != "note",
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
                required: table_name == CUSTOM_EXCHANGE_RATES_TABLE_NAME && *name != "note",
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
