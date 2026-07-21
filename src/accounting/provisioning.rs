use serde_json::json;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

use super::relations::{GENERAL_LEDGER_TABLE_NAME, JOURNAL_LINES_TABLE_NAME};

pub async fn provision_accounting_bundle(
    pool: &PgPool,
    profile_name: &str,
) -> Result<(), Status> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| Status::internal(format!("Failed to start accounting setup: {error}")))?;
    let schema_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO schemas (name)
           VALUES ($1)
           ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
           RETURNING id"#,
    )
    .bind(profile_name)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to resolve accounting profile: {error}")))?;
    provision_journal_system_table(&mut tx, schema_id, profile_name).await?;
    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit accounting setup: {error}")))?;
    Ok(())
}

const LEDGER_COLUMNS: [(&str, &str); 9] = [
    ("journal_name", "TEXT"),
    ("currency", "TEXT"),
    ("description", "TEXT"),
    ("total_debit", "DECIMAL(38,9)"),
    ("total_credit", "DECIMAL(38,9)"),
    ("active_line_count", "BIGINT"),
    ("balance", "DECIMAL(38,9)"),
    ("locked", "BOOLEAN"),
    ("locked_at", "INSTANT"),
];

const LINE_COLUMNS: [(&str, &str); 11] = [
    ("journal_entry_id", "BIGINT"),
    ("line_number", "INT"),
    ("source_table_definition_id", "BIGINT"),
    ("source_record_id", "BIGINT"),
    ("source_row_revision", "BIGINT"),
    ("posting_script_id", "BIGINT"),
    ("account_code", "TEXT"),
    ("side", "TEXT"),
    ("amount", "DECIMAL(38,9)"),
    ("description", "TEXT"),
    ("deleted_at", "INSTANT"),
];

pub async fn provision_journal_system_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), Status> {
    let profile = sqlx::query_as::<_, (String, String)>(
        r#"SELECT profile.name, namespace.nspname
           FROM schemas profile
           JOIN pg_class relation ON relation.oid = profile.tableoid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           WHERE profile.id = $1
           FOR UPDATE OF profile"#,
    )
    .bind(schema_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to lock profile metadata: {error}")))?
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
    .map_err(|error| Status::internal(format!("Failed to inspect accounting metadata: {error}")))?;
    if !existing.is_empty() {
        let complete = existing.len() == 2
            && existing.iter().all(|(_, table_kind)| table_kind == "system");
        if complete {
            return Ok(());
        }
        return Err(Status::failed_precondition(format!(
            "Profile '{profile_name}' contains an incomplete or conflicting accounting bundle"
        )));
    }

    let profile_schema = quote_identifier(profile_name);
    let control_schema = quote_identifier(&profile.1);
    let ledger = format!("{profile_schema}.{}", quote_identifier(GENERAL_LEDGER_TABLE_NAME));
    let lines = format!("{profile_schema}.{}", quote_identifier(JOURNAL_LINES_TABLE_NAME));

    execute_ddl(
        tx,
        format!("CREATE SCHEMA IF NOT EXISTS {profile_schema}"),
        "create profile schema",
    )
    .await?;
    execute_ddl(
        tx,
        format!(
            r#"CREATE TABLE {ledger} (
                   id BIGSERIAL PRIMARY KEY,
                   deleted BOOLEAN NOT NULL DEFAULT FALSE CHECK (deleted = FALSE),
                   row_revision BIGINT NOT NULL DEFAULT 1 CHECK (row_revision = 1),
                   journal_name TEXT NOT NULL CHECK (
                       journal_name <> '' AND journal_name = btrim(journal_name)
                   ),
                   currency TEXT NOT NULL CHECK (currency ~ '^[A-Z]{{3}}$'),
                   description TEXT NOT NULL DEFAULT '',
                   total_debit NUMERIC NOT NULL DEFAULT 0 CHECK (total_debit >= 0),
                   total_credit NUMERIC NOT NULL DEFAULT 0 CHECK (total_credit >= 0),
                   active_line_count BIGINT NOT NULL DEFAULT 0 CHECK (active_line_count >= 0),
                   balance NUMERIC GENERATED ALWAYS AS (total_credit - total_debit) STORED,
                   locked_at TIMESTAMPTZ,
                   locked BOOLEAN GENERATED ALWAYS AS (locked_at IS NOT NULL) STORED,
                   locked_by_user_id UUID REFERENCES {control_schema}.users(id),
                   created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   CONSTRAINT general_ledger_lock_metadata_consistent CHECK (
                       (locked_at IS NULL AND locked_by_user_id IS NULL)
                       OR (locked_at IS NOT NULL AND locked_by_user_id IS NOT NULL)
                   ),
                   CONSTRAINT general_ledger_locked_balance_zero CHECK (
                       locked_at IS NULL OR total_debit = total_credit
                   ),
                   CONSTRAINT general_ledger_name_unique UNIQUE (journal_name)
               )"#
        ),
        "create general ledger",
    )
    .await?;
    execute_ddl(
        tx,
        format!(
            r#"CREATE TABLE {lines} (
                   id BIGSERIAL PRIMARY KEY,
                   row_revision BIGINT NOT NULL DEFAULT 1,
                   journal_entry_id BIGINT NOT NULL REFERENCES {ledger}(id),
                   line_number INTEGER NOT NULL CHECK (line_number > 0),
                   source_table_definition_id BIGINT REFERENCES {control_schema}.table_definitions(id),
                   source_record_id BIGINT CHECK (source_record_id > 0),
                   source_row_revision BIGINT CHECK (source_row_revision > 0),
                   posting_script_id BIGINT REFERENCES {control_schema}.table_posting_scripts(id),
                   account_code TEXT NOT NULL CHECK (length(btrim(account_code)) > 0),
                   side TEXT NOT NULL CHECK (side IN ('debit', 'credit')),
                   amount NUMERIC NOT NULL CHECK (amount > 0),
                   description TEXT NOT NULL DEFAULT '',
                   deleted BOOLEAN NOT NULL DEFAULT FALSE,
                   created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   deleted_at TIMESTAMPTZ,
                   UNIQUE (journal_entry_id, line_number),
                   UNIQUE (source_table_definition_id, source_record_id, posting_script_id, line_number),
                   CHECK (
                       (source_table_definition_id IS NULL
                           AND source_record_id IS NULL
                           AND source_row_revision IS NULL
                           AND posting_script_id IS NULL)
                       OR
                       (source_table_definition_id IS NOT NULL
                           AND source_record_id IS NOT NULL
                           AND source_row_revision IS NOT NULL
                           AND posting_script_id IS NOT NULL)
                   )
               )"#
        ),
        "create journal lines",
    )
    .await?;

    for (sql, action) in [
        (
            format!("CREATE INDEX general_ledger_created_at ON {ledger} (created_at, id)"),
            "index general ledger creation time",
        ),
        (
            format!(
                "CREATE INDEX general_ledger_unbalanced_id ON {ledger} (id) WHERE balance <> 0"
            ),
            "index unbalanced journals",
        ),
        (
            format!(
                "CREATE INDEX journal_lines_account_code ON {lines} (account_code, journal_entry_id)"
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
                "CREATE TRIGGER general_ledger_enforce_permanent_lock BEFORE INSERT OR UPDATE OR DELETE ON {ledger} FOR EACH ROW EXECUTE FUNCTION {control_schema}.enforce_journal_entry_permanent_lock()"
            ),
            "protect permanent journal locks",
        ),
        (
            format!(
                "CREATE TRIGGER journal_lines_enforce_mutable_journal BEFORE INSERT OR UPDATE OR DELETE ON {lines} FOR EACH ROW EXECUTE FUNCTION {control_schema}.enforce_journal_line_mutable()"
            ),
            "protect locked journal lines",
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

    insert_table_metadata(
        tx,
        schema_id,
        GENERAL_LEDGER_TABLE_NAME,
        "journal_name",
        &LEDGER_COLUMNS,
    )
    .await?;
    insert_table_metadata(
        tx,
        schema_id,
        JOURNAL_LINES_TABLE_NAME,
        "account_code",
        &LINE_COLUMNS,
    )
    .await?;
    Ok(())
}

async fn insert_table_metadata(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_name: &str,
    row_display_column: &str,
    columns: &[(&str, &str)],
) -> Result<(), Status> {
    let stored_columns = columns
        .iter()
        .map(|(name, field_type)| {
            json!({
                "name": name,
                "field_type": field_type,
                "rounding": 0,
                "recompute_on_dependency_change": false,
            })
        })
        .collect::<Vec<_>>();
    let definition_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO table_definitions (
               schema_id, table_name, columns, indexes, table_kind, row_display_column
           )
           VALUES ($1, $2, $3, '[]'::JSONB, 'system', $4)
           RETURNING id"#,
    )
    .bind(schema_id)
    .bind(table_name)
    .bind(json!(stored_columns))
    .bind(row_display_column)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to create {table_name} metadata: {error}")))?;

    for (index, (name, field_type)) in columns.iter().enumerate() {
        let ordinal = i32::try_from(index + 1)
            .map_err(|_| Status::internal("Accounting column ordinal overflow"))?;
        sqlx::query(
            r#"INSERT INTO table_definition_columns (
                   table_definition_id, ordinal, physical_name, display_name,
                   field_type, rounding
               ) VALUES ($1, $2, $3, $3, $4, 'none')"#,
        )
        .bind(definition_id)
        .bind(ordinal)
        .bind(name)
        .bind(field_type)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to create {table_name}.{name} metadata: {error}"))
        })?;
    }
    Ok(())
}

async fn execute_ddl(
    tx: &mut Transaction<'_, Postgres>,
    sql: String,
    action: &str,
) -> Result<(), Status> {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to {action}: {error}")))?;
    Ok(())
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
