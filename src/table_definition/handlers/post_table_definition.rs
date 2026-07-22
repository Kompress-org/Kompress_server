// src/table_definition/handlers/post_table_definition.rs

use crate::accounting::{JOURNAL_LINES_TABLE_NAME, provision_journal_system_table};
use crate::shared::money::normalize_currency_code;
use crate::table_definition::models::{
    ACCOUNTING_ACCOUNT_COLUMN, ACCOUNTING_CREDIT_COLUMN, ACCOUNTING_DEBIT_COLUMN,
    ACCOUNTING_NAME_COLUMN, expand_generated_columns, has_accounting_column, map_field_type,
};
use crate::table_validation::config::{empty_field_validation, serialize_field_validation};
use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use common::proto::komp_ac::table_definition::{
    PostTableDefinitionRequest, TableDefinitionResponse,
};
use common::search::JOURNAL_TABLE_NAME;
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::HashSet;
use tonic::Status;

const MAX_IDENTIFIER_LENGTH: usize = 63;

#[derive(Debug)]
pub(crate) struct PreparedTableDefinition {
    profile_name: String,
    table_name: String,
    stored_columns: Vec<ColumnDefinition>,
    sql_columns: Vec<SqlColumnDefinition>,
    indexes: Vec<String>,
    links: Vec<(String, bool)>,
    base_currency: Option<String>,
    row_display_column: String,
    accounting: bool,
    accounting_account_physical_column: Option<String>,
    accounting_account_is_reference: bool,
}

#[derive(Debug)]
struct SqlColumnDefinition {
    ordinal: i32,
    display_name: String,
    physical_name: String,
    field_type: String,
    sql_type: String,
    rounding: MoneyRounding,
}

pub(crate) fn validate_identifier_format(s: &str, identifier_type: &str) -> Result<(), Status> {
    if s.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{} cannot be empty",
            identifier_type
        )));
    }

    if s.starts_with('_') {
        return Err(Status::invalid_argument(format!(
            "{} cannot start with underscore",
            identifier_type
        )));
    }

    if s.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        return Err(Status::invalid_argument(format!(
            "{} cannot start with a number",
            identifier_type
        )));
    }

    let invalid_chars: Vec<char> = s
        .chars()
        .filter(|c| !c.is_ascii_lowercase() && !c.is_ascii_digit() && *c != '_')
        .collect();

    if !invalid_chars.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{} contains invalid characters: {:?}. Only lowercase letters, numbers, and underscores are allowed",
            identifier_type, invalid_chars
        )));
    }

    if s.chars().any(|c| c.is_ascii_uppercase()) {
        return Err(Status::invalid_argument(format!(
            "{} contains uppercase letters. Only lowercase letters are allowed",
            identifier_type
        )));
    }

    Ok(())
}

fn is_invalid_table_name(table_name: &str) -> bool {
    table_name.ends_with("_id")
        || table_name == "id"
        || table_name == "deleted"
        || table_name == "created_at"
        || table_name == "row_revision"
}

pub(crate) fn is_reserved_schema(schema_name: &str) -> bool {
    let lower = schema_name.to_lowercase();
    lower == "public" || lower == "information_schema" || lower.starts_with("pg_")
}

pub(crate) fn validate_exact_identifier(s: &str, identifier_type: &str) -> Result<String, Status> {
    if s != s.trim() {
        return Err(Status::invalid_argument(format!(
            "{} cannot have leading or trailing whitespace",
            identifier_type
        )));
    }

    validate_identifier_format(s, identifier_type)?;

    if s.len() > MAX_IDENTIFIER_LENGTH {
        return Err(Status::invalid_argument(format!(
            "{} '{}' exceeds the {} character limit.",
            identifier_type, s, MAX_IDENTIFIER_LENGTH
        )));
    }

    Ok(s.to_string())
}

pub(crate) fn validate_table_identifier(
    table_name: &str,
    identifier_type: &str,
) -> Result<String, Status> {
    let table_name = validate_exact_identifier(table_name, identifier_type)?;

    if identifier_type == "Table name"
        && matches!(
            table_name.as_str(),
            JOURNAL_TABLE_NAME | JOURNAL_LINES_TABLE_NAME
        )
    {
        return Err(Status::invalid_argument(format!(
            "Table name '{}' is reserved",
            table_name
        )));
    }

    if is_invalid_table_name(&table_name) {
        return Err(Status::invalid_argument(format!(
            "{} cannot be 'id', 'deleted', 'created_at', 'row_revision' or end with '_id'",
            identifier_type
        )));
    }

    Ok(table_name)
}

pub(crate) fn prepare_table_definition(
    request: PostTableDefinitionRequest,
) -> Result<PreparedTableDefinition, Status> {
    let base_currency = request.base_currency.clone();
    let mut row_display_column = request.row_display_column.clone();
    let profile_name = validate_exact_identifier(&request.profile_name, "Profile name")?;

    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }

    let table_name = validate_table_identifier(&request.table_name, "Table name")?;

    let accounting = has_accounting_column(&request.columns);
    if accounting && row_display_column == "accounting" {
        row_display_column = ACCOUNTING_NAME_COLUMN.to_string();
    }
    if request
        .columns
        .iter()
        .filter(|column| column.field_type.eq_ignore_ascii_case("accounting"))
        .count()
        > 1
    {
        return Err(Status::invalid_argument(
            "A table can contain only one ACCOUNTING definition",
        ));
    }
    let mut requested_column_names = request
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<HashSet<_>>();
    if accounting {
        requested_column_names.remove("accounting");
        requested_column_names.extend(
            [
                ACCOUNTING_NAME_COLUMN,
                ACCOUNTING_DEBIT_COLUMN,
                ACCOUNTING_CREDIT_COLUMN,
            ]
                .into_iter()
                .map(str::to_string),
        );
    }
    let columns = expand_generated_columns(request.columns)?;
    let mut seen_columns = HashSet::new();
    let mut stored_columns = Vec::new();
    let mut sql_columns = Vec::new();
    let mut has_money = false;
    for (idx, col_def) in columns.into_iter().enumerate() {
        let col_name = validate_table_identifier(&col_def.name, "Column name")?;

        if !seen_columns.insert(col_name.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate column name '{}'",
                col_name
            )));
        }

        let sql_type = map_field_type(&col_def.field_type)?;
        let is_money = col_def.field_type.eq_ignore_ascii_case("money");
        has_money |= is_money;
        let rounding = MoneyRounding::try_from(col_def.rounding)
            .map_err(|_| Status::invalid_argument("Invalid money rounding value"))?;
        if !is_money && rounding != MoneyRounding::None {
            return Err(Status::invalid_argument(format!(
                "Money settings can only be applied to MONEY column '{}'",
                col_name
            )));
        }
        sql_columns.push(SqlColumnDefinition {
            ordinal: (idx + 1) as i32,
            display_name: col_name.clone(),
            physical_name: (idx + 1).to_string(),
            field_type: col_def.field_type.clone(),
            sql_type,
            rounding,
        });
        stored_columns.push(ColumnDefinition {
            name: col_name,
            field_type: col_def.field_type,
            rounding: rounding.into(),
            recompute_on_dependency_change: col_def.recompute_on_dependency_change,
        });
    }

    if row_display_column != "id" && !requested_column_names.contains(&row_display_column) {
        return Err(Status::invalid_argument(format!(
            "Row display column '{}' does not exist in the table definition",
            row_display_column
        )));
    }

    let base_currency = if has_money {
        if base_currency.is_empty() {
            return Err(Status::invalid_argument(
                "Base currency is required when the table has MONEY columns",
            ));
        } else {
            Some(normalize_currency_code(&base_currency)?)
        }
    } else {
        if !base_currency.is_empty() {
            return Err(Status::invalid_argument(
                "Base currency can only be set when the table has MONEY columns",
            ));
        }
        None
    };

    let mut seen_indexes = HashSet::new();
    let mut indexes = Vec::new();
    for idx in request.indexes {
        let idx_name = validate_exact_identifier(&idx, "Index name")?;

        if !seen_indexes.insert(idx_name.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate index '{}'",
                idx_name
            )));
        }

        if !requested_column_names.contains(&idx_name) {
            return Err(Status::invalid_argument(format!(
                "Index column '{}' not found",
                idx_name
            )));
        }

        indexes.push(idx_name);
    }

    let mut seen_links = HashSet::new();
    let mut links = Vec::new();
    for link in request.links {
        let linked_table_name =
            validate_table_identifier(&link.linked_table_name, "Linked table name")?;

        if !seen_links.insert(linked_table_name.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate link to table '{}'",
                linked_table_name
            )));
        }

        links.push((linked_table_name, link.required));
    }

    // Frontend contract: ACCOUNTING owns only name/debit/credit. Account is a
    // user-defined dimension and must be supplied explicitly as either a
    // column named `account` or a link to a table named `account`.
    let accounting_account_physical_column = if accounting {
        let column = sql_columns
            .iter()
            .find(|column| column.display_name == ACCOUNTING_ACCOUNT_COLUMN)
            .map(|column| column.physical_name.clone());
        let link = links
            .iter()
            .find(|(linked_table_name, _)| linked_table_name == ACCOUNTING_ACCOUNT_COLUMN)
            .map(|(_, required)| *required);
        match (column, link) {
            (Some(_), Some(_)) => {
                return Err(Status::invalid_argument(
                    "ACCOUNTING account is ambiguous: define either column 'account' or link 'account', not both",
                ));
            }
            (Some(column), None) => Some(column),
            (None, Some(true)) => Some("account_id".to_string()),
            (None, Some(false)) => {
                return Err(Status::invalid_argument(
                    "ACCOUNTING link to table 'account' must be required",
                ));
            }
            (None, None) => {
                return Err(Status::invalid_argument(
                    "ACCOUNTING requires a user-defined column named 'account' or a link to table 'account'",
                ));
            }
        }
    } else {
        None
    };
    let accounting_account_is_reference = accounting
        && links
            .iter()
            .any(|(linked_table_name, _)| linked_table_name == ACCOUNTING_ACCOUNT_COLUMN);

    Ok(PreparedTableDefinition {
        profile_name,
        table_name,
        stored_columns,
        sql_columns,
        indexes,
        links,
        base_currency,
        row_display_column,
        accounting,
        accounting_account_physical_column,
        accounting_account_is_reference,
    })
}

pub async fn post_table_definition(
    db_pool: &PgPool,
    request: PostTableDefinitionRequest,
) -> Result<TableDefinitionResponse, Status> {
    let prepared = prepare_table_definition(request)?;

    save_table_definition(db_pool, prepared).await
}

async fn save_table_definition(
    db_pool: &PgPool,
    prepared: PreparedTableDefinition,
) -> Result<TableDefinitionResponse, Status> {
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| Status::internal(format!("Failed to start transaction: {}", e)))?;

    match execute_table_definition(&mut tx, prepared).await {
        Ok(response) => {
            tx.commit()
                .await
                .map_err(|e| Status::internal(format!("Failed to commit transaction: {}", e)))?;
            Ok(response)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

pub(crate) async fn execute_table_definition(
    tx: &mut Transaction<'_, Postgres>,
    prepared: PreparedTableDefinition,
) -> Result<TableDefinitionResponse, Status> {
    let PreparedTableDefinition {
        profile_name,
        table_name,
        stored_columns,
        sql_columns,
        indexes,
        links,
        base_currency,
        row_display_column,
        accounting,
        accounting_account_physical_column,
        accounting_account_is_reference,
    } = prepared;

    let existing_schema = sqlx::query!("SELECT id FROM schemas WHERE name = $1", &profile_name)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Schema lookup failed: {}", e)))?;

    let schema_id = existing_schema.map(|schema| schema.id);
    let mut resolved_links = Vec::new();
    let mut accounting_account_table_definition_id = None;
    for (linked_table_name, required) in links {
        let Some(schema_id) = schema_id else {
            return Err(Status::not_found(format!(
                "Linked table {} not found",
                linked_table_name
            )));
        };

        let linked_table = sqlx::query!(
            "SELECT id FROM table_definitions
             WHERE schema_id = $1 AND table_name = $2",
            schema_id,
            &linked_table_name
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Linked table lookup failed: {}", e)))?;

        let linked_id = linked_table
            .ok_or_else(|| {
                Status::not_found(format!("Linked table {} not found", linked_table_name))
            })?
            .id;

        if accounting_account_is_reference && linked_table_name == ACCOUNTING_ACCOUNT_COLUMN {
            accounting_account_table_definition_id = Some(linked_id);
        }

        resolved_links.push((linked_id, required));
    }

    let schema_id = match schema_id {
        Some(schema_id) => schema_id,
        None => {
            let schema_id = sqlx::query!(
                "INSERT INTO schemas (name) VALUES ($1)
                 ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
                 RETURNING id",
                &profile_name
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| Status::internal(format!("Schema error: {}", e)))?
            .id;
            schema_id
        }
    };
    provision_journal_system_table(tx, schema_id, &profile_name).await?;

    let (create_sql, index_sql) = generate_table_sql(
        tx,
        &profile_name,
        &table_name,
        &sql_columns,
        &indexes,
        &resolved_links,
    )
    .await?;

    let stored_columns_json = serde_json::to_value(&stored_columns)
        .map_err(|e| Status::internal(format!("Failed to serialize columns: {}", e)))?;

    let stored_indexes_json = serde_json::to_value(&indexes)
        .map_err(|e| Status::internal(format!("Failed to serialize indexes: {}", e)))?;

    let table_def_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO table_definitions
           (schema_id, table_name, columns, indexes, base_currency, row_display_column)
           VALUES ($1, $2, $3, $4, $5, $6)
           RETURNING id"#,
    )
    .bind(schema_id)
    .bind(&table_name)
    .bind(stored_columns_json)
    .bind(stored_indexes_json)
    .bind(base_currency)
    .bind(row_display_column)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| {
        if let Some(db_err) = e.as_database_error() {
            if db_err.constraint() == Some("idx_table_definitions_schema_table") {
                return Status::already_exists("Table already exists in this profile");
            }
        }
        Status::internal(format!("Database error: {}", e))
    })?;

    for column in &sql_columns {
        sqlx::query(
            r#"
            INSERT INTO table_definition_columns (
                table_definition_id, ordinal, physical_name, display_name, field_type,
                rounding
            )
            VALUES ($1, $2, $3, $4, $5, $6)
            "#,
        )
        .bind(table_def_id)
        .bind(column.ordinal)
        .bind(&column.physical_name)
        .bind(&column.display_name)
        .bind(&column.field_type)
        .bind(match column.rounding {
            MoneyRounding::None => "none",
            MoneyRounding::HalfUp => "half_up",
        })
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Failed to save column mapping: {}", e)))?;
    }

    if accounting {
        let physical_column = |display_name: &str| {
            sql_columns
                .iter()
                .find(|column| column.display_name == display_name)
                .map(|column| column.physical_name.as_str())
                .ok_or_else(|| {
                    Status::internal(format!(
                        "Generated accounting column '{}' is missing",
                        display_name
                    ))
                })
        };
        sqlx::query(
            r#"INSERT INTO table_accounting_definitions (
                   table_definition_id, name_physical_column, account_physical_column,
                   debit_physical_column, credit_physical_column,
                   account_source_kind, account_table_definition_id
               ) VALUES ($1, $2, $3, $4, $5, $6, $7)"#,
        )
        .bind(table_def_id)
        .bind(physical_column(ACCOUNTING_NAME_COLUMN)?)
        .bind(accounting_account_physical_column.as_deref().ok_or_else(|| {
            Status::internal("Accounting account source is missing")
        })?)
        .bind(physical_column(ACCOUNTING_DEBIT_COLUMN)?)
        .bind(physical_column(ACCOUNTING_CREDIT_COLUMN)?)
        .bind(if accounting_account_is_reference { "reference" } else { "direct" })
        .bind(accounting_account_table_definition_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to save accounting definition: {error}"))
        })?;
    }

    for column in &sql_columns {
        let default_cfg =
            serialize_field_validation(&empty_field_validation(column.display_name.clone()))?;

        sqlx::query!(
            r#"INSERT INTO table_validation_rules (table_def_id, data_key, config)
           VALUES ($1, $2, $3)
           ON CONFLICT (table_def_id, data_key) DO NOTHING"#,
            table_def_id,
            &column.display_name,
            default_cfg
        )
        .execute(&mut **tx)
        .await
        .map_err(|e| {
            Status::internal(format!(
                "Failed to insert default validation rule for column {}: {}",
                column.display_name, e
            ))
        })?;
    }

    for (linked_id, is_required) in resolved_links {
        sqlx::query!(
            "INSERT INTO table_definition_links
             (source_table_id, linked_table_id, is_required)
             VALUES ($1, $2, $3)",
            table_def_id,
            linked_id,
            is_required
        )
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Failed to save link: {}", e)))?;
    }

    let create_schema_sql = format!("CREATE SCHEMA IF NOT EXISTS \"{}\"", profile_name);
    sqlx::query(sqlx::AssertSqlSafe(create_schema_sql))
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Schema creation failed: {}", e)))?;

    sqlx::query(sqlx::AssertSqlSafe(create_sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Table creation failed: {}", e)))?;

    let revision_trigger_sql = format!(
        "CREATE TRIGGER bump_row_revision BEFORE UPDATE ON \"{}\".\"{}\" FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision()",
        profile_name, table_name
    );
    sqlx::query(sqlx::AssertSqlSafe(revision_trigger_sql))
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Revision trigger creation failed: {}", e)))?;

    for sql in &index_sql {
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(|e| Status::internal(format!("Index creation failed: {}", e)))?;
    }

    Ok(TableDefinitionResponse {
        success: true,
        sql: format!("{}\n{}", create_sql, index_sql.join("\n")),
    })
}

async fn generate_table_sql(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    columns: &[SqlColumnDefinition],
    indexes: &[String],
    links: &[(i64, bool)],
) -> Result<(String, Vec<String>), Status> {
    let qualified_table = format!("\"{}\".\"{}\"", profile_name, table_name);
    let mut system_columns = vec![
        "id BIGSERIAL PRIMARY KEY".to_string(),
        "deleted BOOLEAN NOT NULL DEFAULT FALSE".to_string(),
        "row_revision BIGINT NOT NULL DEFAULT 1".to_string(),
    ];

    for (linked_id, required) in links {
        let linked_table = get_table_name_by_id(tx, *linked_id).await?;
        let qualified_linked_table = format!("\"{}\".\"{}\"", profile_name, linked_table);

        let null_clause = if *required { "NOT NULL" } else { "" };
        system_columns.push(format!(
            "\"{}_id\" BIGINT {} REFERENCES {}(id)",
            linked_table, null_clause, qualified_linked_table
        ));
    }

    let index_columns = indexes
        .iter()
        .map(|display_name| {
            columns
                .iter()
                .find(|column| &column.display_name == display_name)
                .map(|column| (display_name, column.physical_name.as_str()))
                .ok_or_else(|| {
                    Status::invalid_argument(format!("Index column '{}' not found", display_name))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let user_sql_columns = columns
        .iter()
        .map(|column| format!("\"{}\" {}", column.physical_name, column.sql_type))
        .collect::<Vec<_>>();

    let all_columns = system_columns
        .iter()
        .chain(user_sql_columns.iter())
        .cloned()
        .collect::<Vec<_>>();

    let create_sql = format!(
        "CREATE TABLE {} (\n    {},\n    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP\n)",
        qualified_table,
        all_columns.join(",\n    ")
    );

    let mut all_indexes = Vec::new();
    for (linked_id, _) in links {
        let linked_table = get_table_name_by_id(tx, *linked_id).await?;
        all_indexes.push(format!(
            "CREATE INDEX \"idx_{}_{}_fk\" ON {} (\"{}_id\")",
            table_name, linked_table, qualified_table, linked_table
        ));
    }

    for (display_name, physical_name) in index_columns {
        all_indexes.push(format!(
            "CREATE INDEX \"idx_{}_{}\" ON {} (\"{}\")",
            table_name, display_name, qualified_table, physical_name
        ));
    }

    Ok((create_sql, all_indexes))
}

async fn get_table_name_by_id(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<String, Status> {
    let record = sqlx::query!(
        "SELECT table_name FROM table_definitions WHERE id = $1",
        table_id
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Table lookup failed: {}", e)))?;

    Ok(record.table_name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn money_request() -> PostTableDefinitionRequest {
        PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_column: "id".into(),
            columns: vec![ColumnDefinition {
                name: "total".into(),
                field_type: "money".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        }
    }

    #[test]
    fn money_definition_uses_unconstrained_numeric_and_currency() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            base_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "total".into(),
                field_type: "money".into(),
                rounding: MoneyRounding::HalfUp.into(),
                recompute_on_dependency_change: false,
            }],
            ..money_request()
        })
        .unwrap();

        assert_eq!(prepared.base_currency.as_deref(), Some("EUR"));
        assert_eq!(prepared.sql_columns[0].sql_type, "NUMERIC");
        assert_eq!(prepared.sql_columns[0].rounding, MoneyRounding::HalfUp);
    }

    #[test]
    fn money_definition_requires_currency() {
        let error = prepare_table_definition(money_request()).err().unwrap();
        assert_eq!(
            error.message(),
            "Base currency is required when the table has MONEY columns"
        );
    }

    #[test]
    fn accounting_requires_user_owned_account_source() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_column: "name".into(),
            base_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "ACCOUNTING requires a user-defined column named 'account' or a link to table 'account'"
        );
    }

    #[test]
    fn accounting_accepts_non_text_account_column() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_column: "name".into(),
            base_currency: "EUR".into(),
            columns: vec![
                ColumnDefinition {
                    name: "account".into(),
                    field_type: "bigint".into(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: false,
                },
                ColumnDefinition {
                    name: "accounting".into(),
                    field_type: "accounting".into(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: false,
                },
            ],
            ..Default::default()
        })
        .unwrap();

        let account = prepared
            .sql_columns
            .iter()
            .find(|column| column.display_name == "account")
            .unwrap();
        assert_eq!(account.sql_type, "BIGINT");
        assert_eq!(
            prepared.accounting_account_physical_column.as_deref(),
            Some(account.physical_name.as_str())
        );
        assert!(!prepared.accounting_account_is_reference);
    }

    #[test]
    fn accounting_accepts_required_account_link() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "journal_rows".into(),
            row_display_column: "name".into(),
            base_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            links: vec![common::proto::komp_ac::table_definition::TableLink {
                linked_table_name: "account".into(),
                required: true,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(
            prepared.accounting_account_physical_column.as_deref(),
            Some("account_id")
        );
        assert!(prepared.accounting_account_is_reference);
    }

    #[test]
    fn preserves_column_recomputation_policy() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_column: "id".into(),
            columns: vec![ColumnDefinition {
                name: "total".into(),
                field_type: "decimal(12,2)".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: true,
            }],
            ..Default::default()
        })
        .unwrap();

        assert!(prepared.stored_columns[0].recompute_on_dependency_change);
    }

    #[test]
    fn accepts_an_existing_user_column_as_the_row_display_column() {
        let prepared = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_column: "name".into(),
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap();

        assert_eq!(prepared.row_display_column, "name");
    }

    #[test]
    fn rejects_journal_id_as_a_stored_user_column() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "invoice".into(),
            row_display_column: "id".into(),
            columns: vec![ColumnDefinition {
                name: "journal_id".into(),
                field_type: "bigint".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "Column name cannot be 'id', 'deleted', 'created_at', 'row_revision' or end with '_id'"
        );
    }

    #[test]
    fn reserves_the_journal_search_table_name() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: JOURNAL_TABLE_NAME.into(),
            row_display_column: "id".into(),
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(error.message(), "Table name 'general_ledger' is reserved");
    }

    #[test]
    fn rejects_a_missing_row_display_column() {
        let error = prepare_table_definition(PostTableDefinitionRequest {
            profile_name: "default".into(),
            table_name: "customer".into(),
            row_display_column: "missing".into(),
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            ..Default::default()
        })
        .unwrap_err();

        assert_eq!(
            error.message(),
            "Row display column 'missing' does not exist in the table definition"
        );
    }
}
