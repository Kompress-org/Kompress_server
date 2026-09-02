use crate::accounting::LEDGER_ACCOUNTS_TABLE_NAME;
use crate::quantity_ledger::provision_quantity_ledger_system_table;
use crate::column_types::money::normalize_currency_code;
use crate::catalog::object_naming::{column_index_name, foreign_key_index_name, foreign_key_name};
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_column_alias, validate_profile_scope, validate_table_identifier,
};
use crate::table_definition::models::{
    ACCOUNT_FIELD_TYPE,
    GeneratedAliases, expand_generated_columns, link_target, map_field_type,
    validate_ledger_configuration,
};
use crate::table_validation::config::{default_field_validation, serialize_field_validation};
use crate::table_definition::managed_table::{
    active_required_constraint_clause, link_version_column_name,
};
use common::proto::komp_ac::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, MoneyRounding, TableDefinitionResponse,
};
use common::alias::{canonical_alias, canonical_table_name};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::HashSet;
use tonic::Status;

#[derive(sqlx::FromRow)]
struct ExistingTableDefinition {
    id: i64,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    table_kind: String,
}

struct PreparedColumn {
    display_name: String,
    field_type: String,
    sql_type: String,
    rounding: MoneyRounding,
    currency: Option<String>,
    quantity_ledger: bool,
    boolean_ledger: i32,
    required: bool,
    /// Display name of the column this was generated from, and what it is to
    /// that column. Resolved to a physical column when the rows are written.
    generated_from: Option<String>,
    generated_role: Option<&'static str>,
}

struct SqlColumnAddition {
    ordinal: i32,
    physical_name: String,
    display_name: String,
    field_type: String,
    sql_type: String,
    rounding: MoneyRounding,
    currency: Option<String>,
    quantity_ledger: bool,
    boolean_ledger: i32,
    generated_from: Option<String>,
    generated_role: Option<&'static str>,
    required: bool,
}

pub(crate) struct PreparedAddColumns {
    profile_name: String,
    table_name: String,
    columns: Vec<PreparedColumn>,
    indexes: Vec<String>,
}

pub async fn add_table_columns(
    db_pool: &PgPool,
    request: AddTableColumnsRequest,
) -> Result<TableDefinitionResponse, Status> {
    if request
        .columns
        .iter()
        .any(|column| super::link_column_projection::has_projection_type(&column.field_type))
    {
        return super::link_column_projection::add_table_columns(db_pool, request).await;
    }
    let prepared = prepare_add_columns(request)?;

    save_added_columns(db_pool, prepared).await
}

async fn save_added_columns(
    db_pool: &PgPool,
    prepared: PreparedAddColumns,
) -> Result<TableDefinitionResponse, Status> {
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to start transaction: {}", e)))?;

    match execute_add_columns(&mut tx, prepared).await {
        Ok(response) => {
            tx.commit()
                .await
                .map_err(|e| crate::error::internal(format!("Failed to commit transaction: {}", e)))?;
            Ok(response)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

pub(crate) fn prepare_add_columns(request: AddTableColumnsRequest) -> Result<PreparedAddColumns, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }

    let table_name = validate_table_identifier(&request.table_name, "Table name")?;
    if request.columns.is_empty() {
        return Err(Status::invalid_argument(
            "At least one column must be provided",
        ));
    }
    if request
        .columns
        .iter()
        .any(|column| {
            column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE)
                || column.field_type.eq_ignore_ascii_case("accounting")
                || column
                    .field_type
                    .eq_ignore_ascii_case("accounting_transfer")
        })
    {
        return Err(Status::invalid_argument(
            "ACCOUNT, ACCOUNTING, and ACCOUNTING_TRANSFER must be selected when the table is created",
        ));
    }
    for column in &request.columns {
        validate_ledger_configuration(column)?;
    }

    let requested_column_names = request
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<HashSet<_>>();
    // ACCOUNTING is refused above, so the generated columns an append can
    // produce are the PHONE and IBAN companions -- which carry their own
    // provenance, and so may be named by the request like any other column.
    let aliases = GeneratedAliases::new(&request.generated_aliases)?;
    let requested_columns = expand_generated_columns(request.columns, &aliases)?;
    let mut seen_columns = HashSet::new();
    let mut columns = Vec::with_capacity(requested_columns.len());
    for expanded in requested_columns {
        let generated_from = expanded.generated_from.clone();
        let generated_role = expanded.generated_role;
        let column = expanded.definition;
        let display_name = validate_column_alias(&column.name)?;
        if !seen_columns.insert(canonical_alias(&display_name)) {
            return Err(Status::invalid_argument(format!(
                "Duplicate column name '{}'",
                display_name
            )));
        }

        let is_money = column.field_type.eq_ignore_ascii_case("money");
        let rounding = MoneyRounding::try_from(column.rounding)
            .map_err(|_| Status::invalid_argument("Invalid money rounding value"))?;
        if !is_money && rounding != MoneyRounding::None {
            return Err(Status::invalid_argument(format!(
                "Money settings can only be applied to MONEY column '{}'",
                display_name
            )));
        }
        let currency = if is_money {
            if column.currency.is_empty() {
                return Err(Status::invalid_argument(format!(
                    "Currency is required for MONEY column '{}'",
                    display_name
                )));
            }
            Some(normalize_currency_code(&column.currency)?)
        } else {
            if !column.currency.is_empty() {
                return Err(Status::invalid_argument(format!(
                    "Currency can only be applied to MONEY column '{}'",
                    display_name
                )));
            }
            None
        };
        columns.push(PreparedColumn {
            display_name,
            field_type: column.field_type.clone(),
            sql_type: map_field_type(&column.field_type)?,
            rounding,
            currency,
            quantity_ledger: column.quantity_ledger,
            boolean_ledger: column.boolean_ledger,
            required: column.required,
            generated_from,
            generated_role,
        });
    }

    let mut seen_indexes = HashSet::new();
    let mut indexes = Vec::with_capacity(request.indexes.len());
    for index in request.indexes {
        let index = validate_column_alias(&index)?;
        if !seen_indexes.insert(index.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate index '{}'",
                index
            )));
        }
        if !requested_column_names.contains(index.as_str()) {
            return Err(Status::invalid_argument(format!(
                "Index column '{}' must be one of the new columns",
                index
            )));
        }

        indexes.push(index);
    }

    Ok(PreparedAddColumns {
        profile_name,
        table_name,
        columns,
        indexes,
    })
}

pub(crate) async fn execute_add_columns(
    tx: &mut Transaction<'_, Postgres>,
    prepared: PreparedAddColumns,
) -> Result<TableDefinitionResponse, Status> {
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        &mut **tx,
        &prepared.profile_name,
        &prepared.table_name,
    )
    .await?;
    let physical_schema = resolved.schema_name.clone();
    let stored_table_name = resolved.table_name.clone();
    if resolved.is_global
        && prepared
            .columns
            .iter()
            .any(|column| column.quantity_ledger || column.boolean_ledger != 0)
    {
        return Err(Status::invalid_argument(
            "Global tables cannot use ledger-backed columns",
        ));
    }
    if prepared.columns.iter().any(|column| column.quantity_ledger) {
        provision_quantity_ledger_system_table(
            tx,
            resolved.schema_id,
            &resolved.schema_name,
        )
        .await?;
    }

    let table_def = sqlx::query_as::<_, ExistingTableDefinition>(
        r#"
        SELECT definition.id, definition.columns, definition.indexes, definition.table_kind
        FROM table_definitions definition
        WHERE definition.id = $1
        FOR UPDATE
        "#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup failed: {}", e)))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    if table_def.table_kind == "system" {
        return Err(Status::failed_precondition(
            "System tables can only be modified through their dedicated backend APIs",
        ));
    }
    let mut stored_columns: Vec<ColumnDefinition> =
        serde_json::from_value(table_def.columns.clone())
            .map_err(|e| crate::error::internal(format!("Failed to parse table columns: {}", e)))?;
    let mut stored_indexes: Vec<String> = serde_json::from_value(table_def.indexes.clone())
        .map_err(|e| crate::error::internal(format!("Failed to parse table indexes: {}", e)))?;

    let existing_columns = stored_columns
        .iter()
        .map(|column| canonical_alias(&column.name))
        .collect::<HashSet<_>>();
    for column in &prepared.columns {
        if existing_columns.contains(&canonical_alias(&column.display_name)) {
            return Err(Status::already_exists(format!(
                "Column '{}' already exists in table '{}'",
                column.display_name, prepared.table_name
            )));
        }
    }

    let (max_ordinal, max_physical_number) = sqlx::query_as::<_, (i32, i64)>(
        r#"SELECT COALESCE(MAX(ordinal), 0)::INTEGER,
                  COALESCE(MAX(
                    CASE WHEN physical_name ~ '^[0-9]+$' THEN physical_name::BIGINT END
                  ), 0)::BIGINT
           FROM table_definition_columns
           WHERE table_definition_id = $1"#,
    )
    .bind(table_def.id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch column ordinal: {}", e)))?;
    let max_ordinal = max_ordinal.max(stored_columns.len() as i32);

    let additions = prepared
        .columns
        .into_iter()
        .enumerate()
        .map(|(idx, column)| {
            let ordinal = max_ordinal + idx as i32 + 1;
            let physical_number = max_physical_number + idx as i64 + 1;
            SqlColumnAddition {
                ordinal,
                physical_name: physical_number.to_string(),
                display_name: column.display_name,
                field_type: column.field_type,
                sql_type: column.sql_type,
                rounding: column.rounding,
                currency: column.currency,
                quantity_ledger: column.quantity_ledger,
                boolean_ledger: column.boolean_ledger,
                required: column.required,
                generated_from: column.generated_from,
                generated_role: column.generated_role,
            }
        })
        .collect::<Vec<_>>();

    // Every link is settled before any DDL runs: a target that does not exist,
    // or one that may not be linked to, must fail as a bad request rather than
    // as a database error halfway through altering the table.
    let mut resolved_links = Vec::new();
    for column in &additions {
        let Some(linked_table) = link_target(&column.field_type) else {
            continue;
        };

        if prepared.indexes.contains(&column.display_name) {
            return Err(Status::invalid_argument(format!(
                "Link '{}' is indexed automatically",
                column.display_name
            )));
        }

        if canonical_table_name(&linked_table) == canonical_table_name(&stored_table_name) {
            return Err(Status::invalid_argument(format!(
                "Link '{}' cannot point at the table being created",
                column.display_name
            )));
        }

        if canonical_table_name(&linked_table) == LEDGER_ACCOUNTS_TABLE_NAME {
            return Err(Status::invalid_argument(
                "The account relationship is built into ACCOUNTING and cannot be declared as a link",
            ));
        }

        let linked = sqlx::query_as::<_, (i64, String)>(
            r#"SELECT definition.id, target_schema.name
               FROM table_definitions definition
               JOIN schemas target_schema ON target_schema.id = definition.schema_id
               WHERE definition.canonical_table_name = $2
                 AND definition.deleted = FALSE
                 AND (definition.schema_id = $1 OR (definition.is_global = TRUE AND $3 = FALSE))
               ORDER BY definition.is_global ASC
               LIMIT 1"#,
        )
        .bind(resolved.schema_id)
        .bind(canonical_table_name(&linked_table))
        .bind(resolved.is_global)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Linked table lookup failed: {}", e)))?
        .ok_or_else(|| Status::not_found(format!("Linked table {} not found", linked_table)))?;

        resolved_links.push((column.physical_name.clone(), linked.0, linked.1));
    }

    for column in &additions {
        stored_columns.push(ColumnDefinition {
            name: column.display_name.clone(),
            field_type: column.field_type.clone(),
            rounding: column.rounding.into(),
            quantity_ledger: column.quantity_ledger,
            currency: column.currency.clone().unwrap_or_default(),
            required: column.required,
            boolean_ledger: column.boolean_ledger,
        });
    }
    stored_indexes.extend(prepared.indexes.iter().cloned());

    reject_required_columns_without_defaults_on_populated_table(
        tx,
        &physical_schema,
        &stored_table_name,
        &additions,
    )
    .await?;

    let columns_json = serde_json::to_value(&stored_columns)
        .map_err(|e| crate::error::internal(format!("Failed to serialize table columns: {}", e)))?;
    let indexes_json = serde_json::to_value(&stored_indexes)
        .map_err(|e| crate::error::internal(format!("Failed to serialize table indexes: {}", e)))?;

    let link_schemas = resolved_links
        .iter()
        .map(|(column, _, schema)| (column.clone(), schema.clone()))
        .collect::<std::collections::HashMap<_, _>>();
    let alter_sql = generate_alter_table_sql(
        &physical_schema,
        &stored_table_name,
        &additions,
        &link_schemas,
    )?;
    sqlx::query(sqlx::AssertSqlSafe(alter_sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Column addition failed: {}", e)))?;

    sqlx::query(
        r#"
        UPDATE table_definitions
        SET columns = $1, indexes = $2
        WHERE id = $3
        "#,
    )
    .bind(columns_json)
    .bind(indexes_json)
    .bind(table_def.id)
    .execute(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to update table definition: {}", e)))?;

    // A companion is only ever generated from a column in the same request, so
    // its parent's physical name is among the ones just assigned.
    let physical_by_display = additions
        .iter()
        .map(|column| (column.display_name.as_str(), column.physical_name.as_str()))
        .collect::<std::collections::HashMap<_, _>>();

    for column in &additions {
        let generated_from_physical_column = match &column.generated_from {
            Some(parent) => Some(physical_by_display.get(parent.as_str()).copied().ok_or_else(
                || {
                    crate::error::internal(format!(
                        "Column '{}' is generated from '{parent}', which this request does not add",
                        column.display_name
                    ))
                },
            )?),
            None => None,
        };
        sqlx::query(
            r#"
            INSERT INTO table_definition_columns (
                table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type,
                rounding, currency, generated_from_physical_column, generated_role
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            "#,
        )
        .bind(table_def.id)
        .bind(column.ordinal)
        .bind(&column.physical_name)
        .bind(&column.display_name)
        .bind(canonical_alias(&column.display_name))
        .bind(&column.field_type)
        .bind(match column.rounding {
            MoneyRounding::None => "none",
            MoneyRounding::HalfUp => "half_up",
        })
        .bind(&column.currency)
        .bind(generated_from_physical_column)
        .bind(column.generated_role)
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to save column mapping: {}", e)))?;

        let validation = default_field_validation(
            column.physical_name.clone(),
            &column.field_type,
            column.required,
        );
        let default_cfg = serialize_field_validation(&validation)?;

        sqlx::query(
            r#"
            INSERT INTO table_validation_rules (table_def_id, data_key, config)
            VALUES ($1, $2, $3)
            ON CONFLICT (table_def_id, data_key) DO NOTHING
            "#,
        )
        .bind(table_def.id)
        .bind(&column.physical_name)
        .bind(default_cfg)
        .execute(&mut **tx)
        .await
        .map_err(|e| {
            crate::error::internal(format!(
                "Failed to insert default validation rule for column {}: {}",
                column.display_name, e
            ))
        })?;
    }

    // A link needs its metadata row and its index, the same two things
    // PostTableDefinition gives it.
    let mut link_index_sql = Vec::new();
    for (physical_name, linked_id, _) in &resolved_links {
        let column_id = sqlx::query_scalar::<_, i64>(
            r#"SELECT id FROM table_definition_columns
               WHERE table_definition_id = $1 AND physical_name = $2"#,
        )
        .bind(table_def.id)
        .bind(physical_name)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Added link column lookup failed: {}", e)))?;

        sqlx::query(
            r#"INSERT INTO table_definition_links
               (column_id, source_table_id, linked_table_id, version_column_name)
               VALUES ($1, $2, $3, $4)"#,
        )
        .bind(column_id)
        .bind(table_def.id)
        .bind(linked_id)
        .bind(link_version_column_name(physical_name))
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to save link: {}", e)))?;

        link_index_sql.push(format!(
            r#"CREATE INDEX "{}" ON "{}"."{}" ("{}")"#,
            foreign_key_index_name(&stored_table_name, physical_name),
            physical_schema,
            stored_table_name,
            physical_name
        ));
    }

    let mut index_sql = generate_index_sql(
        &physical_schema,
        &stored_table_name,
        &prepared.indexes,
        &additions,
    )?;
    index_sql.extend(link_index_sql);

    for sql in &index_sql {
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Index creation failed: {}", e)))?;
    }

    crate::search::enqueue_table_search_reindex(
        tx,
        &physical_schema,
        &stored_table_name,
    )
    .await
    .map_err(|error| crate::error::internal(format!(
        "Failed to enqueue table search reindex: {error}"
    )))?;

    Ok(TableDefinitionResponse {
        success: true,
        sql: format!("{}\n{}", alter_sql, index_sql.join("\n")),
    })
}

async fn reject_required_columns_without_defaults_on_populated_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    table_name: &str,
    additions: &[SqlColumnAddition],
) -> Result<(), Status> {
    let required_columns = additions
        .iter()
        .filter(|column| {
            column.required && !column.quantity_ledger && column.boolean_ledger == 0
        })
        .map(|column| column.display_name.as_str())
        .collect::<Vec<_>>();
    if required_columns.is_empty() {
        return Ok(());
    }

    let qualified_table = format!(
        "{}.{}",
        quote_identifier(schema_name),
        quote_identifier(table_name),
    );
    let lock_sql = format!("LOCK TABLE {qualified_table} IN SHARE MODE");
    sqlx::query(sqlx::AssertSqlSafe(lock_sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to lock table before adding required columns: {error}"
            ))
        })?;

    let active_rows_sql = format!(
        "SELECT EXISTS (SELECT 1 FROM {qualified_table} WHERE deleted = FALSE)"
    );
    let has_active_rows =
        sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(active_rows_sql))
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to inspect table before adding required columns: {error}"
                ))
            })?;
    if has_active_rows {
        return Err(Status::failed_precondition(format!(
            "Required column(s) {} cannot be added while table '{}' contains active rows",
            required_columns
                .iter()
                .map(|name| format!("'{name}'"))
                .collect::<Vec<_>>()
                .join(", "),
            table_name,
        )));
    }

    Ok(())
}

fn generate_alter_table_sql(
    profile_name: &str,
    table_name: &str,
    additions: &[SqlColumnAddition],
    link_schemas: &std::collections::HashMap<String, String>,
) -> Result<String, Status> {
    let clauses = additions
        .iter()
        .map(|column| {
            let required_clause = if column.required {
                format!(
                    " {}",
                    active_required_constraint_clause(&column.physical_name, &column.field_type)?,
                )
            } else {
                String::new()
            };
            // A link brings its foreign key with it, exactly as it would had
            // the column been declared when the table was created.
            if let Some(linked_table) = link_target(&column.field_type) {
                let linked_schema = link_schemas
                    .get(&column.physical_name)
                    .expect("every prepared link has a resolved schema");
                return Ok(format!(
                    r#"ADD COLUMN "{}" {} CONSTRAINT "{}" REFERENCES "{}"."{}"(id){}, ADD COLUMN "{}" BIGINT"#,
                    column.physical_name,
                    column.sql_type,
                    foreign_key_name(&column.physical_name),
                    linked_schema,
                    linked_table,
                    required_clause,
                    link_version_column_name(&column.physical_name),
                ));
            }
            let ledger_clause = if column.quantity_ledger {
                " NOT NULL DEFAULT 0"
            } else if column.boolean_ledger != 0 {
                " NOT NULL DEFAULT FALSE"
            } else {
                ""
            };
            Ok(format!(
                r#"ADD COLUMN "{}" {}{}{}"#,
                column.physical_name, column.sql_type, ledger_clause, required_clause
            ))
        })
        .collect::<Result<Vec<_>, Status>>()?;

    Ok(format!(
        r#"ALTER TABLE "{}"."{}" {}"#,
        profile_name,
        table_name,
        clauses.join(", ")
    ))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

fn generate_index_sql(
    profile_name: &str,
    table_name: &str,
    indexes: &[String],
    additions: &[SqlColumnAddition],
) -> Result<Vec<String>, Status> {
    indexes
        .iter()
        .map(|display_name| {
            let column = additions
                .iter()
                .find(|column| &column.display_name == display_name)
                .ok_or_else(|| {
                    Status::invalid_argument(format!("Index column '{}' not found", display_name))
                })?;

            Ok(format!(
                r#"CREATE INDEX "{}" ON "{}"."{}" ("{}")"#,
                column_index_name(table_name, &column.physical_name),
                profile_name,
                table_name,
                column.physical_name
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_names_are_display_aliases_when_adding_columns() {
        let display_name = "Customer Total (€)";
        let prepared = prepare_add_columns(AddTableColumnsRequest {
            profile_name: "default".into(),
            table_name: "Invoices-2026".into(),
            columns: vec![ColumnDefinition {
                name: display_name.into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            indexes: vec![display_name.into()],
            generated_aliases: Vec::new(),
        })
        .unwrap();

        assert_eq!(prepared.columns[0].display_name, display_name);
        assert_eq!(prepared.indexes, [display_name]);
    }
}
