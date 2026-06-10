use crate::table_definition::handlers::post_table_definition::{
    is_reserved_schema, validate_exact_identifier, validate_table_identifier,
};
use crate::table_definition::models::map_field_type;
use crate::table_validation::config::{empty_field_validation, serialize_field_validation};
use common::proto::komp_ac::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, TableDefinitionResponse,
};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::HashSet;
use tonic::Status;

struct PreparedColumn {
    display_name: String,
    field_type: String,
    sql_type: String,
}

struct SqlColumnAddition {
    ordinal: i32,
    physical_name: String,
    display_name: String,
    field_type: String,
    sql_type: String,
}

struct PreparedAddColumns {
    profile_name: String,
    table_name: String,
    columns: Vec<PreparedColumn>,
    indexes: Vec<String>,
}

pub async fn add_table_columns(
    db_pool: &PgPool,
    request: AddTableColumnsRequest,
) -> Result<TableDefinitionResponse, Status> {
    let prepared = prepare_add_columns(request)?;

    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| Status::internal(format!("Failed to start transaction: {}", e)))?;

    match execute_add_columns(&mut tx, prepared).await {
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

fn prepare_add_columns(request: AddTableColumnsRequest) -> Result<PreparedAddColumns, Status> {
    let profile_name = validate_exact_identifier(&request.profile_name, "Profile name")?;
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

    let mut seen_columns = HashSet::new();
    let mut columns = Vec::with_capacity(request.columns.len());
    for column in request.columns {
        let display_name = validate_table_identifier(&column.name, "Column name")?;
        if !seen_columns.insert(display_name.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate column name '{}'",
                display_name
            )));
        }

        columns.push(PreparedColumn {
            display_name,
            field_type: column.field_type.clone(),
            sql_type: map_field_type(&column.field_type)?,
        });
    }

    let mut seen_indexes = HashSet::new();
    let column_names = columns
        .iter()
        .map(|column| column.display_name.as_str())
        .collect::<HashSet<_>>();
    let mut indexes = Vec::with_capacity(request.indexes.len());
    for index in request.indexes {
        let index = validate_exact_identifier(&index, "Index name")?;
        if !seen_indexes.insert(index.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate index '{}'",
                index
            )));
        }
        if !column_names.contains(index.as_str()) {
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

async fn execute_add_columns(
    tx: &mut Transaction<'_, Postgres>,
    prepared: PreparedAddColumns,
) -> Result<TableDefinitionResponse, Status> {
    let schema = sqlx::query!("SELECT id FROM schemas WHERE name = $1", &prepared.profile_name)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Profile lookup failed: {}", e)))?
        .ok_or_else(|| Status::not_found("Profile not found"))?;

    let table_def = sqlx::query!(
        r#"
        SELECT id, columns, indexes
        FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2
        "#,
        schema.id,
        &prepared.table_name
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Table lookup failed: {}", e)))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    let mut stored_columns: Vec<ColumnDefinition> =
        serde_json::from_value(table_def.columns.clone()).map_err(|e| {
            Status::internal(format!("Failed to parse table columns: {}", e))
        })?;
    let mut stored_indexes: Vec<String> =
        serde_json::from_value(table_def.indexes.clone()).map_err(|e| {
            Status::internal(format!("Failed to parse table indexes: {}", e))
        })?;

    let existing_columns = stored_columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<HashSet<_>>();
    for column in &prepared.columns {
        if existing_columns.contains(&column.display_name) {
            return Err(Status::already_exists(format!(
                "Column '{}' already exists in table '{}'",
                column.display_name, prepared.table_name
            )));
        }
    }

    let max_ordinal = sqlx::query_scalar::<_, Option<i32>>(
        "SELECT MAX(ordinal) FROM table_definition_columns WHERE table_definition_id = $1",
    )
    .bind(table_def.id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to fetch column ordinal: {}", e)))?
    .unwrap_or(0)
    .max(stored_columns.len() as i32);

    let additions = prepared
        .columns
        .into_iter()
        .enumerate()
        .map(|(idx, column)| {
            let ordinal = max_ordinal + idx as i32 + 1;
            SqlColumnAddition {
                ordinal,
                physical_name: ordinal.to_string(),
                display_name: column.display_name,
                field_type: column.field_type,
                sql_type: column.sql_type,
            }
        })
        .collect::<Vec<_>>();

    for column in &additions {
        stored_columns.push(ColumnDefinition {
            name: column.display_name.clone(),
            field_type: column.field_type.clone(),
        });
    }
    stored_indexes.extend(prepared.indexes.iter().cloned());

    let columns_json = serde_json::to_value(&stored_columns)
        .map_err(|e| Status::internal(format!("Failed to serialize table columns: {}", e)))?;
    let indexes_json = serde_json::to_value(&stored_indexes)
        .map_err(|e| Status::internal(format!("Failed to serialize table indexes: {}", e)))?;

    let alter_sql = generate_alter_table_sql(
        &prepared.profile_name,
        &prepared.table_name,
        &additions,
    );
    sqlx::query(sqlx::AssertSqlSafe(alter_sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Column addition failed: {}", e)))?;

    sqlx::query!(
        r#"
        UPDATE table_definitions
        SET columns = $1, indexes = $2
        WHERE id = $3
        "#,
        columns_json,
        indexes_json,
        table_def.id
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to update table definition: {}", e)))?;

    for column in &additions {
        sqlx::query(
            r#"
            INSERT INTO table_definition_columns (
                table_definition_id, ordinal, physical_name, display_name, field_type
            )
            VALUES ($1, $2, $3, $4, $5)
            "#,
        )
        .bind(table_def.id)
        .bind(column.ordinal)
        .bind(&column.physical_name)
        .bind(&column.display_name)
        .bind(&column.field_type)
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Failed to save column mapping: {}", e)))?;

        let default_cfg =
            serialize_field_validation(&empty_field_validation(column.display_name.clone()))?;

        sqlx::query(
            r#"
            INSERT INTO table_validation_rules (table_def_id, data_key, config)
            VALUES ($1, $2, $3)
            ON CONFLICT (table_def_id, data_key) DO NOTHING
            "#,
        )
        .bind(table_def.id)
        .bind(&column.display_name)
        .bind(default_cfg)
        .execute(&mut **tx)
        .await
        .map_err(|e| {
            Status::internal(format!(
                "Failed to insert default validation rule for column {}: {}",
                column.display_name, e
            ))
        })?;
    }

    let index_sql = generate_index_sql(
        &prepared.profile_name,
        &prepared.table_name,
        &prepared.indexes,
        &additions,
    )?;

    for sql in &index_sql {
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(|e| Status::internal(format!("Index creation failed: {}", e)))?;
    }

    Ok(TableDefinitionResponse {
        success: true,
        sql: format!("{}\n{}", alter_sql, index_sql.join("\n")),
    })
}

fn generate_alter_table_sql(
    profile_name: &str,
    table_name: &str,
    additions: &[SqlColumnAddition],
) -> String {
    let clauses = additions
        .iter()
        .map(|column| format!(r#"ADD COLUMN "{}" {}"#, column.physical_name, column.sql_type))
        .collect::<Vec<_>>();

    format!(
        r#"ALTER TABLE "{}"."{}" {}"#,
        profile_name,
        table_name,
        clauses.join(", ")
    )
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
                r#"CREATE INDEX "idx_{}_{}" ON "{}"."{}" ("{}")"#,
                table_name, display_name, profile_name, table_name, column.physical_name
            ))
        })
        .collect()
}
