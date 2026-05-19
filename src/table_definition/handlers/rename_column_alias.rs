use crate::table_definition::handlers::post_table_definition::{
    is_reserved_schema, validate_exact_identifier, validate_table_identifier,
};
use crate::shared::table_data_state::{reject_if_table_has_rows, table_has_rows_in_tx};
use crate::table_script::handlers::DependencyAnalyzer;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, RenameColumnAliasRequest, RenameColumnAliasResponse,
};
use regex::Regex;
use sqlx::{FromRow, PgPool, Postgres, Transaction};
use tonic::Status;

#[derive(FromRow)]
struct ScriptRewriteCandidate {
    id: i64,
    script: String,
    table_definitions_id: i64,
    source_table_name: String,
}

pub async fn rename_column_alias(
    db_pool: &PgPool,
    request: RenameColumnAliasRequest,
) -> Result<RenameColumnAliasResponse, Status> {
    let profile_name = validate_exact_identifier(&request.profile_name, "Profile name")?;
    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }
    let table_name = validate_table_identifier(&request.table_name, "Table name")?;
    let old_column_name = validate_table_identifier(&request.old_column_name, "Old column name")?;
    let new_column_name = validate_table_identifier(&request.new_column_name, "New column name")?;

    if old_column_name == new_column_name {
        return Err(Status::invalid_argument(
            "Old column name and new column name must differ",
        ));
    }

    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| Status::internal(format!("Failed to start transaction: {}", e)))?;

    let response = execute_rename_column_alias(
        &mut tx,
        profile_name,
        table_name,
        old_column_name,
        new_column_name,
    )
    .await?;

    tx.commit()
        .await
        .map_err(|e| Status::internal(format!("Failed to commit transaction: {}", e)))?;

    Ok(response)
}

async fn execute_rename_column_alias(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: String,
    table_name: String,
    old_column_name: String,
    new_column_name: String,
) -> Result<RenameColumnAliasResponse, Status> {
    let schema = sqlx::query!("SELECT id FROM schemas WHERE name = $1", &profile_name)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Profile lookup failed: {}", e)))?
        .ok_or_else(|| Status::not_found("Profile not found"))?;

    let table_def = sqlx::query!(
        r#"
        SELECT id, columns
        FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2
        "#,
        schema.id,
        &table_name
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Table lookup failed: {}", e)))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    reject_if_table_has_rows(
        table_has_rows_in_tx(tx, &profile_name, &table_name).await?,
        "Renaming columns",
        &profile_name,
        &table_name,
    )?;

    let mut columns: Vec<ColumnDefinition> = serde_json::from_value(table_def.columns.clone())
        .map_err(|e| Status::internal(format!("Failed to parse table columns: {}", e)))?;

    let old_exists = columns.iter().any(|column| column.name == old_column_name);
    if !old_exists {
        return Err(Status::not_found(format!(
            "Column '{}' not found in table '{}'",
            old_column_name, table_name
        )));
    }

    let validation_locked = sqlx::query_scalar::<_, bool>(
        r#"
        SELECT COALESCE((
            SELECT locked
            FROM table_validation_rules
            WHERE table_def_id = $1 AND data_key = $2
        ), FALSE)
        "#,
    )
    .bind(table_def.id)
    .bind(&old_column_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to check validation lock: {}", e)))?;

    if validation_locked {
        return Err(Status::failed_precondition(format!(
            "Validation for column '{}' is locked and the column cannot be renamed",
            old_column_name
        )));
    }

    if columns.iter().any(|column| column.name == new_column_name) {
        return Err(Status::already_exists(format!(
            "Column '{}' already exists in table '{}'",
            new_column_name, table_name
        )));
    }

    for column in &mut columns {
        if column.name == old_column_name {
            column.name = new_column_name.clone();
        }
    }

    let columns_json = serde_json::to_value(&columns)
        .map_err(|e| Status::internal(format!("Failed to serialize updated columns: {}", e)))?;

    sqlx::query!(
        r#"
        UPDATE table_definitions
        SET columns = $1
        WHERE id = $2
        "#,
        columns_json,
        table_def.id
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to update table definition: {}", e)))?;

    let mapping_update = sqlx::query!(
        r#"
        UPDATE table_definition_columns
        SET display_name = $1
        WHERE table_definition_id = $2 AND display_name = $3
        "#,
        &new_column_name,
        table_def.id,
        &old_column_name
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| {
        if let Some(db_err) = e.as_database_error() {
            if db_err.constraint()
                == Some("table_definition_columns_table_definition_id_display_name_key")
            {
                return Status::already_exists(format!(
                    "Column '{}' already exists in table '{}'",
                    new_column_name, table_name
                ));
            }
        }
        Status::internal(format!("Failed to update column mapping: {}", e))
    })?;

    if mapping_update.rows_affected() != 1 {
        return Err(Status::not_found(format!(
            "Column mapping for '{}' not found in table '{}'",
            old_column_name, table_name
        )));
    }

    sqlx::query!(
        r#"
        UPDATE table_validation_rules
        SET data_key = $1
        WHERE table_def_id = $2 AND data_key = $3
        "#,
        &new_column_name,
        table_def.id,
        &old_column_name
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to update validation rules: {}", e)))?;

    sqlx::query!(
        r#"
        UPDATE table_scripts
        SET target_column = $1
        WHERE table_definitions_id = $2 AND target_column = $3
        "#,
        &new_column_name,
        table_def.id,
        &old_column_name
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to update script targets: {}", e)))?;

    rewrite_affected_scripts(
        tx,
        schema.id,
        table_def.id,
        &table_name,
        &old_column_name,
        &new_column_name,
    )
    .await?;

    record_column_alias_rename_history(
        tx,
        &profile_name,
        table_def.id,
        &table_name,
        &old_column_name,
        &new_column_name,
    )
    .await?;

    Ok(RenameColumnAliasResponse {
        success: true,
        message: format!(
            "Renamed column alias '{}' to '{}' in {}.{}",
            old_column_name, new_column_name, profile_name, table_name
        ),
    })
}

async fn rewrite_affected_scripts(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    renamed_table_id: i64,
    renamed_table_name: &str,
    old_column_name: &str,
    new_column_name: &str,
) -> Result<(), Status> {
    let scripts: Vec<ScriptRewriteCandidate> = sqlx::query_as(
        r#"
        SELECT DISTINCT
            ts.id,
            ts.script,
            ts.table_definitions_id,
            td.table_name AS source_table_name
        FROM table_scripts ts
        JOIN table_definitions td ON td.id = ts.table_definitions_id
        LEFT JOIN script_dependencies sd ON sd.script_id = ts.id
        WHERE ts.schema_id = $1
          AND (
              ts.table_definitions_id = $2
              OR (
                  sd.target_table_id = $2
                  AND sd.dependency_type IN ('column_access', 'indexed_access')
                  AND sd.context_info ->> 'column' = $3
              )
          )
        ORDER BY ts.id
        "#,
    )
    .bind(schema_id)
    .bind(renamed_table_id)
    .bind(old_column_name)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to load scripts for rewrite: {}", e)))?;

    let analyzer = DependencyAnalyzer::new(schema_id);

    for script_record in scripts {
        let script_id = script_record.id;
        let source_table_id = script_record.table_definitions_id;
        let rewritten = rewrite_script_alias_references(
            &script_record.script,
            renamed_table_name,
            old_column_name,
            new_column_name,
            source_table_id == renamed_table_id,
        );

        if rewritten == script_record.script {
            continue;
        }

        sqlx::query!(
            r#"
            UPDATE table_scripts
            SET script = $1
            WHERE id = $2
            "#,
            rewritten,
            script_id
        )
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Failed to update rewritten script: {}", e)))?;

        let dependencies = analyzer
            .analyze_script_dependencies(&rewritten, &script_record.source_table_name)
            .map_err(Status::from)?;

        analyzer
            .save_dependencies(tx, script_id, source_table_id, &dependencies)
            .await
            .map_err(Status::from)?;
    }

    Ok(())
}

async fn record_column_alias_rename_history(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    table_name: &str,
    old_column_name: &str,
    new_column_name: &str,
) -> Result<(), Status> {
    sqlx::query!(
        r#"
        INSERT INTO column_alias_rename_history (
            profile_name,
            table_definition_id,
            table_name,
            old_column_name,
            new_column_name
        )
        VALUES ($1, $2, $3, $4, $5)
        "#,
        profile_name,
        table_definition_id,
        table_name,
        old_column_name,
        new_column_name
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| {
        Status::internal(format!(
            "Failed to record column alias rename history: {}",
            e
        ))
    })?;

    Ok(())
}

fn rewrite_script_alias_references(
    script: &str,
    renamed_table_name: &str,
    old_column_name: &str,
    new_column_name: &str,
    is_current_table: bool,
) -> String {
    let steel_get_column_re =
        match Regex::new(r#"\(\s*steel_get_column\s+"([^"]+)"\s+"([^"]+)"\s*\)"#) {
            Ok(regex) => regex,
            Err(_) => return script.to_string(),
        };
    let steel_get_column_with_index_re = match Regex::new(
        r#"\(\s*steel_get_column_with_index\s+"([^"]+)"\s+(\d+)\s+"([^"]+)"\s*\)"#,
    ) {
        Ok(regex) => regex,
        Err(_) => return script.to_string(),
    };
    let get_var_re = match Regex::new(r#"\(\s*get-var\s+"([^"]+)"\s*\)"#) {
        Ok(regex) => regex,
        Err(_) => return script.to_string(),
    };

    let rewritten = steel_get_column_re.replace_all(script, |caps: &regex::Captures| {
        let table_name = caps.get(1).map(|m| m.as_str()).unwrap_or("");
        let column_name = caps.get(2).map(|m| m.as_str()).unwrap_or("");

        if table_name == renamed_table_name && column_name == old_column_name {
            format!(
                r#"(steel_get_column "{}" "{}")"#,
                table_name, new_column_name
            )
        } else {
            caps[0].to_string()
        }
    });

    let rewritten =
        steel_get_column_with_index_re.replace_all(&rewritten, |caps: &regex::Captures| {
            let table_name = caps.get(1).map(|m| m.as_str()).unwrap_or("");
            let index = caps.get(2).map(|m| m.as_str()).unwrap_or("");
            let column_name = caps.get(3).map(|m| m.as_str()).unwrap_or("");

            if table_name == renamed_table_name && column_name == old_column_name {
                format!(
                    r#"(steel_get_column_with_index "{}" {} "{}")"#,
                    table_name, index, new_column_name
                )
            } else {
                caps[0].to_string()
            }
        });

    if !is_current_table {
        return rewritten.into_owned();
    }

    get_var_re
        .replace_all(&rewritten, |caps: &regex::Captures| {
            let variable_name = caps.get(1).map(|m| m.as_str()).unwrap_or("");
            if variable_name == old_column_name {
                format!(r#"(get-var "{}")"#, new_column_name)
            } else {
                caps[0].to_string()
            }
        })
        .into_owned()
}

#[cfg(test)]
mod tests {
    use super::rewrite_script_alias_references;

    #[test]
    fn rewrites_cross_table_column_access() {
        let script = r#"(steel_get_column "orders" "amount")"#;

        let rewritten =
            rewrite_script_alias_references(script, "orders", "amount", "total_amount", false);

        assert_eq!(rewritten, r#"(steel_get_column "orders" "total_amount")"#);
    }

    #[test]
    fn rewrites_current_table_get_var_access() {
        let script = r#"(+ (get-var "amount") (steel_get_column "orders" "amount"))"#;

        let rewritten =
            rewrite_script_alias_references(script, "orders", "amount", "total_amount", true);

        assert_eq!(
            rewritten,
            r#"(+ (get-var "total_amount") (steel_get_column "orders" "total_amount"))"#
        );
    }
}
