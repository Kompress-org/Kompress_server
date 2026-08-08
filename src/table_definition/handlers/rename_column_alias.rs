use crate::shared::link_resolution::LinkResolver;
use crate::shared::table_data_state::{reject_if_table_has_rows, table_has_rows_in_tx};
use crate::table_definition::handlers::post_table_definition::{
    is_reserved_schema, validate_exact_identifier, validate_table_identifier,
};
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
}

#[derive(FromRow)]
struct RenameTableDefinition {
    id: i64,
    columns: serde_json::Value,
    table_kind: String,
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

    let table_def = sqlx::query_as::<_, RenameTableDefinition>(
        r#"
        SELECT id, columns, table_kind
        FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2
        "#,
    )
    .bind(schema.id)
    .bind(&table_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Table lookup failed: {}", e)))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    if table_def.table_kind == "system" {
        return Err(Status::failed_precondition(
            "System tables can only be modified through their dedicated backend APIs",
        ));
    }

    let generated_accounting_column = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_accounting_definitions accounting
               JOIN table_definition_columns column_definition
                 ON column_definition.table_definition_id = accounting.table_definition_id
               WHERE accounting.table_definition_id = $1
                 AND column_definition.display_name = $2
                 AND column_definition.physical_name IN (
                     accounting.name_physical_column,
                     accounting.tax_point_date_physical_column,
                     accounting.debit_physical_column,
                     accounting.credit_physical_column
                 )
           )"#,
    )
    .bind(table_def.id)
    .bind(&old_column_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to inspect accounting columns: {error}")))?;
    if generated_accounting_column {
        return Err(Status::failed_precondition(
            "Generated accounting columns cannot be renamed",
        ));
    }
    let generated_transfer_column = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_accounting_transfer_definitions transfer
               JOIN table_definition_columns column_definition
                 ON column_definition.table_definition_id = transfer.table_definition_id
               WHERE transfer.table_definition_id = $1
                 AND column_definition.display_name = $2
                 AND column_definition.physical_name IN (
                     transfer.source_period_physical_column,
                     transfer.source_account_physical_column,
                     transfer.source_book_balance_physical_column,
                     transfer.source_book_currency_physical_column,
                     transfer.source_denomination_quantity_physical_column,
                     transfer.source_denomination_currency_physical_column,
                     transfer.target_period_physical_column,
                     transfer.target_account_physical_column,
                     transfer.target_book_balance_physical_column,
                     transfer.target_book_currency_physical_column,
                     transfer.target_denomination_quantity_physical_column,
                     transfer.target_denomination_currency_physical_column
                 )
           )"#,
    )
    .bind(table_def.id)
    .bind(&old_column_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to inspect accounting transfer columns: {error}"
        ))
    })?;
    if generated_transfer_column {
        return Err(Status::failed_precondition(
            "Generated accounting transfer columns cannot be renamed",
        ));
    }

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

    sqlx::query(
        r#"
        UPDATE table_definitions
        SET columns = $1,
            row_display_columns = array_replace(row_display_columns, $3, $4)
        WHERE id = $2
        "#,
    )
    .bind(columns_json)
    .bind(table_def.id)
    .bind(&old_column_name)
    .bind(&new_column_name)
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
    // The renamed column is a link when the table declares it as one; scripts
    // on this table then name it in their first argument.
    let renamed_link_column_id = sqlx::query_scalar::<_, Option<i64>>(
        r#"SELECT link.column_id
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           WHERE link.source_table_id = $1 AND link_column.display_name = $2"#,
    )
    .bind(renamed_table_id)
    .bind(new_column_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to inspect renamed link: {}", e)))?
    .flatten();

    let scripts: Vec<ScriptRewriteCandidate> = sqlx::query_as(
        r#"
        SELECT DISTINCT
            ts.id,
            ts.script,
            ts.table_definitions_id
        FROM table_scripts ts
        LEFT JOIN script_dependencies sd ON sd.script_id = ts.id
        WHERE ts.schema_id = $1
          AND (
              ts.table_definitions_id = $2
              OR (
                  sd.target_table_id = $2
                  AND sd.dependency_type IN
                      ('column_access', 'quantity_effect', 'related_aggregate')
                  AND sd.context_info ->> 'column' = $3
              )
              OR sd.link_column_id = $4
          )
        ORDER BY ts.id
        "#,
    )
    .bind(schema_id)
    .bind(renamed_table_id)
    .bind(old_column_name)
    .bind(renamed_link_column_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Failed to load scripts for rewrite: {}", e)))?;

    let analyzer = DependencyAnalyzer::new(schema_id);

    for script_record in scripts {
        let script_id = script_record.id;
        let source_table_id = script_record.table_definitions_id;
        // The resolver already reflects the new alias, since the column mapping
        // was updated before this ran.
        let resolver = LinkResolver::load(tx, source_table_id)
            .await
            .map_err(Status::from)?;
        let renamed_link_is_travelled_here =
            renamed_link_column_id.is_some() && source_table_id == renamed_table_id;
        let rewritten = rewrite_script_alias_references(
            &script_record.script,
            &resolver,
            renamed_table_name,
            renamed_link_is_travelled_here,
            old_column_name,
            new_column_name,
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

        let mut dependencies = analyzer
            .analyze_script_dependencies(&rewritten)
            .map_err(Status::from)?;
        // An aggregate's path is rebuilt here for the same reason it is built
        // when the script is saved: without it the stored dependency carries an
        // empty path and the aggregate stops resolving.
        analyzer
            .resolve_related_aggregate_paths(tx, source_table_id, &mut dependencies)
            .await
            .map_err(Status::from)?;
        analyzer
            .resolve_dependencies(tx, source_table_id, &mut dependencies)
            .await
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

/// Rewrites the script text a rename made stale.
///
/// Two independent things can be renamed, and they sit in different arguments:
///
/// - a column read through a link -- the second argument, matched against the
///   table the first argument *resolves to*, since that argument is usually an
///   alias and never has to equal a table name;
/// - the link alias itself -- the first argument, on scripts belonging to the
///   table that declares the link, including quantity operations.
///
/// Correctness never depends on this: dependencies point at column ids, which
/// renames do not move. The rewrite exists so the stored script keeps reading
/// the way its author wrote it.
fn rewrite_script_alias_references(
    script: &str,
    resolver: &LinkResolver,
    renamed_table_name: &str,
    renamed_link_is_travelled_here: bool,
    old_column_name: &str,
    new_column_name: &str,
) -> String {
    let rewrite_link_name = |name: &str| -> String {
        if renamed_link_is_travelled_here && name == old_column_name {
            new_column_name.to_string()
        } else {
            name.to_string()
        }
    };
    let names_renamed_table = |name: &str| {
        resolver
            .resolve_table(name)
            .is_ok_and(|table| table == renamed_table_name)
    };

    let quantity_re =
        match Regex::new(r#"\(\s*(quantity-add|quantity-subtract)\s+"([^"]+)"\s+"([^"]+)""#) {
            Ok(regex) => regex,
            Err(_) => return script.to_string(),
        };
    let script = quantity_re
        .replace_all(script, |caps: &regex::Captures| {
            let function = caps.get(1).map(|m| m.as_str()).unwrap_or("");
            let name = rewrite_link_name(caps.get(2).map(|m| m.as_str()).unwrap_or(""));
            let column_name = caps.get(3).map(|m| m.as_str()).unwrap_or("");
            let column_name = if names_renamed_table(&name) && column_name == old_column_name {
                new_column_name
            } else {
                column_name
            };
            format!(r#"({} "{}" "{}""#, function, name, column_name)
        })
        .into_owned();

    let steel_get_column_re =
        match Regex::new(r#"\(\s*steel_get_column\s+"([^"]+)"\s+"([^"]+)"\s*\)"#) {
            Ok(regex) => regex,
            Err(_) => return script,
        };
    let rewritten = steel_get_column_re
        .replace_all(&script, |caps: &regex::Captures| {
            let name = rewrite_link_name(caps.get(1).map(|m| m.as_str()).unwrap_or(""));
            let column_name = caps.get(2).map(|m| m.as_str()).unwrap_or("");
            let column_name = if names_renamed_table(&name) && column_name == old_column_name {
                new_column_name
            } else {
                column_name
            };
            format!(r#"(steel_get_column "{}" "{}")"#, name, column_name)
        })
        .into_owned();
    let Ok(aggregate_re) = Regex::new(
        r#"\(\s*steel_related_aggregate\s+"([^"]+)"\s+"([^"]+)"\s+"([^"]+)"\s+"([^"]+)"\s*\)"#,
    ) else {
        return rewritten;
    };
    aggregate_re
        .replace_all(&rewritten, |caps: &regex::Captures| {
            let operation = caps.get(1).map(|match_| match_.as_str()).unwrap_or("");
            let table_name = caps.get(2).map(|match_| match_.as_str()).unwrap_or("");
            let column_name = caps.get(3).map(|match_| match_.as_str()).unwrap_or("");
            let anchor = caps.get(4).map(|match_| match_.as_str()).unwrap_or("");
            if table_name == renamed_table_name && column_name == old_column_name {
                format!(
                    r#"(steel_related_aggregate "{}" "{}" "{}" "{}")"#,
                    operation, table_name, new_column_name, anchor
                )
            } else {
                caps[0].to_string()
            }
        })
        .into_owned()
}

#[cfg(test)]
mod tests {
    use super::rewrite_script_alias_references;
    use crate::shared::link_resolution::LinkResolver;

    /// `faktura` reaches `adresar` twice, so no name can be turned into a
    /// table name by string manipulation.
    fn faktura() -> LinkResolver {
        LinkResolver::from_links(
            "faktura",
            &[("odberatel", "adresar", 2), ("dodavatel", "adresar", 2)],
        )
    }

    #[test]
    fn rewrites_a_column_read_through_an_alias() {
        let script = r#"(steel_get_column "odberatel" "meno")"#;

        let rewritten = rewrite_script_alias_references(
            script,
            &faktura(),
            "adresar",
            false,
            "meno",
            "nazov",
        );

        assert_eq!(rewritten, r#"(steel_get_column "odberatel" "nazov")"#);
    }

    #[test]
    fn leaves_the_other_link_to_the_same_table_alone() {
        let script = r#"(+ (steel_get_column "odberatel" "meno") (steel_get_column "dodavatel" "ico"))"#;

        let rewritten = rewrite_script_alias_references(
            script,
            &faktura(),
            "adresar",
            false,
            "meno",
            "nazov",
        );

        assert_eq!(
            rewritten,
            r#"(+ (steel_get_column "odberatel" "nazov") (steel_get_column "dodavatel" "ico"))"#
        );
    }

    #[test]
    fn rewrites_the_link_alias_itself() {
        let script = r#"(steel_get_column "odberatel" "meno")"#;

        let rewritten = rewrite_script_alias_references(
            script,
            &LinkResolver::from_links(
                "faktura",
                &[("kupujuci", "adresar", 2), ("dodavatel", "adresar", 2)],
            ),
            "faktura",
            true,
            "odberatel",
            "kupujuci",
        );

        assert_eq!(rewritten, r#"(steel_get_column "kupujuci" "meno")"#);
    }

    #[test]
    fn rewrites_the_link_alias_in_quantity_operations() {
        let script = r#"(quantity-subtract "odberatel" "sklad" 1)"#;

        let rewritten = rewrite_script_alias_references(
            script,
            &LinkResolver::from_links("faktura", &[("kupujuci", "adresar", 2)]),
            "faktura",
            true,
            "odberatel",
            "kupujuci",
        );

        assert_eq!(rewritten, r#"(quantity-subtract "kupujuci" "sklad" 1)"#);
    }

    #[test]
    fn rewrites_a_quantity_target_column() {
        let script = r#"(quantity-add "odberatel" "sklad" 1)"#;

        let rewritten = rewrite_script_alias_references(
            script,
            &faktura(),
            "adresar",
            false,
            "sklad",
            "zasoba",
        );

        assert_eq!(rewritten, r#"(quantity-add "odberatel" "zasoba" 1)"#);
    }

    /// A target table's name is not a link, so it reaches nothing and names no
    /// column to rewrite. Such a script cannot be saved in the first place; the
    /// point here is that the rewriter leaves it whole rather than editing half
    /// of it.
    #[test]
    fn leaves_a_bare_table_name_untouched() {
        let script = r#"(steel_get_column "adresar" "meno")"#;

        let rewritten = rewrite_script_alias_references(
            script,
            &LinkResolver::from_links("faktura", &[("odberatel", "adresar", 2)]),
            "adresar",
            false,
            "meno",
            "nazov",
        );

        assert_eq!(rewritten, script);
    }
}
