// src/table_script/operations/post.rs

use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::table_script::{PostTableScriptRequest, TableScriptResponse};
use common::alias::canonical_alias;
use sqlx::{Error as SqlxError, PgPool, Row};
use steel::parser::parser::Parser as SteelParser;
use tonic::Status;

use crate::script_support::link_resolution::LinkResolver;
use crate::script_support::naming::ScriptNaming;
use crate::catalog::table_data_state::table_column_has_data_in_tx;
use crate::steel::sandbox::safety::validate_script_is_read_only;
use crate::steel::sandbox::whitelist::validate_script_before_storage;
use crate::table_definition::models::is_accounting_transfer_source_type;
use crate::table_script::dependencies::DependencyAnalyzer;
use crate::table_script::validation::{
    validate_math_operations_column_types, validate_money_expression,
    validate_no_target_column_self_reference, validate_ledger_effect_targets,
    validate_related_aggregates, validate_script_basic_syntax,
    validate_script_column_references, validate_target_column, SYSTEM_COLUMNS,
};

/// Handles the creation of a new table script with dependency validation.
pub async fn post_table_script(
    db_pool: &PgPool,
    mut request: PostTableScriptRequest,
) -> Result<TableScriptResponse, Status> {
    crate::catalog::system_table::reject_system_table_by_id(db_pool, request.table_definition_id)
        .await?;

    // Basic script validation first
    validate_script_basic_syntax(&request.script)?;
    validate_script_is_read_only(&request.script).map_err(Status::invalid_argument)?;
    // Start a transaction for ALL operations - critical for atomicity
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to start transaction: {}", e)))?;

    // Fetch the table definition
    let table_def = sqlx::query!(
        r#"
        SELECT td.id, td.table_name, td.columns, td.schema_id,
               s.name AS schema_name
        FROM table_definitions td
        JOIN schemas s ON s.id = td.schema_id
        WHERE td.id = $1
        FOR UPDATE OF td
        "#,
        request.table_definition_id
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch table definition: {}", e)))?
    .ok_or_else(|| Status::not_found("Table definition not found"))?;

    let stored_columns = serde_json::from_value::<Vec<ColumnDefinition>>(table_def.columns.clone())
        .map_err(|error| crate::error::internal(format!("Invalid column metadata: {}", error)))?;
    let requested_target = canonical_alias(&request.target_column);
    if SYSTEM_COLUMNS.contains(&requested_target.as_str()) {
        return Err(Status::invalid_argument(format!(
            "Cannot override system column: {}",
            requested_target
        )));
    }
    request.target_column = stored_columns
        .iter()
        .find(|column| canonical_alias(&column.name) == requested_target)
        .map(|column| column.name.clone())
        .ok_or_else(|| Status::invalid_argument("Target column does not exist"))?;
    let naming = ScriptNaming::load(&mut tx, table_def.schema_id, table_def.id).await?;
    request.script = naming.to_display(&request.script)?;
    // Every validator below reads the canonical display spelling as Steel
    // parses it, so equivalent alias input follows exactly the old path.
    let expressions = SteelParser::parse(&request.script)
        .map_err(|error| Status::invalid_argument(format!("Script parsing failed: {}", error)))?;
    let parsed_script = crate::steel::decimal_transform::transform(&request.script)
        .map_err(Status::invalid_argument)?;
    validate_script_before_storage(&parsed_script).map_err(Status::invalid_argument)?;

    // Validate the target column and get its type (includes prohibited type check)
    let column_type = validate_target_column(
        &table_def.table_name,
        &request.target_column,
        &table_def.columns,
    )
    .map_err(Status::invalid_argument)?;
    let target_column = stored_columns
        .into_iter()
        .find(|column| column.name == request.target_column)
        .ok_or_else(|| Status::invalid_argument("Target column does not exist"))?;
    if is_accounting_transfer_source_type(&target_column.field_type) {
        return Err(Status::invalid_argument(format!(
            "Accounting transfer source column '{}' is read-only",
            request.target_column
        )));
    }
    let target_currency = (!target_column.currency.is_empty()).then_some(target_column.currency);

    let target_physical_column = sqlx::query_scalar::<_, Option<String>>(
        r#"
        SELECT physical_name
        FROM table_definition_columns
        WHERE table_definition_id = $1 AND display_name = $2
        "#,
    )
    .bind(table_def.id)
    .bind(&request.target_column)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch target column mapping: {}", e)))?
    .ok_or_else(|| {
        crate::error::internal(format!(
            "Column mapping for '{}' not found",
            request.target_column
        ))
    })?;

    let target_is_projection = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definition_link_projections projection
               JOIN table_definition_columns output ON output.id = projection.output_column_id
               WHERE output.table_definition_id = $1 AND output.physical_name = $2
           )"#,
    )
    .bind(table_def.id)
    .bind(&target_physical_column)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect projection target: {error}")))?;
    if target_is_projection {
        return Err(Status::invalid_argument(format!(
            "Linked projection column '{}' cannot have a Steel script",
            request.target_column
        )));
    }

    if table_column_has_data_in_tx(
        &mut tx,
        &table_def.schema_name,
        &table_def.table_name,
        &target_physical_column,
    )
    .await?
    {
        return Err(Status::failed_precondition(format!(
            "Changing table logic for column '{}' is not allowed because it already contains data",
            request.target_column
        )));
    }

    // Every validation below reads columns and types from the table a script
    // name refers to, so the links this table declares are loaded first.
    let resolver = LinkResolver::load(&mut tx, table_def.id)
        .await
        .map_err(Status::from)?;
    let analyzer = DependencyAnalyzer::new(table_def.schema_id);
    let validation_dependencies = analyzer
        .analyze_script_dependencies(&request.script)
        .map_err(Status::from)?;

    validate_no_target_column_self_reference(
        &validation_dependencies,
        &resolver,
        &request.target_column,
    )?;
    validate_ledger_effect_targets(&mut tx, &resolver, &validation_dependencies).await?;

    // REORDER: Math validation FIRST so we get specific error messages for math operations
    validate_math_operations_column_types(db_pool, table_def.schema_id, &resolver, &expressions)
        .await?;

    // THEN general column validation (catches non-math prohibited access)
    validate_script_column_references(
        db_pool,
        table_def.schema_id,
        &resolver,
        &validation_dependencies,
    )
    .await?;
    validate_related_aggregates(db_pool, table_def.schema_id, &validation_dependencies).await?;
    validate_money_expression(
        db_pool,
        table_def.schema_id,
        &resolver,
        &expressions,
        &column_type,
        target_currency.as_deref(),
    )
    .await?;

    // Validation is done, and every name in the script has been shown to mean
    // something. From here on the script is kept in real column names, so that
    // renaming an alias later is a change to one row and touches nothing else.
    let stored_script = naming.to_stored(&parsed_script)?;
    let stored_target_column = naming.own_column_to_stored(&request.target_column)?;

    // Dependencies are read off the stored script, so they record real names
    // too and nothing has to be translated when they are used.
    let mut dependencies = analyzer
        .analyze_script_dependencies(&stored_script)
        .map_err(Status::from)?;
    analyzer
        .resolve_related_aggregate_paths(&mut tx, table_def.id, &mut dependencies)
        .await
        .map_err(Status::from)?;
    // Deciding what every name means -- and refusing the ones that name no
    // link or an ambiguous one -- happens here, before anything is stored.
    analyzer
        .resolve_dependencies(&mut tx, table_def.id, &mut dependencies)
        .await
        .map_err(Status::from)?;
    let aggregate_count = dependencies
        .iter()
        .filter(|dependency| {
            matches!(
                dependency.dependency_type,
                crate::table_script::dependencies::DependencyType::RelatedAggregate { .. }
            )
        })
        .count();
    if aggregate_count > 16 {
        return Err(Status::invalid_argument(
            "A table script may contain at most 16 distinct related aggregates",
        ));
    }

    // Insert or update the script
    let script_record = sqlx::query(
        r#"INSERT INTO table_scripts
        (table_definitions_id, target_table, target_column,
         target_column_type, script, description, schema_id)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (table_definitions_id, target_column)
        DO UPDATE SET
            script = EXCLUDED.script,
            description = EXCLUDED.description,
            target_column_type = EXCLUDED.target_column_type
        RETURNING id"#,
    )
    .bind(request.table_definition_id)
    .bind(&table_def.table_name)
    .bind(&stored_target_column)
    .bind(&column_type)
    .bind(&stored_script)
    .bind(&request.description)
    .bind(table_def.schema_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| match e {
        SqlxError::Database(db_err)
            if db_err.constraint()
                == Some("table_scripts_table_definitions_id_target_column_key") =>
        {
            Status::already_exists("Script already exists for this column")
        }
        _ => crate::error::internal(format!("Failed to insert script: {}", e)),
    })?;

    // Save the dependencies within the same transaction
    analyzer
        .save_dependencies(
            &mut tx,
            script_record.try_get("id").map_err(|error| {
                crate::error::internal(format!("Failed to read script id: {}", error))
            })?,
            table_def.id,
            &dependencies,
        )
        .await
        .map_err(Status::from)?;

    // Only now commit the entire transaction - script + dependencies together
    tx.commit()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to commit transaction: {}", e)))?;

    // Generate warnings for potential issues
    let warnings = generate_warnings(&dependencies);

    Ok(TableScriptResponse {
        id: script_record
            .try_get("id")
            .map_err(|error| crate::error::internal(format!("Failed to read script id: {}", error)))?,
        warnings,
    })
}
/// Generate helpful warnings for script dependencies
fn generate_warnings(
    dependencies: &[crate::table_script::dependencies::Dependency],
) -> String {
    let mut warnings = Vec::new();

    // Check for many dependencies
    if dependencies.len() > 5 {
        warnings.push(format!(
            "Warning: Script has {} dependencies, which may affect processing performance.",
            dependencies.len()
        ));
    }

    warnings.join(" ")
}


#[cfg(test)]
mod tests {
    use super::{generate_warnings, validate_script_is_read_only};
    use crate::table_script::dependencies::{Dependency, DependencyType};

    #[test]
    fn supported_dependencies_do_not_generate_warnings() {
        let dependencies = vec![
            Dependency::new(
                "polozka".to_string(),
                DependencyType::ColumnAccess {
                    column: "cena".to_string(),
                },
            ),
            Dependency::new(
                "polozka".to_string(),
                DependencyType::RelatedAggregate {
                    operation: crate::table_script::dependencies::AggregateOperation::Sum,
                    column: Some("bez".to_string()),
                    via_table: "faktura".to_string(),
                    path: Vec::new(),
                },
            ),
        ];

        assert!(generate_warnings(&dependencies).is_empty());
    }

    #[test]
    fn many_dependencies_generate_an_actionable_warning() {
        let dependencies = (0..6)
            .map(|index| {
                Dependency::new(
                    "polozka".to_string(),
                    DependencyType::ColumnAccess {
                        column: format!("column_{index}"),
                    },
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            generate_warnings(&dependencies),
            "Warning: Script has 6 dependencies, which may affect processing performance."
        );
    }
    #[test]
    fn rejects_scripts_that_define_global_state() {
        let result = validate_script_is_read_only(r#"(begin (define leaked "value") leaked)"#);

        assert!(result.is_err());
        assert!(result.unwrap_err().contains("define"));
    }

    #[test]
    fn accepts_normal_math_table_script_shape() {
        let result = validate_script_is_read_only(
            r#"(+ (steel_get_column "orders" "amount") (steel_get_column "orders" "tax"))"#,
        );

        assert!(result.is_ok());
    }
}
