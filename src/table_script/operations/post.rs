// src/table_script/operations/post.rs

use std::collections::BTreeSet;

use common::blueprint::ScriptEnforcement;
use common::proto::kompress::table_script::{PostTableScriptRequest, TableScriptResponse};
use sqlx::{Error as SqlxError, PgPool};
use steel::parser::parser::Parser as SteelParser;
use tonic::Status;
use uuid::Uuid;

use crate::tables_data::write_transaction;
use crate::catalog::shared::table_data_state::table_column_has_data_in_tx;
use crate::script_support::link_resolution::LinkResolver;
use crate::script_support::naming::ScriptNaming;
use crate::steel::sandbox::safety::validate_script_is_read_only;
use crate::steel::sandbox::whitelist::validate_script_before_storage;
use crate::table_script::dependencies::DependencyAnalyzer;
use crate::table_script::validation::{
    SYSTEM_COLUMNS, validate_ledger_effect_targets, validate_math_operations_column_types,
    validate_money_expression, validate_no_target_column_self_reference,
    validate_related_aggregates, validate_script_basic_syntax, validate_script_column_references,
    validate_target_column,
};

/// Handles the creation of a new table script with dependency validation.
pub async fn post_table_script(
    db_pool: &PgPool,
    request: PostTableScriptRequest,
) -> Result<TableScriptResponse, Status> {
    post_table_script_for_actor(db_pool, request, None).await
}

pub(crate) async fn post_table_script_for_actor(
    db_pool: &PgPool,
    request: PostTableScriptRequest,
    actor: Option<Uuid>,
) -> Result<TableScriptResponse, Status> {
    write_transaction::retry(|| post_table_script_for_actor_attempt(db_pool, request.clone(), actor)).await
}

async fn post_table_script_for_actor_attempt(
    db_pool: &PgPool,
    request: PostTableScriptRequest,
    actor: Option<Uuid>,
) -> Result<TableScriptResponse, Status> {
    let enforcement = ScriptEnforcement::from_proto(request.enforcement)
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-script-enforcement-unknown")
        })?;
    // A source edit can miss the new formula while its scan misses the edit.
    // Retry either writer on conflict, including an insert ahead of FOR UPDATE.
    let mut tx = write_transaction::begin(db_pool).await?;
    let mut changes = ScriptChanges::default();
    let response = store_table_script(
        &mut tx,
        ScriptDefinition {
            table_definition_id: request.table_definition_id,
            target_column: request.target_column,
            script: request.script,
            description: Some(request.description),
            display_equation: Some(request.display_equation),
            enforcement,
        },
        ScriptWritePolicy::Edit,
        &mut changes,
    )
    .await?;
    changes.follow(&mut tx, actor).await?;
    write_transaction::commit(tx, actor).await?;
    Ok(response)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScriptWritePolicy {
    Edit,
    RestoreMissing,
}

/// A blueprint can install several dependent formulas. Follow them together
/// once every table has its final scripts and validation rules.
#[derive(Default)]
pub(crate) struct ScriptChanges {
    tables: BTreeSet<i64>,
}

impl ScriptChanges {
    pub(crate) async fn follow(
        self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        actor: Option<Uuid>,
    ) -> Result<(), Status> {
        let mut rows = Vec::new();
        for table in self.tables {
            let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
            let ids = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {} current_rows WHERE NOT deleted ORDER BY id",
                source.read_sql(),
            )))
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if !ids.is_empty() {
                rows.push((table, ids));
            }
        }
        if !rows.is_empty() {
            crate::tables_data::operations::live_results::catch_up(tx, rows, actor).await?;
        }
        Ok(())
    }
}

pub(crate) struct ScriptDefinition {
    pub table_definition_id: i64,
    pub target_column: String,
    pub script: String,
    pub description: Option<String>,
    /// The equation shown for the script; empty or absent asks the server to
    /// suggest one.
    pub display_equation: Option<String>,
    pub enforcement: ScriptEnforcement,
}

pub(crate) async fn store_table_script(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    mut request: ScriptDefinition,
    policy: ScriptWritePolicy,
    changes: &mut ScriptChanges,
) -> Result<TableScriptResponse, Status> {
    validate_script_basic_syntax(&request.script)?;
    validate_script_is_read_only(&request.script).map_err(Status::invalid_argument)?;
    // Fetch the table definition
    struct ScriptTable {
        id: i64,
        table_name: String,
        columns: serde_json::Value,
        schema_id: i64,
        schema_name: String,
    }
    let table_def = sqlx::query_as!(
        ScriptTable,
        r#"
        SELECT td.id, td.table_name, td.columns, td.schema_id,
               s.name AS schema_name
        FROM table_definitions td
        JOIN schemas s ON s.id = td.schema_id
        WHERE td.id = $1 AND td.deleted = FALSE
        FOR UPDATE OF td
        "#,
        request.table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch table definition: {}", e)))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-93b52574669c"))?;
    crate::catalog::shared::features::require(
        &mut **tx,
        request.table_definition_id,
        common::proto::kompress::table_definition::CatalogFeature::Scripts,
    )
    .await?;

    let naming = ScriptNaming::load(tx, table_def.schema_id, table_def.id).await?;
    if policy == ScriptWritePolicy::Edit {
        request.target_column = naming.own_column_to_stored(&request.target_column)?;
        request.script = naming.to_stored(&request.script)?;
    }
    if SYSTEM_COLUMNS.contains(&request.target_column.as_str()) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-78af9fb547a5",
        ));
    }
    let physical_columns = crate::table_script::validation::physical_validation_columns(
        &mut **tx,
        table_def.id,
        table_def.columns.clone(),
    )
    .await?;
    let stored_columns = &physical_columns;
    let expressions = SteelParser::parse(&request.script).map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-4522195289f1",
            &[("detail0", format!("{}", error))],
        )
    })?;
    // The check builds a script engine. On this thread it would hold up every other request.
    let script = request.script.clone();
    tokio::task::spawn_blocking(move || validate_script_before_storage(&script))
        .await
        .map_err(crate::error::internal)??;

    // Validate the target column and get its type (includes prohibited type check)
    let column_type = validate_target_column(
        &table_def.table_name,
        &request.target_column,
        &physical_columns,
    )
    .map_err(Status::invalid_argument)?;
    let target_column = stored_columns
        .iter()
        .find(|column| column.name == request.target_column)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-5542691eaa4c"))?;
    if crate::table_definition::models::column_semantics(&target_column.field_type, None).read_only
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-294fd4d93c2b",
            &[("v0", format!("{}", request.target_column))],
        ));
    }
    let target_is_rate_or_proof = sqlx::query_scalar!(
        r#"SELECT EXISTS (
             SELECT 1 FROM table_definition_columns target
             WHERE target.table_definition_id = $1 AND target.physical_name = $2
               AND target.generated_role IN ($3, $4, $5)
         ) AS "exists!""#,
        table_def.id,
        &request.target_column,
        crate::table_definition::models::companion_role::CONVERSION,
        crate::table_definition::models::companion_role::EXCHANGE_RATE,
        crate::table_definition::models::companion_role::EXCHANGE_RATE_DATE,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if target_is_rate_or_proof {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-294fd4d93c2b",
            &[("v0", format!("{}", request.target_column))],
        ));
    }
    let target_currency = (!target_column.currency.is_empty()).then_some(target_column.currency.clone());

    let target_physical_column = request.target_column.clone();

    let target_is_projection = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definition_link_projections projection
               JOIN table_definition_columns output ON output.id = projection.output_column_id
               WHERE output.table_definition_id = $1 AND output.physical_name = $2
           ) AS "exists!""#,
        table_def.id,
        &target_physical_column,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to inspect projection target: {error}"))
    })?;
    if target_is_projection {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-9b6485ad9906",
            &[("v0", format!("{}", request.target_column))],
        ));
    }

    let existing = sqlx::query!(
        "SELECT id, script, target_column_type, description, display_equation, enforcement
         FROM table_scripts WHERE table_definitions_id = $1 AND target_column = $2",
        table_def.id,
        &target_physical_column,
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if (policy == ScriptWritePolicy::Edit || existing.is_none())
        && table_column_has_data_in_tx(
            tx,
            &table_def.schema_name,
            &table_def.table_name,
            &target_physical_column,
        )
        .await?
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-3e4de81f7f4b",
            &[("v0", naming.own_column_to_alias(&target_physical_column)?)],
        ));
    }

    // Every validation below reads columns and types from the table a script
    // name refers to, so the links this table declares are loaded first.
    let resolver = LinkResolver::load(tx, table_def.id)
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
    validate_ledger_effect_targets(tx, &resolver, &validation_dependencies).await?;

    // REORDER: Math validation FIRST so we get specific error messages for math operations
    validate_math_operations_column_types(&mut **tx, table_def.schema_id, &resolver, &expressions)
        .await?;

    // THEN general column validation (catches non-math prohibited access)
    validate_script_column_references(
        &mut **tx,
        table_def.schema_id,
        &resolver,
        &validation_dependencies,
    )
    .await?;
    validate_related_aggregates(&mut **tx, table_def.schema_id, &validation_dependencies).await?;
    validate_money_expression(
        &mut **tx,
        table_def.schema_id,
        &resolver,
        &expressions,
        &column_type,
        target_currency.as_deref(),
    )
    .await?;

    let stored_script = request.script.clone();
    let stored_target_column = request.target_column.clone();
    // Suggested from the script in the names its readers know, not the real
    // ones it is stored in.
    let display_equation = match request
        .display_equation
        .as_deref()
        .map(str::trim)
        .filter(|equation| !equation.is_empty())
    {
        Some(equation) => equation.to_string(),
        None => common::steel::formula::suggested_equation(&naming.to_alias(&stored_script)?),
    };
    let display_equation = (!display_equation.is_empty()).then_some(display_equation);

    // Dependencies are read off the stored script, so they record real names
    // too and nothing has to be translated when they are used.
    let mut dependencies = analyzer
        .analyze_script_dependencies(&stored_script)
        .map_err(Status::from)?;
    analyzer
        .resolve_related_aggregate_paths(tx, table_def.id, &mut dependencies)
        .await
        .map_err(Status::from)?;
    // Deciding what every name means -- and refusing the ones that name no
    // link or an ambiguous one -- happens here, before anything is stored.
    analyzer
        .resolve_dependencies(tx, table_def.id, &mut dependencies)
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-78b7ac673cfe",
        ));
    }

    if policy == ScriptWritePolicy::RestoreMissing {
        if let Some(existing) = existing {
            let kind = crate::table_definition::models::parse_field_type(&existing.target_column_type)?;
            let enforcement = ScriptEnforcement::from_db(&existing.enforcement)
                .ok_or_else(|| crate::error::internal("Unknown stored script enforcement"))?;
            if existing.script != stored_script
                || kind != column_type
                || existing.description != request.description
                || existing.display_equation != display_equation
                || enforcement != request.enforcement
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-60c1bf92e524",
                ));
            }
            return Ok(TableScriptResponse {
                id: existing.id,
                warnings: String::new(),
            });
        }
    }

    // Insert or update the script
    let script_id = sqlx::query_scalar!(
        r#"INSERT INTO table_scripts
        (table_definitions_id, target_table, target_column,
         target_column_type, script, description, schema_id, enforcement, display_equation)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ON CONFLICT (table_definitions_id, target_column)
        DO UPDATE SET
            script = EXCLUDED.script,
            description = EXCLUDED.description,
            display_equation = EXCLUDED.display_equation,
            target_column_type = EXCLUDED.target_column_type,
            enforcement = EXCLUDED.enforcement
        RETURNING id"#,
        request.table_definition_id,
        &table_def.table_name,
        &stored_target_column,
        column_type.to_string(),
        &stored_script,
        request.description.as_deref(),
        table_def.schema_id,
        request.enforcement.as_db(),
        display_equation.as_deref(),
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| match e {
        SqlxError::Database(db_err)
            if db_err.constraint()
                == Some("table_scripts_table_definitions_id_target_column_key") =>
        {
            crate::i18n::status(tonic::Code::AlreadyExists, "server-38102dbef8da")
        }
        _ => crate::error::internal(format!("Failed to insert script: {}", e)),
    })?;

    // A strict script admits no overrides; the stored ones no longer apply.
    if request.enforcement.is_strict() {
        sqlx::query(
            "DELETE FROM table_row_value_overrides WHERE table_definition_id = $1 AND target_column = $2",
        )
        .bind(table_def.id)
        .bind(&stored_target_column)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }

    // Save the dependencies within the same transaction
    analyzer
        .save_dependencies(
            tx,
            script_id,
            table_def.id,
            &dependencies,
        )
        .await
        .map_err(Status::from)?;

    crate::table_script::derived::DerivedModel::load(tx, table_def.id).await?
        .ordered_outputs(table_def.id)?;
    if policy == ScriptWritePolicy::Edit {
        crate::table_script::ledger_sources::validate(tx, table_def.schema_id).await?;
    }
    changes.tables.insert(table_def.id);

    // Generate warnings for potential issues
    let warnings = generate_warnings(&dependencies);

    Ok(TableScriptResponse {
        id: script_id,
        warnings,
    })
}
/// Generate helpful warnings for script dependencies
fn generate_warnings(dependencies: &[crate::table_script::dependencies::Dependency]) -> String {
    let mut warnings = Vec::new();

    // Check for many dependencies
    if dependencies.len() > 5 {
        warnings.push(crate::i18n::text_args(
            "server-script-dependency-warning",
            &[("count", dependencies.len().to_string())],
        ));
    }

    warnings.join(" ")
}

#[cfg(test)]
mod tests {
    use super::{generate_warnings, validate_script_is_read_only};
    use crate::table_script::dependencies::{ColumnAccessOrigin, Dependency, DependencyType};

    #[test]
    fn supported_dependencies_do_not_generate_warnings() {
        let dependencies = vec![
            Dependency::new(
                "polozka".to_string(),
                DependencyType::ColumnAccess {
                    column: "cena".to_string(),
                    origin: ColumnAccessOrigin::Link,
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
                        origin: ColumnAccessOrigin::Link,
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
            r#"(decimal-add (steel_get_column "orders" "amount") (steel_get_column "orders" "tax"))"#,
        );

        assert!(result.is_ok());
    }
}
