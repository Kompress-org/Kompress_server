// src/table_script/handlers/post_table_script.rs

use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::table_script::{PostTableScriptRequest, TableScriptResponse};
use serde_json::Value;
use sqlx::{Error as SqlxError, PgPool, Row};
use std::collections::HashMap;
use std::collections::HashSet;
use steel::parser::ast::{ExprKind, List};
use steel::parser::parser::Parser as SteelParser;
use steel_decimal::SteelDecimal;
use tonic::Status;

use crate::shared::database_calls::roles_of;
use crate::shared::link_resolution::LinkResolver;
use crate::shared::money::require_iso_currency_code;
use crate::shared::script_naming::ScriptNaming;
use crate::shared::table_data_state::table_column_has_data_in_tx;
use crate::steel::server::script_safety::validate_script_is_read_only;
use crate::steel::server::script_whitelist::validate_script_before_storage;
use crate::table_definition::models::is_accounting_transfer_source_type;
use crate::table_script::handlers::dependency_analyzer::{
    Dependency, DependencyAnalyzer, DependencyType,
};

const SYSTEM_COLUMNS: &[&str] = &["id", "deleted", "created_at", "row_revision"];

// Define prohibited data types for Steel script targets (boolean is explicitly allowed)
const PROHIBITED_TARGET_TYPES: &[&str] = &[
    "BIGINT",
    "PHONE",
    "PHONE_EXTENSION",
    "PHONE_TYPE",
    "PHONE_COUNTRY",
    "PHONE_CALLING_CODE",
    "IBAN",
    "IBAN_COUNTRY",
    "IBAN_BBAN",
    "IBAN_BANK_IDENTIFIER",
    "IBAN_BRANCH_IDENTIFIER",
    "CREDIT_CARD",
    "DATE",
    "TIME",
    "INSTANT",
    "USER_DATETIME",
    "RAW_DATETIME",
    "DURATION",
    "PERIOD",
    "TIMESTAMPTZ",
    "TIMESTAMP",
];
const PROHIBITED_REFERENCE_TYPES: &[&str] = &["BIGINT"];
const MATH_PROHIBITED_TYPES: &[&str] = &[
    "BIGINT",
    "TEXT",
    "PHONE",
    "PHONE_EXTENSION",
    "PHONE_TYPE",
    "PHONE_COUNTRY",
    "PHONE_CALLING_CODE",
    "IBAN",
    "IBAN_COUNTRY",
    "IBAN_BBAN",
    "IBAN_BANK_IDENTIFIER",
    "IBAN_BRANCH_IDENTIFIER",
    "CREDIT_CARD",
    "BOOLEAN",
    "DATE",
    "TIME",
    "INSTANT",
    "USER_DATETIME",
    "RAW_DATETIME",
    "DURATION",
    "PERIOD",
    "TIMESTAMPTZ",
    "TIMESTAMP",
];

// Math operations that Steel Decimal will transform
const MATH_OPERATIONS: &[&str] = &[
    "+", "-", "*", "/", "^", "**", "pow", "sqrt", ">", "<", "=", ">=", "<=", "min", "max", "abs",
    "round", "ln", "log", "log10", "exp", "sin", "cos", "tan",
];

/// Checks a script is a non-empty S-expression before anything tries to read
/// it. Whether the parentheses actually balance is Steel's parser's business.
fn validate_script_basic_syntax(script: &str) -> Result<(), Status> {
    let trimmed = script.trim();

    if trimmed.is_empty() {
        return Err(Status::invalid_argument("Script cannot be empty"));
    }

    if !trimmed.starts_with('(') {
        return Err(Status::invalid_argument(
            "Script must start with an opening parenthesis '('",
        ));
    }

    Ok(())
}

/// The (table, column) pairs a script reads from inside an arithmetic
/// expression, which are the ones whose type has to allow arithmetic.
///
/// Walked over Steel's own syntax tree: a comment or a quoted string that
/// spells out a call is not a call, and never becomes a reference.
fn collect_math_column_references(
    expression: &ExprKind,
    in_math: bool,
    found: &mut Vec<(String, String)>,
) -> Result<(), String> {
    match expression {
        ExprKind::Atom(_) => Ok(()),
        ExprKind::List(list) => {
            let function = list
                .first_ident()
                .map(|identifier| identifier.resolve().to_string());
            let is_math = function
                .as_deref()
                .is_some_and(|function| MATH_OPERATIONS.contains(&function));

            if function.as_deref() == Some("steel_get_column") && in_math {
                if let (Some(table), Some(column)) = (
                    list.args.get(1).and_then(ExprKind::to_string_literal),
                    list.args.get(2).and_then(ExprKind::to_string_literal),
                ) {
                    found.push((table, column));
                }
            }

            for argument in list.args.iter().skip(1) {
                collect_math_column_references(argument, in_math || is_math, found)?;
            }
            Ok(())
        }
        // Neither a branch nor a block is arithmetic, so whatever context they
        // sit in carries through to what they hold.
        ExprKind::If(node) => {
            for part in [&node.test_expr, &node.then_expr, &node.else_expr] {
                collect_math_column_references(part, in_math, found)?;
            }
            Ok(())
        }
        ExprKind::Begin(node) => {
            for part in &node.exprs {
                collect_math_column_references(part, in_math, found)?;
            }
            Ok(())
        }
        ExprKind::Let(node) => {
            for (binding, value) in &node.bindings {
                collect_math_column_references(binding, in_math, found)?;
                collect_math_column_references(value, in_math, found)?;
            }
            collect_math_column_references(&node.body_expr, in_math, found)
        }
        ExprKind::LambdaFunction(node) => {
            collect_math_column_references(&node.body, in_math, found)
        }
        ExprKind::Vector(node) => {
            for part in &node.args {
                collect_math_column_references(part, in_math, found)?;
            }
            Ok(())
        }
        // Quoted text is data whatever it spells.
        ExprKind::Quote(_) => Ok(()),
        // SAFETY: every remaining Steel form is rejected earlier by
        // `validate_script_before_storage`. If the whitelist ever permits one
        // of those forms, its executable children must be walked here too.
        _ => Ok(()),
    }
}

fn math_column_references(expressions: &[ExprKind]) -> Result<Vec<(String, String)>, String> {
    let mut found = Vec::new();
    for expression in expressions {
        collect_math_column_references(expression, false, &mut found)?;
    }
    Ok(found)
}

fn validate_no_target_column_self_reference(
    dependencies: &[Dependency],
    resolver: &LinkResolver,
    target_column: &str,
) -> Result<(), Status> {
    for dependency in dependencies {
        let DependencyType::ColumnAccess { column } = &dependency.dependency_type else {
            continue;
        };
        // A name is the script's own table only when it travels no link: an
        // alias always names a link, even one spelled like the table it sits on.
        let reads_own_row = matches!(
            resolver.resolve(&dependency.name_in_script),
            Ok(resolved) if resolved.link.is_none()
        );
        if reads_own_row && column == target_column {
            return Err(Status::invalid_argument(format!(
                "Self-reference detected: script for column '{}' in table '{}' cannot reference its own target column",
                target_column,
                resolver.source_table()
            )));
        }
    }

    Ok(())
}

/// Validate that mathematical operations don't use TEXT or BOOLEAN columns
async fn validate_math_operations_column_types(
    db_pool: &PgPool,
    schema_id: i64,
    resolver: &LinkResolver,
    expressions: &[ExprKind],
) -> Result<(), Status> {
    let column_refs = math_column_references(expressions)
        .map_err(|e| Status::invalid_argument(format!("Script parsing failed: {}", e)))?;
    // Columns live on the table a name resolves to, never on the name as
    // written: an alias such as `odberatel` is not the name of any table.
    let column_refs = column_refs
        .into_iter()
        .map(|(name, column)| (resolved_table_name(resolver, &name), column))
        .collect::<Vec<_>>();

    if column_refs.is_empty() {
        return Ok(()); // No column references in math operations
    }

    // Get all unique table names referenced in math operations
    let table_names: HashSet<String> = column_refs.iter().map(|(table, _)| table.clone()).collect();

    // Fetch table definitions for all referenced tables
    let table_definitions = sqlx::query!(
        r#"SELECT table_name, columns FROM table_definitions
           WHERE schema_id = $1 AND table_name = ANY($2)"#,
        schema_id,
        &table_names.into_iter().collect::<Vec<_>>()
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::shared::error::internal(format!("Failed to fetch table definitions: {}", e)))?;

    // Build a map of table_name -> column_name -> column_type
    let mut table_column_types: HashMap<String, HashMap<String, String>> = HashMap::new();

    for table_def in table_definitions {
        let columns: Vec<ColumnDefinition> =
            serde_json::from_value(table_def.columns).map_err(|e| {
                crate::shared::error::internal(format!(
                    "Invalid column data for table '{}': {}",
                    table_def.table_name, e
                ))
            })?;

        let mut column_types = HashMap::new();
        for col_def in columns {
            column_types.insert(col_def.name.clone(), col_def.field_type.clone());
        }
        table_column_types.insert(table_def.table_name, column_types);
    }

    // Check each column reference in mathematical operations
    for (table_name, column_name) in column_refs {
        if let Some(table_columns) = table_column_types.get(&table_name) {
            if let Some(column_type) = table_columns.get(&column_name) {
                let normalized_type = normalize_data_type(column_type);

                // Check if this type is prohibited in math operations
                if MATH_PROHIBITED_TYPES
                    .iter()
                    .any(|&prohibited| normalized_type.starts_with(prohibited))
                {
                    return Err(Status::invalid_argument(format!(
                        "Cannot use column '{}' of type '{}' from table '{}' in mathematical operations. Mathematical operations cannot use columns of type: {}",
                        column_name,
                        column_type,
                        table_name,
                        MATH_PROHIBITED_TYPES.join(", ")
                    )));
                }
            } else {
                return Err(Status::invalid_argument(format!(
                    "Script references column '{}' in table '{}' but this column does not exist",
                    column_name, table_name
                )));
            }
        } else {
            return Err(Status::invalid_argument(format!(
                "Script references table '{}' in mathematical operations but this table does not exist in this schema",
                table_name
            )));
        }
    }

    Ok(())
}

/// Validates the target column and ensures it is not a system column or prohibited type.
fn validate_target_column(
    table_name: &str,
    target: &str,
    table_columns: &Value,
) -> Result<String, String> {
    if SYSTEM_COLUMNS.contains(&target) {
        return Err(format!("Cannot override system column: {}", target));
    }

    // Parse the columns JSON into a vector of strings
    let columns: Vec<ColumnDefinition> = serde_json::from_value(table_columns.clone())
        .map_err(|e| format!("Invalid column data: {}", e))?;

    let column = columns.iter().find(|c| c.name == target).ok_or_else(|| {
        format!(
            "Target column '{}' not defined in table '{}'",
            target, table_name
        )
    })?;
    let column_type = column.field_type.clone();
    if column.quantity_ledger {
        return Err(format!(
            "Quantity-ledger column '{}' cannot have a Steel script",
            target
        ));
    }

    // Check if the target column type is prohibited
    if is_prohibited_target_type(&column_type) {
        return Err(format!(
            "Cannot create script for column '{}' with type '{}'. Steel scripts cannot target columns of type: {}",
            target,
            column_type,
            PROHIBITED_TARGET_TYPES.join(", ")
        ));
    }

    // Add helpful info for boolean columns
    let normalized_type = normalize_data_type(&column_type);
    if normalized_type == "BOOLEAN" || normalized_type == "BOOL" {
        tracing::info!(
            "Target column '{}' is boolean type. Values will be converted to Steel format (#true/#false)",
            target
        );
    }

    Ok(column_type)
}

/// Check if a data type is prohibited as a Steel script target
/// Note: BOOLEAN/BOOL is explicitly allowed and handled with special conversion
fn is_prohibited_target_type(data_type: &str) -> bool {
    let normalized_type = normalize_data_type(data_type);
    PROHIBITED_TARGET_TYPES
        .iter()
        .any(|&prohibited| normalized_type.starts_with(prohibited))
}

fn is_prohibited_reference_type(data_type: &str) -> bool {
    let normalized_type = normalize_data_type(data_type);
    PROHIBITED_REFERENCE_TYPES
        .iter()
        .any(|&prohibited| normalized_type.starts_with(prohibited))
}

/// Normalize data type for comparison (handle NUMERIC variations, etc.)
fn normalize_data_type(data_type: &str) -> String {
    let upper = data_type.to_uppercase();
    let normalized = upper
        .split_once('(')
        .map(|(prefix, _)| prefix)
        .unwrap_or(upper.as_str());
    normalized.trim().to_string()
}

/// The table a name written in a script refers to.
///
/// An unresolvable name is handed back unchanged so the validator that owns the
/// clearer message -- "table does not exist", or the link resolution error
/// raised when dependencies are resolved -- is the one that reports it.
fn resolved_table_name(resolver: &LinkResolver, name_in_script: &str) -> String {
    resolver
        .resolve_table(name_in_script)
        .unwrap_or_else(|_| name_in_script.to_string())
}

/// Validate that script doesn't reference prohibited column types by checking actual DB schema
async fn validate_script_column_references(
    db_pool: &PgPool,
    schema_id: i64,
    resolver: &LinkResolver,
    dependencies: &[Dependency],
) -> Result<(), Status> {
    // Dependencies came from Steel's parser, so comments and quoted data never
    // become references merely because their text resembles a call.
    let references = dependencies
        .iter()
        .filter_map(|dependency| match &dependency.dependency_type {
            DependencyType::ColumnAccess { column } => Some((
                resolved_table_name(resolver, &dependency.name_in_script),
                column.clone(),
            )),
            _ => None,
        })
        .collect::<Vec<_>>();

    if references.is_empty() {
        return Ok(()); // No column references to validate
    }

    // Get all unique table names referenced in the script
    let table_names: HashSet<String> = references.iter().map(|(table, _)| table.clone()).collect();

    // Fetch table definitions for all referenced tables
    for table_name in table_names {
        // Query the actual table definition from the database
        let table_def = sqlx::query!(
            r#"SELECT table_name, columns FROM table_definitions
               WHERE schema_id = $1 AND table_name = $2"#,
            schema_id,
            table_name
        )
        .fetch_optional(db_pool)
        .await
        .map_err(|e| {
            crate::shared::error::internal(format!(
                "Failed to fetch table definition for '{}': {}",
                table_name, e
            ))
        })?;

        if let Some(table_def) = table_def {
            // Check each column reference for this table
            for (ref_table, ref_column) in &references {
                if ref_table == &table_name {
                    // Validate this specific column reference
                    if let Err(error_msg) =
                        validate_referenced_column_type(&table_name, ref_column, &table_def.columns)
                    {
                        return Err(Status::invalid_argument(error_msg));
                    }
                }
            }
        } else {
            return Err(Status::invalid_argument(format!(
                "Script references table '{}' which does not exist in this schema",
                table_name
            )));
        }
    }

    Ok(())
}

async fn validate_related_aggregates(
    db_pool: &PgPool,
    schema_id: i64,
    dependencies: &[Dependency],
) -> Result<(), Status> {
    for dependency in dependencies {
        let DependencyType::RelatedAggregate {
            operation,
            column: Some(column),
            ..
        } = &dependency.dependency_type
        else {
            continue;
        };
        let table = &dependency.name_in_script;
        if !matches!(
            operation.as_str(),
            "sum" | "min" | "max" | "count" | "count_distinct" | "any" | "all"
        ) {
            return Err(Status::invalid_argument(format!(
                "Unsupported related aggregate operation '{}'",
                operation
            )));
        }

        let columns = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT columns FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
        )
        .bind(schema_id)
        .bind(table)
        .fetch_optional(db_pool)
        .await
        .map_err(|error| crate::shared::error::internal(format!("Failed to load aggregate column: {}", error)))?
        .ok_or_else(|| Status::invalid_argument(format!("Table '{}' does not exist", table)))?;
        let columns = serde_json::from_value::<Vec<ColumnDefinition>>(columns)
            .map_err(|error| crate::shared::error::internal(format!("Invalid column metadata: {}", error)))?;
        let field_type = columns
            .iter()
            .find(|definition| definition.name == column.as_str())
            .map(|definition| definition.field_type.to_lowercase())
            .ok_or_else(|| {
                Status::invalid_argument(format!("Column '{}.{}' does not exist", table, column))
            })?;

        if matches!(operation.as_str(), "sum" | "min" | "max")
            && field_type != "int"
            && field_type != "money"
            && !field_type.starts_with("decimal(")
        {
            return Err(Status::invalid_argument(format!(
                "Aggregate '{}' requires an int or decimal column, got '{}' for '{}.{}'",
                operation, field_type, table, column
            )));
        }
        if matches!(operation.as_str(), "any" | "all") && field_type != "boolean" {
            return Err(Status::invalid_argument(format!(
                "Aggregate '{}' requires a boolean column, got '{}' for '{}.{}'",
                operation, field_type, table, column
            )));
        }
    }
    Ok(())
}

/// Validate that a referenced column doesn't have a prohibited type
fn validate_referenced_column_type(
    table_name: &str,
    column_name: &str,
    table_columns: &Value,
) -> Result<(), String> {
    // Parse the columns JSON into a vector of strings
    let columns: Vec<ColumnDefinition> = serde_json::from_value(table_columns.clone())
        .map_err(|e| format!("Invalid column data for table '{}': {}", table_name, e))?;

    if let Some(col_def) = columns.iter().find(|c| c.name == column_name) {
        if is_prohibited_reference_type(&col_def.field_type) {
            return Err(format!(
                "Script references column '{}' in table '{}' which has prohibited type '{}'. Steel scripts cannot access columns of type: {}",
                column_name,
                table_name,
                col_def.field_type,
                PROHIBITED_REFERENCE_TYPES.join(", ")
            ));
        }

        let normalized_type = normalize_data_type(&col_def.field_type);
        if normalized_type == "BOOLEAN" || normalized_type == "BOOL" {
            tracing::info!(
                "Script references boolean column '{}' in table '{}'. Values will be converted to Steel format (#true/#false)",
                column_name,
                table_name
            );
        }
    } else {
        return Err(format!(
            "Script references column '{}' in table '{}' but this column does not exist",
            column_name, table_name
        ));
    }

    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScriptValueType {
    Money(String),
    Decimal,
    Boolean,
    Other,
    Unknown,
}

fn is_generic_arithmetic(function: &str) -> bool {
    MATH_OPERATIONS.contains(&function)
        || matches!(
            function,
            "decimal-add"
                | "decimal-sub"
                | "decimal-mul"
                | "decimal-div"
                | "decimal-pow"
                | "decimal-sqrt"
                | "decimal-gt"
                | "decimal-lt"
                | "decimal-eq"
                | "decimal-gte"
                | "decimal-lte"
                | "decimal-min"
                | "decimal-max"
                | "decimal-abs"
                | "decimal-round"
                | "decimal-ln"
                | "decimal-log10"
                | "decimal-exp"
                | "decimal-sin"
                | "decimal-cos"
                | "decimal-tan"
        )
}

/// The type an expression produces, so that money never silently becomes a
/// plain number or lands in a column of another currency.
fn infer_money_expression_type(
    expression: &ExprKind,
    column_types: &HashMap<(String, String), ScriptValueType>,
) -> Result<ScriptValueType, String> {
    match expression {
        ExprKind::Atom(atom) => {
            if let Some(_literal) = expression.to_string_literal() {
                return Ok(ScriptValueType::Decimal);
            }
            let text = atom.to_string();
            if matches!(text.as_str(), "#true" | "#t" | "#false" | "#f") {
                return Ok(ScriptValueType::Boolean);
            }
            if text.parse::<rust_decimal::Decimal>().is_ok() {
                return Ok(ScriptValueType::Decimal);
            }
            Ok(ScriptValueType::Unknown)
        }
        ExprKind::If(node) => {
            infer_money_expression_type(&node.test_expr, column_types)?;
            let branches = [
                infer_money_expression_type(&node.then_expr, column_types)?,
                infer_money_expression_type(&node.else_expr, column_types)?,
            ];
            let first = &branches[0];
            if branches.iter().all(|branch| branch == first) {
                Ok(first.clone())
            } else if branches
                .iter()
                .any(|branch| matches!(branch, ScriptValueType::Money(_)))
            {
                Err("All branches returning money must return the same currency".to_string())
            } else {
                Ok(ScriptValueType::Unknown)
            }
        }
        ExprKind::List(list) => infer_call_type(list, column_types),
        // Anything else is a form money may not be handed to. Its parts are
        // still inspected so a money value cannot be smuggled through one.
        other => {
            for part in child_expressions(other) {
                if matches!(
                    infer_money_expression_type(part, column_types)?,
                    ScriptValueType::Money(_)
                ) {
                    return Err(
                        "Money may only be passed to an explicit money-* function".to_string()
                    );
                }
            }
            Ok(ScriptValueType::Unknown)
        }
    }
}

/// The parts of a form that are themselves expressions.
fn child_expressions(expression: &ExprKind) -> Vec<&ExprKind> {
    match expression {
        ExprKind::Begin(node) => node.exprs.iter().collect(),
        ExprKind::Let(node) => node
            .bindings
            .iter()
            .flat_map(|(binding, value)| [binding, value])
            .chain(std::iter::once(&node.body_expr))
            .collect(),
        ExprKind::LambdaFunction(node) => vec![&node.body],
        ExprKind::Vector(node) => node.args.iter().collect(),
        _ => Vec::new(),
    }
}

fn infer_call_type(
    list: &List,
    column_types: &HashMap<(String, String), ScriptValueType>,
) -> Result<ScriptValueType, String> {
    if list.args.is_empty() {
        return Ok(ScriptValueType::Other);
    }
    let Some(function) = list
        .first_ident()
        .map(|identifier| identifier.resolve().to_string())
    else {
        return Err("Money values may only be passed to direct function calls".to_string());
    };

    let literal = |index: usize| -> Result<String, String> {
        list.args
            .get(index)
            .and_then(ExprKind::to_string_literal)
            .ok_or_else(|| format!("{} argument {} must be a string literal", function, index))
    };

    if let Some(call) = roles_of(&function) {
        if list.args.len() != call.argument_count {
            return Err(format!(
                "{} requires exactly {} arguments",
                function,
                call.argument_count - 1
            ));
        }
    }

    match function.as_str() {
        "steel_get_column" => {
            return column_types
                .get(&(literal(1)?, literal(2)?))
                .cloned()
                .ok_or_else(|| "Referenced column metadata is unavailable".to_string());
        }
        "steel_related_aggregate" => {
            let operation = literal(1)?;
            if matches!(operation.as_str(), "count" | "count_distinct") {
                return Ok(ScriptValueType::Decimal);
            }
            if matches!(operation.as_str(), "any" | "all") {
                return Ok(ScriptValueType::Boolean);
            }
            return column_types
                .get(&(literal(2)?, literal(3)?))
                .cloned()
                .ok_or_else(|| "Aggregate column metadata is unavailable".to_string());
        }
        "steel_related_count_rows" => return Ok(ScriptValueType::Decimal),
        "steel_related_exists" => return Ok(ScriptValueType::Boolean),
        "quantity-add" | "quantity-subtract" => {
            return infer_money_expression_type(&list.args[3], column_types);
        }
        _ => {}
    }

    let argument_types = list.args[1..]
        .iter()
        .map(|argument| infer_money_expression_type(argument, column_types))
        .collect::<Result<Vec<_>, _>>()?;

    let require_money = |index: usize| -> Result<String, String> {
        match argument_types.get(index) {
            Some(ScriptValueType::Money(currency)) => Ok(currency.clone()),
            _ => Err(format!("{} argument {} must be money", function, index + 1)),
        }
    };
    let require_same_money = || -> Result<String, String> {
        let left = require_money(0)?;
        let right = require_money(1)?;
        if left == right {
            Ok(left)
        } else {
            Err(format!(
                "{} cannot combine {} with {}",
                function, left, right
            ))
        }
    };

    match function.as_str() {
        "money-new" => {
            if list.args.len() != 3 {
                return Err("money-new requires a currency and decimal amount".to_string());
            }
            let currency = literal(1)?;
            require_iso_currency_code(&currency)?;
            if matches!(argument_types.get(1), Some(ScriptValueType::Money(_))) {
                return Err("money-new amount must be a non-money decimal".to_string());
            }
            Ok(ScriptValueType::Money(currency))
        }
        "money-add" | "money-sub" => Ok(ScriptValueType::Money(require_same_money()?)),
        "money-mul" | "money-div" => {
            let currency = require_money(0)?;
            if matches!(argument_types.get(1), Some(ScriptValueType::Money(_))) {
                return Err(format!(
                    "{} second argument must be a decimal scalar",
                    function
                ));
            }
            Ok(ScriptValueType::Money(currency))
        }
        "money-abs" => Ok(ScriptValueType::Money(require_money(0)?)),
        "money-amount" => {
            if list.args.len() != 3 {
                return Err("money-amount requires a money value and expected currency".to_string());
            }
            let actual_currency = require_money(0)?;
            let expected_currency = literal(2)?;
            require_iso_currency_code(&expected_currency)?;
            if actual_currency != expected_currency {
                return Err(format!(
                    "Currency mismatch: expected {}, got {}",
                    expected_currency, actual_currency
                ));
            }
            Ok(ScriptValueType::Decimal)
        }
        "money-eq" | "money-gt" | "money-gte" | "money-lt" | "money-lte" => {
            require_same_money()?;
            Ok(ScriptValueType::Boolean)
        }
        function if is_generic_arithmetic(function) => {
            if argument_types
                .iter()
                .any(|value| matches!(value, ScriptValueType::Money(_)))
            {
                return Err(format!(
                    "Money cannot be used with '{}'; use an explicit money-* function",
                    function
                ));
            }
            if matches!(
                function,
                ">" | "<"
                    | "="
                    | ">="
                    | "<="
                    | "decimal-gt"
                    | "decimal-lt"
                    | "decimal-eq"
                    | "decimal-gte"
                    | "decimal-lte"
            ) {
                Ok(ScriptValueType::Boolean)
            } else {
                Ok(ScriptValueType::Decimal)
            }
        }
        _ => {
            if argument_types
                .iter()
                .any(|value| matches!(value, ScriptValueType::Money(_)))
            {
                Err(format!(
                    "Money may not be passed to '{}'; use an explicit money-* function",
                    function
                ))
            } else {
                Ok(ScriptValueType::Unknown)
            }
        }
    }
}

async fn validate_quantity_effect_targets(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    resolver: &LinkResolver,
    dependencies: &[Dependency],
) -> Result<(), Status> {
    for dependency in dependencies {
        let DependencyType::QuantityEffect {
            column: target_column,
            ..
        } = &dependency.dependency_type
        else {
            continue;
        };
        let name_in_script = &dependency.name_in_script;
        // A quantity effect always crosses a link: it writes a balance onto
        // another table's row, so the name has to resolve to one.
        let resolved = resolver.resolve(name_in_script).map_err(Status::from)?;
        if resolved.link.is_none() {
            return Err(Status::invalid_argument(format!(
                "Quantity operation target '{name_in_script}' must be a link, not this table itself"
            )));
        }
        let target_table = resolved.target_table;
        let columns = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT columns FROM table_definitions WHERE id = $1",
        )
        .bind(resolved.target_table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::shared::error::internal(format!(
                "Failed to validate quantity ledger target: {error}"
            ))
        })?;
        let columns: Vec<ColumnDefinition> = serde_json::from_value(columns).map_err(|error| {
            crate::shared::error::internal(format!(
                "Failed to parse quantity ledger target metadata: {error}"
            ))
        })?;
        let column = columns
            .iter()
            .find(|column| column.name == target_column.as_str())
            .ok_or_else(|| {
                Status::invalid_argument(format!(
                    "Quantity operation target column '{}.{}' does not exist",
                    target_table, target_column
                ))
            })?;
        if !column.quantity_ledger {
            return Err(Status::invalid_argument(format!(
                "Quantity operation target '{}.{}' is not quantity-ledger backed",
                target_table, target_column
            )));
        }
    }
    Ok(())
}

async fn validate_money_expression(
    db_pool: &PgPool,
    schema_id: i64,
    resolver: &LinkResolver,
    expressions: &[ExprKind],
    target_type: &str,
    target_currency: Option<&str>,
) -> Result<(), Status> {
    let table_rows = sqlx::query(
        "SELECT table_name, columns FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE",
    )
    .bind(schema_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::shared::error::internal(format!("Failed to load money metadata: {}", error)))?;
    let mut column_types = HashMap::new();
    for row in table_rows {
        let table: String = row.try_get("table_name").map_err(|error| {
            crate::shared::error::internal(format!("Failed to read money table metadata: {}", error))
        })?;
        let columns: Value = row.try_get("columns").map_err(|error| {
            crate::shared::error::internal(format!("Failed to read money column metadata: {}", error))
        })?;
        for column in serde_json::from_value::<Vec<ColumnDefinition>>(columns)
            .map_err(|error| crate::shared::error::internal(format!("Invalid column metadata: {}", error)))?
        {
            let value_type = if column.field_type.eq_ignore_ascii_case("money") {
                ScriptValueType::Money(
                    (!column.currency.is_empty())
                        .then_some(column.currency.clone())
                        .ok_or_else(|| {
                            Status::failed_precondition(format!(
                                "Money column '{}.{}' has no currency",
                                table, column.name
                            ))
                        })?,
                )
            } else {
                ScriptValueType::Other
            };
            column_types.insert((table.clone(), column.name), value_type);
        }
    }
    // The script names links by alias, so each alias needs the columns of the
    // table it reaches, under the name the script actually writes.
    for (alias, target_table) in resolver.aliases() {
        let aliased = column_types
            .iter()
            .filter(|((table, _), _)| table == target_table)
            .map(|((_, column), value_type)| {
                ((alias.to_string(), column.clone()), value_type.clone())
            })
            .collect::<Vec<_>>();
        column_types.extend(aliased);
    }

    let result_type = expressions
        .last()
        .map(|expression| infer_money_expression_type(expression, &column_types))
        .transpose()
        .map_err(Status::invalid_argument)?
        .unwrap_or(ScriptValueType::Other);

    if target_type.eq_ignore_ascii_case("money") {
        let expected_currency = target_currency
            .ok_or_else(|| Status::failed_precondition("Money target column has no currency"))?;
        match result_type {
            ScriptValueType::Money(currency) if currency == expected_currency => Ok(()),
            ScriptValueType::Money(currency) => Err(Status::invalid_argument(format!(
                "Money target uses {}, but script returns {}",
                expected_currency, currency
            ))),
            _ => Err(Status::invalid_argument(
                "Money target must return a value created by a money-* function or money column",
            )),
        }
    } else if matches!(result_type, ScriptValueType::Money(_)) {
        Err(Status::invalid_argument(
            "A money result can only be stored in a money target column",
        ))
    } else {
        Ok(())
    }
}

/// Handles the creation of a new table script with dependency validation.
pub async fn post_table_script(
    db_pool: &PgPool,
    request: PostTableScriptRequest,
) -> Result<TableScriptResponse, Status> {
    crate::shared::system_table::reject_system_table_by_id(db_pool, request.table_definition_id)
        .await?;

    // Basic script validation first
    validate_script_basic_syntax(&request.script)?;
    validate_script_is_read_only(&request.script).map_err(Status::invalid_argument)?;
    // Every validator below reads the script as Steel parses it, so a comment
    // or a quoted string is never mistaken for code.
    let expressions = SteelParser::parse(&request.script)
        .map_err(|error| Status::invalid_argument(format!("Script parsing failed: {}", error)))?;
    let steel_decimal = SteelDecimal::new();
    let parsed_script = steel_decimal.transform(&request.script);
    validate_script_before_storage(&parsed_script).map_err(Status::invalid_argument)?;

    // Start a transaction for ALL operations - critical for atomicity
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| crate::shared::error::internal(format!("Failed to start transaction: {}", e)))?;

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
    .map_err(|e| crate::shared::error::internal(format!("Failed to fetch table definition: {}", e)))?
    .ok_or_else(|| Status::not_found("Table definition not found"))?;

    // Validate the target column and get its type (includes prohibited type check)
    let column_type = validate_target_column(
        &table_def.table_name,
        &request.target_column,
        &table_def.columns,
    )
    .map_err(Status::invalid_argument)?;
    let target_column = serde_json::from_value::<Vec<ColumnDefinition>>(table_def.columns.clone())
        .map_err(|error| crate::shared::error::internal(format!("Invalid column metadata: {}", error)))?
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
    .map_err(|e| crate::shared::error::internal(format!("Failed to fetch target column mapping: {}", e)))?
    .ok_or_else(|| {
        crate::shared::error::internal(format!(
            "Column mapping for '{}' not found",
            request.target_column
        ))
    })?;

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
    validate_quantity_effect_targets(&mut tx, &resolver, &validation_dependencies).await?;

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
    let naming = ScriptNaming::load(&mut tx, table_def.schema_id, table_def.id).await?;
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
                crate::table_script::handlers::dependency_analyzer::DependencyType::RelatedAggregate { .. }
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
        _ => crate::shared::error::internal(format!("Failed to insert script: {}", e)),
    })?;

    // Save the dependencies within the same transaction
    analyzer
        .save_dependencies(
            &mut tx,
            script_record.try_get("id").map_err(|error| {
                crate::shared::error::internal(format!("Failed to read script id: {}", error))
            })?,
            table_def.id,
            &dependencies,
        )
        .await
        .map_err(Status::from)?;

    // Only now commit the entire transaction - script + dependencies together
    tx.commit()
        .await
        .map_err(|e| crate::shared::error::internal(format!("Failed to commit transaction: {}", e)))?;

    // Generate warnings for potential issues
    let warnings = generate_warnings(&dependencies);

    Ok(TableScriptResponse {
        id: script_record
            .try_get("id")
            .map_err(|error| crate::shared::error::internal(format!("Failed to read script id: {}", error)))?,
        warnings,
    })
}

/// Generate helpful warnings for script dependencies
fn generate_warnings(
    dependencies: &[crate::table_script::handlers::dependency_analyzer::Dependency],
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
    use super::SteelParser;
    use super::{
        ScriptValueType, generate_warnings, infer_money_expression_type,
        is_prohibited_reference_type, is_prohibited_target_type,
        validate_no_target_column_self_reference, validate_script_is_read_only,
        validate_target_column,
    };
    use crate::shared::link_resolution::LinkResolver;
    use crate::table_script::handlers::dependency_analyzer::{
        Dependency, DependencyAnalyzer, DependencyType,
    };
    use std::collections::HashMap;

    fn dependencies(script: &str) -> Vec<Dependency> {
        DependencyAnalyzer::new(1)
            .analyze_script_dependencies(script)
            .expect("the test script should parse")
    }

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
                    operation: "sum".to_string(),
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
    fn rejects_explicit_self_reference_via_steel_get_column() {
        let dependencies = dependencies(
            r#"(+ (steel_get_column "orders" "amount") (steel_get_column "orders" "total"))"#,
        );
        let result = validate_no_target_column_self_reference(
            &dependencies,
            &LinkResolver::from_links("orders", &[]),
            "total",
        );

        assert!(result.is_err());
        assert!(result.unwrap_err().message().contains("Self-reference"));
    }

    #[test]
    fn allows_same_table_reference_to_other_columns() {
        let dependencies = dependencies(
            r#"(+ (steel_get_column "orders" "amount") (steel_get_column "orders" "tax"))"#,
        );
        let result = validate_no_target_column_self_reference(
            &dependencies,
            &LinkResolver::from_links("orders", &[]),
            "total",
        );

        assert!(result.is_ok());
    }

    /// A link may be aliased with the name of the table that declares it. The
    /// name then refers to the link, so reading the target's column of the same
    /// name is not a self-reference.
    #[test]
    fn an_alias_spelled_like_the_table_is_not_a_self_reference() {
        let dependencies = dependencies(r#"(steel_get_column "orders" "total")"#);
        let result = validate_no_target_column_self_reference(
            &dependencies,
            &LinkResolver::from_links("orders", &[("orders", "archived_orders", 2)]),
            "total",
        );

        assert!(result.is_ok());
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

    #[test]
    fn target_column_uses_its_table_definition_type() {
        let columns = serde_json::json!([{
            "name": "total",
            "field_type": "decimal(12,2)",
            "rounding": 0,
            "quantity_ledger": false
        }]);

        let column_type = validate_target_column("invoice", "total", &columns).unwrap();

        assert_eq!(column_type, "decimal(12,2)");
    }

    #[test]
    fn temporal_columns_can_be_referenced_but_not_targeted() {
        for field_type in [
            "instant",
            "instant(6)",
            "user_datetime",
            "raw_datetime(3)",
            "date",
            "time(6)",
            "duration(6)",
            "period",
        ] {
            assert!(!is_prohibited_reference_type(field_type));
            assert!(is_prohibited_target_type(field_type));
        }
    }

    #[test]
    fn money_type_inference_accepts_scalar_math_before_money_mul() {
        let expressions =
            SteelParser::parse(r#"(money-mul (steel_get_column "invoice" "price") (+ "1" "1.5"))"#)
                .unwrap();
        let columns = HashMap::from([(
            ("invoice".to_string(), "price".to_string()),
            ScriptValueType::Money("EUR".to_string()),
        )]);

        assert_eq!(
            infer_money_expression_type(&expressions[0], &columns).unwrap(),
            ScriptValueType::Money("EUR".to_string())
        );
    }

    #[test]
    fn money_type_inference_rejects_generic_decimal_arithmetic() {
        let expressions =
            SteelParser::parse(r#"(decimal-add (steel_get_column "invoice" "price") "1")"#)
                .unwrap();
        let columns = HashMap::from([(
            ("invoice".to_string(), "price".to_string()),
            ScriptValueType::Money("EUR".to_string()),
        )]);

        let error = infer_money_expression_type(&expressions[0], &columns).unwrap_err();
        assert!(error.contains("explicit money-*"));
    }

    #[test]
    fn money_type_inference_allows_decimal_arithmetic_after_amount_extraction() {
        let expressions = SteelParser::parse(
            r#"(decimal-add (money-amount (steel_get_column "invoice" "price") "EUR") "1")"#,
        )
        .unwrap();
        let columns = HashMap::from([(
            ("invoice".to_string(), "price".to_string()),
            ScriptValueType::Money("EUR".to_string()),
        )]);

        assert_eq!(
            infer_money_expression_type(&expressions[0], &columns).unwrap(),
            ScriptValueType::Decimal
        );
    }

    #[test]
    fn money_type_inference_rejects_amount_currency_mismatch() {
        let expressions =
            SteelParser::parse(r#"(money-amount (steel_get_column "invoice" "price") "USD")"#)
                .unwrap();
        let columns = HashMap::from([(
            ("invoice".to_string(), "price".to_string()),
            ScriptValueType::Money("EUR".to_string()),
        )]);

        let error = infer_money_expression_type(&expressions[0], &columns).unwrap_err();
        assert!(error.contains("expected USD, got EUR"));
    }

    #[test]
    fn money_type_inference_rejects_non_canonical_currency_literals() {
        let columns = HashMap::from([(
            ("invoice".to_string(), "price".to_string()),
            ScriptValueType::Money("EUR".to_string()),
        )]);

        for script in [
            r#"(money-new "eur" "10")"#,
            r#"(money-amount (steel_get_column "invoice" "price") "eur")"#,
        ] {
            let expressions = SteelParser::parse(script).unwrap();
            let error = infer_money_expression_type(&expressions[0], &columns).unwrap_err();
            assert!(error.contains("canonical uppercase ISO-4217"));
        }
    }

    /// Arithmetic type checking reads the same syntax tree everything else
    /// does, so a comment or a quoted string spelling out a call is not one.
    #[test]
    fn only_real_calls_inside_arithmetic_are_type_checked() {
        let written = r#"; (steel_get_column "duch" "nic")
(if #true
    (* (steel_get_column "faktura" "amount") (steel_get_column "odberatel" "zlava"))
    "(steel_get_column \"tiez\" \"nie\")")"#;

        let references =
            super::math_column_references(&SteelParser::parse(written).expect("the script parses"))
                .expect("the tree is readable");

        assert_eq!(
            references,
            vec![
                ("faktura".to_string(), "amount".to_string()),
                ("odberatel".to_string(), "zlava".to_string()),
            ],
            "only the two calls that are really code may be found, and they must \
             keep both of their arguments"
        );
    }
}
