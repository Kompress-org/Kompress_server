// src/table_script/handlers/post_table_script.rs
// TODO MAKE THE SCRIPTS PUSH ONLY TO THE EMPTY FILES

use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::table_script::{PostTableScriptRequest, TableScriptResponse};
use regex::Regex;
use serde_json::Value;
use sqlx::{Error as SqlxError, PgPool, Postgres, Row, Transaction};
use std::collections::HashMap;
use std::collections::HashSet;
use steel_decimal::SteelDecimal;
use tonic::Status;

use crate::shared::table_data_state::table_column_has_data_in_tx;
use crate::shared::money::require_iso_currency_code;
use crate::steel::server::script_safety::validate_script_is_read_only;
use crate::table_script::handlers::dependency_analyzer::DependencyAnalyzer;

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

#[derive(Debug, Clone)]
enum SExpr {
    Atom(String),
    List(Vec<SExpr>),
}

#[derive(Debug)]
struct Parser {
    tokens: Vec<String>,
    position: usize,
}

impl Parser {
    fn new(script: &str) -> Self {
        let tokens = Self::tokenize(script);
        Self {
            tokens,
            position: 0,
        }
    }

    fn tokenize(script: &str) -> Vec<String> {
        let mut tokens = Vec::new();
        let mut current_token = String::new();
        let mut in_string = false;
        let mut escape_next = false;

        for ch in script.chars() {
            if escape_next {
                current_token.push(ch);
                escape_next = false;
                continue;
            }

            match ch {
                '\\' if in_string => {
                    escape_next = true;
                    current_token.push(ch);
                }
                '"' => {
                    current_token.push(ch);
                    if in_string {
                        // End of string - push the complete string token
                        tokens.push(current_token.clone());
                        current_token.clear();
                    }
                    in_string = !in_string;
                }
                '(' | ')' if !in_string => {
                    if !current_token.is_empty() {
                        tokens.push(current_token.clone());
                        current_token.clear();
                    }
                    tokens.push(ch.to_string());
                }
                ch if ch.is_whitespace() && !in_string => {
                    if !current_token.is_empty() {
                        tokens.push(current_token.clone());
                        current_token.clear();
                    }
                }
                _ => {
                    current_token.push(ch);
                }
            }
        }

        if !current_token.is_empty() {
            tokens.push(current_token);
        }

        tokens
    }

    fn parse(&mut self) -> Result<Vec<SExpr>, String> {
        let mut expressions = Vec::new();

        while self.position < self.tokens.len() {
            expressions.push(self.parse_expr()?);
        }

        Ok(expressions)
    }

    fn parse_expr(&mut self) -> Result<SExpr, String> {
        if self.position >= self.tokens.len() {
            return Err("Unexpected end of input".to_string());
        }

        let token = &self.tokens[self.position];

        if token == "(" {
            self.position += 1; // consume '('
            let mut elements = Vec::new();

            while self.position < self.tokens.len() && self.tokens[self.position] != ")" {
                elements.push(self.parse_expr()?);
            }

            if self.position >= self.tokens.len() {
                return Err("Missing closing parenthesis".to_string());
            }

            self.position += 1; // consume ')'
            Ok(SExpr::List(elements))
        } else {
            self.position += 1;
            Ok(SExpr::Atom(token.clone()))
        }
    }
}

#[derive(Debug)]
struct MathValidator {
    column_references: Vec<(String, String)>, // (table, column) pairs found in math contexts
}

impl MathValidator {
    fn new() -> Self {
        Self {
            column_references: Vec::new(),
        }
    }

    fn validate_expressions(&mut self, expressions: &[SExpr]) -> Result<(), String> {
        for expr in expressions {
            self.check_expression(expr, false)?;
        }
        Ok(())
    }

    fn check_expression(&mut self, expr: &SExpr, in_math_context: bool) -> Result<(), String> {
        match expr {
            SExpr::Atom(_) => Ok(()),
            SExpr::List(elements) => {
                if elements.is_empty() {
                    return Ok(());
                }

                // Check if this is a math operation
                let is_math = if let SExpr::Atom(op) = &elements[0] {
                    MATH_OPERATIONS.contains(&op.as_str())
                } else {
                    false
                };

                // Check if this is a column access function
                if let SExpr::Atom(func) = &elements[0] {
                    if func == "steel_get_column" && in_math_context {
                        self.extract_column_reference_from_steel_get_column(elements)?;
                    }
                }

                // Recursively check all elements, marking math context appropriately
                for element in &elements[1..] {
                    // Skip the operator/function name
                    self.check_expression(element, in_math_context || is_math)?;
                }

                Ok(())
            }
        }
    }

    fn extract_column_reference_from_steel_get_column(
        &mut self,
        elements: &[SExpr],
    ) -> Result<(), String> {
        // (steel_get_column "table" "column")
        if elements.len() >= 3 {
            if let (SExpr::Atom(table), SExpr::Atom(column)) = (&elements[1], &elements[2]) {
                let table_name = self.unquote_string(table)?;
                let column_name = self.unquote_string(column)?;
                self.column_references.push((table_name, column_name));
            }
        }
        Ok(())
    }

    fn unquote_string(&self, s: &str) -> Result<String, String> {
        if s.starts_with('"') && s.ends_with('"') && s.len() >= 2 {
            Ok(s[1..s.len() - 1].to_string())
        } else {
            Err(format!("Expected quoted string, got: {}", s))
        }
    }
}

/// Valide script is not empty
fn validate_script_basic_syntax(script: &str) -> Result<(), Status> {
    let trimmed = script.trim();

    // Check for empty script
    if trimmed.is_empty() {
        return Err(Status::invalid_argument("Script cannot be empty"));
    }

    // Basic parentheses balance check
    let mut paren_count = 0;
    for ch in trimmed.chars() {
        match ch {
            '(' => paren_count += 1,
            ')' => {
                paren_count -= 1;
                if paren_count < 0 {
                    return Err(Status::invalid_argument(
                        "Unbalanced parentheses: closing ')' without matching opening '('",
                    ));
                }
            }
            _ => {}
        }
    }

    if paren_count != 0 {
        return Err(Status::invalid_argument(
            "Unbalanced parentheses: missing closing parentheses",
        ));
    }

    // Check for basic S-expression structure
    if !trimmed.starts_with('(') {
        return Err(Status::invalid_argument(
            "Script must start with an opening parenthesis '('",
        ));
    }

    Ok(())
}

/// Parse Steel script and extract column references used in mathematical contexts
fn extract_math_column_references(script: &str) -> Result<Vec<(String, String)>, String> {
    let mut parser = Parser::new(script);
    let expressions = parser.parse().map_err(|e| format!("Parse error: {}", e))?;

    let mut validator = MathValidator::new();
    validator
        .validate_expressions(&expressions)
        .map_err(|e| format!("Validation error: {}", e))?;

    Ok(validator.column_references)
}

fn validate_no_target_column_self_reference(
    script: &str,
    current_table_name: &str,
    target_column: &str,
) -> Result<(), Status> {
    let mut parser = Parser::new(script);
    let expressions = parser
        .parse()
        .map_err(|e| Status::invalid_argument(format!("Script parsing failed: {}", e)))?;

    for expr in &expressions {
        validate_expr_no_target_self_reference(expr, current_table_name, target_column)?;
    }

    Ok(())
}

fn validate_expr_no_target_self_reference(
    expr: &SExpr,
    current_table_name: &str,
    target_column: &str,
) -> Result<(), Status> {
    match expr {
        SExpr::Atom(_) => Ok(()),
        SExpr::List(elements) => {
            if let Some(SExpr::Atom(func)) = elements.first() {
                match func.as_str() {
                    "steel_get_column" if elements.len() >= 3 => {
                        if let (SExpr::Atom(table), SExpr::Atom(column)) =
                            (&elements[1], &elements[2])
                        {
                            let table_name = unquote_string(table)?;
                            let column_name = unquote_string(column)?;

                            if table_name == current_table_name && column_name == target_column {
                                return Err(Status::invalid_argument(format!(
                                    "Self-reference detected: script for column '{}' in table '{}' cannot reference its own target column",
                                    target_column, current_table_name
                                )));
                            }
                        }
                    }
                    _ => {}
                }
            }

            for element in elements {
                validate_expr_no_target_self_reference(element, current_table_name, target_column)?;
            }

            Ok(())
        }
    }
}

fn unquote_string(s: &str) -> Result<String, Status> {
    if s.starts_with('"') && s.ends_with('"') && s.len() >= 2 {
        Ok(s[1..s.len() - 1].to_string())
    } else {
        Err(Status::invalid_argument(format!(
            "Expected quoted string, got: {}",
            s
        )))
    }
}

/// Validate that mathematical operations don't use TEXT or BOOLEAN columns
async fn validate_math_operations_column_types(
    db_pool: &PgPool,
    schema_id: i64,
    script: &str,
) -> Result<(), Status> {
    // Extract column references from mathematical contexts using proper S-expression parsing
    let column_refs = extract_math_column_references(script)
        .map_err(|e| Status::invalid_argument(format!("Script parsing failed: {}", e)))?;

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
    .map_err(|e| Status::internal(format!("Failed to fetch table definitions: {}", e)))?;

    // Build a map of table_name -> column_name -> column_type
    let mut table_column_types: HashMap<String, HashMap<String, String>> = HashMap::new();

    for table_def in table_definitions {
        let columns: Vec<ColumnDefinition> =
            serde_json::from_value(table_def.columns).map_err(|e| {
                Status::internal(format!(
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
/// Returns the column type and its table-definition recomputation policy if valid.
fn validate_target_column(
    table_name: &str,
    target: &str,
    table_columns: &Value,
) -> Result<(String, bool), String> {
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
    let recompute_on_dependency_change = column.recompute_on_dependency_change;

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

    Ok((column_type, recompute_on_dependency_change))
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

/// Parse Steel script to extract all table/column references
fn extract_column_references_from_script(script: &str) -> Vec<(String, String)> {
    let mut references = Vec::new();

    // Regex patterns to match Steel function calls
    let patterns = [
        // (steel_get_column "table_name" "column_name")
        r#"\(steel_get_column\s+"([^"]+)"\s+"([^"]+)"\)"#,
    ];

    for pattern in &patterns {
        if let Ok(re) = Regex::new(pattern) {
            for cap in re.captures_iter(script) {
                if let (Some(table), Some(column)) = (cap.get(1), cap.get(2)) {
                    references.push((table.as_str().to_string(), column.as_str().to_string()));
                }
            }
        }
    }

    references
}

/// Validate that script doesn't reference prohibited column types by checking actual DB schema
async fn validate_script_column_references(
    db_pool: &PgPool,
    schema_id: i64,
    script: &str,
) -> Result<(), Status> {
    // Extract all table/column references from the script
    let references = extract_column_references_from_script(script);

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
            Status::internal(format!(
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
    script: &str,
) -> Result<(), Status> {
    let pattern = Regex::new(
        r#"\(\s*steel_related_aggregate\s+"([^"]+)"\s+"([^"]+)"\s+"([^"]+)"\s+"([^"]+)""#,
    )
    .map_err(|error| Status::internal(format!("Aggregate parser failed: {}", error)))?;

    for captures in pattern.captures_iter(script) {
        let operation = &captures[1];
        let table = &captures[2];
        let column = &captures[3];
        if !matches!(
            operation,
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
        .map_err(|error| Status::internal(format!("Failed to load aggregate column: {}", error)))?
        .ok_or_else(|| Status::invalid_argument(format!("Table '{}' does not exist", table)))?;
        let columns = serde_json::from_value::<Vec<ColumnDefinition>>(columns)
            .map_err(|error| Status::internal(format!("Invalid column metadata: {}", error)))?;
        let field_type = columns
            .iter()
            .find(|definition| definition.name == column)
            .map(|definition| definition.field_type.to_lowercase())
            .ok_or_else(|| {
                Status::invalid_argument(format!("Column '{}.{}' does not exist", table, column))
            })?;

        if matches!(operation, "sum" | "min" | "max")
            && field_type != "int"
            && field_type != "money"
            && !field_type.starts_with("decimal(")
        {
            return Err(Status::invalid_argument(format!(
                "Aggregate '{}' requires an int or decimal column, got '{}' for '{}.{}'",
                operation, field_type, table, column
            )));
        }
        if matches!(operation, "any" | "all") && field_type != "boolean" {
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

fn unquote_type_literal(value: &str) -> Result<String, String> {
    unquote_string(value).map_err(|error| error.message().to_string())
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

fn infer_money_expression_type(
    expression: &SExpr,
    column_types: &HashMap<(String, String), ScriptValueType>,
) -> Result<ScriptValueType, String> {
    let SExpr::List(elements) = expression else {
        return match expression {
            SExpr::Atom(value) if matches!(value.as_str(), "#true" | "#false") => {
                Ok(ScriptValueType::Boolean)
            }
            SExpr::Atom(value)
                if value.starts_with('"') || value.parse::<rust_decimal::Decimal>().is_ok() =>
            {
                Ok(ScriptValueType::Decimal)
            }
            _ => Ok(ScriptValueType::Unknown),
        };
    };
    if elements.is_empty() {
        return Ok(ScriptValueType::Other);
    }
    let SExpr::Atom(function) = &elements[0] else {
        return Err("Money values may only be passed to direct function calls".to_string());
    };

    if function == "steel_get_column" {
        if elements.len() != 3 {
            return Err("steel_get_column requires exactly two arguments".to_string());
        }
        let (SExpr::Atom(table), SExpr::Atom(column)) = (&elements[1], &elements[2]) else {
            return Err("steel_get_column arguments must be string literals".to_string());
        };
        return column_types
            .get(&(unquote_type_literal(table)?, unquote_type_literal(column)?))
            .cloned()
            .ok_or_else(|| "Referenced column metadata is unavailable".to_string());
    }

    if function == "steel_related_aggregate" {
        if elements.len() != 5 {
            return Err("steel_related_aggregate requires exactly four arguments".to_string());
        }
        let (SExpr::Atom(operation), SExpr::Atom(table), SExpr::Atom(column)) =
            (&elements[1], &elements[2], &elements[3])
        else {
            return Err("Aggregate arguments must be string literals".to_string());
        };
        let operation = unquote_type_literal(operation)?;
        if matches!(operation.as_str(), "count" | "count_distinct") {
            return Ok(ScriptValueType::Decimal);
        }
        if matches!(operation.as_str(), "any" | "all") {
            return Ok(ScriptValueType::Boolean);
        }
        return column_types
            .get(&(unquote_type_literal(table)?, unquote_type_literal(column)?))
            .cloned()
            .ok_or_else(|| "Aggregate column metadata is unavailable".to_string());
    }

    if function == "steel_related_count_rows" {
        return Ok(ScriptValueType::Decimal);
    }
    if function == "steel_related_exists" {
        return Ok(ScriptValueType::Boolean);
    }

    let argument_types = elements[1..]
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
            if elements.len() != 3 {
                return Err("money-new requires a currency and decimal amount".to_string());
            }
            let SExpr::Atom(currency) = &elements[1] else {
                return Err("money-new currency must be a string literal".to_string());
            };
            let currency = unquote_type_literal(currency)?;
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
            if elements.len() != 3 {
                return Err("money-amount requires a money value and expected currency".to_string());
            }
            let actual_currency = require_money(0)?;
            let SExpr::Atom(expected_currency) = &elements[2] else {
                return Err("money-amount currency must be a string literal".to_string());
            };
            let expected_currency = unquote_type_literal(expected_currency)?;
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
        "if" => {
            let branches = argument_types.get(1..).unwrap_or_default();
            let Some(first) = branches.first() else {
                return Ok(ScriptValueType::Other);
            };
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

async fn validate_money_expression(
    db_pool: &PgPool,
    schema_id: i64,
    script: &str,
    target_type: &str,
    target_currency: Option<&str>,
) -> Result<(), Status> {
    let table_rows = sqlx::query(
        "SELECT table_name, columns, base_currency FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE",
    )
    .bind(schema_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to load money metadata: {}", error)))?;
    let mut column_types = HashMap::new();
    for row in table_rows {
        let table: String = row.try_get("table_name").map_err(|error| {
            Status::internal(format!("Failed to read money table metadata: {}", error))
        })?;
        let columns: Value = row.try_get("columns").map_err(|error| {
            Status::internal(format!("Failed to read money column metadata: {}", error))
        })?;
        let currency: Option<String> = row.try_get("base_currency").map_err(|error| {
            Status::internal(format!("Failed to read money currency metadata: {}", error))
        })?;
        for column in serde_json::from_value::<Vec<ColumnDefinition>>(columns)
            .map_err(|error| Status::internal(format!("Invalid column metadata: {}", error)))?
        {
            let value_type = if column.field_type.eq_ignore_ascii_case("money") {
                ScriptValueType::Money(currency.clone().ok_or_else(|| {
                    Status::failed_precondition(format!(
                        "Money column '{}.{}' has no base currency",
                        table, column.name
                    ))
                })?)
            } else {
                ScriptValueType::Other
            };
            column_types.insert((table.clone(), column.name), value_type);
        }
    }

    let mut parser = Parser::new(script);
    let expressions = parser
        .parse()
        .map_err(|error| Status::invalid_argument(format!("Script parsing failed: {}", error)))?;
    let result_type = expressions
        .last()
        .map(|expression| infer_money_expression_type(expression, &column_types))
        .transpose()
        .map_err(Status::invalid_argument)?
        .unwrap_or(ScriptValueType::Other);

    if target_type.eq_ignore_ascii_case("money") {
        let expected_currency = target_currency.ok_or_else(|| {
            Status::failed_precondition("Money target table has no base currency")
        })?;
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
    crate::shared::system_table::reject_system_table_by_id(
        db_pool,
        request.table_definition_id,
    )
    .await?;

    // Basic script validation first
    validate_script_basic_syntax(&request.script)?;
    validate_script_is_read_only(&request.script).map_err(Status::invalid_argument)?;

    // Start a transaction for ALL operations - critical for atomicity
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| Status::internal(format!("Failed to start transaction: {}", e)))?;

    // Fetch the table definition
    let table_def = sqlx::query!(
        r#"
        SELECT td.id, td.table_name, td.columns, td.schema_id, td.base_currency,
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
    .map_err(|e| Status::internal(format!("Failed to fetch table definition: {}", e)))?
    .ok_or_else(|| Status::not_found("Table definition not found"))?;

    if request.target_column.trim().is_empty() {
        return post_table_posting_script(
            tx,
            request,
            table_def.id,
            &table_def.table_name,
            table_def.base_currency.as_deref(),
        )
        .await;
    }

    // Validate the target column and get its type (includes prohibited type check)
    let (column_type, recompute_on_dependency_change) = validate_target_column(
        &table_def.table_name,
        &request.target_column,
        &table_def.columns,
    )
    .map_err(Status::invalid_argument)?;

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
    .map_err(|e| Status::internal(format!("Failed to fetch target column mapping: {}", e)))?
    .ok_or_else(|| {
        Status::internal(format!(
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

    validate_no_target_column_self_reference(
        &request.script,
        &table_def.table_name,
        &request.target_column,
    )?;

    // REORDER: Math validation FIRST so we get specific error messages for math operations
    validate_math_operations_column_types(db_pool, table_def.schema_id, &request.script).await?;

    // THEN general column validation (catches non-math prohibited access)
    validate_script_column_references(db_pool, table_def.schema_id, &request.script).await?;
    validate_related_aggregates(db_pool, table_def.schema_id, &request.script).await?;
    validate_money_expression(
        db_pool,
        table_def.schema_id,
        &request.script,
        &column_type,
        table_def.base_currency.as_deref(),
    )
    .await?;

    // Create dependency analyzer for this schema
    let analyzer = DependencyAnalyzer::new(table_def.schema_id);

    // Analyze script dependencies
    let mut dependencies = analyzer
        .analyze_script_dependencies(&request.script)
        .map_err(Status::from)?;
    analyzer
        .resolve_related_aggregate_paths(&mut tx, table_def.id, &mut dependencies)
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

    // Check for circular dependencies BEFORE making any changes
    // Pass the transaction to ensure we see any existing dependencies
    analyzer
        .check_for_cycles(&mut tx, table_def.id, &dependencies)
        .await
        .map_err(Status::from)?;
    if recompute_on_dependency_change {
        analyzer
            .check_derived_field_cycles(
                &mut tx,
                table_def.id,
                &request.target_column,
                &dependencies,
            )
            .await
            .map_err(Status::from)?;
    }

    // Transform the script using steel_decimal (this happens AFTER validation)
    let steel_decimal = SteelDecimal::new();
    let parsed_script = steel_decimal.transform(&request.script);

    // Insert or update the script
    let script_record = sqlx::query(
        r#"INSERT INTO table_scripts
        (table_definitions_id, target_table, target_column,
         target_column_type, script, description, schema_id, recompute_on_dependency_change)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (table_definitions_id, target_column)
        DO UPDATE SET
            script = EXCLUDED.script,
            description = EXCLUDED.description,
            target_column_type = EXCLUDED.target_column_type,
            recompute_on_dependency_change = EXCLUDED.recompute_on_dependency_change
        RETURNING id"#,
    )
    .bind(request.table_definition_id)
    .bind(&table_def.table_name)
    .bind(&request.target_column)
    .bind(&column_type)
    .bind(&parsed_script)
    .bind(&request.description)
    .bind(table_def.schema_id)
    .bind(recompute_on_dependency_change)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| match e {
        SqlxError::Database(db_err)
            if db_err.constraint()
                == Some("table_scripts_table_definitions_id_target_column_key") =>
        {
            Status::already_exists("Script already exists for this column")
        }
        _ => Status::internal(format!("Failed to insert script: {}", e)),
    })?;

    // Save the dependencies within the same transaction
    analyzer
        .save_dependencies(
            &mut tx,
            script_record.try_get("id").map_err(|error| {
                Status::internal(format!("Failed to read script id: {}", error))
            })?,
            table_def.id,
            &dependencies,
        )
        .await
        .map_err(Status::from)?;

    // Only now commit the entire transaction - script + dependencies together
    tx.commit()
        .await
        .map_err(|e| Status::internal(format!("Failed to commit transaction: {}", e)))?;

    // Generate warnings for potential issues
    let warnings = generate_warnings(&dependencies);

    Ok(TableScriptResponse {
        id: script_record
            .try_get("id")
            .map_err(|error| Status::internal(format!("Failed to read script id: {}", error)))?,
        warnings,
    })
}

async fn post_table_posting_script(
    mut tx: Transaction<'_, Postgres>,
    request: PostTableScriptRequest,
    table_definition_id: i64,
    table_name: &str,
    base_currency: Option<&str>,
) -> Result<TableScriptResponse, Status> {
    let base_currency = base_currency.ok_or_else(|| {
        Status::failed_precondition(format!(
            "Table '{}' needs a base currency before it can post journal entries",
            table_name
        ))
    })?;
    require_iso_currency_code(base_currency).map_err(Status::failed_precondition)?;
    validate_posting_script_functions(&request.script)?;

    let available_columns = sqlx::query_scalar::<_, String>(
        r#"SELECT display_name
           FROM table_definition_columns
           WHERE table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load posting columns: {}", error)))?
    .into_iter()
    .collect::<HashSet<_>>();
    let available_foreign_keys = sqlx::query_scalar::<_, String>(
        r#"SELECT linked.table_name || '_id'
           FROM table_definition_links link
           JOIN table_definitions linked ON linked.id = link.linked_table_id
           WHERE link.source_table_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load posting foreign keys: {}", error)))?
    .into_iter()
    .collect::<HashSet<_>>();

    for (referenced_table, referenced_column) in
        extract_column_references_from_script(&request.script)
    {
        if referenced_table != table_name {
            return Err(Status::invalid_argument(format!(
                "Posting scripts can only read their source table '{}', not '{}'",
                table_name, referenced_table
            )));
        }
        let is_system_column = SYSTEM_COLUMNS.contains(&referenced_column.as_str())
            || available_foreign_keys.contains(&referenced_column);
        if !is_system_column && !available_columns.contains(&referenced_column) {
            return Err(Status::invalid_argument(format!(
                "Posting script references unknown column '{}.{}'",
                table_name, referenced_column
            )));
        }
    }

    sqlx::query(
        r#"UPDATE table_posting_scripts
           SET active = FALSE
           WHERE table_definition_id = $1
             AND trigger_kind = 'after_insert'
             AND active = TRUE"#,
    )
    .bind(table_definition_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to retire posting script: {}", error)))?;

    let next_version = sqlx::query_scalar::<_, i32>(
        r#"SELECT COALESCE(MAX(version), 0)::INTEGER + 1
           FROM table_posting_scripts
           WHERE table_definition_id = $1
             AND trigger_kind = 'after_insert'"#,
    )
    .bind(table_definition_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to version posting script: {}", error)))?;

    let script_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO table_posting_scripts
           (table_definition_id, trigger_kind, version, script, description, active)
           VALUES ($1, 'after_insert', $2, $3, $4, TRUE)
           RETURNING id"#,
    )
    .bind(table_definition_id)
    .bind(next_version)
    .bind(&request.script)
    .bind(&request.description)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to store posting script: {}", error)))?;

    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit posting script: {}", error)))?;

    Ok(TableScriptResponse {
        id: script_id,
        warnings: String::new(),
    })
}

fn validate_posting_script_functions(script: &str) -> Result<(), Status> {
    let mut parser = Parser::new(script);
    let expressions = parser
        .parse()
        .map_err(|error| Status::invalid_argument(format!("Script parsing failed: {}", error)))?;
    let mut functions = HashSet::new();
    for expression in &expressions {
        collect_called_functions(expression, &mut functions);
    }

    for function in &functions {
        if function == "money-new"
            || function == "money-mul"
            || function == "money-div"
            || function == "round"
            || function == "set-precision"
            || function == "get-precision"
            || function == "clear-precision"
            || function.starts_with("decimal-")
        {
            return Err(Status::invalid_argument(format!(
                "Posting scripts cannot call '{}'; use the stored, table-rounded MONEY value",
                function
            )));
        }
        if function.starts_with("steel_related_") {
            return Err(Status::invalid_argument(
                "Posting scripts can only use values stored on the inserted source row",
            ));
        }
    }

    if !functions.contains("posting") {
        return Err(Status::invalid_argument(
            "Posting script must call 'posting'",
        ));
    }
    let has_debit = functions.contains("debit") || functions.contains("debit-described");
    let has_credit = functions.contains("credit") || functions.contains("credit-described");
    if !has_debit && !has_credit {
        return Err(Status::invalid_argument(
            "Posting script must contain at least one debit or credit line",
        ));
    }

    Ok(())
}

fn collect_called_functions(expression: &SExpr, functions: &mut HashSet<String>) {
    let SExpr::List(elements) = expression else {
        return;
    };
    if let Some(SExpr::Atom(function)) = elements.first() {
        functions.insert(function.clone());
    }
    for element in elements {
        collect_called_functions(element, functions);
    }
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
    use super::{
        Parser, ScriptValueType, generate_warnings, infer_money_expression_type,
        is_prohibited_reference_type, is_prohibited_target_type,
        validate_no_target_column_self_reference, validate_script_is_read_only,
        validate_posting_script_functions, validate_target_column,
    };
    use crate::table_script::handlers::dependency_analyzer::{Dependency, DependencyType};
    use std::collections::HashMap;

    #[test]
    fn supported_dependencies_do_not_generate_warnings() {
        let dependencies = vec![
            Dependency {
                target_table: "polozka".to_string(),
                dependency_type: DependencyType::ColumnAccess {
                    column: "cena".to_string(),
                },
                context: None,
            },
            Dependency {
                target_table: "polozka".to_string(),
                dependency_type: DependencyType::RelatedAggregate {
                    operation: "sum".to_string(),
                    column: Some("bez".to_string()),
                    via_table: "faktura".to_string(),
                    path: Vec::new(),
                },
                context: None,
            },
        ];

        assert!(generate_warnings(&dependencies).is_empty());
    }

    #[test]
    fn many_dependencies_generate_an_actionable_warning() {
        let dependencies = (0..6)
            .map(|index| Dependency {
                target_table: "polozka".to_string(),
                dependency_type: DependencyType::ColumnAccess {
                    column: format!("column_{index}"),
                },
                context: None,
            })
            .collect::<Vec<_>>();

        assert_eq!(
            generate_warnings(&dependencies),
            "Warning: Script has 6 dependencies, which may affect processing performance."
        );
    }

    #[test]
    fn rejects_explicit_self_reference_via_steel_get_column() {
        let result = validate_no_target_column_self_reference(
            r#"(+ (steel_get_column "orders" "amount") (steel_get_column "orders" "total"))"#,
            "orders",
            "total",
        );

        assert!(result.is_err());
        assert!(result.unwrap_err().message().contains("Self-reference"));
    }

    #[test]
    fn allows_same_table_reference_to_other_columns() {
        let result = validate_no_target_column_self_reference(
            r#"(+ (steel_get_column "orders" "amount") (steel_get_column "orders" "tax"))"#,
            "orders",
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
    fn accepts_table_posting_script_using_stored_money() {
        let result = validate_posting_script_functions(
            r#"(posting (list
                    (debit "311" (steel_get_column "invoice" "total"))
                    (credit "604" (steel_get_column "invoice" "total"))))"#,
        );

        assert!(result.is_ok());
    }

    #[test]
    fn accepts_a_single_sided_journal_contribution() {
        let result = validate_posting_script_functions(
            r#"(posting (list
                    (debit "311" (steel_get_column "invoice" "total"))))"#,
        );

        assert!(result.is_ok());
    }

    #[test]
    fn posting_scripts_reject_rounding_and_new_money_values() {
        for script in [
            r#"(posting (list
                    (debit "311" (decimal-round "10.005" "2"))
                    (credit "604" (steel_get_column "invoice" "total"))))"#,
            r#"(posting (list
                    (debit "311" (money-new "EUR" "10"))
                    (credit "604" (steel_get_column "invoice" "total"))))"#,
        ] {
            assert!(validate_posting_script_functions(script).is_err());
        }
    }

    #[test]
    fn target_column_uses_table_definition_recomputation_policy() {
        let columns = serde_json::json!([{
            "name": "total",
            "field_type": "decimal(12,2)",
            "rounding": 0,
            "recompute_on_dependency_change": true
        }]);

        let (column_type, recompute_on_dependency_change) =
            validate_target_column("invoice", "total", &columns).unwrap();

        assert_eq!(column_type, "decimal(12,2)");
        assert!(recompute_on_dependency_change);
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
        let mut parser =
            Parser::new(r#"(money-mul (steel_get_column "invoice" "price") (+ "1" "1.5"))"#);
        let expressions = parser.parse().unwrap();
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
        let mut parser = Parser::new(r#"(decimal-add (steel_get_column "invoice" "price") "1")"#);
        let expressions = parser.parse().unwrap();
        let columns = HashMap::from([(
            ("invoice".to_string(), "price".to_string()),
            ScriptValueType::Money("EUR".to_string()),
        )]);

        let error = infer_money_expression_type(&expressions[0], &columns).unwrap_err();
        assert!(error.contains("explicit money-*"));
    }

    #[test]
    fn money_type_inference_allows_decimal_arithmetic_after_amount_extraction() {
        let mut parser = Parser::new(
            r#"(decimal-add (money-amount (steel_get_column "invoice" "price") "EUR") "1")"#,
        );
        let expressions = parser.parse().unwrap();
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
        let mut parser =
            Parser::new(r#"(money-amount (steel_get_column "invoice" "price") "USD")"#);
        let expressions = parser.parse().unwrap();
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
            let mut parser = Parser::new(script);
            let expressions = parser.parse().unwrap();
            let error = infer_money_expression_type(&expressions[0], &columns).unwrap_err();
            assert!(error.contains("canonical uppercase ISO-4217"));
        }
    }
}
