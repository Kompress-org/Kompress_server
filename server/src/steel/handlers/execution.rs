// src/steel/handlers/execution.rs
use std::fmt;
use std::collections::HashMap;
use sqlx::{PgPool, Row};

#[derive(Debug)]
pub enum ScriptOperation {
    SetToLocalColumn { source: String },
    SetToExternalColumn { table: String, column: String },
}

#[derive(Debug)]
pub enum ScriptExecutionError {
    ParseError(String),
    MissingSourceColumn(String),
    Mismatch { expected: String, actual: String },
    InvalidReference(String),
    MissingLinkKey(String),
    DatabaseError(String),
    MissingExternalData(String),
}

impl fmt::Display for ScriptExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ParseError(msg) => write!(f, "Parse error: {}", msg),
            Self::MissingSourceColumn(col) => write!(f, "Missing source column: {}", col),
            Self::Mismatch { expected, actual } => write!(
                f,
                "Value does not match script expectation. Expected: {}, Actual: {}",
                expected, actual
            ),
            Self::InvalidReference(msg) => write!(f, "Invalid reference: {}", msg),
            Self::MissingLinkKey(key) => write!(f, "Missing link key: {}", key),
            Self::DatabaseError(msg) => write!(f, "Database error: {}", msg),
            Self::MissingExternalData(msg) => write!(f, "External data not found: {}", msg),
        }
    }
}

pub fn parse_script(script: &str, expected_target: &str) -> Result<ScriptOperation, ScriptExecutionError> {
    let script = script.trim();

    if !script.starts_with("(set! ") || !script.ends_with(')') {
        return Err(ScriptExecutionError::ParseError(
            "Script must be in the form (set! target source)".to_string(),
        ));
    }

    let content = &script[6..script.len() - 1].trim();
    let mut parts = content.split_whitespace();

    let target = parts.next().ok_or_else(|| {
        ScriptExecutionError::ParseError("Missing target in set! expression".to_string())
    })?;
    let source = parts.next().ok_or_else(|| {
        ScriptExecutionError::ParseError("Missing source in set! expression".to_string())
    })?;

    if parts.next().is_some() {
        return Err(ScriptExecutionError::ParseError(
            "Too many arguments in set! expression".to_string(),
        ));
    }

    if target != expected_target {
        return Err(ScriptExecutionError::ParseError(format!(
            "Script target '{}' does not match expected '{}'",
            target, expected_target
        )));
    }

    // Check if source is an external reference
    if source.starts_with('@') {
        let (table, column) = source.split_once('.')
            .ok_or_else(|| ScriptExecutionError::InvalidReference(
                format!("Invalid external reference format: {}", source)
            ))?;
        Ok(ScriptOperation::SetToExternalColumn {
            table: table.to_string(),
            column: column.to_string(),
        })
    } else {
        Ok(ScriptOperation::SetToLocalColumn {
            source: source.to_string(),
        })
    }
}

pub async fn resolve_value(
    db_pool: &PgPool,
    profile_id: i64,
    current_table: &str,
    current_data: &HashMap<String, String>,
    source: &str,
) -> Result<String, ScriptExecutionError> {
    if let Some((table, column)) = source.split_once('.') {
        // External table reference
        let external_table = table.strip_prefix('@')
            .ok_or_else(|| ScriptExecutionError::InvalidReference(format!("Invalid external reference: {}", source)))?;

        // Get linking key (assuming firma is the common key)
        let firma = current_data.get("firma")
            .ok_or_else(|| ScriptExecutionError::MissingLinkKey("firma".into()))?;

        // Query external table
        let query = format!("SELECT {} FROM \"{}\" WHERE firma = $1 AND profile_id = $2", column, external_table);

        let result: Option<String> = sqlx::query(&query)
            .bind(firma)
            .bind(profile_id)
            .fetch_optional(db_pool)
            .await
            .map_err(|e| ScriptExecutionError::DatabaseError(e.to_string()))?
            .and_then(|row| row.try_get(0).ok());

        result.ok_or_else(|| ScriptExecutionError::MissingExternalData(
            format!("No data found for {} in {}", column, external_table)
        ))
    } else {
        // Local column reference
        current_data.get(source)
            .cloned()
            .ok_or_else(|| ScriptExecutionError::MissingSourceColumn(source.into()))
    }
}
