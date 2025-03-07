// src/steel/validation/script.rs
use std::fmt;
use super::handlers::engine::validate_steel_script;
use tonic::Status;

#[derive(Debug)]
pub enum ScriptValidationError {
    EmptyScript,
    SteelValidation(String),
}

impl fmt::Display for ScriptValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScriptValidationError::EmptyScript => write!(f, "Script cannot be empty"),
            ScriptValidationError::SteelValidation(msg) => write!(f, "Steel validation error: {}", msg),
        }
    }
}

pub fn validate_script(script: &str) -> Result<(), ScriptValidationError> {
    if script.trim().is_empty() {
        return Err(ScriptValidationError::EmptyScript);
    }

    validate_steel_script(script)
        .map_err(|e| ScriptValidationError::SteelValidation(e.message().to_string()))?;

    Ok(())
}
