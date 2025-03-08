// src/steel/validation/script.rs
use steel_core::steel_vm::engine::Engine;
use std::fmt;

#[derive(Debug)]
pub enum ScriptValidationError {
    EmptyScript,
    InvalidSyntax(String),
    MissingTransformFunction,
}

impl fmt::Display for ScriptValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyScript => write!(f, "Script cannot be empty"),
            Self::InvalidSyntax(msg) => write!(f, "Syntax error: {}", msg),
            Self::MissingTransformFunction => write!(f, "Script must define a 'transform' function"),
        }
    }
}

pub fn validate_script(script: &str) -> Result<(), ScriptValidationError> {
    // Check for empty script
    if script.trim().is_empty() {
        return Err(ScriptValidationError::EmptyScript);
    }

    // Create a new Steel engine
    let mut engine = Engine::new();

    // Check for the presence of a 'transform' function
    if engine.extract_value("transform").is_err() {
        return Err(ScriptValidationError::MissingTransformFunction);
    }

    Ok(())
}
