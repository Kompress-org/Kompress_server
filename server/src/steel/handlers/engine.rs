// src/steel/handlers/engine.rs
use steel_core::{steel_vm::engine::Engine, rvals::SteelVal};
use tonic::Status;

pub fn validate_steel_script(script: &str) -> Result<(), Status> {
    let mut engine = Engine::new();

    // Basic syntax check
    let parsed = engine.compile(script).map_err(|e| {
        Status::invalid_argument(format!("Syntax error: {}", e))
    })?;

    // Validate required function signature
    let has_transform = parsed.iter().any(|expr| match expr {
        SteelVal::Func(f) => f.name() == Some("transform"),
        _ => false,
    });

    if !has_transform {
        return Err(Status::invalid_argument(
            "Script must contain a 'transform' function"
        ));
    }

    // Simple sandboxed execution test
    let test_input = SteelVal::StringV("test_data".into());

    engine.call_function("transform", vec![test_input])
        .map_err(|e| {
            Status::invalid_argument(format!("Runtime validation failed: {}", e))
        })?;

    Ok(())
}
