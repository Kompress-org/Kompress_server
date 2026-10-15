use std::panic::{AssertUnwindSafe, catch_unwind};
use steel::steel_vm::engine::Engine;
use common::steel::whitelist::validate_script_against_whitelist;

pub(crate) fn validate_script_before_storage(script: &str) -> Result<(), tonic::Status> {
    let mut engine = catch_unwind(AssertUnwindSafe(Engine::new)).map_err(|payload| {
        crate::error::internal(format!(
            "Failed to initialize Steel validation engine: {}",
            crate::error::panic_detail(payload.as_ref())
        ))
    })?;
    validate_script_against_whitelist(&mut engine, script).map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-3b17872c1a2f",
            &[("detail0", format!("{}", error))],
        )
    })
}
