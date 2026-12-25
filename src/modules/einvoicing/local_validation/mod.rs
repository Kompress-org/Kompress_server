//! Local validation on the original UTF-8 bytes. The helper is installed
//! separately from the server and never receives credentials or file paths
//! from the caller.

mod probe;
mod report;
mod runner;
mod settings;

pub(super) use report::Report;

/// An enabled validator can fail to return a usable report. Only that case
/// needs a warning when no findings are available.
pub(super) enum LocalCheck {
    Skipped,
    Attempted(Option<Report>),
}

pub(crate) use settings::LocalValidators;
pub(super) use settings::{get_settings, save_settings, test_validator};
