// src/dump/process.rs

use std::process::Stdio;
use tokio::process::Command;

/// What a finished child process left behind.
pub struct ProcessOutput {
    pub success: bool,
    /// stdout and stderr in one piece, which is what an operator reads when a
    /// tool fails and what gets reported back through an operation status.
    pub combined_output: String,
}

/// Runs a command to completion with no stdin available to it.
///
/// `envs` are set on the child alone. Secrets belong there and not in `args`:
/// every user on the host can read another process's argument list.
pub async fn run(
    binary: &str,
    args: Vec<String>,
    envs: &[(&str, &str)],
) -> Result<ProcessOutput, String> {
    let mut command = Command::new(binary);
    command.args(args).stdin(Stdio::null());
    for (key, value) in envs {
        command.env(key, value);
    }

    let output = command.output().await.map_err(|error| {
        crate::i18n::text_args(
            "server-detail-31faa8eb2965",
            &[
                ("v0", format!("{}", binary)),
                ("detail1", format!("{}", error)),
            ],
        )
    })?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let combined_output = if stderr.is_empty() {
        stdout.to_string()
    } else if stdout.is_empty() {
        stderr.to_string()
    } else {
        format!("{stdout}\n{stderr}")
    };

    Ok(ProcessOutput {
        success: output.status.success(),
        combined_output,
    })
}
