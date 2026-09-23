use std::{ffi::OsString, process::Stdio, time::Duration};

use tokio::{io::{AsyncRead, AsyncReadExt}, process::Command};

use super::{config::Config, error::Error};

const OUTPUT_LIMIT: usize = 1024 * 1024;

async fn read_bounded(reader: impl AsyncRead + Unpin) -> Result<Vec<u8>, Error> {
    let mut output = Vec::new();
    reader.take((OUTPUT_LIMIT + 1) as u64).read_to_end(&mut output)
        .await.map_err(|_| Error::Process)?;
    if output.len() > OUTPUT_LIMIT {
        return Err(Error::OutputLimit);
    }
    Ok(output)
}

fn clean_environment(command: &mut Command, keys: impl Iterator<Item = OsString>) {
    for key in keys {
        let name = key.to_string_lossy().to_ascii_uppercase();
        if name.starts_with("NB_") || name.starts_with("WT_") {
            command.env_remove(key);
        }
    }
}

pub(crate) async fn run(config: &Config, args: &[OsString], timeout: Duration) -> Result<Vec<u8>, Error> {
    let mut command = Command::new(&config.executable);
    command.args(args).stdin(Stdio::null()).stdout(Stdio::piped())
        .stderr(Stdio::piped()).kill_on_drop(true);
    // NetBird environment settings take precedence over flags, including the management URL.
    clean_environment(&mut command, std::env::vars_os().map(|(key, _)| key));
    let mut child = command.spawn().map_err(|error| match error.kind() {
        std::io::ErrorKind::NotFound => Error::NotInstalled,
        std::io::ErrorKind::PermissionDenied => Error::PermissionDenied,
        _ => Error::Process,
    })?;
    let stdout = child.stdout.take().ok_or(Error::Process)?;
    let stderr = child.stderr.take().ok_or(Error::Process)?;
    let result = tokio::time::timeout(timeout, async {
        let (stdout, stderr, status) = tokio::try_join!(
            read_bounded(stdout),
            read_bounded(stderr),
            async { child.wait().await.map_err(|_| Error::Process) },
        )?;
        if !status.success() {
            return Err(classify_failure(&stderr));
        }
        Ok(stdout)
    }).await;
    match result {
        Ok(Ok(output)) => Ok(output),
        other => {
            // Kill and reap the CLI, never the independently managed NetBird daemon.
            let _ = child.kill().await;
            match other {
                Ok(Err(error)) => Err(error),
                _ => Err(Error::Timeout),
            }
        }
    }
}

fn classify_failure(stderr: &[u8]) -> Error {
    let text = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    if text.contains("permission denied") || text.contains("access denied") {
        Error::PermissionDenied
    } else if text.contains("failed to connect to daemon") || text.contains("connection refused") {
        Error::ServiceUnavailable
    } else if text.contains("needslogin") || text.contains("not logged in") {
        Error::NeedsEnrollment
    } else {
        Error::CommandFailed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inherited_netbird_overrides_are_removed_and_errors_do_not_leak_output() {
        let mut command = Command::new("netbird");
        clean_environment(&mut command, ["NB_MANAGEMENT_URL", "NB_SETUP_KEY", "NB_CONFIG", "WT_MANAGEMENT_URL", "WT_DAEMON_ADDR", "WT_SETUP_KEY", "WT_CONFIG", "PATH"].into_iter().map(OsString::from));
        let removed: Vec<_> = command.as_std().get_envs().filter(|(_, value)| value.is_none()).collect();
        assert_eq!(removed.len(), 7);
        assert!(!classify_failure(b"secret setup key: abc").to_string().contains("abc"));
    }

    #[tokio::test]
    async fn oversized_output_is_rejected() {
        assert!(matches!(read_bounded(&vec![b'x'; OUTPUT_LIMIT + 1][..]).await, Err(Error::OutputLimit)));
        assert_eq!(read_bounded(&vec![b'x'; OUTPUT_LIMIT][..]).await.unwrap().len(), OUTPUT_LIMIT);
        assert!(read_bounded(&b""[..]).await.unwrap().is_empty());
    }
}
