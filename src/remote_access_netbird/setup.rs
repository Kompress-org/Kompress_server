use std::path::Path;
use tokio::io::AsyncReadExt;

use super::{command, config::Config, error::Error, status::{self, State, Status}};

pub async fn enroll(config: &Config, setup_key_file: &Path) -> Result<Status, Error> {
    let path = tokio::fs::canonicalize(setup_key_file).await.map_err(|_| Error::SetupKeyFile)?;
    let metadata = tokio::fs::metadata(&path).await.map_err(|_| Error::SetupKeyFile)?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > 16 * 1024 {
        return Err(Error::SetupKeyFile);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(Error::SetupKeyFile);
        }
    }
    let file = tokio::fs::File::open(&path).await.map_err(|_| Error::SetupKeyFile)?;
    let mut contents = Vec::new();
    file.take(16 * 1024 + 1).read_to_end(&mut contents).await.map_err(|_| Error::SetupKeyFile)?;
    if contents.len() > 16 * 1024
        || std::str::from_utf8(&contents).map_or(true, |key| key.trim().is_empty())
    {
        return Err(Error::SetupKeyFile);
    }
    // A different enrolled network is never silently replaced by this ERP command.
    status::inspect_before_enrollment(config).await?;
    command::run(config, &[
        "up".into(),
        "--management-url".into(), config.management_url.as_str().into(),
        "--setup-key-file".into(), path.into_os_string(),
        "--no-browser".into(),
    ], config.setup_timeout).await?;

    let deadline = tokio::time::Instant::now() + config.setup_timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(Error::Disconnected);
        }
        let current = status::read_with_timeout(config, remaining.min(config.status_timeout)).await?;
        match current.require_connected() {
            Ok(()) => return Ok(current),
            Err(error) if matches!(current.state, State::NeedsLogin | State::LoginFailed | State::SessionExpired | State::Unknown) => return Err(error),
            _ => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::Disconnected);
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}
