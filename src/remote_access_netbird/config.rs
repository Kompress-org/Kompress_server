use std::{ffi::OsString, path::PathBuf, time::Duration};

use reqwest::Url;

use super::error::Error;

pub struct Config {
    pub(crate) executable: PathBuf,
    pub(crate) management_url: Url,
    pub(crate) advertised_hostname: Option<String>,
    pub(crate) status_timeout: Duration,
    pub(crate) setup_timeout: Duration,
    pub(crate) startup_timeout: Duration,
    pub(crate) monitor_interval: Duration,
}

pub fn enabled() -> Result<bool, Error> {
    let value = std::env::var_os("ERP_NETBIRD_ENABLED")
        .map(|value| value.into_string().map_err(|_| Error::Configuration("ERP_NETBIRD_ENABLED must be true or false")))
        .transpose()?;
    parse_enabled(value.as_deref())
}

fn parse_enabled(value: Option<&str>) -> Result<bool, Error> {
    match value {
        None | Some("false" | "0") => Ok(false),
        Some("true" | "1") => Ok(true),
        _ => Err(Error::Configuration("ERP_NETBIRD_ENABLED must be true or false")),
    }
}

impl Config {
    pub fn from_env() -> Result<Self, Error> {
        Self::from_values(|key| std::env::var_os(key))
    }

    fn from_values(get: impl Fn(&str) -> Option<OsString>) -> Result<Self, Error> {
        let text = |key| -> Result<Option<String>, Error> {
            get(key).map(|value| value.into_string().map_err(|_| {
                Error::Configuration("NetBird text settings must be valid Unicode")
            })).transpose()
        };
        let management = text("ERP_NETBIRD_MANAGEMENT_URL")?
            .ok_or(Error::Configuration("ERP_NETBIRD_MANAGEMENT_URL is required"))?;
        let management_url = management_url(&management)?;
        let executable = get("ERP_NETBIRD_EXECUTABLE").map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(if cfg!(windows) { "netbird.exe" } else { "netbird" }));
        if executable.as_os_str().is_empty()
            || (!executable.is_absolute() && executable.components().count() != 1)
        {
            return Err(Error::Configuration("executable must be a command name or absolute path"));
        }
        let advertised_hostname = text("ERP_NETBIRD_ADVERTISED_HOSTNAME")?;
        if let Some(host) = &advertised_hostname {
            if host.is_empty() || host.len() > 253 || !host.split('.').all(|label| {
                !label.is_empty() && label.len() <= 63
                    && !label.starts_with('-') && !label.ends_with('-')
                    && label.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            }) {
                return Err(Error::Configuration("advertised hostname must be a DNS hostname"));
            }
        }
        let timeout = |key, default| -> Result<Duration, Error> {
            let seconds = match text(key)? {
                Some(value) => value.parse::<u64>().map_err(|_| Error::Configuration("timeouts must be seconds"))?,
                None => default,
            };
            if !(1..=600).contains(&seconds) {
                return Err(Error::Configuration("timeouts must be between 1 and 600 seconds"));
            }
            Ok(Duration::from_secs(seconds))
        };
        Ok(Self {
            executable,
            management_url,
            advertised_hostname,
            status_timeout: timeout("ERP_NETBIRD_STATUS_TIMEOUT_SECS", 5)?,
            setup_timeout: timeout("ERP_NETBIRD_SETUP_TIMEOUT_SECS", 60)?,
            startup_timeout: timeout("ERP_NETBIRD_STARTUP_TIMEOUT_SECS", 60)?,
            monitor_interval: timeout("ERP_NETBIRD_MONITOR_INTERVAL_SECS", 30)?,
        })
    }
}

pub(crate) fn management_url(value: &str) -> Result<Url, Error> {
    let url = Url::parse(value).map_err(|_| Error::Configuration("invalid management URL"))?;
    let host = url.host_str().ok_or(Error::Configuration("management URL needs a host"))?;
    if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some()
        || url.query().is_some() || url.fragment().is_some() || url.path() != "/" || url.port() == Some(0)
        || host.trim_end_matches('.') == "netbird.io"
        || host.trim_end_matches('.').ends_with(".netbird.io")
    {
        return Err(Error::Configuration("management URL must be a self-hosted HTTPS origin without credentials"));
    }
    Ok(url)
}

pub fn listener_from_env() -> Result<std::net::SocketAddr, Error> {
    let value = std::env::var("GRPC_LISTEN_ADDRESS").map_err(|_| Error::ListenerMismatch)?;
    let listen: std::net::SocketAddr = value.parse().map_err(|_| Error::ListenerMismatch)?;
    if listen.port() == 0 || listen.ip().is_unspecified() || listen.ip().is_loopback() || listen.ip().is_multicast() {
        return Err(Error::ListenerMismatch);
    }
    Ok(listen)
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_is_explicit_and_validated_without_echoing_secrets() {
        assert!(!parse_enabled(None).unwrap());
        assert!(parse_enabled(Some("true")).unwrap());
        assert!(parse_enabled(Some("yes")).is_err());
        for value in ["https://api.netbird.io", "https://api.netbird.io./", "http://vpn.example.com", "https://secret@vpn.example.com", "https://vpn.example.com/?key=secret"] {
            let error = management_url(value).unwrap_err().to_string();
            assert!(!error.contains("secret"));
        }
        assert!(Config::from_values(|_| None).is_err());
        let config = Config::from_values(|key| match key {
            "ERP_NETBIRD_MANAGEMENT_URL" => Some("https://vpn.example.com:443".into()),
            _ => None,
        }).unwrap();
        assert_eq!(config.management_url.as_str(), "https://vpn.example.com/");
        assert_eq!(config.startup_timeout, Duration::from_secs(60));
        assert_eq!(config.monitor_interval, Duration::from_secs(30));
    }

    #[test]
    fn invalid_runtime_settings_are_rejected() {
        for (setting, value) in [
            ("ERP_NETBIRD_EXECUTABLE", ""),
            ("ERP_NETBIRD_EXECUTABLE", "relative/netbird"),
            ("ERP_NETBIRD_ADVERTISED_HOSTNAME", "https://erp.example.com"),
            ("ERP_NETBIRD_ADVERTISED_HOSTNAME", "bad host"),
            ("ERP_NETBIRD_STATUS_TIMEOUT_SECS", "0"),
            ("ERP_NETBIRD_SETUP_TIMEOUT_SECS", "601"),
            ("ERP_NETBIRD_STARTUP_TIMEOUT_SECS", "0"),
            ("ERP_NETBIRD_MONITOR_INTERVAL_SECS", "601"),
        ] {
            assert!(Config::from_values(|key| {
                if key == "ERP_NETBIRD_MANAGEMENT_URL" {
                    Some("https://vpn.example.com".into())
                } else if key == setting {
                    Some(value.into())
                } else {
                    None
                }
            }).is_err());
        }
    }
}
