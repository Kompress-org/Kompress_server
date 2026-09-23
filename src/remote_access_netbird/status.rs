use std::net::{IpAddr, SocketAddr};

use serde::{Deserialize, Serialize};

use super::{command, config::{Config, management_url}, error::Error};

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum State {
    Idle,
    Connecting,
    Connected,
    NeedsLogin,
    LoginFailed,
    SessionExpired,
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct ServiceStatus {
    url: String,
    connected: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawStatus {
    daemon_status: State,
    management: ServiceStatus,
    signal: ServiceStatus,
    netbird_ip: String,
    #[serde(default)]
    netbird_ipv6: String,
}

#[derive(Debug, Serialize)]
pub struct Status {
    pub state: State,
    pub management_connected: bool,
    pub signal_connected: bool,
    pub addresses: Vec<IpAddr>,
}

impl Status {
    pub fn require_connected(&self) -> Result<(), Error> {
        match self.state {
            State::NeedsLogin | State::LoginFailed | State::SessionExpired => Err(Error::NeedsEnrollment),
            State::Unknown => Err(Error::UnsupportedStatus),
            State::Connected if self.management_connected && self.signal_connected && !self.addresses.is_empty() => Ok(()),
            _ => Err(Error::Disconnected),
        }
    }

    pub(crate) fn validate_listener(&self, listen: SocketAddr) -> Result<(), Error> {
        self.require_connected()?;
        if listen.port() == 0 || !self.addresses.contains(&listen.ip()) {
            return Err(Error::ListenerMismatch);
        }
        Ok(())
    }

    /// This is a configured endpoint, not proof of reachability from another device.
    pub async fn endpoint(&self, config: &Config, listen: SocketAddr) -> Result<String, Error> {
        self.validate_listener(listen)?;
        if let Some(hostname) = &config.advertised_hostname {
            let resolved = tokio::time::timeout(config.status_timeout,
                tokio::net::lookup_host((hostname.as_str(), listen.port())))
                .await.map_err(|_| Error::HostnameMismatch)?
                .map_err(|_| Error::HostnameMismatch)?;
            let addresses: Vec<_> = resolved.collect();
            if addresses.is_empty() || addresses.iter().any(|address| address.ip() != listen.ip()) {
                return Err(Error::HostnameMismatch);
            }
            return Ok(format!("http://{hostname}:{}", listen.port()));
        }
        Ok(format!("http://{listen}"))
    }
}

pub async fn read(config: &Config) -> Result<Status, Error> {
    let bytes = command::run(config, &["status".into(), "--json".into()], config.status_timeout).await?;
    parse(&bytes, config)
}

pub(crate) async fn inspect_before_enrollment(config: &Config) -> Result<(), Error> {
    let bytes = command::run(config, &["status".into(), "--json".into()], config.status_timeout).await?;
    let raw: RawStatus = serde_json::from_slice(&bytes).map_err(|_| Error::UnsupportedStatus)?;
    // A fresh agent can report NetBird Cloud as its default before it has joined any network.
    if raw.daemon_status == State::NeedsLogin && !raw.management.connected
        && raw.netbird_ip.is_empty() && raw.netbird_ipv6.is_empty()
    {
        return Ok(());
    }
    parse(&bytes, config)?;
    Ok(())
}

fn parse(bytes: &[u8], config: &Config) -> Result<Status, Error> {
    let raw: RawStatus = serde_json::from_slice(bytes).map_err(|_| Error::UnsupportedStatus)?;
    if raw.daemon_status == State::Unknown {
        return Err(Error::UnsupportedStatus);
    }
    if !raw.management.url.is_empty() {
        let actual = management_url(&raw.management.url).map_err(|_| Error::ManagementMismatch)?;
        if actual != config.management_url {
            return Err(Error::ManagementMismatch);
        }
    } else if raw.management.connected || raw.daemon_status == State::Connected {
        return Err(Error::UnsupportedStatus);
    }
    let mut addresses = Vec::new();
    for value in [&raw.netbird_ip, &raw.netbird_ipv6] {
        if value.is_empty() {
            continue;
        }
        let (ip, prefix) = value.split_once('/').ok_or(Error::UnsupportedStatus)?;
        let ip: IpAddr = ip.parse().map_err(|_| Error::UnsupportedStatus)?;
        let prefix: u8 = prefix.parse().map_err(|_| Error::UnsupportedStatus)?;
        let maximum_prefix = if ip.is_ipv4() { 32 } else { 128 };
        if prefix > maximum_prefix
            || ip.is_loopback() || ip.is_unspecified() || ip.is_multicast()
        {
            return Err(Error::UnsupportedStatus);
        }
        addresses.push(ip);
    }
    Ok(Status {
        state: raw.daemon_status,
        management_connected: raw.management.connected,
        signal_connected: raw.signal.connected,
        addresses,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn config() -> Config {
        Config {
            executable: "netbird".into(),
            management_url: management_url("https://vpn.example.com").unwrap(),
            advertised_hostname: None,
            status_timeout: std::time::Duration::from_secs(2),
            setup_timeout: std::time::Duration::from_secs(2),
        }
    }

    #[tokio::test]
    async fn status_fixture_advertises_only_an_explicit_matching_listener() {
        let config = config();
        let status = parse(include_bytes!("fixtures/connected.json"), &config).unwrap();
        assert_eq!(status.endpoint(&config, "100.90.0.8:50051".parse().unwrap()).await.unwrap(), "http://100.90.0.8:50051");
        assert_eq!(status.endpoint(&config, "[fd00:1234::8]:50051".parse().unwrap()).await.unwrap(), "http://[fd00:1234::8]:50051");
        for address in ["127.0.0.1:50051", "0.0.0.0:50051", "[::]:50051", "100.90.0.9:50051", "100.90.0.8:0"] {
            assert!(matches!(status.validate_listener(address.parse().unwrap()), Err(Error::ListenerMismatch)));
        }
    }

    #[test]
    fn malformed_unknown_and_wrong_management_status_are_rejected() {
        let config = config();
        assert!(matches!(parse(b"{}", &config), Err(Error::UnsupportedStatus)));
        let fixture = include_str!("fixtures/connected.json");
        assert!(matches!(parse(fixture.replace("vpn.example.com", "other.example.com").as_bytes(), &config), Err(Error::ManagementMismatch)));
        assert!(matches!(parse(fixture.replace("Connected", "FutureState").as_bytes(), &config), Err(Error::UnsupportedStatus)));
        assert!(matches!(parse(fixture.replace("100.90.0.8/16", "127.0.0.1/8").as_bytes(), &config), Err(Error::UnsupportedStatus)));
        let status = parse(include_bytes!("fixtures/needs_login.json"), &config).unwrap();
        assert!(matches!(status.require_connected(), Err(Error::NeedsEnrollment)));
        let status = parse(fixture.replace("\"connected\": true", "\"connected\": false").as_bytes(), &config).unwrap();
        assert!(matches!(status.require_connected(), Err(Error::Disconnected)));
    }
}
