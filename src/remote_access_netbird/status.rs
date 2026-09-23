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
        self.endpoint_with_timeout(config, listen, config.status_timeout).await
    }

    pub(crate) async fn endpoint_with_timeout(&self, config: &Config, listen: SocketAddr, timeout: std::time::Duration) -> Result<String, Error> {
        self.validate_listener(listen)?;
        if let Some(hostname) = &config.advertised_hostname {
            let resolved = tokio::time::timeout(timeout,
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
    read_with_timeout(config, config.status_timeout).await
}

pub(crate) async fn read_with_timeout(config: &Config, timeout: std::time::Duration) -> Result<Status, Error> {
    let bytes = command::run(config, &["status".into(), "--json".into()], timeout).await?;
    parse(&bytes, config)
}

pub(crate) async fn inspect_before_enrollment(config: &Config) -> Result<(), Error> {
    read(config).await?;
    Ok(())
}

fn parse(bytes: &[u8], config: &Config) -> Result<Status, Error> {
    let raw: RawStatus = serde_json::from_slice(bytes).map_err(|_| Error::UnsupportedStatus)?;
    if raw.daemon_status == State::Unknown {
        return Err(Error::UnsupportedStatus);
    }
    // The default cloud URL with no assigned addresses is also reported by fresh agents.
    // Do not extend this exception to a different self-hosted management server.
    let unconfigured_default = raw.daemon_status == State::NeedsLogin
        && !raw.management.connected && raw.netbird_ip.is_empty() && raw.netbird_ipv6.is_empty()
        && reqwest::Url::parse(&raw.management.url)
            .is_ok_and(|url| url.as_str() == "https://api.netbird.io/");
    if !raw.management.url.is_empty() && !unconfigured_default {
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
        let (ip, prefix) = match value.split_once('/') {
            Some((ip, prefix)) => (ip, Some(prefix)),
            None => (value.as_str(), None),
        };
        let ip: IpAddr = ip.parse().map_err(|_| Error::UnsupportedStatus)?;
        let maximum_prefix = if ip.is_ipv4() { 32 } else { 128 };
        if let Some(prefix) = prefix {
            let prefix: u8 = prefix.parse().map_err(|_| Error::UnsupportedStatus)?;
            if prefix > maximum_prefix {
                return Err(Error::UnsupportedStatus);
            }
        }
        if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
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
            startup_timeout: std::time::Duration::from_secs(2),
            monitor_interval: std::time::Duration::from_secs(30),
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

    #[test]
    fn bare_ipv6_and_cidr_addresses_are_accepted_but_invalid_prefixes_are_not() {
        let config = config();
        let fixture = include_str!("fixtures/connected.json");
        let status = parse(fixture.as_bytes(), &config).unwrap();
        assert!(status.addresses.contains(&"fd00:1234::8".parse().unwrap()));
        let with_prefix = fixture.replace("fd00:1234::8", "fd00:1234::8/64");
        assert!(parse(with_prefix.as_bytes(), &config).is_ok());
        for invalid in ["fd00:1234::8/129", "fd00:1234::8/no", "fd00:1234::8/64/64"] {
            assert!(matches!(parse(fixture.replace("fd00:1234::8", invalid).as_bytes(), &config), Err(Error::UnsupportedStatus)));
        }
    }

    #[test]
    fn unenrolled_devices_only_allow_the_default_cloud_endpoint_or_configured_server() {
        let config = config();
        let fixture = include_str!("fixtures/needs_login.json");
        let default_cloud = fixture.replacen("\"url\": \"\"", "\"url\": \"https://api.netbird.io:443\"", 1);
        let status = parse(default_cloud.as_bytes(), &config).unwrap();
        assert!(matches!(status.require_connected(), Err(Error::NeedsEnrollment)));
        let other_server = fixture.replacen("\"url\": \"\"", "\"url\": \"https://other.example.com\"", 1);
        assert!(matches!(parse(other_server.as_bytes(), &config), Err(Error::ManagementMismatch)));
    }

    #[test]
    fn every_daemon_state_and_missing_service_is_classified() {
        let config = config();
        let original: serde_json::Value = serde_json::from_str(include_str!("fixtures/connected.json")).unwrap();
        for state in ["Idle", "Connecting", "Connected", "NeedsLogin", "LoginFailed", "SessionExpired"] {
            let mut raw = original.clone();
            raw["daemonStatus"] = state.into();
            let status = parse(&serde_json::to_vec(&raw).unwrap(), &config).unwrap();
            match state {
                "Connected" => assert!(status.require_connected().is_ok()),
                "Idle" | "Connecting" => assert!(matches!(status.require_connected(), Err(Error::Disconnected))),
                _ => assert!(matches!(status.require_connected(), Err(Error::NeedsEnrollment))),
            }
        }
        for service in ["management", "signal"] {
            let mut raw = original.clone();
            raw[service]["connected"] = false.into();
            let status = parse(&serde_json::to_vec(&raw).unwrap(), &config).unwrap();
            assert!(matches!(status.validate_listener("100.90.0.8:50051".parse().unwrap()), Err(Error::Disconnected)));
        }
        let mut missing_addresses = original;
        missing_addresses["netbirdIp"] = "".into();
        missing_addresses["netbirdIpv6"] = "".into();
        let status = parse(&serde_json::to_vec(&missing_addresses).unwrap(), &config).unwrap();
        assert!(matches!(status.require_connected(), Err(Error::Disconnected)));
    }

    #[test]
    fn malformed_addresses_and_required_fields_are_rejected() {
        let config = config();
        let original: serde_json::Value = serde_json::from_str(include_str!("fixtures/connected.json")).unwrap();
        for field in ["daemonStatus", "management", "signal", "netbirdIp"] {
            let mut raw = original.clone();
            raw.as_object_mut().unwrap().remove(field);
            assert!(matches!(parse(&serde_json::to_vec(&raw).unwrap(), &config), Err(Error::UnsupportedStatus)), "{field}");
        }
        for address in ["garbage", "100.90.0.8/33", "100.90.0.8/-1", "100.90.0.8/", "0.0.0.0", "127.0.0.1", "224.0.0.1", "::", "::1", "ff02::1"] {
            let mut raw = original.clone();
            raw["netbirdIp"] = address.into();
            assert!(matches!(parse(&serde_json::to_vec(&raw).unwrap(), &config), Err(Error::UnsupportedStatus)), "{address}");
        }
        let mut ipv4_only = original.clone();
        ipv4_only.as_object_mut().unwrap().remove("netbirdIpv6");
        let status = parse(&serde_json::to_vec(&ipv4_only).unwrap(), &config).unwrap();
        assert_eq!(status.addresses, vec!["100.90.0.8".parse::<IpAddr>().unwrap()]);
        let mut no_management_url = original;
        no_management_url["management"]["url"] = "".into();
        assert!(matches!(parse(&serde_json::to_vec(&no_management_url).unwrap(), &config), Err(Error::UnsupportedStatus)));
    }

    #[tokio::test]
    async fn advertised_host_must_resolve_to_the_bound_address() {
        let mut config = config();
        let status = parse(include_bytes!("fixtures/connected.json"), &config).unwrap();
        let listener = "100.90.0.8:50051".parse().unwrap();
        // Numeric hosts exercise lookup_host without external DNS or network dependencies.
        config.advertised_hostname = Some("100.90.0.8".into());
        assert_eq!(status.endpoint(&config, listener).await.unwrap(), "http://100.90.0.8:50051");
        config.advertised_hostname = Some("100.90.0.9".into());
        assert!(matches!(status.endpoint(&config, listener).await, Err(Error::HostnameMismatch)));
    }
}
