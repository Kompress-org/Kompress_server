#![cfg(unix)]

use std::{
    path::PathBuf,
    process::{Output, Stdio},
    time::Duration,
};

#[cfg(feature = "remote-access-netbird")]
use std::os::unix::fs::PermissionsExt;

struct Workspace {
    path: PathBuf,
}

impl Workspace {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("komp-netbird-cli-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        let workspace = Self { path };
        // Stop dotenv discovery here, before it can reach any real deployment settings.
        std::fs::write(workspace.path.join(".env"), "").unwrap();
        workspace
    }

    #[cfg(feature = "remote-access-netbird")]
    fn agent(&self, script: &str) -> PathBuf {
        let path = self.path.join("fake netbird");
        std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        path
    }

    fn command(&self) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_server"));
        command.current_dir(&self.path).env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            // Reaching database-mode parsing is a test failure, even before a connection is attempted.
            .env("RUST_DB_MODE", "database-must-not-be-initialized")
            .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped())
            .kill_on_drop(true);
        command
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        if self.path.parent() == Some(std::env::temp_dir().as_path())
            && self.path.file_name().is_some_and(|name| name.to_string_lossy().starts_with("komp-netbird-cli-test-"))
        {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

async fn output(command: &mut tokio::process::Command) -> Output {
    tokio::time::timeout(Duration::from_secs(8), command.output())
        .await.expect("server CLI must finish without starting any services")
        .expect("server CLI must launch")
}

#[cfg(feature = "remote-access-netbird")]
#[tokio::test]
async fn remote_access_netbird_cli_status_ignores_environment_overrides_and_never_opens_db() {
    let workspace = Workspace::new();
    let mut fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../src/remote_access_netbird/fixtures/connected.json"
    )).unwrap();
    fixture["management"]["error"] = "sensitive-canary".into();
    fixture["publicKey"] = "sensitive-canary".into();
    std::fs::write(workspace.path.join("status.json"), fixture.to_string()).unwrap();
    let agent = workspace.agent(r#"
test "$#" = 2 && test "$1" = status && test "$2" = --json || exit 2
test -z "${NB_MANAGEMENT_URL+x}" || exit 3
test -z "${NB_SETUP_KEY+x}" || exit 3
test -z "${NB_CONFIG+x}" || exit 3
test -z "${WT_MANAGEMENT_URL+x}" || exit 3
test -z "${WT_DAEMON_ADDR+x}" || exit 3
test -z "${WT_SETUP_KEY+x}" || exit 3
cat status.json
"#);
    let result = output(workspace.command()
        .args(["netbird", "status"])
        .env("ERP_NETBIRD_MANAGEMENT_URL", "https://vpn.example.com")
        .env("ERP_NETBIRD_EXECUTABLE", agent)
        .env("NB_MANAGEMENT_URL", "https://wrong.example.com")
        .env("NB_SETUP_KEY", "sensitive-canary")
        .env("NB_CONFIG", "/must/not/read")
        .env("WT_MANAGEMENT_URL", "https://wrong.example.com")
        .env("WT_DAEMON_ADDR", "tcp://wrong.example.com:1234")
        .env("WT_SETUP_KEY", "sensitive-canary")).await;
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let status: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(status["state"], "Connected");
    assert_eq!(status["addresses"], serde_json::json!(["100.90.0.8", "fd00:1234::8"]));
    assert!(!String::from_utf8_lossy(&result.stdout).contains("sensitive-canary"));
    assert!(!String::from_utf8_lossy(&result.stderr).contains("sensitive-canary"));
}

#[cfg(feature = "remote-access-netbird")]
#[tokio::test]
async fn remote_access_netbird_cli_enrollment_uses_a_key_file_and_does_not_require_runtime_enablement() {
    let workspace = Workspace::new();
    std::fs::write(workspace.path.join("before.json"), include_bytes!(
        "../src/remote_access_netbird/fixtures/needs_login.json"
    )).unwrap();
    std::fs::write(workspace.path.join("after.json"), include_bytes!(
        "../src/remote_access_netbird/fixtures/connected.json"
    )).unwrap();
    let key = workspace.path.join("key with spaces");
    std::fs::write(&key, "sensitive-canary").unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    let agent = workspace.agent(r#"
test -z "${NB_MANAGEMENT_URL+x}" || exit 4
test -z "${WT_MANAGEMENT_URL+x}" || exit 4
test -z "${WT_DAEMON_ADDR+x}" || exit 4
test -z "${WT_SETUP_KEY+x}" || exit 4
case "$1" in
    status)
        if test -f enrolled; then cat after.json; else cat before.json; fi ;;
    up)
        test "$#" = 6 || exit 2
        test "$2" = --management-url && test "$3" = https://vpn.example.com/ || exit 2
        test "$4" = --setup-key-file && test "$6" = --no-browser || exit 2
        test "$(cat "$5")" = sensitive-canary || exit 2
        touch enrolled ;;
    *) exit 3 ;;
esac
"#);
    let result = output(workspace.command()
        .args(["netbird", "enroll", "--setup-key-file"])
        .arg(&key)
        .env("ERP_NETBIRD_ENABLED", "false")
        .env("ERP_NETBIRD_MANAGEMENT_URL", "https://vpn.example.com")
        .env("ERP_NETBIRD_EXECUTABLE", agent)
        .env("NB_MANAGEMENT_URL", "https://wrong.example.com")
        .env("WT_MANAGEMENT_URL", "https://wrong.example.com")
        .env("WT_DAEMON_ADDR", "tcp://wrong.example.com:1234")
        .env("WT_SETUP_KEY", "other-sensitive-canary")).await;
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    assert!(workspace.path.join("enrolled").exists());
    let status: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(status["state"], "Connected");
    assert!(!String::from_utf8_lossy(&result.stdout).contains("sensitive-canary"));
    assert!(!String::from_utf8_lossy(&result.stderr).contains("sensitive-canary"));
}

#[cfg(feature = "remote-access-netbird")]
#[tokio::test]
async fn remote_access_netbird_cli_rejects_invalid_configuration_before_spawning_agent() {
    let workspace = Workspace::new();
    let agent = workspace.agent("touch invoked\nexit 1");
    for management in [None, Some("https://api.netbird.io"), Some("https://sensitive-canary@vpn.example.com")] {
        let mut command = workspace.command();
        command.args(["netbird", "status"]).env("ERP_NETBIRD_EXECUTABLE", &agent);
        if let Some(url) = management {
            command.env("ERP_NETBIRD_MANAGEMENT_URL", url);
        }
        let result = output(&mut command).await;
        assert!(!result.status.success());
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(stderr.contains("Invalid NetBird configuration"), "{stderr}");
        assert!(!stderr.contains("sensitive-canary"));
        assert!(!workspace.path.join("invoked").exists());
    }
}

#[cfg(not(feature = "remote-access-netbird"))]
#[tokio::test]
async fn remote_access_netbird_cli_is_absent_when_feature_is_disabled() {
    let workspace = Workspace::new();
    let help = output(workspace.command().arg("--help")).await;
    assert!(help.status.success());
    assert!(!String::from_utf8_lossy(&help.stdout).contains("netbird"));
    let result = output(workspace.command().args(["netbird", "status"])).await;
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("unrecognized subcommand"));
}

#[cfg(feature = "remote-access-netbird")]
#[tokio::test]
async fn remote_access_netbird_cli_check_validates_readiness_without_opening_db() {
    let workspace = Workspace::new();
    let agent = workspace.agent("cat status.json");
    let original: serde_json::Value = serde_json::from_str(include_str!(
        "../src/remote_access_netbird/fixtures/connected.json"
    )).unwrap();
    for (state, success) in [("Connected", true), ("Connecting", false), ("NeedsLogin", false)] {
        let mut fixture = original.clone();
        fixture["daemonStatus"] = state.into();
        std::fs::write(workspace.path.join("status.json"), fixture.to_string()).unwrap();
        let result = output(workspace.command().args(["netbird", "status", "--check"])
            .env("ERP_NETBIRD_MANAGEMENT_URL", "https://vpn.example.com")
            .env("ERP_NETBIRD_EXECUTABLE", &agent)
            .env("GRPC_LISTEN_ADDRESS", "100.90.0.8:50051")).await;
        assert_eq!(result.status.success(), success, "{state}");
        if success {
            let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
            assert_eq!(report["state"], "Connected");
        } else {
            assert!(result.stdout.is_empty());
            let stderr = String::from_utf8_lossy(&result.stderr);
            assert!(!stderr.contains("database-must-not-be-initialized"));
            if state == "NeedsLogin" {
                assert!(stderr.contains("server netbird enroll --setup-key-file"));
            }
        }
    }
}

#[cfg(feature = "remote-access-netbird")]
#[tokio::test]
async fn remote_access_netbird_cli_check_rejects_listener_and_dns_mismatches() {
    let workspace = Workspace::new();
    std::fs::write(workspace.path.join("status.json"), include_bytes!(
        "../src/remote_access_netbird/fixtures/connected.json"
    )).unwrap();
    let agent = workspace.agent("cat status.json");
    for (listen, hostname) in [
        ("0.0.0.0:50051", "100.90.0.8"),
        ("100.90.0.9:50051", "100.90.0.8"),
        ("100.90.0.8:50051", "100.90.0.9"),
    ] {
        let result = output(workspace.command().args(["netbird", "status", "--check"])
            .env("ERP_NETBIRD_MANAGEMENT_URL", "https://vpn.example.com")
            .env("ERP_NETBIRD_EXECUTABLE", &agent)
            .env("GRPC_LISTEN_ADDRESS", listen)
            .env("ERP_NETBIRD_ADVERTISED_HOSTNAME", hostname)).await;
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
    }
}

#[cfg(feature = "remote-access-netbird")]
#[tokio::test]
async fn remote_access_netbird_cli_server_preflight_precedes_database_initialization() {
    let workspace = Workspace::new();
    let agent = workspace.agent("touch invoked\nexit 1");
    let result = output(workspace.command().arg("server")
        .env("ERP_NETBIRD_ENABLED", "true")
        .env("ERP_NETBIRD_EXECUTABLE", &agent)
        .env("ERP_NETBIRD_MANAGEMENT_URL", "https://vpn.example.com")
        .env("GRPC_LISTEN_ADDRESS", "0.0.0.0:50051")).await;
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("GRPC_LISTEN_ADDRESS must explicitly bind"));
    assert!(!workspace.path.join("invoked").exists());

    let result = output(workspace.command().arg("server")
        .env("ERP_NETBIRD_ENABLED", "true")
        .env("ERP_NETBIRD_EXECUTABLE", &agent)
        .env("ERP_NETBIRD_MANAGEMENT_URL", "https://api.netbird.io")
        .env("GRPC_LISTEN_ADDRESS", "100.90.0.8:50051")).await;
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("self-hosted HTTPS origin"));
    assert!(!workspace.path.join("invoked").exists());
}
