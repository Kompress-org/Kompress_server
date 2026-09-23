use std::{os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};

use super::{command, error::Error, setup, status};

struct FakeAgent {
    directory: PathBuf,
    executable: PathBuf,
}

impl FakeAgent {
    fn new(script: &str) -> Self {
        let directory = std::env::temp_dir().join(format!("komp-netbird-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let executable = directory.join("netbird fake");
        let agent = Self { directory, executable };
        std::fs::write(&agent.executable, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(&agent.executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(agent.directory.join("connected.json"), include_bytes!("fixtures/connected.json")).unwrap();
        std::fs::write(agent.directory.join("needs_login.json"), include_bytes!("fixtures/needs_login.json")).unwrap();
        agent
    }

    fn config(&self) -> super::config::Config {
        let mut config = status::tests::config();
        config.executable = self.executable.clone();
        config
    }

    fn key(&self, contents: &[u8]) -> PathBuf {
        let path = self.directory.join("setup key");
        std::fs::write(&path, contents).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        path
    }

    fn enrollment_states(states: &[serde_json::Value]) -> Self {
        assert!(!states.is_empty());
        let agent = Self::new(r#"
directory=$(dirname "$0")
printf '%s\n' "$1" >> "$directory/commands"
case "$1" in
    up) touch "$directory/enrolled" ;;
    status)
        if ! test -f "$directory/enrolled"; then
            cat "$directory/needs_login.json"
            exit 0
        fi
        index=0
        if test -f "$directory/index"; then index=$(cat "$directory/index"); fi
        if test -f "$directory/post-$index.json"; then
            cat "$directory/post-$index.json"
        else
            cat "$directory/last.json"
        fi
        echo $((index + 1)) > "$directory/index" ;;
    *) exit 9 ;;
esac
"#);
        for (index, state) in states.iter().enumerate() {
            std::fs::write(agent.directory.join(format!("post-{index}.json")), state.to_string()).unwrap();
        }
        std::fs::write(agent.directory.join("last.json"), states.last().unwrap().to_string()).unwrap();
        agent
    }
}

fn connected_fixture() -> serde_json::Value {
    serde_json::from_str(include_str!("fixtures/connected.json")).unwrap()
}

impl Drop for FakeAgent {
    fn drop(&mut self) {
        if self.directory.parent() == Some(std::env::temp_dir().as_path())
            && self.directory.file_name().is_some_and(|name| name.to_string_lossy().starts_with("komp-netbird-test-"))
        {
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }
}

#[tokio::test]
async fn cli_is_invoked_without_a_shell_and_status_is_parsed() {
    let agent = FakeAgent::new(r#"
case "$1" in
    status) test "$2" = --json || exit 2; cat "$(dirname "$0")/connected.json" ;;
    *) exit 3 ;;
esac
"#);
    let status = status::read(&agent.config()).await.unwrap();
    assert!(status.require_connected().is_ok());
    let args = ["$(touch should-not-exist)".into()];
    assert!(matches!(command::run(&agent.config(), &args, Duration::from_secs(2)).await, Err(Error::CommandFailed)));
}

#[tokio::test]
async fn failed_cli_output_is_redacted_and_missing_executable_is_identified() {
    let agent = FakeAgent::new("echo 'permission denied secret-key-123' >&2\nexit 1");
    let error = status::read(&agent.config()).await.unwrap_err();
    assert!(matches!(error, Error::PermissionDenied));
    assert!(!error.to_string().contains("secret-key-123"));
    let mut config = agent.config();
    config.executable = agent.directory.join("absent");
    assert!(matches!(status::read(&config).await, Err(Error::NotInstalled)));
}

#[tokio::test]
async fn unavailable_daemon_and_invalid_json_are_identified() {
    let agent = FakeAgent::new("echo 'failed to connect to daemon: private-detail' >&2\nexit 1");
    assert!(matches!(status::read(&agent.config()).await, Err(Error::ServiceUnavailable)));
    std::fs::write(&agent.executable, "#!/bin/sh\nprintf '%s' 'secret non-json output'\n").unwrap();
    let error = status::read(&agent.config()).await.unwrap_err();
    assert!(matches!(error, Error::UnsupportedStatus));
    assert!(!error.to_string().contains("secret"));
}

#[tokio::test]
async fn timeout_terminates_the_cli_process() {
    let agent = FakeAgent::new("echo $$ > \"$(dirname \"$0\")/pid\"\nexec sleep 30");
    let error = command::run(&agent.config(), &[], Duration::from_secs(1)).await.unwrap_err();
    assert!(matches!(error, Error::Timeout));
    #[cfg(target_os = "linux")]
    {
        let pid = std::fs::read_to_string(agent.directory.join("pid")).unwrap();
        assert!(!std::path::Path::new("/proc").join(pid.trim()).exists());
    }
}

#[tokio::test]
async fn excessive_cli_output_is_bounded() {
    let agent = FakeAgent::new("exec head -c 1048577 /dev/zero");
    assert!(matches!(command::run(&agent.config(), &[], Duration::from_secs(2)).await, Err(Error::OutputLimit)));
}

#[tokio::test]
async fn enrollment_passes_only_a_file_path_and_checks_final_status() {
    let agent = FakeAgent::new(r#"
directory=$(dirname "$0")
case "$1" in
    status)
        if test -f "$directory/enrolled"; then
            cat "$directory/connected.json"
        else
            cat "$directory/needs_login.json"
        fi ;;
    up)
        test "$#" = 6 || exit 2
        test "$2" = --management-url || exit 2
        test "$3" = https://vpn.example.com/ || exit 2
        test "$4" = --setup-key-file || exit 2
        test "$5" = "$directory/key with spaces" || exit 2
        test "$6" = --no-browser || exit 2
        test "$(cat "$5")" = secret-key-123 || exit 2
        touch "$directory/enrolled" ;;
    *) exit 3 ;;
esac
"#);
    // Fresh installs can report the cloud URL even though no network has been joined.
    let fresh = include_str!("fixtures/needs_login.json")
        .replacen("\"url\": \"\"", "\"url\": \"https://api.netbird.io:443\"", 1);
    std::fs::write(agent.directory.join("needs_login.json"), fresh).unwrap();
    let key = agent.directory.join("key with spaces");
    std::fs::write(&key, "secret-key-123").unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(matches!(setup::enroll(&agent.config(), &key).await, Err(Error::SetupKeyFile)));
    assert!(!agent.directory.join("enrolled").exists());
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    let status = setup::enroll(&agent.config(), &key).await.unwrap();
    assert!(status.require_connected().is_ok());
}

#[tokio::test]
async fn enrollment_refuses_to_replace_an_existing_network() {
    let agent = FakeAgent::new(r#"
if test "$1" = up; then touch "$(dirname "$0")/unexpected-up"; exit 0; fi
cat "$(dirname "$0")/connected.json"
"#);
    let mut config = agent.config();
    config.management_url = super::config::management_url("https://other.example.com").unwrap();
    let key = agent.directory.join("key");
    std::fs::write(&key, "secret").unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(setup::enroll(&config, &key).await, Err(Error::ManagementMismatch)));
    assert!(!agent.directory.join("unexpected-up").exists());
}

#[tokio::test]
async fn enrollment_deadline_reaps_a_stalled_status_process() {
    let agent = FakeAgent::new(r#"
directory=$(dirname "$0")
if test "$1" = up; then touch "$directory/enrolled"; exit 0; fi
if test -f "$directory/enrolled"; then
    echo $$ > "$directory/pid"
    exec sleep 30
fi
cat "$directory/needs_login.json"
"#);
    let mut config = agent.config();
    config.setup_timeout = Duration::from_secs(1);
    let key = agent.directory.join("key");
    std::fs::write(&key, "secret").unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(setup::enroll(&config, &key).await, Err(Error::Timeout)));
    #[cfg(target_os = "linux")]
    {
        let pid = std::fs::read_to_string(agent.directory.join("pid")).unwrap();
        assert!(!std::path::Path::new("/proc").join(pid.trim()).exists());
    }
}

#[tokio::test]
async fn enrollment_waits_for_both_services_and_invokes_up_only_once() {
    let connected = connected_fixture();
    let mut idle = connected.clone();
    idle["daemonStatus"] = "Idle".into();
    let mut connecting = connected.clone();
    connecting["daemonStatus"] = "Connecting".into();
    let mut no_signal = connected.clone();
    no_signal["signal"]["connected"] = false.into();
    let mut no_management = connected.clone();
    no_management["management"]["connected"] = false.into();
    let agent = FakeAgent::enrollment_states(&[idle, connecting, no_signal, no_management, connected]);
    let mut config = agent.config();
    config.setup_timeout = Duration::from_secs(5);
    let result = setup::enroll(&config, &agent.key(b"test-key")).await.unwrap();
    result.require_connected().unwrap();
    let commands = std::fs::read_to_string(agent.directory.join("commands")).unwrap();
    assert_eq!(commands.lines().filter(|command| *command == "up").count(), 1);
    assert_eq!(commands.lines().filter(|command| *command == "status").count(), 6);
    assert!(commands.lines().all(|command| command == "up" || command == "status"));
}

#[tokio::test]
async fn enrollment_does_not_report_success_for_terminal_auth_failures() {
    for state in ["NeedsLogin", "LoginFailed", "SessionExpired"] {
        let mut failure = connected_fixture();
        failure["daemonStatus"] = state.into();
        let agent = FakeAgent::enrollment_states(&[failure]);
        let error = setup::enroll(&agent.config(), &agent.key(b"test-key")).await.unwrap_err();
        assert!(matches!(error, Error::NeedsEnrollment), "{state}: {error}");
        assert_eq!(std::fs::read_to_string(agent.directory.join("index")).unwrap().trim(), "1");
    }
}

#[tokio::test]
async fn enrollment_rechecks_the_management_endpoint_after_up() {
    let mut wrong_network = connected_fixture();
    wrong_network["management"]["url"] = "https://unexpected.example.com".into();
    let agent = FakeAgent::enrollment_states(&[wrong_network]);
    assert!(matches!(setup::enroll(&agent.config(), &agent.key(b"test-key")).await, Err(Error::ManagementMismatch)));
}

#[tokio::test]
async fn enrollment_stops_when_successful_up_never_becomes_ready() {
    let mut connecting = connected_fixture();
    connecting["daemonStatus"] = "Connecting".into();
    let agent = FakeAgent::enrollment_states(&[connecting]);
    let mut config = agent.config();
    config.setup_timeout = Duration::from_secs(1);
    let result = tokio::time::timeout(Duration::from_secs(5), setup::enroll(&config, &agent.key(b"test-key"))).await.unwrap();
    assert!(matches!(result, Err(Error::Disconnected) | Err(Error::Timeout)));
}

#[tokio::test]
async fn invalid_key_files_are_rejected_before_invoking_the_agent() {
    let agent = FakeAgent::new("touch \"$(dirname \"$0\")/invoked\"\nexit 1");
    for bytes in [Vec::new(), b" \n\t".to_vec(), vec![0xff], vec![b'x'; 16 * 1024 + 1]] {
        let path = agent.key(&bytes);
        assert!(matches!(setup::enroll(&agent.config(), &path).await, Err(Error::SetupKeyFile)));
    }
    for path in [agent.directory.clone(), agent.directory.join("missing")] {
        assert!(matches!(setup::enroll(&agent.config(), &path).await, Err(Error::SetupKeyFile)));
    }
    assert!(!agent.directory.join("invoked").exists());
}

#[tokio::test]
async fn rejected_up_does_not_poll_or_leak_command_output() {
    let agent = FakeAgent::new(r#"
directory=$(dirname "$0")
echo "$1" >> "$directory/commands"
if test "$1" = status; then cat "$directory/needs_login.json"; exit 0; fi
echo 'registration rejected secret-key-123'
echo 'registration rejected secret-key-123' >&2
exit 1
"#);
    let error = setup::enroll(&agent.config(), &agent.key(b"test-key")).await.unwrap_err();
    assert!(matches!(error, Error::CommandFailed));
    assert!(!format!("{error:?} {error}").contains("secret-key-123"));
    assert_eq!(std::fs::read_to_string(agent.directory.join("commands")).unwrap(), "status\nup\n");
}

#[tokio::test]
async fn stderr_is_bounded_and_both_streams_are_drained_concurrently() {
    let oversized = FakeAgent::new("exec head -c 1048577 /dev/zero >&2");
    assert!(matches!(command::run(&oversized.config(), &[], Duration::from_secs(2)).await, Err(Error::OutputLimit)));
    let dual = FakeAgent::new("head -c 131072 /dev/zero >&2\nexec head -c 131072 /dev/zero");
    let bytes = command::run(&dual.config(), &[], Duration::from_secs(2)).await.unwrap();
    assert_eq!(bytes.len(), 131072);
}

#[tokio::test]
async fn argument_metacharacters_are_passed_literally() {
    let agent = FakeAgent::new("printf '%s' \"$1\"");
    let literal = "$(printf injected); `printf injected` 'quoted' & spaces";
    let output = command::run(&agent.config(), &[literal.into()], Duration::from_secs(2)).await.unwrap();
    assert_eq!(output, literal.as_bytes());
}

#[tokio::test]
async fn startup_waits_for_connection_without_enrolling() {
    let mut connecting = connected_fixture();
    connecting["daemonStatus"] = "Connecting".into();
    let agent = FakeAgent::enrollment_states(&[connecting, connected_fixture()]);
    std::fs::write(agent.directory.join("enrolled"), "").unwrap();
    super::wait_for_ready(&agent.config(), "100.90.0.8:50051".parse().unwrap()).await.unwrap();
    assert_eq!(std::fs::read_to_string(agent.directory.join("commands")).unwrap(), "status\nstatus\n");
}

#[tokio::test]
async fn startup_retries_an_unavailable_daemon() {
    let agent = FakeAgent::new(r#"
directory=$(dirname "$0")
if ! test -f "$directory/attempted"; then
    touch "$directory/attempted"
    echo 'failed to connect to daemon' >&2
    exit 1
fi
cat "$directory/connected.json"
"#);
    super::wait_for_ready(&agent.config(), "100.90.0.8:50051".parse().unwrap()).await.unwrap();
}

#[tokio::test]
async fn startup_rejects_terminal_failures_without_retrying() {
    for (field, value, expected) in [
        ("daemonStatus", "NeedsLogin", Error::NeedsEnrollment),
        ("daemonStatus", "LoginFailed", Error::NeedsEnrollment),
        ("daemonStatus", "SessionExpired", Error::NeedsEnrollment),
        ("daemonStatus", "FutureState", Error::UnsupportedStatus),
        ("management", "https://other.example.com", Error::ManagementMismatch),
    ] {
        let mut fixture = connected_fixture();
        if field == "management" {
            fixture[field]["url"] = value.into();
        } else {
            fixture[field] = value.into();
        }
        let agent = FakeAgent::enrollment_states(&[fixture]);
        std::fs::write(agent.directory.join("enrolled"), "").unwrap();
        let error = super::wait_for_ready(&agent.config(), "100.90.0.8:50051".parse().unwrap()).await.unwrap_err();
        assert_eq!(error, expected);
        assert_eq!(std::fs::read_to_string(agent.directory.join("commands")).unwrap(), "status\n");
    }
}

#[tokio::test]
async fn startup_deadline_bounds_retries_and_reaps_stalled_commands() {
    let agent = FakeAgent::new(r#"
echo $$ > "$(dirname "$0")/pid"
exec sleep 30
"#);
    let mut config = agent.config();
    config.startup_timeout = Duration::from_secs(1);
    let result = tokio::time::timeout(Duration::from_secs(2),
        super::wait_for_ready(&config, "100.90.0.8:50051".parse().unwrap())).await.unwrap();
    assert_eq!(result.unwrap_err(), Error::StartupTimeout);
    #[cfg(target_os = "linux")]
    {
        let pid = std::fs::read_to_string(agent.directory.join("pid")).unwrap();
        assert!(!std::path::Path::new("/proc").join(pid.trim()).exists());
    }
}

#[tokio::test]
async fn startup_rejects_listener_and_hostname_mismatches() {
    let agent = FakeAgent::new("cat \"$(dirname \"$0\")/connected.json\"");
    assert_eq!(super::wait_for_ready(&agent.config(), "100.90.0.9:50051".parse().unwrap()).await.unwrap_err(), Error::ListenerMismatch);
    let mut config = agent.config();
    config.advertised_hostname = Some("100.90.0.9".into());
    assert_eq!(super::wait_for_ready(&config, "100.90.0.8:50051".parse().unwrap()).await.unwrap_err(), Error::HostnameMismatch);
}

#[tokio::test]
async fn monitor_observes_failure_and_recovery_without_changing_the_agent() {
    let mut disconnected = connected_fixture();
    disconnected["signal"]["connected"] = false.into();
    let agent = FakeAgent::enrollment_states(&[disconnected, connected_fixture()]);
    std::fs::write(agent.directory.join("enrolled"), "").unwrap();
    let mut health = super::Health::default();
    let listen = "100.90.0.8:50051".parse().unwrap();
    health.update(super::check_connection(&agent.config(), listen).await);
    assert_eq!(health.error, Some(Error::Disconnected));
    health.update(super::check_connection(&agent.config(), listen).await);
    assert_eq!(health.error, None);
    assert_eq!(std::fs::read_to_string(agent.directory.join("commands")).unwrap(), "status\nstatus\n");
}

#[tokio::test]
async fn dropping_monitor_cancels_background_polling() {
    let agent = FakeAgent::new("exit 1");
    let monitor = super::spawn_monitor(agent.config(), "100.90.0.8:50051".parse().unwrap());
    let task = monitor.0.abort_handle();
    drop(monitor);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
}

#[tokio::test]
async fn startup_deadline_bounds_persistent_connecting_state() {
    let mut connecting = connected_fixture();
    connecting["daemonStatus"] = "Connecting".into();
    let agent = FakeAgent::enrollment_states(&[connecting]);
    std::fs::write(agent.directory.join("enrolled"), "").unwrap();
    let mut config = agent.config();
    config.startup_timeout = Duration::from_secs(1);
    let result = tokio::time::timeout(Duration::from_secs(3),
        super::wait_for_ready(&config, "100.90.0.8:50051".parse().unwrap())).await.unwrap();
    assert_eq!(result.unwrap_err(), Error::StartupTimeout);
    let commands = std::fs::read_to_string(agent.directory.join("commands")).unwrap();
    assert!(commands.lines().count() > 1);
    assert!(commands.lines().all(|command| command == "status"));
}

#[tokio::test]
async fn monitor_polls_the_agent_without_enrollment() {
    let agent = FakeAgent::new(r#"
directory=$(dirname "$0")
echo "$1" >> "$directory/commands"
cat "$directory/connected.json"
"#);
    let mut config = agent.config();
    config.monitor_interval = Duration::from_millis(10);
    let monitor = super::spawn_monitor(config, "100.90.0.8:50051".parse().unwrap());
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let commands = std::fs::read_to_string(agent.directory.join("commands")).unwrap_or_default();
            if commands.lines().count() >= 2 {
                assert!(commands.lines().all(|command| command == "status"));
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    drop(monitor);
}

#[tokio::test]
async fn startup_retries_a_status_command_timeout_within_its_deadline() {
    let agent = FakeAgent::new(r#"
directory=$(dirname "$0")
if ! test -f "$directory/attempted"; then
    touch "$directory/attempted"
    exec sleep 30
fi
cat "$directory/connected.json"
"#);
    let mut config = agent.config();
    config.status_timeout = Duration::from_millis(200);
    config.startup_timeout = Duration::from_secs(3);
    super::wait_for_ready(&config, "100.90.0.8:50051".parse().unwrap()).await.unwrap();
}
