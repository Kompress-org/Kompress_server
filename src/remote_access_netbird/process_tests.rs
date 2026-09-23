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
