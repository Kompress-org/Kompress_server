use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use common::proto::kompress::einvoicing::LocalValidatorStatus as Health;
use jiff::Timestamp;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::Semaphore;

use super::report::{MAX_REPORT, Release, Report};
use crate::modules::xml::MAX_DOCUMENT_BYTES;

pub(super) const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
const TOTAL_TIMEOUT: Duration = Duration::from_secs(15);
pub(super) static SLOTS: Semaphore = Semaphore::const_new(2);

async fn run(path: &Path, xml: &str, release: Release) -> Result<Report, Health> {
    let mut child = Command::new(path)
        .env_clear()
        .current_dir(path.parent().ok_or(Health::NotExecutable)?)
        .arg(release.version())
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|error| match error.kind() {
            io::ErrorKind::PermissionDenied => Health::NotExecutable,
            _ => Health::Failed,
        })?;
    let mut stdin = child.stdin.take().ok_or(Health::Failed)?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or(Health::Failed)?
        .take(MAX_REPORT as u64 + 1);

    // Drain both pipes concurrently. A helper returning an oversized report
    // is killed without waiting on a blocked writer or parsing a prefix.
    let write = async move {
        let result = stdin.write_all(xml.as_bytes()).await;
        drop(stdin);
        result
    };
    let read = async move {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).await?;
        if bytes.len() > MAX_REPORT {
            return Err(io::Error::from(io::ErrorKind::InvalidData));
        }
        Ok(bytes)
    };
    let (_, bytes, exit) = tokio::try_join!(write, read, child.wait()).map_err(|error| {
        if error.kind() == io::ErrorKind::InvalidData {
            Health::InvalidReport
        } else {
            Health::Failed
        }
    })?;
    if !exit.success() {
        return Err(Health::Failed);
    }
    Report::from_output(&bytes, release)
}

pub(super) async fn attempt(
    path: &Path,
    xml: &str,
    release: Release,
    timeout: Duration,
) -> Result<Report, Health> {
    tokio::time::timeout(timeout, run(path, xml, release))
        .await
        .map_err(|_| Health::TimedOut)?
}

async fn first_report(
    xml: &str,
    paths: impl Iterator<Item = PathBuf>,
    attempt_timeout: Duration,
) -> Option<Report> {
    for path in paths.filter(|path| path.is_absolute()) {
        let release = Release::at(Timestamp::now())?;
        // A completed check is authoritative for local diagnostics, including
        // errors. Only a failed attempt can select another helper.
        if let Ok(report) = attempt(&path, xml, release, attempt_timeout).await {
            return Some(report);
        }
    }
    None
}

/// Absence means no usable report. The caller decides whether one is required.
pub(super) async fn validate(xml: &str, paths: Vec<PathBuf>) -> Option<Report> {
    if paths.is_empty() || xml.len() > MAX_DOCUMENT_BYTES {
        return None;
    }
    // At capacity, return immediately so the caller can ask the user to retry.
    let _slot = SLOTS.try_acquire().ok()?;
    let attempt = first_report(xml, paths.into_iter(), ATTEMPT_TIMEOUT);
    tokio::time::timeout(TOTAL_TIMEOUT, attempt)
        .await
        .ok()
        .flatten()
}

#[cfg(all(test, unix))]
pub(super) fn executable(dir: &Path, name: &str, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join(name);
    let source = format!("#!/bin/sh\nset -eu\n{body}\n");
    std::fs::write(&path, source).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn missing_helpers_never_yield_an_empty_success_report() {
        let empty = tempfile::tempdir().unwrap();
        let paths = [
            empty.path().join("missing-validator"),
            PathBuf::from("relative"),
        ];
        assert!(
            first_report("<Invoice/>", paths.into_iter(), ATTEMPT_TIMEOUT)
                .await
                .is_none()
        );
    }

    #[cfg(unix)]
    fn helper(dir: &Path, name: &str, body: &str) -> PathBuf {
        executable(
            dir,
            name,
            &format!("read -r xml\n[ \"$xml\" = '<Invoice/>' ] || exit 1\n{body}"),
        )
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn skips_unusable_helpers_and_stops_on_the_first_completed_report() {
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, body: &str| helper(dir.path(), name, body);
        let pass = r#"printf '{"version":"%s","issues":[]}' "$1""#;
        let stale = match Release::at(Timestamp::now()).unwrap() {
            Release::Bis3022 => r#"echo '{"version":"3.1.0","issues":[]}'"#,
            Release::Bis310 => r#"echo '{"version":"3.0.22","issues":[]}'"#,
        };
        let problems = [
            file("bad", "echo invalid"),
            file("positional", r#"printf '["%s",[]]' "$1""#),
            file(
                "positional-issue",
                r#"printf '{"version":"%s","issues":[["peppol","error","R","/","Finding"]]}' "$1""#,
            ),
            file(
                "duplicate",
                r#"printf '{"version":"%s","issues":[],"issues":[]}' "$1""#,
            ),
            file("exited", &format!("{pass}\nexit 1")),
            file("stale", stale),
            file("too-large", &format!("{pass}\nprintf '%524289s' x")),
        ];
        let clean = file("clean", pass);
        let unused = file("unused", ": > ran");
        let run =
            |paths: Vec<PathBuf>| first_report("<Invoice/>\n", paths.into_iter(), ATTEMPT_TIMEOUT);
        assert!(run(problems.to_vec()).await.is_none());
        let mut chain = problems.to_vec();
        chain.extend([clean.clone(), unused.clone()]);
        assert!(run(chain).await.unwrap().issues.is_empty());
        for severity in ["error", "warning"] {
            let body = r#"printf '{"version":"%s","issues":[{"layer":"peppol","severity":"SEVERITY","rule_id":"R","location":"/","message":"Finding"}]}' "$1""#;
            let finding = file(severity, &body.replace("SEVERITY", severity));
            let report = run(vec![finding, unused.clone(), clean.clone()])
                .await
                .unwrap();
            assert_eq!(report.issues[0].severity.as_str(), severity);
        }
        assert!(!dir.path().join("ran").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_timed_out_primary_leaves_a_budget_for_the_backup() {
        let dir = tempfile::tempdir().unwrap();
        let hang = helper(dir.path(), "hang", "while :; do :; done");
        let backup = helper(
            dir.path(),
            "backup",
            r#"printf '{"version":"%s","issues":[]}' "$1""#,
        );
        let paths = [hang, backup].into_iter();
        let report = first_report("<Invoice/>\n", paths, Duration::from_millis(250))
            .await
            .unwrap();
        assert!(report.issues.is_empty());
    }
}
