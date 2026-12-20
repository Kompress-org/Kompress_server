//! Local validation on the original UTF-8 bytes. The helper is installed
//! separately from the server and never receives credentials or file paths
//! from the caller.

use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use common::proto::kompress::einvoicing as api;
use jiff::{Timestamp, civil::date};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::Semaphore;
use tonic::Status;

use super::JsonObject;
use super::format::Severity;
use crate::digest::sha256_hex;
use crate::modules::xml::MAX_DOCUMENT_BYTES;

const MAX_REPORT: usize = 512 * 1024;
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
const TOTAL_TIMEOUT: Duration = Duration::from_secs(15);
static SLOTS: Semaphore = Semaphore::const_new(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Release {
    #[serde(rename = "3.0.22")]
    Bis3022,
    #[serde(rename = "3.1.0")]
    Bis310,
}

impl Release {
    fn version(self) -> &'static str {
        match self {
            Self::Bis3022 => "3.0.22",
            Self::Bis310 => "3.1.0",
        }
    }

    // Use the effective date in Slovakia, independent of user preferences
    // and invoice dates. The new rules are mandatory from 22 February 2027.
    fn at(now: Timestamp) -> Option<Self> {
        let local = now.in_tz("Europe/Bratislava").ok()?;
        Some(if local.date() < date(2027, 2, 22) {
            Self::Bis3022
        } else {
            Self::Bis310
        })
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Layer {
    Xsd,
    En16931,
    Peppol,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Diagnostic {
    layer: Layer,
    severity: Severity,
    rule_id: String,
    location: String,
    message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Report {
    version: Release,
    #[serde(deserialize_with = "read_issues")]
    issues: Vec<Diagnostic>,
}

fn read_issues<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<Diagnostic>, D::Error> {
    let issues = Vec::<JsonObject<Diagnostic>>::deserialize(input)?
        .into_iter().map(|issue| issue.0).collect::<Vec<_>>();
    let valid = |text: &str, max| !text.contains('\0') && text.chars().count() <= max;
    if issues.len() > 100
        || issues.iter().any(|issue| {
            issue.rule_id.trim().is_empty()
                || issue.message.trim().is_empty()
                || !valid(&issue.rule_id, 128)
                || !valid(&issue.location, 512)
                || !valid(&issue.message, 512)
        })
    {
        return Err(serde::de::Error::custom("invalid official diagnostic"));
    }
    Ok(issues)
}

impl Report {
    pub(super) fn to_proto(&self) -> api::OfficialValidation {
        api::OfficialValidation {
            version: self.version.version().into(),
            issues: self
                .issues
                .iter()
                .map(|issue| api::OfficialIssue {
                    layer: match issue.layer {
                        Layer::Xsd => api::OfficialLayer::Xsd,
                        Layer::En16931 => api::OfficialLayer::En16931,
                        Layer::Peppol => api::OfficialLayer::Peppol,
                    }
                    .into(),
                    severity: issue.severity.to_proto().into(),
                    rule_id: issue.rule_id.clone(),
                    location: issue.location.clone(),
                    message: issue.message.clone(),
                })
                .collect(),
        }
    }

    // Issued evidence has its own format version. Bind the exact stored
    // bytes to the XML digest without changing the invoice identity.
    pub(super) fn seal(&self, xml_sha256: &str) -> Option<(Vec<u8>, String)> {
        let mut bytes = vec![1];
        serde_json::to_writer(&mut bytes, self).ok()?;
        if bytes.len() > MAX_REPORT + 1 {
            return None;
        }
        let digest = sha256_hex(&[xml_sha256.as_bytes(), &bytes].concat());
        Some((bytes, digest))
    }

    pub(super) fn issued(
        xml_sha256: &str,
        bytes: Option<&[u8]>,
        digest: Option<&str>,
    ) -> Result<Option<Self>, Status> {
        let damaged = || crate::error::data_loss("Invalid issued invoice validation evidence");
        match (bytes, digest) {
            (None, None) => Ok(None),
            (Some(bytes), Some(expected))
                if bytes.first() == Some(&1)
                    && bytes.len() <= MAX_REPORT + 1
                    && sha256_hex(&[xml_sha256.as_bytes(), bytes].concat()) == expected =>
            {
                let JsonObject(report) = serde_json::from_slice(&bytes[1..]).map_err(|_| damaged())?;
                Ok(Some(report))
            }
            _ => Err(damaged()),
        }
    }
}

async fn run(path: &Path, xml: &str, release: Release) -> Option<Report> {
    let mut child = Command::new(path)
        .env_clear()
        .current_dir(path.parent()?)
        .arg(release.version())
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut stdin = child.stdin.take()?;
    let mut stdout = child.stdout.take()?.take(MAX_REPORT as u64 + 1);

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
    let (_, bytes, exit) = tokio::try_join!(write, read, child.wait()).ok()?;
    if !exit.success() {
        return None;
    }
    let JsonObject(report) = serde_json::from_slice::<JsonObject<Report>>(&bytes).ok()?;
    (report.version == release && report.version == Release::at(Timestamp::now())?).then_some(report)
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
        if let Ok(Some(report)) = tokio::time::timeout(attempt_timeout, run(&path, xml, release)).await {
            return Some(report);
        }
    }
    None
}

/// Optional diagnostics. Absence means there was no usable local check.
pub(super) async fn validate(xml: &str) -> Option<Report> {
    if xml.len() > MAX_DOCUMENT_BYTES {
        return None;
    }
    let paths = std::env::var_os("KOMPRESS_PEPPOL_VALIDATORS")?;
    // Advisory checks never queue behind other invoices.
    let _slot = SLOTS.try_acquire().ok()?;
    let attempt = first_report(xml, std::env::split_paths(&paths), ATTEMPT_TIMEOUT);
    tokio::time::timeout(TOTAL_TIMEOUT, attempt)
        .await
        .ok()
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::format::{Checked, Issue};
    use serde_json::json;
    use tonic::Code;

    #[test]
    fn release_changes_only_at_bratislava_midnight() {
        let before = "2027-02-21T22:59:59Z".parse().unwrap();
        let after = "2027-02-21T23:00:00Z".parse().unwrap();
        assert_eq!(Release::at(before).unwrap(), Release::Bis3022);
        assert_eq!(Release::at(after).unwrap(), Release::Bis310);
    }

    fn warning() -> Report {
        serde_json::from_value(json!({
            "version": "3.1.0", "issues": [{
                "layer": "peppol", "severity": "warning", "rule_id": "SK-R-004",
                "location": "/Invoice/AccountingSupplierParty", "message": "Missing postal zone"
            }]
        }))
        .unwrap()
    }

    #[test]
    fn a_review_cannot_silently_drop_or_reclassify_an_official_error() {
        let raw = serde_json::to_value(warning()).unwrap();
        let mut invalid = raw.clone();
        for (field, value) in [
            ("layer", "tax"),
            ("severity", "advice"),
            ("rule_id", ""),
            ("message", "  "),
        ] {
            invalid["issues"][0][field] = json!(value);
            assert!(serde_json::from_value::<Report>(invalid).is_err());
            invalid = raw.clone();
        }
        for incomplete in [
            json!({"version": "3.1.0"}),
            json!({"version": "latest", "issues": []}),
            json!({"version": "3.1.0", "issues": [], "errors": 2}),
            json!({"version": "3.1.0", "issues": vec![raw["issues"][0].clone(); 101]}),
        ] {
            assert!(serde_json::from_value::<Report>(incomplete).is_err());
        }
    }

    #[test]
    fn only_mandatory_checks_control_send_eligibility() {
        let mut checked = Checked {
            issues: Vec::new(),
            due_date: None,
            requires_provider: true,
            official: Some(warning()),
        };
        assert!(checked.can_send());
        checked.official.as_mut().unwrap().issues[0].severity = Severity::Error;
        assert!(checked.can_send());
        checked.issues.push(Issue {
            severity: Severity::Error,
            path: "Invoice".into(),
            message: "Invalid total".into(),
        });
        assert!(!checked.can_send());
        checked.official = None;
        assert!(!checked.can_send());
    }

    #[test]
    fn issued_report_is_bound_to_release_diagnostics_and_exact_xml() {
        let xml = sha256_hex(b"<Invoice/>");
        let report = warning();
        let (bytes, digest) = report.seal(&xml).unwrap();
        let saved = Report::issued(&xml, Some(&bytes), Some(&digest))
            .unwrap()
            .unwrap();
        assert_eq!(saved.to_proto(), report.to_proto());
        assert_eq!(
            saved.to_proto().issues[0].layer(),
            api::OfficialLayer::Peppol
        );
        assert_eq!(
            saved.to_proto().issues[0].severity(),
            api::Severity::Warning
        );
        let mut changed = report.clone();
        changed.version = Release::Bis3022;
        assert_ne!(changed.seal(&xml).unwrap().1, digest);
        let mut changed = report;
        changed.issues[0].severity = Severity::Error;
        let (blocked, blocked_digest) = changed.seal(&xml).unwrap();
        for result in [
            Report::issued(&xml, Some(&bytes), None),
            Report::issued(&xml, None, Some(&digest)),
            Report::issued(&sha256_hex(b"<Invoice />"), Some(&bytes), Some(&digest)),
            Report::issued(&xml, Some(&blocked), Some(&digest)),
        ] {
            assert_eq!(result.unwrap_err().code(), Code::DataLoss);
        }
        let saved = Report::issued(&xml, Some(&blocked), Some(&blocked_digest)).unwrap().unwrap();
        assert_eq!(saved.to_proto().issues[0].severity(), api::Severity::Error);
        assert!(Report::issued(&xml, None, None).unwrap().is_none());
    }

    #[tokio::test]
    async fn missing_helpers_never_yield_an_empty_success_report() {
        let empty = tempfile::tempdir().unwrap();
        let paths = [empty.path().join("missing-validator"), PathBuf::from("relative")];
        assert!(first_report("<Invoice/>", paths.into_iter(), ATTEMPT_TIMEOUT).await.is_none());
    }

    #[cfg(unix)]
    fn helper(dir: &Path, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(name);
        let source = format!("#!/bin/sh\nset -eu\nread -r xml\n[ \"$xml\" = '<Invoice/>' ] || exit 1\n{body}\n");
        std::fs::write(&path, source).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        path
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
            file("positional-issue", r#"printf '{"version":"%s","issues":[["peppol","error","R","/","Finding"]]}' "$1""#),
            file("duplicate", r#"printf '{"version":"%s","issues":[],"issues":[]}' "$1""#),
            file("exited", &format!("{pass}\nexit 1")),
            file("stale", stale),
            file("too-large", &format!("{pass}\nprintf '%524289s' x")),
        ];
        let clean = file("clean", pass);
        let unused = file("unused", ": > ran");
        let run = |paths: Vec<PathBuf>| first_report("<Invoice/>\n", paths.into_iter(), ATTEMPT_TIMEOUT);
        assert!(run(problems.to_vec()).await.is_none());
        let mut chain = problems.to_vec();
        chain.extend([clean.clone(), unused.clone()]);
        assert!(run(chain).await.unwrap().issues.is_empty());
        for severity in ["error", "warning"] {
            let body = r#"printf '{"version":"%s","issues":[{"layer":"peppol","severity":"SEVERITY","rule_id":"R","location":"/","message":"Finding"}]}' "$1""#;
            let finding = file(severity, &body.replace("SEVERITY", severity));
            let report = run(vec![finding, unused.clone(), clean.clone()]).await.unwrap();
            assert_eq!(report.issues[0].severity.as_str(), severity);
        }
        assert!(!dir.path().join("ran").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_timed_out_primary_leaves_a_budget_for_the_backup() {
        let dir = tempfile::tempdir().unwrap();
        let hang = helper(dir.path(), "hang", "while :; do :; done");
        let backup = helper(dir.path(), "backup", r#"printf '{"version":"%s","issues":[]}' "$1""#);
        let paths = [hang, backup].into_iter();
        let report = first_report("<Invoice/>\n", paths, Duration::from_millis(250)).await.unwrap();
        assert!(report.issues.is_empty());
    }
}
