//! Local validation on the original UTF-8 bytes. The helper is installed
//! separately from the server and never receives credentials or file paths
//! from the caller.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use common::proto::kompress::einvoicing as api;
use jiff::{Timestamp, civil::date};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::Semaphore;
use tonic::{Code, Status};

use super::format::Severity;
use crate::digest::sha256_hex;
use crate::modules::xml::MAX_DOCUMENT_BYTES;

const MAX_REPORT: usize = 512 * 1024;
const TIMEOUT: Duration = Duration::from_secs(30);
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
    fn at(now: Timestamp) -> Result<Self, Status> {
        let local = now
            .in_tz("Europe/Bratislava")
            .map_err(crate::error::internal)?;
        Ok(if local.date() < date(2027, 2, 22) {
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
    let issues = Vec::<Diagnostic>::deserialize(input)?;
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
    pub(super) fn current(&self) -> Result<bool, Status> {
        Ok(self.version == Release::at(Timestamp::now())?)
    }

    pub(super) fn blocked(&self) -> bool {
        self.issues
            .iter()
            .any(|issue| issue.severity == Severity::Error)
    }

    pub(super) fn has_warnings(&self) -> bool {
        self.issues
            .iter()
            .any(|issue| issue.severity == Severity::Warning)
    }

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
    pub(super) fn seal(&self, xml_sha256: &str) -> Result<(Vec<u8>, String), Status> {
        let mut bytes = vec![1];
        serde_json::to_writer(&mut bytes, self).map_err(crate::error::internal)?;
        let digest = sha256_hex(&[xml_sha256.as_bytes(), &bytes].concat());
        Ok((bytes, digest))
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
                let report: Self = serde_json::from_slice(&bytes[1..]).map_err(|_| damaged())?;
                if report.blocked() {
                    return Err(damaged());
                }
                Ok(Some(report))
            }
            _ => Err(damaged()),
        }
    }

    #[cfg(test)]
    pub(super) fn passed() -> Self {
        Self {
            version: Release::at(Timestamp::now()).unwrap(),
            issues: Vec::new(),
        }
    }
}

fn unavailable() -> Status {
    crate::i18n::status(Code::Unavailable, "server-peppol-validator-unavailable")
}

fn configured_path(name: &str) -> Result<Option<PathBuf>, Status> {
    let path = std::env::var_os(name).map(PathBuf::from);
    if path.as_ref().is_some_and(|path| !path.is_absolute()) {
        return Err(unavailable());
    }
    Ok(path)
}

fn helper() -> Result<Command, Status> {
    let dir = if let Some(dir) = configured_path("KOMPRESS_PEPPOL_DIR")? {
        dir
    } else {
        let executable = std::env::current_exe().map_err(|_| unavailable())?;
        let installed = executable.parent().ok_or_else(unavailable)?.join("peppol");
        if cfg!(debug_assertions) && !installed.is_dir() {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("peppol")
        } else {
            installed
        }
    };
    let python = configured_path("KOMPRESS_PEPPOL_PYTHON")?.unwrap_or_else(|| {
        dir.join(if cfg!(windows) {
            ".venv/Scripts/python.exe"
        } else {
            ".venv/bin/python"
        })
    });
    let mut command = Command::new(python);
    command
        .env_clear()
        .current_dir(&dir)
        .arg("-I")
        .arg(dir.join("validate.py"))
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if let Some(rules) = configured_path("KOMPRESS_PEPPOL_RULES")? {
        command.env("KOMPRESS_PEPPOL_RULES", rules);
    }
    Ok(command)
}

async fn run(command: &mut Command, xml: &str, release: Release) -> Result<Report, Status> {
    let mut child = command
        .arg(release.version())
        .spawn()
        .map_err(|_| unavailable())?;
    let mut stdin = child.stdin.take().ok_or_else(unavailable)?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(unavailable)?
        .take(MAX_REPORT as u64 + 1);
    // Drain both pipes concurrently. A helper returning an oversized report
    // is killed without waiting on a blocked writer or parsing a prefix.
    let write = async move {
        stdin
            .write_all(xml.as_bytes())
            .await
            .map_err(|_| unavailable())?;
        drop(stdin);
        Ok(())
    };
    let read = async move {
        let mut bytes = Vec::new();
        stdout
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| unavailable())?;
        if bytes.len() > MAX_REPORT {
            return Err(unavailable());
        }
        Ok(bytes)
    };
    let wait = async { child.wait().await.map_err(|_| unavailable()) };
    let (_, bytes, exit) = tokio::try_join!(write, read, wait)?;
    if !exit.success() {
        return Err(unavailable());
    }
    let report: Report = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
    if report.version != release || !report.current()? {
        return Err(unavailable());
    }
    Ok(report)
}

pub(super) async fn validate(xml: &str) -> Result<Report, Status> {
    if xml.len() > MAX_DOCUMENT_BYTES {
        return Err(crate::i18n::status(
            Code::ResourceExhausted,
            "server-peppol-validation-size",
        ));
    }
    tokio::time::timeout(TIMEOUT, async {
        let _slot = SLOTS.acquire().await.map_err(|_| unavailable())?;
        run(&mut helper()?, xml, Release::at(Timestamp::now())?).await
    })
    .await
    .map_err(|_| unavailable())?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::format::Checked;
    use serde_json::json;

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
        let mut checked = Checked {
            issues: Vec::new(),
            due_date: None,
            official: Some(warning()),
        };
        assert!(checked.can_send());
        checked.official.as_mut().unwrap().issues[0].severity = Severity::Error;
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
            Report::issued(&xml, Some(&blocked), Some(&blocked_digest)),
        ] {
            assert_eq!(result.unwrap_err().code(), Code::DataLoss);
        }
        assert!(Report::issued(&xml, None, None).unwrap().is_none());
    }

    #[tokio::test]
    async fn missing_helper_never_yields_an_empty_success_report() {
        let empty = tempfile::tempdir().unwrap();
        let mut command = Command::new(empty.path().join("missing-validator"));
        let error = run(&mut command, "<Invoice/>", Release::Bis3022)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
    }
}
