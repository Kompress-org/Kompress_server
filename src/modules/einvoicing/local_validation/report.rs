use common::proto::kompress::einvoicing::{self as api, LocalValidatorStatus as Health};
use jiff::{Timestamp, civil::date};
use serde::{Deserialize, Deserializer, Serialize};
use tonic::Status;

use super::super::JsonObject;
use super::super::format::Severity;
use crate::digest::sha256_hex;

pub(super) const MAX_REPORT: usize = 512 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::modules::einvoicing) enum Release {
    #[serde(rename = "3.0.22")]
    Bis3022,
    #[serde(rename = "3.1.0")]
    Bis310,
}

impl Release {
    pub(super) fn version(self) -> &'static str {
        match self {
            Self::Bis3022 => "3.0.22",
            Self::Bis310 => "3.1.0",
        }
    }

    pub(super) fn current() -> Result<Self, Status> {
        Self::at(Timestamp::now()).ok_or_else(|| crate::error::internal("Missing Bratislava time zone"))
    }

    // Use the effective date in Slovakia, independent of user preferences
    // and invoice dates. The new rules are mandatory from 22 February 2027.
    pub(super) fn at(now: Timestamp) -> Option<Self> {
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
pub(super) enum Layer {
    Xsd,
    En16931,
    Peppol,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Diagnostic {
    pub(super) layer: Layer,
    pub(super) severity: Severity,
    pub(super) rule_id: String,
    location: String,
    message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::modules::einvoicing) struct Report<V = Release> {
    version: V,
    #[serde(deserialize_with = "read_issues")]
    pub(super) issues: Vec<Diagnostic>,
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
    pub(in crate::modules::einvoicing) fn has_errors(&self) -> bool {
        self.issues.iter().any(|issue| issue.severity == Severity::Error)
    }

    #[cfg(test)]
    pub(in crate::modules::einvoicing) fn fixture(severity: Option<Severity>) -> Self {
        Self {
            version: Release::current().unwrap(),
            issues: severity.into_iter().map(|severity| Diagnostic {
                layer: Layer::Peppol,
                severity,
                rule_id: "TEST-001".into(),
                location: "/Invoice".into(),
                message: "Local finding".into(),
            }).collect(),
        }
    }

    pub(in crate::modules::einvoicing) fn is_current(&self, now: Timestamp) -> bool {
        Some(self.version) == Release::at(now)
    }

    pub(super) fn from_output(bytes: &[u8], release: Release) -> Result<Self, Health> {
        let JsonObject(report) = serde_json::from_slice::<JsonObject<Report<String>>>(bytes)
            .map_err(|_| Health::InvalidReport)?;
        if report.version != release.version() || Some(release) != Release::at(Timestamp::now()) {
            return Err(Health::WrongVersion);
        }
        Ok(Report { version: release, issues: report.issues })
    }

    pub(in crate::modules::einvoicing) fn to_proto(&self) -> api::OfficialValidation {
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
    pub(in crate::modules::einvoicing) fn seal(&self, xml_sha256: &str) -> Option<(Vec<u8>, String)> {
        let mut bytes = vec![1];
        serde_json::to_writer(&mut bytes, self).ok()?;
        if bytes.len() > MAX_REPORT + 1 {
            return None;
        }
        let digest = sha256_hex(&[xml_sha256.as_bytes(), &bytes].concat());
        Some((bytes, digest))
    }

    pub(in crate::modules::einvoicing) fn issued(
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
        let report = Report { version: Release::Bis3022, issues: Vec::new() };
        assert!(report.is_current(before));
        assert!(!report.is_current(after));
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
    fn peppol_checks_require_a_current_report_without_errors() {
        let review = |required, report| {
            let mut checked = Checked {
                issues: Vec::new(),
                due_date: None,
                requires_provider: true,
                official: None,
            };
            checked.apply_local_report(required, report);
            checked
        };
        assert!(review(true, Some(Report::fixture(None))).can_send());
        let mut warned = review(true, Some(Report::fixture(Some(Severity::Warning))));
        assert!(warned.can_send());
        warned.issues.push(Issue {
            severity: Severity::Error,
            path: "Invoice".into(),
            message: "Invalid total".into(),
        });
        assert!(!warned.can_send());
        let errors = review(true, Some(Report::fixture(Some(Severity::Error))));
        assert!(!errors.can_send());
        assert!(errors.official.unwrap().has_errors());
        let mut stale = Report::fixture(None);
        stale.version = match stale.version {
            Release::Bis3022 => Release::Bis310,
            Release::Bis310 => Release::Bis3022,
        };
        assert!(!review(true, Some(stale)).can_send());
        assert!(!review(true, None).can_send());
        assert!(review(false, None).can_send());
        assert!(review(false, Some(Report::fixture(Some(Severity::Error)))).can_send());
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
}
