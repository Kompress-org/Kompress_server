//! Document root identity and invoice review findings.

use common::proto::kompress::einvoicing as api;
use tonic::Status;

use super::invalid_format;
use crate::modules::xml::XmlElement;
use crate::modules::xml::path::{Name, Namespaces};

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Severity {
    Error,
    Warning,
}

impl Severity {
    pub(crate) fn to_proto(self) -> api::Severity {
        match self {
            Self::Error => api::Severity::Error,
            Self::Warning => api::Severity::Warning,
        }
    }

    #[cfg(test)]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warning => "warning",
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Format {
    pub name: String,
    pub description: String,
    pub root: Name,
    root_namespace: Option<String>,
    pub namespaces: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Issue {
    pub severity: Severity,
    pub path: String,
    pub message: String,
}

impl Issue {
    pub(crate) fn to_proto(&self) -> api::Issue {
        api::Issue {
            severity: self.severity.to_proto() as i32,
            path: self.path.clone(),
            message: self.message.clone(),
        }
    }
}

pub(crate) struct Checked {
    pub issues: Vec<Issue>,
    pub(super) requires_provider: bool,
    pub(super) official: Option<super::local_validation::Report>,
}

impl Checked {
    pub(super) fn apply_local_report(&mut self, check: &super::local_validation::LocalCheck) {
        let super::local_validation::LocalCheck::Attempted(report) = check else { return };
        self.official = report.as_ref().filter(|report| report.is_current(jiff::Timestamp::now())).cloned();
        let (severity, message) = match &self.official {
            None => (Severity::Warning, "server-invoice-local-unavailable"),
            Some(report) if report.has_errors() => (Severity::Error, "server-invoice-local-errors"),
            Some(_) => return,
        };
        self.issues.push(Issue {
            severity,
            path: "Peppol".into(),
            message: crate::i18n::text(message),
        });
    }

    pub(crate) fn can_send(&self) -> bool {
        self.issues
            .iter()
            .all(|issue| issue.severity != Severity::Error)
    }
}

impl Format {
    pub(crate) fn from_proto(format: &api::Format) -> Result<Self, Status> {
        let name = format.name.trim();
        if name.is_empty() {
            return Err(invalid_format("the format has no name"));
        }
        let namespaces = format
            .namespaces
            .iter()
            .map(|namespace| {
                (
                    namespace.prefix.trim().to_string(),
                    namespace.uri.trim().to_string(),
                )
            })
            .collect::<Vec<_>>();
        let resolver = Namespaces::new(&namespaces).map_err(invalid_format)?;
        let root = Name::parse(format.root_element.trim()).map_err(invalid_format)?;
        let root_namespace = resolver.element(&root).map_err(invalid_format)?;
        Ok(Self {
            name: name.to_string(),
            description: format.description.trim().to_string(),
            root,
            root_namespace,
            namespaces,
        })
    }

    pub(crate) fn to_proto(&self) -> api::Format {
        api::Format {
            name: self.name.clone(),
            description: self.description.clone(),
            root_element: self.root.to_string(),
            namespaces: self
                .namespaces
                .iter()
                .map(|(prefix, uri)| api::Namespace {
                    prefix: prefix.clone(),
                    uri: uri.clone(),
                })
                .collect(),
        }
    }

    pub(crate) fn check(&self, document: &XmlElement) -> Checked {
        let mut issues = Vec::new();
        if document.name.namespace != self.root_namespace || document.name.local != self.root.local {
            issues.push(Issue {
                severity: Severity::Error,
                path: String::new(),
                message: format!(
                    "the document is '{}', the format expects '{}'",
                    document.name.local, self.root
                ),
            });
        }
        Checked { issues, requires_provider: false, official: None }
    }
}
