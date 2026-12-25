//! A format and the checks it makes on a document.

use common::proto::kompress::einvoicing as api;
use jiff::civil::Date;
use tonic::Status;

use super::invalid_format;
use crate::modules::xml::XmlElement;
use crate::modules::xml::path::{Name, Namespaces};
use crate::modules::xml::query::Query;

pub(super) mod tax;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Severity {
    Error,
    Warning,
}

impl Severity {
    pub(crate) fn from_proto(value: i32) -> Result<Self, Status> {
        match api::Severity::try_from(value) {
            Ok(api::Severity::Error) => Ok(Self::Error),
            Ok(api::Severity::Warning) => Ok(Self::Warning),
            _ => Err(invalid_format(
                "every rule needs a severity: error or warning",
            )),
        }
    }

    pub(crate) fn to_proto(self) -> api::Severity {
        match self {
            Self::Error => api::Severity::Error,
            Self::Warning => api::Severity::Warning,
        }
    }

    pub(crate) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "error" => Ok(Self::Error),
            "warning" => Ok(Self::Warning),
            other => Err(invalid_format(format!("unknown severity '{other}'"))),
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warning => "warning",
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Rule {
    pub path: String,
    query: Query,
    pub required: bool,
    pub allowed_values: Vec<String>,
    pub severity: Severity,
    pub message: String,
}

#[derive(Clone, Debug)]
pub(crate) struct Format {
    pub name: String,
    pub description: String,
    pub root: Name,
    root_namespace: Option<String>,
    pub namespaces: Vec<(String, String)>,
    pub rules: Vec<Rule>,
    pub deadline_path: String,
    deadline: Option<Query>,
    pub deadline_days: i32,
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
    pub due_date: Option<Date>,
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
        let rules = format
            .rules
            .iter()
            .map(|rule| {
                let query = Query::parse(&rule.path, &resolver).map_err(invalid_format)?;
                let allowed_values = rule
                    .allowed_values
                    .iter()
                    .map(|value| value.trim().to_string())
                    .filter(|value| !value.is_empty())
                    .collect::<Vec<_>>();
                if !rule.required && allowed_values.is_empty() {
                    return Err(invalid_format(format!(
                        "rule '{}' neither requires the place nor limits its values",
                        rule.path
                    )));
                }
                Ok(Rule {
                    path: rule.path.trim().to_string(),
                    query,
                    required: rule.required,
                    allowed_values,
                    severity: Severity::from_proto(rule.severity)?,
                    message: rule.message.trim().to_string(),
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let deadline_path = format.deadline_path.trim().to_string();
        let deadline = if deadline_path.is_empty() {
            None
        } else {
            Some(Query::parse(&deadline_path, &resolver).map_err(invalid_format)?)
        };
        if format.deadline_days < 0 {
            return Err(invalid_format("the deadline cannot be negative"));
        }
        Ok(Self {
            name: name.to_string(),
            description: format.description.trim().to_string(),
            root,
            root_namespace,
            namespaces,
            rules,
            deadline_path,
            deadline,
            deadline_days: format.deadline_days,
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
            rules: self
                .rules
                .iter()
                .map(|rule| api::Rule {
                    path: rule.path.clone(),
                    required: rule.required,
                    allowed_values: rule.allowed_values.clone(),
                    severity: rule.severity.to_proto() as i32,
                    message: rule.message.clone(),
                })
                .collect(),
            deadline_path: self.deadline_path.clone(),
            deadline_days: self.deadline_days,
        }
    }

    /// Checks a document. `today` decides whether the deadline has passed.
    pub(crate) fn check(&self, document: &XmlElement, today: Date) -> Checked {
        let mut issues = Vec::new();
        if document.name.namespace != self.root_namespace || document.name.local != self.root.local
        {
            issues.push(Issue {
                severity: Severity::Error,
                path: String::new(),
                message: format!(
                    "the document is '{}', the format expects '{}'",
                    document.name.local, self.root
                ),
            });
            return Checked {
                issues,
                due_date: None,
                requires_provider: false,
                official: None,
            };
        }
        for rule in &self.rules {
            let issue = |detail: String| Issue {
                severity: rule.severity,
                path: rule.path.clone(),
                message: if rule.message.is_empty() {
                    detail
                } else {
                    rule.message.clone()
                },
            };
            for found in rule.query.find(document) {
                if rule.required && !found.present {
                    issues.push(issue(format!("'{}' is required", rule.path)));
                }
                if rule.allowed_values.is_empty() {
                    continue;
                }
                for value in found.values.iter().filter(|value| !value.is_empty()) {
                    if !rule.allowed_values.contains(value) {
                        issues.push(issue(format!(
                            "'{value}' is not allowed in '{}'; allowed: {}",
                            rule.path,
                            rule.allowed_values.join(", ")
                        )));
                    }
                }
            }
        }
        let deadline = tax::deadline(document);
        let due_date = match deadline {
            tax::Deadline::Payment(date) | tax::Deadline::Issue(date) =>
                date.and_then(|date| date.checked_add(jiff::Span::new().days(15)).ok()),
            tax::Deadline::Unknown => None,
            tax::Deadline::AsConfigured => self.configured_deadline(document, &mut issues),
        };
        if let Some(due) = due_date
            && today > due
        {
            issues.push(Issue {
                severity: Severity::Warning,
                path: match deadline {
                    tax::Deadline::Payment(_) => "cbc:TaxPointDate".into(),
                    tax::Deadline::Issue(_) => "cbc:IssueDate".into(),
                    tax::Deadline::AsConfigured | tax::Deadline::Unknown => self.deadline_path.clone(),
                },
                message: format!("the sending deadline passed on {due}"),
            });
        }
        Checked { issues, due_date, requires_provider: false, official: None }
    }

    fn configured_deadline(&self, document: &XmlElement, issues: &mut Vec<Issue>) -> Option<Date> {
        self.deadline.as_ref().and_then(|deadline| {
            let value = deadline
                .values(document)
                .into_iter()
                .find(|value| !value.is_empty())?;
            match value.parse::<Date>() {
                Ok(date) => date
                    .checked_add(jiff::Span::new().days(self.deadline_days))
                    .ok(),
                Err(_) => {
                    issues.push(Issue {
                        severity: Severity::Warning,
                        path: self.deadline_path.clone(),
                        message: format!("'{value}' is not a date; the deadline is unknown"),
                    });
                    None
                }
            }
        })
    }
}
