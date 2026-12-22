//! A format and the checks it makes on a document.

use common::proto::kompress::einvoicing as api;
use jiff::civil::Date;
use tonic::Status;

use super::invalid_format;
use crate::modules::xml::XmlElement;
use crate::modules::xml::path::{Name, Namespaces, Path};
use crate::modules::xml::service::{Mapping, Source};
use crate::modules::xml::query::Query;

/// A currency, unit or identification scheme has no value without its UBL text.
pub(crate) fn qualifies_text(namespace: Option<&str>, element: &str, attribute: &str) -> bool {
    namespace == Some(super::received::CBC) && match attribute {
        "currencyID" => element.ends_with("Amount"),
        "unitCode" => element.ends_with("Quantity"),
        "schemeID" => element.ends_with("ID"),
        _ => false,
    }
}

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
            ..Default::default()
        }
    }
}

/// Locations can include the provider and rule, an absolute XPath or
/// a relative mapping path. Keep the original text for the detail view.
fn location(mapping: &Mapping, path: &str) -> Option<Path> {
    let path = path.split_ascii_whitespace().last()?.trim_start_matches('/');
    if !path.contains([':', '/']) && !mapping.nodes.iter().any(|node| node.path.to_string() == path) {
        return None;
    }
    let mut path = Path::parse(&path.replace("*:", "")).ok()?;
    if path.elements.first().is_some_and(|step| step.name.local == mapping.root.local) {
        path.elements.remove(0);
    }
    for step in &mut path.elements {
        step.name.prefix.clear();
    }
    (!path.elements.is_empty()).then_some(path)
}

fn source<'a>(mapping: &'a Mapping, location: &Path) -> Option<(&'a str, &'a str)> {
    let mut matches = mapping.nodes.iter().filter(|node| {
        node.direction.exports() && node.path.attribute == location.attribute
            && node.path.elements.len() == location.elements.len()
            && node.path.elements.iter().zip(&location.elements).enumerate().all(|(depth, (expected, actual))| {
                expected.name.local == actual.name.local && (expected.index == actual.index
                    || mapping.nodes.iter().any(|repeat| matches!(repeat.source, Source::Repeat { .. })
                        && repeat.path.elements == node.path.elements[..=depth]))
            })
    });
    let node = matches.next()?;
    if matches.next().is_some() {
        return None;
    }
    match &node.source {
        Source::Linked { via, column, .. } => Some((&via.links_to.as_ref()?.name, &column.name)),
        Source::Column { column, .. } => {
            let table = if mapping.table.id == column.table_id {
                &mapping.table
            } else {
                mapping.nodes.iter().find_map(|node| match &node.source {
                    Source::Repeat { table, .. } if table.id == column.table_id => Some(table),
                    _ => None,
                })?
            };
            Some((&table.name, &column.name))
        }
        Source::Constant(_) | Source::Repeat { .. } => None,
    }
}

/// Keep the most specific path. Separate occurrences of a repeated line
/// and unrelated messages without a field remain separate.
pub(super) fn describe_issues(mapping: &Mapping, issues: &mut Vec<api::Issue>) {
    let mut found: Vec<(Option<Path>, api::Issue)> = Vec::new();
    for mut issue in issues.drain(..) {
        let path = location(mapping, &issue.path);
        if let Some((table, column)) = path.as_ref().and_then(|path| source(mapping, path)) {
            issue.table_name = table.into();
            issue.column_name = column.into();
        }
        if let Some((previous, kept)) = found.iter_mut().find(|(previous, kept)| {
            match (previous, &path) {
                (Some(a), Some(b)) => a == b
                    || (a.attribute.is_none() && b.elements.starts_with(&a.elements))
                    || (b.attribute.is_none() && a.elements.starts_with(&b.elements)),
                _ => kept.path == issue.path && kept.message == issue.message,
            }
        }) {
            let more_specific = path.as_ref().map(|p| p.elements.len()) > previous.as_ref().map(|p| p.elements.len())
                || (kept.column_name.is_empty() && !issue.column_name.is_empty());
            let severity = issue.severity();
            if more_specific {
                *previous = path;
                kept.path = issue.path;
                kept.table_name = issue.table_name;
                kept.column_name = issue.column_name;
            }
            if (more_specific && issue.severity == kept.severity)
                || (severity == api::Severity::Error && kept.severity() != api::Severity::Error)
            {
                kept.severity = issue.severity;
                kept.message = issue.message;
            }
        } else {
            found.push((path, issue));
        }
    }
    issues.extend(found.into_iter().map(|(_, issue)| issue));
}

#[test]
fn review_maps_links_repeats_and_positions_and_keeps_distinct_lines() {
    let mapping = crate::modules::xml::tests::invoice_mapping();
    let mut issues = [
        "cac:Buyer", "cac:Buyer/cbc:Name", "SAPI BR-01 /Invoice[1]/cac:Buyer[1]/cbc:Name[1]",
        "cac:Line[2]/cbc:ID", "cac:Line[3]/cbc:ID", "cac:TaxTotal[2]/cbc:TaxAmount", "cbc:CustomizationID",
    ].map(|path| api::Issue { path: path.into(), message: path.into(), ..Default::default() }).to_vec();
    issues[0].severity = api::Severity::Warning.into();
    issues[2].severity = api::Severity::Error.into();
    describe_issues(&mapping, &mut issues);
    assert_eq!(issues[0].severity(), api::Severity::Error);
    assert_eq!(issues.iter().map(|i| (i.table_name.as_str(), i.column_name.as_str())).collect::<Vec<_>>(), [
        ("companies", "Name"), ("invoice_lines", "2"), ("invoice_lines", "2"), ("invoices", "5"), ("", ""),
    ]);
}

#[tokio::test]
async fn review_messages_follow_the_request_language_and_keep_the_provider_text() {
    for (language, prefix) in [
        ("en", "Provider message"), ("sk-SK", "Správa poskytovateľa"),
        ("cs", "Zpráva poskytovatele"), ("hu", "A szolgáltató üzenete"),
    ] {
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert("accept-language", language.parse().unwrap());
        let message = crate::i18n::localized(&metadata, async {
            crate::i18n::text_args("server-invoice-provider-message", &[("message", "BR-01".into())])
        }).await;
        assert_eq!(message, format!("{prefix}: BR-01"));
    }
}

#[derive(Default)]
pub(crate) struct Checked {
    pub(super) provider_check: api::ProviderCheck,
    pub(super) omitted: u32,
    pub issues: Vec<Issue>,
    pub due_date: Option<Date>,
    pub(super) requires_provider: bool,
    pub(super) official: Option<super::local_validation::Report>,
}

impl Checked {
    pub(crate) fn can_send(&self) -> bool {
        self.provider_check != api::ProviderCheck::Failed
            && self.issues.iter().all(|issue| issue.severity != Severity::Error)
            && self.official.as_ref().is_none_or(|report| !report.has_errors())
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
    pub(crate) fn check(&self, document: &XmlElement, today: Option<Date>) -> Checked {
        let mut issues = Vec::new();
        if document.name.namespace != self.root_namespace || document.name.local != self.root.local
        {
            issues.push(Issue {
                severity: Severity::Error,
                path: String::new(),
                message: crate::i18n::text_args("server-invoice-root", &[
                    ("actual", document.name.local.clone()), ("expected", self.root.to_string()),
                ]),
            });
            return Checked {
                issues,
                ..Default::default()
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
                    issues.push(issue(crate::i18n::text("server-invoice-required")));
                }
                if rule.allowed_values.is_empty() {
                    continue;
                }
                for value in found.values.iter().filter(|value| !value.is_empty()) {
                    if !rule.allowed_values.contains(value) {
                        issues.push(issue(crate::i18n::text_args("server-invoice-allowed", &[
                            ("value", value.to_string()), ("allowed", rule.allowed_values.join(", ")),
                        ])));
                    }
                }
            }
        }
        let due_date = self.deadline.as_ref().and_then(|deadline| {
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
                        message: crate::i18n::text("server-invoice-deadline-date"),
                    });
                    None
                }
            }
        });
        if let (Some(due), Some(today)) = (due_date, today)
            && today > due
        {
            issues.push(Issue {
                severity: Severity::Warning,
                path: self.deadline_path.clone(),
                message: crate::i18n::text_args("server-invoice-late", &[("due", due.to_string())]),
            });
        }
        Checked { issues, due_date, ..Default::default() }
    }
}
