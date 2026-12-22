//! A format and the checks it makes on a document.

use common::proto::kompress::einvoicing as api;
use jiff::civil::Date;
use tonic::Status;

use super::invalid_format;
use crate::modules::xml::XmlElement;
use crate::modules::xml::path::{Name, Namespaces, Path};
use crate::modules::xml::service::{Mapping, RenderedMapping, Source};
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

/// Leaving out an empty element moves the following ones, so a position means
/// something else in the mapping than in the written document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Place {
    /// Our check, naming a place of the mapping.
    Mapping(String),
    /// Our check, naming an element of the written document.
    Written(String),
    /// A validator, which knows only the written document.
    Validator(String),
    /// The channel of this name, not a place in the invoice.
    Channel(String),
}

impl Place {
    pub(crate) fn path(&self) -> &str {
        let (Self::Mapping(path) | Self::Written(path) | Self::Validator(path) | Self::Channel(path)) = self;
        path
    }

    fn is_own(&self) -> bool {
        !matches!(self, Self::Validator(_))
    }
}

impl From<String> for Place {
    fn from(path: String) -> Self {
        Self::Mapping(path)
    }
}

impl From<&str> for Place {
    fn from(path: &str) -> Self {
        path.to_owned().into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Issue {
    pub severity: Severity,
    pub path: Place,
    pub message: String,
}

impl Issue {
    pub(crate) fn to_proto(&self) -> api::Issue {
        api::Issue {
            severity: self.severity.to_proto() as i32,
            path: self.path.path().to_owned(),
            message: self.message.clone(),
            ..Default::default()
        }
    }
}

/// Locations can include the provider and rule, an absolute XPath or
/// a relative mapping path. Keep the original text for the detail view.
fn location(mapping: &Mapping, path: &str) -> Option<Path> {
    // Strip namespace syntax before splitting steps. A URI can itself contain slashes.
    static NAMES: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r#"(?:Q\{([^}]*)\}|\*:)([\w.-]+)(?:\[namespace-uri\(\)\s*=\s*['"]([^'"]*)['"]\])?"#).unwrap()
    });
    let expanded = NAMES.replace_all(path, |parts: &regex::Captures<'_>| {
        let local = &parts[2];
        let uri = parts.get(1).or_else(|| parts.get(3)).map(|m| m.as_str());
        match mapping.namespaces.iter().find(|(_, value)| Some(value.as_str()) == uri) {
            Some((prefix, _)) if !prefix.is_empty() => format!("{prefix}:{local}"),
            _ => local.to_owned(),
        }
    });
    let written = expanded.split_ascii_whitespace().last()?;
    let qualified = written.contains([':', '/', '@']) || path.contains("*:") || path.contains("Q{");
    let mut path = Path::parse(written.trim_start_matches('/')).ok()?;
    if path.elements.first().is_some_and(|step| step.name.local == mapping.root.local) {
        path.elements.remove(0);
    } else if !qualified && !mapping.nodes.iter().any(|node| node.path == path) {
        return None;
    }
    for (depth, step) in path.elements.iter_mut().enumerate() {
        if step.name.prefix.is_empty() || !mapping.namespaces.iter().any(|(prefix, _)| prefix == &step.name.prefix) {
            let mut candidates = mapping.nodes.iter().filter(|node| node.direction.exports())
                .filter_map(|node| node.path.elements.get(depth))
                .filter(|candidate| candidate.name.local == step.name.local);
            if let Some(first) = candidates.next() && candidates.all(|other| other.name == first.name) {
                step.name.clone_from(&first.name);
            }
        }
    }
    Some(path)
}

/// The place of the mapping that a finding names. Repeated rows keep their
/// number, so findings on different rows stay apart.
fn mapped(export: &RenderedMapping, place: &Place) -> Option<Path> {
    let path = match place {
        Place::Channel(_) => return None,
        Place::Mapping(path) => return location(&export.mapping, path),
        Place::Written(path) | Place::Validator(path) => location(&export.mapping, path)?,
    };
    let mut result = path.clone();
    for (depth, step) in result.elements.iter_mut().enumerate() {
        if let Some((_, index)) = export.positions.iter().find(|(written, _)| written == &path.elements[..=depth]) {
            step.index = *index;
        }
    }
    Some(result)
}

/// A column that only shows a linked record's value is changed on that record.
pub(super) type ColumnSources = std::collections::HashMap<i64, (String, String)>;

pub(super) async fn column_sources(tx: &mut sqlx::PgConnection, mapping: &Mapping) -> Result<ColumnSources, Status> {
    let columns = mapping.nodes.iter().filter_map(|node| match &node.source {
        Source::Column { column, .. } | Source::Linked { column, .. } => Some(column.id),
        _ => None,
    }).collect::<Vec<_>>();
    let rows = sqlx::query_as::<_, (i64, String, String)>(
        "WITH RECURSIVE sources AS (
             SELECT output_column_id AS shown, source_column_id AS read
             FROM table_definition_link_projections WHERE output_column_id = ANY($1) AND mode = $2
             UNION
             SELECT s.shown, p.source_column_id FROM sources s
             JOIN table_definition_link_projections p ON p.output_column_id = s.read AND p.mode = $2
         )
         SELECT s.shown, t.table_name, c.display_name FROM sources s
         JOIN table_definition_columns c ON c.id = s.read
         JOIN table_definitions t ON t.id = c.table_definition_id
         WHERE NOT EXISTS (SELECT 1 FROM table_definition_link_projections WHERE output_column_id = s.read AND mode = $2)",
    )
    .bind(columns).bind(common::proto::kompress::table_definition::LinkMode::Lookup as i16)
    .fetch_all(tx).await.map_err(crate::error::internal)?;
    Ok(rows.into_iter().map(|(shown, table, column)| (shown, (table, column))).collect())
}

fn source<'a>(mapping: &'a Mapping, sources: &'a ColumnSources, place: &Path) -> Option<(&'a str, &'a str)> {
    let mut path = place.clone();
    let mut table = &mapping.table;
    for depth in 0..path.elements.len() {
        // A repeat uses a single mapping step for every exported row.
        let index = std::mem::replace(&mut path.elements[depth].index, 1);
        let repeat = mapping.nodes.iter().find_map(|node| match &node.source {
            Source::Repeat { table, .. } if node.path.elements == path.elements[..=depth] => {
                Some((table, node.direction.exports()))
            }
            _ => None,
        });
        match repeat {
            Some((_, false)) => return None,
            Some((repeated, true)) => table = repeated,
            None => path.elements[depth].index = index,
        }
    }
    let node = mapping.nodes.iter().find(|node| node.direction.exports() && node.path == path)?;
    if let Source::Linked { column, .. } | Source::Column { column, .. } = &node.source
        && let Some((table, column)) = sources.get(&column.id)
    {
        return Some((table, column));
    }
    match &node.source {
        Source::Linked { via, column, .. } => Some((&via.links_to.as_ref()?.name, &column.name)),
        Source::Column { column, .. } => Some((&table.name, &column.name)),
        Source::Repeat { table, .. } => Some((&table.name, "")),
        Source::Constant(_) | Source::RowNumber => None,
    }
}

/// One message per mistake. At one place our first error is enough, whatever
/// else we or a validator report there. A warning of ours gives way to our
/// error and stands beside what a validator reports.
pub(super) fn describe_issues(export: &RenderedMapping, sources: &ColumnSources, issues: &[Issue]) -> Vec<api::Issue> {
    struct Found<'a> {
        place: Option<Path>,
        first: &'a Issue,
        severity: Severity,
        messages: Vec<&'a str>,
    }
    let mut found: Vec<Found<'_>> = Vec::new();
    for issue in issues {
        let place = mapped(export, &issue.path);
        let Some(kept) = found.iter_mut().find(|kept| match (&kept.place, &place) {
            (Some(a), Some(b)) => a == b,
            _ => kept.first.path == issue.path && kept.messages.contains(&issue.message.as_str()),
        }) else {
            found.push(Found { place, first: issue, severity: issue.severity, messages: vec![&issue.message] });
            continue;
        };
        let own = kept.first.path.is_own();
        if own && (kept.first.severity == Severity::Error || issue.path.is_own() && issue.severity == Severity::Warning) {
            continue;
        }
        if own && issue.path.is_own() {
            (kept.first, kept.messages) = (issue, Vec::new());
        }
        if issue.severity == Severity::Error {
            kept.severity = Severity::Error;
        }
        if !kept.messages.contains(&issue.message.as_str()) {
            kept.messages.push(&issue.message);
        }
    }
    found.into_iter().map(|kept| {
        let (table, column) = kept.place.as_ref().and_then(|place| source(&export.mapping, sources, place)).unwrap_or_default();
        api::Issue {
            severity: kept.severity.to_proto().into(),
            message: kept.messages.join("\n"),
            table_name: table.into(),
            column_name: column.into(),
            ..kept.first.to_proto()
        }
    }).collect()
}

#[test]
fn review_maps_links_repeats_and_positions_and_keeps_distinct_lines() {
    let mapping = crate::modules::xml::tests::invoice_mapping();
    let mut issues = [
        "cac:Buyer", "cac:Buyer/cbc:Name", "SAPI BR-01 /Invoice[1]/cac:Buyer[1]/cbc:Name[1]",
        "cac:Line[2]/cbc:ID", "cac:Line[3]/cbc:ID", "cac:TaxTotal[2]/cbc:TaxAmount", "cbc:CustomizationID",
    ].map(|path| Issue { severity: Severity::Warning, path: Place::Validator(path.into()), message: path.into() });
    issues[2].severity = Severity::Error;
    let issues = describe_issues(&RenderedMapping { mapping, positions: Vec::new() }, &ColumnSources::new(), &issues);
    assert_eq!(issues[0].severity(), api::Severity::Warning);
    assert_eq!(issues[1].severity(), api::Severity::Error);
    assert_eq!(issues[1].message, "cac:Buyer/cbc:Name\nSAPI BR-01 /Invoice[1]/cac:Buyer[1]/cbc:Name[1]");
    assert_eq!(issues.iter().map(|i| (i.table_name.as_str(), i.column_name.as_str())).collect::<Vec<_>>(), [
        ("", ""), ("companies", "Name"), ("invoice_lines", "2"), ("invoice_lines", "2"), ("invoices", "5"), ("", ""),
    ]);
}

#[test]
fn review_keeps_element_and_attribute_messages_separate() {
    let mapping = crate::modules::xml::tests::invoice_mapping();
    let issues = [
        ("cac:Line[2]/cbc:Quantity", "quantity"),
        ("cac:Line[2]/cbc:Quantity/@unitCode", "unit"),
        ("cac:Line[2]/cbc:Quantity/@unitCode", "invalid"),
        ("cac:Line[2]/cbc:Quantity/@unitCode", "unit"),
        ("cac:Line[2]/cbc:Quantity/@other", "other"),
    ].map(|(path, message)| Issue { severity: Severity::Error, path: Place::Validator(path.into()), message: message.into() });
    let issues = describe_issues(&RenderedMapping { mapping, positions: Vec::new() }, &ColumnSources::new(), &issues);
    assert_eq!(issues.iter().map(|i| i.message.as_str()).collect::<Vec<_>>(), ["quantity", "unit\ninvalid", "other"]);
    assert_eq!(issues[1].column_name, "Unit");
}

#[test]
fn review_understands_validator_locations() {
    let mapping = crate::modules::xml::tests::invoice_mapping();
    let expected = location(&mapping, "cac:Line[2]/cbc:Quantity/@unitCode").unwrap();
    for path in [
        "BR-1 /*:Invoice[1]/*:Line[2]/*:Quantity[1]/@unitCode",
        "/*:Invoice[namespace-uri()='urn:inv'][1]/*:Line[namespace-uri()='urn:cac'][2]/*:Quantity[namespace-uri()='urn:cbc'][1]/@unitCode",
        "/Q{urn:inv}Invoice[1]/Q{urn:cac}Line[2]/Q{urn:cbc}Quantity[1]/@Q{}unitCode",
    ] {
        assert_eq!(location(&mapping, path), Some(expected.clone()), "{path}");
    }
    assert!(location(&mapping, "/*:Invoice[1]").is_some());
    assert!(location(&mapping, "@version").is_some());
    assert_eq!(location(&mapping, "*:ID"), location(&mapping, "cbc:ID"));
}

#[test]
fn review_uses_the_exported_position_and_names_the_repeated_table() {
    use crate::modules::xml::service::{Record, Template};
    let mut mapping = crate::modules::xml::tests::invoice_mapping();
    let id = Path::parse("cac:Line/cbc:ID").unwrap();
    mapping.nodes.iter_mut().find(|node| node.path == id).unwrap().source = Source::RowNumber;
    let line = Record { values: [("3".into(), "4".into())].into(), ..Default::default() };
    let record = Record {
        values: [("5".into(), "2.00".into())].into(),
        children: [(1, vec![line.clone(), line])].into(),
        ..Default::default()
    };
    let (xml, export) = RenderedMapping::render(&Template::compile(&mapping).unwrap(), &record, mapping).unwrap();
    let mapping: RenderedMapping = serde_json::from_str(&serde_json::to_string(&export).unwrap()).unwrap();
    assert_eq!(mapping.mapping, export.mapping);
    assert!(xml.contains("<cbc:ID>2</cbc:ID>"));
    assert_eq!(xml.matches("<cac:TaxTotal>").count(), 1);
    let issues = ["cac:TaxTotal[1]/cbc:TaxAmount", "cac:Line[2]", "cac:Line[2]/cbc:ID"]
        .map(|path| Issue { severity: Severity::Error, path: Place::Validator(path.into()), message: path.into() });
    let issues = describe_issues(&mapping, &ColumnSources::new(), &issues);
    assert_eq!(issues[0].column_name, "5");
    assert_eq!(issues[1].table_name, "invoice_lines");
    assert!(issues[1].column_name.is_empty());
    assert!(issues[2].table_name.is_empty() && issues[2].column_name.is_empty());
    let mut import_only = crate::modules::xml::tests::invoice_mapping();
    import_only.nodes.iter_mut().find(|node| node.path.to_string() == "cac:Line").unwrap().direction =
        serde_json::from_str(r#""import""#).unwrap();
    let line = location(&import_only, "cac:Line[2]/cbc:Quantity").unwrap();
    assert!(source(&import_only, &ColumnSources::new(), &line).is_none());
}

#[tokio::test]
async fn review_messages_follow_the_request_language_and_keep_the_provider_text() {
    for (language, prefix) in [
        ("en", "Provider message"), ("sk-SK", "Správa poskytovateľa"),
        ("cs_CZ", "Zpráva poskytovatele"), ("hu", "A szolgáltató üzenete"),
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
                path: "".into(),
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
                path: rule.path.as_str().into(),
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
                        path: self.deadline_path.as_str().into(),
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
                path: self.deadline_path.as_str().into(),
                message: crate::i18n::text_args("server-invoice-late", &[("due", due.to_string())]),
            });
        }
        Checked { issues, due_date, ..Default::default() }
    }
}
