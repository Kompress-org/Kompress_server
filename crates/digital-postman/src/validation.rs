use serde_json::Value;
use std::collections::BTreeMap;

// Ignore provider context only when it carries no alternative decision.
pub(crate) fn safe_context(name: &str, value: &Value) -> bool {
    let decisions = [
        "valid", "isValid", "status", "error", "isError", "errors", "warnings", "severity", "flag",
        "issues", "accepted", "rejected", "fatal",
    ];
    if name.contains('\0')
        || decisions
            .iter()
            .any(|field| field.eq_ignore_ascii_case(name))
    {
        return false;
    }
    match value {
        Value::String(text) => !text.contains('\0'),
        Value::Object(object) => object.iter().all(|(key, value)| safe_context(key, value)),
        Value::Array(values) => values.iter().all(|value| safe_context("", value)),
        _ => true,
    }
}

pub(crate) fn validation_metadata(extra: &BTreeMap<String, Value>) -> bool {
    extra.iter().all(|(name, value)| {
        let allowed = match name.as_str() {
            "requestId" | "traceId" | "correlationId" | "timestamp" => {
                value.is_string() || value.is_number()
            }
            "metadata" => value.is_object(),
            _ => return false,
        };
        (allowed || value.is_null()) && safe_context(name, value)
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Severity {
    Error,
    Warning,
}

#[derive(Debug)]
pub struct Issue {
    pub severity: Severity,
    pub path: String,
    pub message: String,
    /// No diagnostic accompanied a negative decision. A UI can localize it.
    pub synthetic: bool,
}

#[derive(Debug)]
pub struct ValidationResult {
    pub accepted: bool,
    pub issues: Vec<Issue>,
    pub omitted: u32,
}

pub(crate) fn display_text(text: &str, limit: usize) -> String {
    let mut shown: String = text.chars().take(limit).collect();
    if shown.len() < text.len() {
        shown.pop();
        shown.push('…');
    }
    shown
}

/// Inspect every finding, even beyond the display limit. Errors take precedence.
pub(crate) struct Findings {
    provider: &'static str,
    errors: Vec<Issue>,
    warnings: Vec<Issue>,
    count: u32,
}
const LIMIT: usize = 100;

impl Findings {
    pub(crate) fn new(provider: &'static str) -> Self {
        Self {
            provider,
            errors: Vec::new(),
            warnings: Vec::new(),
            count: 0,
        }
    }

    pub(crate) fn add(
        &mut self,
        severity: Severity,
        rule: &str,
        location: Option<&str>,
        message: &str,
    ) -> Option<()> {
        let rule = rule.trim();
        let location = location.unwrap_or_default().trim();
        if rule.is_empty()
            || message.trim().is_empty()
            || [rule, location, message]
                .iter()
                .any(|value| value.contains('\0'))
        {
            return None;
        }
        let shown = match severity {
            Severity::Error => &mut self.errors,
            Severity::Warning => &mut self.warnings,
        };
        self.count = self.count.checked_add(1)?;
        if shown.len() < LIMIT {
            let rule = display_text(rule, 128);
            let location = display_text(location, 1024);
            shown.push(Issue {
                severity,
                path: format!("{} {rule} {location}", self.provider)
                    .trim_end()
                    .to_string(),
                message: display_text(message, 2048),
                synthetic: false,
            });
        }
        Some(())
    }

    pub(crate) fn finish(self, valid: bool) -> ValidationResult {
        let mut issues = self.errors;
        let has_error = !issues.is_empty();
        issues.extend(self.warnings.into_iter().take(LIMIT - issues.len()));
        let omitted = self.count - issues.len() as u32;
        if !valid && !has_error {
            issues.insert(
                0,
                Issue {
                    severity: Severity::Error,
                    path: self.provider.into(),
                    synthetic: true,
                    message: "The provider rejected the invoice during validation.".into(),
                },
            );
        }
        ValidationResult {
            accepted: valid && !has_error,
            issues,
            omitted,
        }
    }
}
