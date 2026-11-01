use std::{collections::HashMap, sync::OnceLock};
use ui_guide::protocol::ErrorExplanation;

static TEMPLATES: OnceLock<HashMap<String, String>> = OnceLock::new();
const SOURCE: &str = include_str!("../../locales/en/main.ftl");

/// Validate the whole Fluent resource before indexing original source slices.
/// Parse failure disables all help; neither formatting nor arguments are involved.
fn parse(source: &str) -> HashMap<String, String> {
    if fluent_syntax::parser::parse(source).is_err() {
        return HashMap::new();
    }
    let mut result = HashMap::new();
    let mut current: Option<(String, String)> = None;
    for line in source.lines() {
        if line.starts_with(char::is_whitespace) && !line.trim().is_empty() {
            if let Some((_, template)) = current.as_mut() {
                template.push('\n');
                template.push_str(line);
            }
            continue;
        }
        if let Some((key, template)) = current.take() {
            result.insert(key, template);
        }
        if let Some((key, value)) = line.split_once(" =") {
            if ui_guide::types::FluentKey::new(key).is_ok() && !key.starts_with('-') {
                current = Some((
                    key.to_owned(),
                    value.strip_prefix(' ').unwrap_or(value).to_owned(),
                ));
            }
        }
    }
    if let Some((key, template)) = current {
        result.insert(key, template);
    }
    result
}
pub(super) fn initialize() {
    TEMPLATES.get_or_init(|| parse(SOURCE));
}
pub(super) fn explain(key: &str) -> ErrorExplanation {
    let template = TEMPLATES.get_or_init(|| parse(SOURCE)).get(key).cloned();
    ErrorExplanation {
        known: template.is_some(),
        template,
    }
}
#[cfg(test)]
mod ui_guide_tests {
    use super::*;
    #[test]
    fn unknown_keys_never_echo() {
        for key in [
            "HOSTILE_ERROR_ARGUMENT",
            "server-unknown-key",
            "{ $secret }",
        ] {
            let output = explain(key);
            assert!(!output.known);
            assert!(!serde_json::to_string(&output).unwrap().contains(key));
        }
    }
    #[test]
    fn placeables_remain_unfilled() {
        let templates = parse("example = Problem: { $secret }\n");
        assert_eq!(templates.get("example").unwrap(), "Problem: { $secret }");
        assert!(parse("broken = {\n").is_empty());
        assert!(!parse(SOURCE).is_empty());
    }
}
