use serde_json::Value;
use tonic::Status;

pub const VERSION: &str = "plain-text-v1";
const MAX_TEMPLATE_BYTES: usize = 1024 * 1024;
const MAX_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
const MAX_DEPTH: usize = 32;
const MAX_RENDER_STEPS: usize = 1_000_000;

#[derive(Debug)]
enum Node {
    Text(String),
    Field(String),
    Collection { path: String, children: Vec<Node> },
}

pub fn fields(source: &str) -> Result<Vec<String>, Status> {
    let nodes = parse(source)?;
    let mut fields = Vec::new();
    collect_fields(
        &nodes,
        "",
        &mut fields,
        &mut std::collections::HashSet::new(),
    );
    if fields.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b02ebb159f22",
        ));
    }
    Ok(fields)
}

pub fn render(source: &str, data: &Value) -> Result<String, Status> {
    let nodes = parse(source)?;
    if !data.is_object() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-c30f064b81f6",
        ));
    }
    let mut output = String::new();
    let mut remaining = MAX_RENDER_STEPS;
    render_nodes(&nodes, data, &mut output, &mut remaining)?;
    Ok(output)
}

fn parse(source: &str) -> Result<Vec<Node>, Status> {
    if source.len() > MAX_TEMPLATE_BYTES {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b293434de924",
        ));
    }
    let mut cursor = 0;
    parse_nodes(source, &mut cursor, None, 0)
}

fn parse_nodes(
    source: &str,
    cursor: &mut usize,
    section: Option<&str>,
    depth: usize,
) -> Result<Vec<Node>, Status> {
    if depth > MAX_DEPTH {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-09bc1fcc917c",
        ));
    }
    let mut nodes = Vec::new();
    while *cursor < source.len() {
        let Some(offset) = source[*cursor..].find("{{") else {
            nodes.push(Node::Text(source[*cursor..].into()));
            *cursor = source.len();
            break;
        };
        let start = *cursor + offset;
        if start > *cursor {
            nodes.push(Node::Text(source[*cursor..start].into()));
        }
        let end = source[start + 2..]
            .find("}}")
            .map(|offset| start + 2 + offset)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-21e8c5a2f931")
            })?;
        let tag = source[start + 2..end].trim();
        *cursor = end + 2;
        if let Some(path) = tag.strip_prefix('/') {
            if section != Some(path.trim()) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-9e545554e19b",
                ));
            }
            return Ok(nodes);
        }
        if let Some(path) = tag.strip_prefix('#') {
            let path = path.trim();
            validate_path(path)?;
            let children = parse_nodes(source, cursor, Some(path), depth + 1)?;
            nodes.push(Node::Collection {
                path: path.into(),
                children,
            });
        } else {
            validate_path(tag)?;
            nodes.push(Node::Field(tag.into()));
        }
    }
    if section.is_some() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-dfa1195c5d9e",
        ));
    }
    Ok(nodes)
}

fn validate_path(path: &str) -> Result<(), Status> {
    if path.contains('[') || path.contains(']') {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ada782405d57",
        ));
    }
    common::typst_contract::collection_paths(path)
        .map(|_| ())
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

fn collect_fields(
    nodes: &[Node],
    prefix: &str,
    fields: &mut Vec<String>,
    seen: &mut std::collections::HashSet<String>,
) {
    for node in nodes {
        match node {
            Node::Text(_) => {}
            Node::Field(path) => {
                let full = format!("{prefix}{path}");
                if seen.insert(full.clone()) {
                    fields.push(full);
                }
            }
            Node::Collection { path, children } => {
                collect_fields(children, &format!("{prefix}{path}[]."), fields, seen);
            }
        }
    }
}

fn resolve<'a>(data: &'a Value, path: &str) -> Result<&'a Value, Status> {
    let mut value = data;
    for segment in path.split('.') {
        value = value
            .as_object()
            .and_then(|object| object.get(segment))
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-214d276982fe",
                    &[("v0", format!("{}", path))],
                )
            })?;
    }
    Ok(value)
}

fn append(output: &mut String, text: &str) -> Result<(), Status> {
    if text.len() > MAX_OUTPUT_BYTES.saturating_sub(output.len()) {
        return Err(crate::i18n::status(
            tonic::Code::ResourceExhausted,
            "server-c9be6d2f36fc",
        ));
    }
    output.push_str(text);
    Ok(())
}

fn render_nodes(
    nodes: &[Node],
    data: &Value,
    output: &mut String,
    remaining: &mut usize,
) -> Result<(), Status> {
    for node in nodes {
        *remaining = remaining.checked_sub(1).ok_or_else(|| {
            crate::i18n::status(tonic::Code::ResourceExhausted, "server-cebeb3a4bcd3")
        })?;
        match node {
            Node::Text(text) => append(output, text)?,
            Node::Field(path) => match resolve(data, path)? {
                Value::Null => {}
                Value::String(text) => append(output, text)?,
                value @ (Value::Bool(_) | Value::Number(_)) => append(output, &value.to_string())?,
                _ => {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-a3ff710c9e93",
                        &[("v0", format!("{}", path))],
                    ));
                }
            },
            Node::Collection { path, children } => {
                let items = resolve(data, path)?.as_array().ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-2567fc6a1fab",
                        &[("v0", format!("{}", path))],
                    )
                })?;
                for item in items {
                    *remaining = remaining.checked_sub(1).ok_or_else(|| {
                        crate::i18n::status(tonic::Code::ResourceExhausted, "server-cebeb3a4bcd3")
                    })?;
                    render_nodes(children, item, output, remaining)?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn nested_collections_have_stable_binding_paths_and_render_relative_fields() {
        let source = "Invoice {{invoice.number}}\n{{#invoice.lines}}{{description}}: {{quantity}}\n{{#taxes}}{{name}} {{amount}}\n{{/taxes}}{{/invoice.lines}}Total {{total}}";
        assert_eq!(
            fields(source).unwrap(),
            [
                "invoice.number",
                "invoice.lines[].description",
                "invoice.lines[].quantity",
                "invoice.lines[].taxes[].name",
                "invoice.lines[].taxes[].amount",
                "total"
            ]
        );
        assert_eq!(render(source, &json!({
            "invoice": {"number": "2026-1", "lines": [
                {"description": "Čaj", "quantity": 2, "taxes": [{"name": "VAT", "amount": "1.20"}]},
                {"description": "Milk", "quantity": 1, "taxes": []}
            ]}, "total": "10.20"
        })).unwrap(), "Invoice 2026-1\nČaj: 2\nVAT 1.20\nMilk: 1\nTotal 10.20");
    }

    #[test]
    fn malformed_templates_and_missing_data_are_rejected() {
        for source in [
            "{{",
            "{{}}",
            "{{/lines}}",
            "{{#lines}}{{name}}",
            "{{#lines}}{{name}}{{/other}}",
            "{{items[].name}}",
        ] {
            assert!(fields(source).is_err(), "{source}");
        }
        assert!(render("{{customer.name}}", &json!({"customer": {}})).is_err());
        assert!(render("{{#lines}}{{name}}{{/lines}}", &json!({"lines": "wrong"})).is_err());
        assert!(render("{{lines}}", &json!({"lines": []})).is_err());
    }

    #[test]
    fn rendering_empty_values_still_has_a_work_limit() {
        let nodes = parse("{{#items}}{{value}}{{/items}}").unwrap();
        let data = json!({"items": [{"value": null}, {"value": null}]});
        let error = render_nodes(&nodes, &data, &mut String::new(), &mut 3).unwrap_err();
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    }

    #[test]
    fn repeated_fields_are_one_binding_and_values_are_literal_text() {
        let source = "{{name}} / {{name}} {{optional}}";
        assert_eq!(fields(source).unwrap(), ["name", "optional"]);
        assert_eq!(
            render(source, &json!({"name": "<A>{{secret}}", "optional": null})).unwrap(),
            "<A>{{secret}} / <A>{{secret}} "
        );
    }
}
