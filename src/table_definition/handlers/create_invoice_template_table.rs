use common::proto::komp_ac::table_definition::{
    ColumnDefinition, CreateInvoiceTemplateTableRequest, MoneyRounding,
    PostTableDefinitionRequest, TableDefinitionResponse, TableLink,
};
use regex::Regex;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use tonic::Status;

use super::post_table_definition::post_table_definition;

const CONTRACT_NAME: &str = "komp_ac_fields";

pub async fn create_invoice_template_table(
    db_pool: &PgPool,
    request: CreateInvoiceTemplateTableRequest,
) -> Result<TableDefinitionResponse, Status> {
    let table_request = table_request_from_template(request)?;
    post_table_definition(db_pool, table_request).await
}

fn table_request_from_template(
    request: CreateInvoiceTemplateTableRequest,
) -> Result<PostTableDefinitionRequest, Status> {
    let fields = parse_contract(&request.typst_source)?;
    let mut columns = Vec::new();
    let mut column_names = HashSet::new();
    let mut links = Vec::new();
    let mut link_indexes = HashMap::new();
    let mut paths = HashSet::new();

    for (path, value) in fields {
        if path.trim().is_empty() {
            return Err(Status::invalid_argument(
                "Invoice template field path cannot be empty",
            ));
        }
        if !paths.insert(path.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate invoice template field path '{path}'"
            )));
        }
        let spec = value.into_dict(&path)?;
        let source = required_text(&spec, "source", &path)?;
        match source.as_str() {
            "local" => {
                reject_unknown_keys(
                    &spec,
                    &["source", "field_type", "write", "column", "rounding"],
                    &path,
                )?;
                let field_type = required_text(&spec, "field_type", &path)?;
                let column = optional_text(&spec, "column", &path)?
                    .unwrap_or_else(|| default_column_name(&path).to_string());
                if column.is_empty() {
                    return Err(Status::invalid_argument(format!(
                        "Local invoice field '{path}' needs a column name"
                    )));
                }
                if !column_names.insert(column.clone()) {
                    return Err(Status::invalid_argument(format!(
                        "More than one local invoice field generates column '{column}'"
                    )));
                }
                let write = optional_text(&spec, "write", &path)?
                    .unwrap_or_else(|| "user".to_string());
                let recompute_on_dependency_change = match write.as_str() {
                    "user" => false,
                    "script" => true,
                    _ => {
                        return Err(Status::invalid_argument(format!(
                            "Invoice field '{path}' has unsupported write mode '{write}'; expected 'user' or 'script'"
                        )));
                    }
                };
                let rounding = match optional_text(&spec, "rounding", &path)?.as_deref() {
                    None | Some("none") => MoneyRounding::None,
                    Some("half_up") => MoneyRounding::HalfUp,
                    Some(rounding) => {
                        return Err(Status::invalid_argument(format!(
                            "Invoice field '{path}' has unsupported rounding '{rounding}'"
                        )));
                    }
                };
                columns.push(ColumnDefinition {
                    name: column,
                    field_type,
                    rounding: rounding.into(),
                    recompute_on_dependency_change,
                });
            }
            "reference" => {
                reject_unknown_keys(&spec, &["source", "table", "required"], &path)?;
                let table = required_text(&spec, "table", &path)?;
                let required = optional_bool(&spec, "required", &path)?.unwrap_or(false);
                if let Some(index) = link_indexes.get(&table).copied() {
                    let existing: &TableLink = &links[index];
                    if existing.required != required {
                        return Err(Status::invalid_argument(format!(
                            "Reference table '{table}' has conflicting required settings"
                        )));
                    }
                } else {
                    link_indexes.insert(table.clone(), links.len());
                    links.push(TableLink {
                        linked_table_name: table,
                        required,
                    });
                }
            }
            _ => {
                return Err(Status::invalid_argument(format!(
                    "Invoice field '{path}' has unsupported source '{source}'; expected 'local' or 'reference'"
                )));
            }
        }
    }

    Ok(PostTableDefinitionRequest {
        table_name: request.table_name,
        links,
        columns,
        indexes: Vec::new(),
        profile_name: request.profile_name,
        base_currency: request.base_currency,
        row_display_column: if request.row_display_column.is_empty() {
            "id".to_string()
        } else {
            request.row_display_column
        },
    })
}

fn parse_contract(source: &str) -> Result<Vec<(String, ContractValue)>, Status> {
    let declaration = Regex::new(r"#let\s+komp_ac_fields\s*=")
        .map_err(|error| Status::internal(format!("Failed to build contract parser: {error}")))?;
    let matches = declaration.find_iter(source).collect::<Vec<_>>();
    let matched = match matches.as_slice() {
        [matched] => *matched,
        [] => {
            return Err(Status::invalid_argument(format!(
                "Typst template has no '#let {CONTRACT_NAME} = (...)' declaration"
            )));
        }
        _ => {
            return Err(Status::invalid_argument(format!(
                "Typst template has more than one '{CONTRACT_NAME}' declaration"
            )));
        }
    };
    let mut parser = ContractParser::new(&source[matched.end()..]);
    let fields = parser.parse_dictionary()?;
    if fields.is_empty() {
        return Err(Status::invalid_argument(format!(
            "'{CONTRACT_NAME}' must declare at least one field"
        )));
    }
    Ok(fields)
}

fn default_column_name(path: &str) -> &str {
    path.rsplit('.').next().unwrap_or(path).trim_end_matches("[]")
}

fn reject_unknown_keys(
    spec: &HashMap<String, ContractValue>,
    allowed: &[&str],
    path: &str,
) -> Result<(), Status> {
    if let Some(key) = spec.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(Status::invalid_argument(format!(
            "Invoice field '{path}' has unknown setting '{key}'"
        )));
    }
    Ok(())
}

fn required_text(
    spec: &HashMap<String, ContractValue>,
    key: &str,
    path: &str,
) -> Result<String, Status> {
    optional_text(spec, key, path)?.ok_or_else(|| {
        Status::invalid_argument(format!("Invoice field '{path}' is missing '{key}'"))
    })
}

fn optional_text(
    spec: &HashMap<String, ContractValue>,
    key: &str,
    path: &str,
) -> Result<Option<String>, Status> {
    match spec.get(key) {
        Some(ContractValue::Text(value)) => Ok(Some(value.clone())),
        Some(_) => Err(Status::invalid_argument(format!(
            "Invoice field '{path}' setting '{key}' must be a string"
        ))),
        None => Ok(None),
    }
}

fn optional_bool(
    spec: &HashMap<String, ContractValue>,
    key: &str,
    path: &str,
) -> Result<Option<bool>, Status> {
    match spec.get(key) {
        Some(ContractValue::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(Status::invalid_argument(format!(
            "Invoice field '{path}' setting '{key}' must be true or false"
        ))),
        None => Ok(None),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ContractValue {
    Text(String),
    Bool(bool),
    Dict(Vec<(String, ContractValue)>),
}

impl ContractValue {
    fn into_dict(self, path: &str) -> Result<HashMap<String, ContractValue>, Status> {
        let ContractValue::Dict(entries) = self else {
            return Err(Status::invalid_argument(format!(
                "Invoice field '{path}' must contain a settings dictionary"
            )));
        };
        let mut result = HashMap::new();
        for (key, value) in entries {
            if result.insert(key.clone(), value).is_some() {
                return Err(Status::invalid_argument(format!(
                    "Invoice field '{path}' repeats setting '{key}'"
                )));
            }
        }
        Ok(result)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
    Text(String),
    Ident(String),
    LParen,
    RParen,
    Colon,
    Comma,
}

struct ContractParser<'a> {
    lexer: ContractLexer<'a>,
    lookahead: Option<Token>,
}

impl<'a> ContractParser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            lexer: ContractLexer::new(input),
            lookahead: None,
        }
    }

    fn parse_dictionary(&mut self) -> Result<Vec<(String, ContractValue)>, Status> {
        self.expect(Token::LParen)?;
        let mut entries = Vec::new();
        loop {
            if self.peek()? == Some(&Token::RParen) {
                self.next()?;
                return Ok(entries);
            }
            let key = match self.next()? {
                Some(Token::Text(key)) | Some(Token::Ident(key)) => key,
                token => return Err(contract_syntax_error("expected a field or setting name", token)),
            };
            self.expect(Token::Colon)?;
            entries.push((key, self.parse_value()?));
            match self.peek()? {
                Some(Token::Comma) => {
                    self.next()?;
                }
                Some(Token::RParen) => {}
                token => {
                    return Err(contract_syntax_error(
                        "expected ',' or ')' after a value",
                        token.cloned(),
                    ));
                }
            }
        }
    }

    fn parse_value(&mut self) -> Result<ContractValue, Status> {
        match self.peek()? {
            Some(Token::LParen) => self.parse_dictionary().map(ContractValue::Dict),
            Some(Token::Text(_)) => match self.next()? {
                Some(Token::Text(value)) => Ok(ContractValue::Text(value)),
                _ => unreachable!(),
            },
            Some(Token::Ident(value)) if value == "true" || value == "false" => {
                let value = value == "true";
                self.next()?;
                Ok(ContractValue::Bool(value))
            }
            token => Err(contract_syntax_error(
                "expected a string, boolean, or settings dictionary",
                token.cloned(),
            )),
        }
    }

    fn expect(&mut self, expected: Token) -> Result<(), Status> {
        let actual = self.next()?;
        if actual.as_ref() == Some(&expected) {
            Ok(())
        } else {
            Err(contract_syntax_error(
                &format!("expected {expected:?}"),
                actual,
            ))
        }
    }

    fn peek(&mut self) -> Result<Option<&Token>, Status> {
        if self.lookahead.is_none() {
            self.lookahead = self.lexer.next_token()?;
        }
        Ok(self.lookahead.as_ref())
    }

    fn next(&mut self) -> Result<Option<Token>, Status> {
        if self.lookahead.is_some() {
            Ok(self.lookahead.take())
        } else {
            self.lexer.next_token()
        }
    }
}

struct ContractLexer<'a> {
    input: &'a str,
    offset: usize,
}

impl<'a> ContractLexer<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, offset: 0 }
    }

    fn next_token(&mut self) -> Result<Option<Token>, Status> {
        self.skip_trivia()?;
        let Some(character) = self.remaining().chars().next() else {
            return Ok(None);
        };
        let token = match character {
            '(' => {
                self.offset += 1;
                Token::LParen
            }
            ')' => {
                self.offset += 1;
                Token::RParen
            }
            ':' => {
                self.offset += 1;
                Token::Colon
            }
            ',' => {
                self.offset += 1;
                Token::Comma
            }
            '"' => Token::Text(self.read_string()?),
            character if character.is_ascii_alphabetic() || character == '_' => {
                Token::Ident(self.read_identifier())
            }
            _ => {
                return Err(Status::invalid_argument(format!(
                    "Invalid token in '{CONTRACT_NAME}' near '{}'",
                    self.remaining().chars().take(16).collect::<String>()
                )));
            }
        };
        Ok(Some(token))
    }

    fn skip_trivia(&mut self) -> Result<(), Status> {
        loop {
            let remaining = self.remaining();
            let whitespace = remaining
                .char_indices()
                .take_while(|(_, character)| character.is_whitespace())
                .map(|(index, character)| index + character.len_utf8())
                .last()
                .unwrap_or(0);
            self.offset += whitespace;
            if self.remaining().starts_with("//") {
                self.offset += self.remaining().find('\n').unwrap_or(self.remaining().len());
                continue;
            }
            if self.remaining().starts_with("/*") {
                let Some(end) = self.remaining()[2..].find("*/") else {
                    return Err(Status::invalid_argument(format!(
                        "Unterminated comment in '{CONTRACT_NAME}'"
                    )));
                };
                self.offset += end + 4;
                continue;
            }
            return Ok(());
        }
    }

    fn read_string(&mut self) -> Result<String, Status> {
        let start = self.offset;
        self.offset += 1;
        let mut escaped = false;
        while let Some(character) = self.remaining().chars().next() {
            self.offset += character.len_utf8();
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                let literal = &self.input[start..self.offset];
                return serde_json::from_str(literal).map_err(|error| {
                    Status::invalid_argument(format!(
                        "Invalid string in '{CONTRACT_NAME}': {error}"
                    ))
                });
            }
        }
        Err(Status::invalid_argument(format!(
            "Unterminated string in '{CONTRACT_NAME}'"
        )))
    }

    fn read_identifier(&mut self) -> String {
        let start = self.offset;
        while let Some(character) = self.remaining().chars().next() {
            if !character.is_ascii_alphanumeric() && character != '_' && character != '-' {
                break;
            }
            self.offset += character.len_utf8();
        }
        self.input[start..self.offset].to_string()
    }

    fn remaining(&self) -> &'a str {
        &self.input[self.offset..]
    }
}

fn contract_syntax_error(message: &str, token: Option<Token>) -> Status {
    Status::invalid_argument(format!(
        "Invalid '{CONTRACT_NAME}' declaration: {message}, found {token:?}"
    ))
}

#[cfg(test)]
mod tests {
    use super::table_request_from_template;
    use common::proto::komp_ac::table_definition::CreateInvoiceTemplateTableRequest;

    fn request(typst_source: &str) -> CreateInvoiceTemplateTableRequest {
        CreateInvoiceTemplateTableRequest {
            profile_name: "sales".to_string(),
            table_name: "retail_invoice".to_string(),
            typst_source: typst_source.to_string(),
            base_currency: "EUR".to_string(),
            row_display_column: "number".to_string(),
        }
    }

    #[test]
    fn builds_columns_and_deduplicated_references() {
        let result = table_request_from_template(request(
            r#"
            #let komp_ac_fields = (
                "invoice.number": (source: "local", field_type: "TEXT", write: "user"),
                "items[].quantity": (source: "local", field_type: "DECIMAL(12,3)", write: "user"),
                "invoice.total": (source: "local", field_type: "MONEY", write: "script", rounding: "half_up"),
                "customer.name": (source: "reference", table: "customer", required: true),
                "customer.vat": (source: "reference", table: "customer", required: true),
            )
            #let body = [Invoice]
            "#,
        ))
        .expect("valid contract");

        assert_eq!(result.columns.len(), 3);
        assert_eq!(result.columns[0].name, "number");
        assert_eq!(result.columns[1].name, "quantity");
        assert!(result.columns[2].recompute_on_dependency_change);
        assert_eq!(result.links.len(), 1);
        assert_eq!(result.links[0].linked_table_name, "customer");
        assert!(result.links[0].required);
    }

    #[test]
    fn allows_an_explicit_local_column_name() {
        let mut request = request(
            r#"#let komp_ac_fields = (
                "summary.display-number": (
                    source: "local",
                    column: "invoice_number",
                    field_type: "TEXT",
                    write: "user",
                ),
            )"#,
        );
        request.base_currency.clear();
        request.row_display_column = "invoice_number".to_string();

        let result = table_request_from_template(request).expect("valid contract");
        assert_eq!(result.columns[0].name, "invoice_number");
    }

    #[test]
    fn rejects_conflicting_reference_requirements() {
        let error = table_request_from_template(request(
            r#"#let komp_ac_fields = (
                "customer.name": (source: "reference", table: "customer", required: true),
                "customer.email": (source: "reference", table: "customer", required: false),
            )"#,
        ))
        .expect_err("conflicting reference");

        assert!(error.message().contains("conflicting required settings"));
    }

    #[test]
    fn rejects_missing_contract() {
        let error = table_request_from_template(request("#let title = [Invoice]"))
            .expect_err("missing contract");
        assert!(error.message().contains("has no '#let komp_ac_fields"));
    }
}
