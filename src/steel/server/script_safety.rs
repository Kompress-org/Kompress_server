#[derive(Debug, Clone, PartialEq, Eq)]
enum SExpr {
    Atom(String),
    List(Vec<SExpr>),
}

#[derive(Debug)]
struct Parser {
    tokens: Vec<String>,
    position: usize,
}

impl Parser {
    fn new(script: &str) -> Self {
        Self {
            tokens: tokenize(script),
            position: 0,
        }
    }

    fn parse(&mut self) -> Result<Vec<SExpr>, String> {
        let mut expressions = Vec::new();

        while self.position < self.tokens.len() {
            expressions.push(self.parse_expr()?);
        }

        Ok(expressions)
    }

    fn parse_expr(&mut self) -> Result<SExpr, String> {
        if self.position >= self.tokens.len() {
            return Err("Unexpected end of input".to_string());
        }

        let token = &self.tokens[self.position];

        if token == "(" {
            self.position += 1;
            let mut elements = Vec::new();

            while self.position < self.tokens.len() && self.tokens[self.position] != ")" {
                elements.push(self.parse_expr()?);
            }

            if self.position >= self.tokens.len() {
                return Err("Missing closing parenthesis".to_string());
            }

            self.position += 1;
            Ok(SExpr::List(elements))
        } else if token == ")" {
            Err("Unexpected closing parenthesis".to_string())
        } else {
            self.position += 1;
            Ok(SExpr::Atom(token.clone()))
        }
    }
}

fn tokenize(script: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current_token = String::new();
    let mut in_string = false;
    let mut escape_next = false;

    for ch in script.chars() {
        if escape_next {
            current_token.push(ch);
            escape_next = false;
            continue;
        }

        match ch {
            '\\' if in_string => {
                escape_next = true;
                current_token.push(ch);
            }
            '"' => {
                current_token.push(ch);
                if in_string {
                    tokens.push(current_token.clone());
                    current_token.clear();
                }
                in_string = !in_string;
            }
            '(' | ')' if !in_string => {
                if !current_token.is_empty() {
                    tokens.push(current_token.clone());
                    current_token.clear();
                }
                tokens.push(ch.to_string());
            }
            ch if ch.is_whitespace() && !in_string => {
                if !current_token.is_empty() {
                    tokens.push(current_token.clone());
                    current_token.clear();
                }
            }
            _ => current_token.push(ch),
        }
    }

    if !current_token.is_empty() {
        tokens.push(current_token);
    }

    tokens
}

const FORBIDDEN_FORMS: &[&str] = &[
    "define",
    "define-syntax",
    "define-values",
    "set!",
    "set-car!",
    "set-cdr!",
    "set-box!",
    "box-set!",
    "vector-set!",
    "mutable-vector-set!",
    "string-set!",
    "bytes-set!",
    "hash-set!",
    "hash-remove!",
    "eval",
    "load",
    "require",
];

pub(crate) fn validate_script_is_read_only(script: &str) -> Result<(), String> {
    let mut parser = Parser::new(script);
    let expressions = parser
        .parse()
        .map_err(|e| format!("Script parsing failed: {}", e))?;

    for expr in &expressions {
        validate_expr_is_read_only(expr)?;
    }

    Ok(())
}

fn validate_expr_is_read_only(expr: &SExpr) -> Result<(), String> {
    match expr {
        SExpr::Atom(_) => Ok(()),
        SExpr::List(elements) => {
            if let Some(SExpr::Atom(form)) = elements.first() {
                if FORBIDDEN_FORMS.contains(&form.as_str()) {
                    return Err(format!(
                        "Steel script form '{}' is not allowed in table scripts",
                        form
                    ));
                }
            }

            for element in elements {
                validate_expr_is_read_only(element)?;
            }

            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::validate_script_is_read_only;

    #[test]
    fn allows_normal_math_and_variable_access() {
        assert!(validate_script_is_read_only(
            r#"(+ (get-var "amount") (steel_get_column "orders" "tax"))"#
        )
        .is_ok());
    }

    #[test]
    fn allows_forbidden_words_inside_strings() {
        assert!(validate_script_is_read_only(r#"(steel_query_sql "select 'define' as word")"#)
            .is_ok());
    }

    #[test]
    fn rejects_top_level_define() {
        let error = validate_script_is_read_only(r#"(define leaked "value")"#)
            .expect_err("define must be rejected");

        assert!(error.contains("define"));
    }

    #[test]
    fn rejects_mutation_nested_under_begin() {
        let error = validate_script_is_read_only(r#"(begin (set! leaked "value") leaked)"#)
            .expect_err("set! must be rejected");

        assert!(error.contains("set!"));
    }

    #[test]
    fn rejects_mutation_inside_lambda_body() {
        let error = validate_script_is_read_only(
            r#"((lambda () (define leaked "value") leaked))"#,
        )
        .expect_err("define must be rejected even when nested");

        assert!(error.contains("define"));
    }
}
