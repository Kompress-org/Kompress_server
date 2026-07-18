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
    fn new(script: &str) -> Result<Self, String> {
        Ok(Self {
            tokens: tokenize(script)?,
            position: 0,
        })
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

fn tokenize(script: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut current_token = String::new();
    let mut in_string = false;
    let mut escape_next = false;
    let mut chars = script.chars().peekable();

    while let Some(ch) = chars.next() {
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
            '#' if !in_string && chars.peek() == Some(&'\\') => {
                if !current_token.is_empty() {
                    tokens.push(current_token.clone());
                    current_token.clear();
                }

                current_token.push(ch);
                if let Some(backslash) = chars.next() {
                    current_token.push(backslash);
                }

                if let Some(ch) = chars.next() {
                    current_token.push(ch);

                    if ch.is_alphabetic() {
                        while let Some(next) = chars.peek() {
                            if next.is_whitespace() || *next == '(' || *next == ')' {
                                break;
                            }
                            if let Some(next) = chars.next() {
                                current_token.push(next);
                            }
                        }
                    }
                }

                tokens.push(current_token.clone());
                current_token.clear();
            }
            '#' if !in_string && chars.peek() == Some(&'|') => {
                if !current_token.is_empty() {
                    tokens.push(current_token.clone());
                    current_token.clear();
                }

                chars.next();
                let mut depth = 1;
                while let Some(comment_ch) = chars.next() {
                    if comment_ch == '#' && chars.peek() == Some(&'|') {
                        chars.next();
                        depth += 1;
                    } else if comment_ch == '|' && chars.peek() == Some(&'#') {
                        chars.next();
                        depth -= 1;

                        if depth == 0 {
                            break;
                        }
                    }
                }

                if depth != 0 {
                    return Err("Unterminated block comment".to_string());
                }
            }
            ';' if !in_string => {
                if !current_token.is_empty() {
                    tokens.push(current_token.clone());
                    current_token.clear();
                }

                for ch in chars.by_ref() {
                    if ch == '\n' {
                        break;
                    }
                }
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

    Ok(tokens)
}

const FORBIDDEN_FORMS: &[&str] = &[
    "steel_query_sql",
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
    let mut parser = Parser::new(script).map_err(|e| format!("Script parsing failed: {}", e))?;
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
        assert!(
            validate_script_is_read_only(
                r#"(+ (steel_get_column "orders" "amount") (steel_get_column "tax_rates" "tax"))"#
            )
            .is_ok()
        );
    }

    #[test]
    fn allows_forbidden_words_inside_strings() {
        assert!(
            validate_script_is_read_only(r#"(string-append "select 'define' as word" "")"#).is_ok()
        );
    }

    #[test]
    fn rejects_raw_sql_access() {
        let error = validate_script_is_read_only(r#"(steel_query_sql "SELECT 1")"#)
            .expect_err("raw SQL access must be rejected");

        assert!(error.contains("steel_query_sql"));
    }

    #[test]
    fn allows_forbidden_words_inside_line_comments() {
        assert!(
            validate_script_is_read_only(
                r#"; (define leaked "value")
(decimal-add "1" "2")"#
            )
            .is_ok()
        );
    }

    #[test]
    fn allows_forbidden_words_inside_block_comments() {
        assert!(
            validate_script_is_read_only(
                r#"#| (define leaked "value")
                #| (set! nested "value") |#
              |#
(decimal-add "1" "2")"#
            )
            .is_ok()
        );
    }

    #[test]
    fn rejects_unterminated_block_comment() {
        let error = validate_script_is_read_only(r#"#| (define hidden "value")"#)
            .expect_err("unterminated block comments should be rejected");

        assert!(error.contains("Unterminated block comment"));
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
        let error = validate_script_is_read_only(r#"((lambda () (define leaked "value") leaked))"#)
            .expect_err("define must be rejected even when nested");

        assert!(error.contains("define"));
    }

    #[test]
    fn rejects_define_after_double_quote_char_literal() {
        let error = validate_script_is_read_only("#\\\"(define smuggled_binding 1)")
            .expect_err("define after a char literal must be inspected");

        assert!(error.contains("define"));
    }

    // Additional smuggling vectors against the hardened tokenizer: each tries to
    // hide a `(define ...)` from the validator using Steel reader syntax that
    // the hand-rolled tokenizer might mishandle. All must still be rejected.
    #[test]
    fn rejects_define_after_various_char_literals() {
        for smuggle in [
            r#"#\a(define x 1)"#,         // named-ish char then define
            r#"#\((define x 1)"#,         // char literal '(' — paren must not desync
            r#"#\)(define x 1)"#,         // char literal ')'
            r#"#\space(define x 1)"#,     // multi-char named literal
            "#\\\"(define x 1)#\\\"",     // define fenced between two #\" chars
            r#"(list #\a (define x 1))"#, // char literal mid-list before define
        ] {
            assert!(
                validate_script_is_read_only(smuggle).is_err(),
                "validator must not be fooled by: {smuggle}"
            );
        }
    }
}
