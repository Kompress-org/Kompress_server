//! Refuses a fixed list of forms that define or change something, before Steel
//! expands or runs a script. The allow-list checks the expanded script after it.
//!
//! The script is read by Steel's own parser and is not lowered, which is also
//! how the engine reads it before expansion. Brackets, comments, literals and
//! names therefore mean the same here as they do in the engine.

use steel::parser::ast::ExprKind;
use steel::parser::lexer::TokenStream;
use steel::parser::parser::{ParseError, Parser};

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
    let expressions = Parser::parse_without_lowering(script).map_err(|e| {
        crate::i18n::text_args(
            "server-detail-4522195289f1",
            &[("detail0", describe_parse_error(script, &e))],
        )
    })?;

    for expr in &expressions {
        validate_expr_is_read_only(expr)?;
    }

    Ok(())
}

/// The parser reports everything left open as an unexpected end. The lexer
/// still knows when that was a comment or a string.
fn describe_parse_error(script: &str, error: &ParseError) -> String {
    if !matches!(error, ParseError::UnexpectedEOF(..)) {
        return error.to_string();
    }
    TokenStream::new(script, false, None)
        .find_map(Result::err)
        .map(|unfinished| unfinished.ty.to_string())
        .unwrap_or_else(|| {
            "Unexpected end of script, a closing parenthesis may be missing".to_string()
        })
}

fn forbidden_form(form: &str) -> String {
    crate::i18n::text_args("server-template-4c0820d2d23e", &[("v0", form.to_string())])
}

/// Quotes and vectors are looked into like any list.
fn validate_expr_is_read_only(expr: &ExprKind) -> Result<(), String> {
    match expr {
        ExprKind::Atom(_) => Ok(()),
        ExprKind::List(list) => validate_elements_are_read_only(&list.args),
        ExprKind::Vector(vector) => validate_elements_are_read_only(&vector.args),
        ExprKind::Quote(quote) => validate_expr_is_read_only(&quote.expr),
        // Only lowering produces the other nodes, and nothing was lowered here.
        lowered => Err(forbidden_form(&lowered.to_string())),
    }
}

fn validate_elements_are_read_only(elements: &[ExprKind]) -> Result<(), String> {
    if let Some(ExprKind::Atom(head)) = elements.first() {
        // `define` has a token of its own while `eval` is an identifier. Both
        // print as the name Steel knows them by.
        let form = head.syn.ty.to_string();
        if FORBIDDEN_FORMS.contains(&form.as_str()) {
            return Err(forbidden_form(&form));
        }
    }

    for element in elements {
        validate_expr_is_read_only(element)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_script_is_read_only;

    #[test]
    fn allows_normal_math_and_variable_access() {
        assert!(
            validate_script_is_read_only(
                r#"(decimal-add (steel_get_column "orders" "amount") (steel_get_column "tax_rates" "tax"))"#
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
    fn allows_forbidden_words_inside_line_comments() {
        assert!(
            validate_script_is_read_only(
                r#"; (define leaked "value")
(decimal-add 1 2)"#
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
(decimal-add 1 2)"#
            )
            .is_ok()
        );
    }

    #[test]
    fn rejects_unterminated_block_comment() {
        let error = validate_script_is_read_only(r#"#| (define hidden "value")"#)
            .expect_err("unterminated block comments should be rejected");

        assert!(error.contains("incomplete comment"));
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

    // Each puts a `(define ...)` right after a character literal. All must be
    // rejected.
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

    #[test]
    fn allows_the_syntax_scripts_are_written_in() {
        for script in [
            r#"(cond [(decimal-gt 2 1) "a"] [else "b"])"#,
            "(let ([x 5] [y 2]) (decimal-mul x y))",
            r#"{string-append "a" "b"}"#,
            r#"(hash-ref (hash 'define "a" 'load "b") 'load)"#,
            r#"(string-append "a \" (define x 1)" "b")"#,
            "#;(define x 1) (decimal-add 1 2)",
            "(decimal-add #;(set! x 1) 1 2)",
            r#"(list #\( #\) #\[ #\; #\")"#,
            "(decimal-add 1 2) ; (define x 1)",
        ] {
            validate_script_is_read_only(script)
                .unwrap_or_else(|error| panic!("{script} must stay valid: {error}"));
        }
    }

    #[test]
    fn rejects_a_form_in_every_syntax_steel_reads_it_in() {
        for (script, form) in [
            ("[define x 1]", "define"),
            ("{define x 1}", "define"),
            ("(begin [set! x 1] x)", "set!"),
            ("(|define| x 1)", "define"),
            ("(defn x 1)", "define"),
            ("(define-syntax x (syntax-rules () [(x) 1]))", "define-syntax"),
            (r#"(begin (require "a"))"#, "require"),
            ("(decimal-add 1 #;2 (set! x 1))", "set!"),
            ("#;(decimal-add 1 2) (define x 1)", "define"),
            ("(list . ((set! x 1)))", "set!"),
        ] {
            let error = validate_script_is_read_only(script)
                .expect_err(&format!("{script} must be rejected"));
            assert!(error.contains(form), "{script}: {error}");
        }
    }

    #[test]
    fn rejects_a_form_inside_quotes_and_vectors() {
        for script in [
            "'(define x 1)",
            "(quote (define x 1))",
            "(list '(define x 1))",
            "`(list (define x 1))",
            "(list #(define x 1))",
        ] {
            let error = validate_script_is_read_only(script)
                .expect_err(&format!("{script} must be rejected"));
            assert!(error.contains("define"), "{script}: {error}");
        }
    }

    #[test]
    fn says_what_is_wrong_with_a_script_it_cannot_read() {
        for (script, reason) in [
            ("(decimal-add 1 2", "a closing parenthesis may be missing"),
            ("(decimal-add 1 2))", "Unexpected character: ')'"),
            ("(cond [(decimal-gt 2 1) 1)", "expected \"]\""),
            (r#"(string-append "a)"#, "incomplete string"),
            ("(decimal-add 1 2) #| note", "incomplete comment"),
        ] {
            let error = validate_script_is_read_only(script)
                .expect_err(&format!("{script} must be rejected"));
            assert!(error.contains(reason), "{script}: {error}");
        }
    }
}
