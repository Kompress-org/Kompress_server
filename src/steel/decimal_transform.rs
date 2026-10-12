use steel::compiler::passes::VisitorMutUnitRef;
use steel::parser::ast::{Atom, ExprKind, List, Quote};
use steel::parser::parser::Parser;
use steel::parser::tokens::TokenType;

/// Rewrite executable syntax by source span, preserving literal text and comments.
pub(crate) fn transform(script: &str) -> Result<String, String> {
    let expressions = Parser::parse(script).map_err(|error| error.to_string())?;
    let mut collector = Rewriter {
        source: script,
        edits: Vec::new(),
    };
    for expression in &expressions {
        collector.visit(expression);
    }
    collector.edits.sort_by_key(|(start, _, _)| *start);
    let mut output = String::with_capacity(script.len());
    let mut cursor = 0;
    for (start, end, replacement) in collector.edits {
        output.push_str(&script[cursor..start]);
        output.push_str(&replacement);
        cursor = end;
    }
    output.push_str(&script[cursor..]);
    Ok(output)
}

struct Rewriter<'a> {
    source: &'a str,
    edits: Vec<(usize, usize, String)>,
}

impl Rewriter<'_> {
    fn replace(&mut self, atom: &Atom, replacement: String) {
        self.edits.push((
            atom.syn.span.start as usize,
            atom.syn.span.end as usize,
            replacement,
        ));
    }
}

impl<'a> VisitorMutUnitRef<'a> for Rewriter<'_> {
    fn visit_list(&mut self, list: &'a List) {
        if let Some(ExprKind::Atom(head)) = list.args.first() {
            if let Some(name) = head.ident() {
                let replacement = match name.resolve() {
                    "+" => Some("decimal-add"),
                    "-" => Some("decimal-sub"),
                    "*" => Some("decimal-mul"),
                    "/" => Some("decimal-div"),
                    "^" | "**" | "pow" => Some("decimal-pow"),
                    "sqrt" => Some("decimal-sqrt"),
                    "ln" | "log" => Some("decimal-ln"),
                    "log10" => Some("decimal-log10"),
                    "exp" => Some("decimal-exp"),
                    "sin" => Some("decimal-sin"),
                    "cos" => Some("decimal-cos"),
                    "tan" => Some("decimal-tan"),
                    ">" => Some("decimal-gt"),
                    "<" => Some("decimal-lt"),
                    "=" => Some("decimal-eq"),
                    ">=" => Some("decimal-gte"),
                    "<=" => Some("decimal-lte"),
                    "abs" => Some("decimal-abs"),
                    "min" => Some("decimal-min"),
                    "max" => Some("decimal-max"),
                    "round" => Some("decimal-round"),
                    _ => None,
                };
                if let Some(replacement) = replacement {
                    self.replace(head, replacement.to_string());
                    for argument in list.args.iter().skip(1) {
                        self.visit(argument);
                    }
                    return;
                }
            }
        }
        for argument in &list.args {
            self.visit(argument);
        }
    }

    fn visit_atom(&mut self, atom: &'a Atom) {
        match &atom.syn.ty {
            TokenType::Number(_) => {
                let literal =
                    &self.source[atom.syn.span.start as usize..atom.syn.span.end as usize];
                self.replace(atom, format!("\"{literal}\""));
            }
            TokenType::Identifier(name) => {
                if let Some(variable) = name.resolve().strip_prefix('$') {
                    self.replace(
                        atom,
                        format!(
                            "(get-var {})",
                            serde_json::to_string(variable).expect("string serialization")
                        ),
                    );
                }
            }
            _ => {}
        }
    }

    fn visit_quote(&mut self, _quote: &'a Quote) {}
}

#[cfg(test)]
mod tests {
    use super::transform;

    #[test]
    fn rewrites_arithmetic_without_changing_literal_text_or_comments() {
        let script = r#"; (+ 9 8) $ignored
(if (> 2 1) (string-append "(+ 1 2)" " $amount \" (* 3 4)") (+ 0.1 0.2))"#;
        assert_eq!(
            transform(script).unwrap(),
            r#"; (+ 9 8) $ignored
(if (decimal-gt "2" "1") (string-append "(+ 1 2)" " $amount \" (* 3 4)") (decimal-add "0.1" "0.2"))"#
        );
    }

    #[test]
    fn transformed_program_keeps_text_and_uses_decimal_arithmetic() {
        let mut engine = steel::steel_vm::engine::Engine::new();
        crate::steel::builtins::functions::register(&mut engine);
        let script = transform(r#"(string-append "(+ 1 2): " (+ 0.1 0.2))"#).unwrap();
        let results = engine.compile_and_run_raw_program(script).unwrap();
        let steel::rvals::SteelVal::StringV(result) = results.last().unwrap() else {
            panic!("string result expected");
        };
        assert_eq!(result.as_str(), "(+ 1 2): 0.3");
    }

    #[test]
    fn preserves_quoted_data_and_exact_numeric_spelling() {
        assert_eq!(transform("'(+ 1 2)").unwrap(), "'(+ 1 2)");
        assert_eq!(transform("(quote (+ 1 2))").unwrap(), "(quote (+ 1 2))");
        assert_eq!(
            transform("(+ 12345678901234567890.12345678 -1.2e-3)").unwrap(),
            "(decimal-add \"12345678901234567890.12345678\" \"-1.2e-3\")"
        );
        assert!(transform("(+ 1").is_err());
    }
}
