// src/steel/sandbox/whitelist.rs

//! Allow-list validation of table scripts, run against Steel's own expanded AST.
//!
//! [`super::safety::validate_script_is_read_only`] parses the script text
//! with a hand-written tokenizer and rejects a fixed list of forms. Two things go
//! wrong with that:
//!
//! * A parser that is not Steel's can disagree with Steel about what a script
//!   says, and any disagreement is a hole.
//! * A deny-list only stops what somebody thought to add. `(struct foo (a))` is
//!   not on that list, expands to several `define`s, and permanently rebinds
//!   whatever name it is given — including a registered native such as
//!   `money-mul`.
//!
//! This module inverts both. It asks the engine to macro-expand the script, so
//! what is inspected is the tree Steel is about to run, and it accepts only
//! constructs named here. Anything unrecognised is rejected, so a form nobody
//! has enumerated fails closed instead of executing.

use std::panic::{AssertUnwindSafe, catch_unwind};
use steel::parser::ast::ExprKind;
use steel::steel_vm::engine::Engine;

/// Functions this server registers on every engine.
///
/// Keep in sync with the registration functions in [`crate::steel::builtins`].
const REGISTERED_FUNCTIONS: &[&str] = &[
    "steel_get_column",
    "steel_related_aggregate",
    "steel_related_count_rows",
    "steel_related_exists",
    "has-var?",
    "quantity-add",
    "quantity-subtract",
    "boolean-contribute",
    "money?",
    "money-new",
    "money-add",
    "money-sub",
    "money-mul",
    "money-div",
    "money-abs",
    "money-amount",
    "money-eq",
    "money-gt",
    "money-gte",
    "money-lt",
    "money-lte",
];

/// Functions `steel_decimal::FunctionRegistry::register_all` installs.
///
/// `set-precision` / `clear-precision` write a thread-local that `PrecisionGuard`
/// clears around every run, so they cannot outlive the request that used them.
const DECIMAL_FUNCTIONS: &[&str] = &[
    "to-decimal",
    "decimal-add",
    "decimal-sub",
    "decimal-mul",
    "decimal-div",
    "decimal-abs",
    "decimal-round",
    "decimal-min",
    "decimal-max",
    "decimal-eq",
    "decimal-gt",
    "decimal-gte",
    "decimal-lt",
    "decimal-lte",
    "decimal-zero",
    "decimal-one",
    "decimal-pi",
    "decimal-e",
    "decimal-exp",
    "decimal-ln",
    "decimal-log10",
    "decimal-pow",
    "decimal-sqrt",
    "decimal-sin",
    "decimal-cos",
    "decimal-tan",
    "decimal-compound",
    "decimal-percentage",
    "decimal-format",
    "set-precision",
    "clear-precision",
    "get-precision",
];

/// Effect-free builtins scripts may call.
///
/// Deliberately limited to deterministic value operations and collection
/// readers/builders a computed column plausibly needs. Decimal arithmetic lives
/// in `DECIMAL_FUNCTIONS`. Nothing here can write engine state. Mutators
/// (`vector-set!`, `vector-push!`, `hash-set!`, `set-box!`, …) are absent, which
/// is the point — they are rejected by not appearing rather than being listed.
const PURE_BUILTINS: &[&str] = &[
    "quotient",
    "remainder",
    "modulo",
    "floor",
    "ceiling",
    "truncate",
    "number?",
    "complex?",
    "real?",
    "rational?",
    "int?",
    "integer?",
    "exact-integer?",
    "positive?",
    "negative?",
    "exact?",
    "string?",
    "boolean?",
    "list?",
    "pair?",
    "null?",
    "zero?",
    "even?",
    "odd?",
    "not",
    "eq?",
    "eqv?",
    "equal?",
    "string-append",
    "to-string",
    "string",
    "string-length",
    "utf8-length",
    "string=?",
    "string-ci=?",
    "string<?",
    "string-ci<?",
    "string<=?",
    "string-ci<=?",
    "string>?",
    "string-ci>?",
    "string>=?",
    "string-ci>=?",
    "substring",
    "string-ref",
    "string->list",
    "string->vector",
    "string->bytes",
    "string->number",
    "string->int",
    "number->string",
    "int->string",
    "string->symbol",
    "symbol->string",
    "string-upcase",
    "string-downcase",
    "string-foldcase",
    "starts-with?",
    "ends-with?",
    "string-contains?",
    "string-replace",
    "string-push",
    "make-string",
    "split-whitespace",
    "split-once",
    "split-many",
    "string-join",
    "trim",
    "trim-start",
    "trim-end",
    "trim-start-matches",
    "trim-end-matches",
    "char-upcase",
    "char-downcase",
    "char-foldcase",
    "char-digit?",
    "char-whitespace?",
    "char->number",
    "char->integer",
    "integer->char",
    "char=?",
    "char-ci=?",
    "list",
    "car",
    "cdr",
    "cons",
    "length",
    "list-ref",
    "append",
    "reverse",
    "member",
    "memq",
    "list-contains",
    "second",
    "third",
    "take",
    "list-tail",
    "list-drop",
    "try-list-ref",
    "list-chunks",
    "list->string",
    "list->vector",
    "empty?",
    "hash",
    "hash-ref",
    "hash-try-get",
    "hash-length",
    "hash-contains?",
    "hash-empty?",
    "hash-insert",
    "hash-remove",
    "hash-clear",
    "hash-union",
    "immutable-vector",
    "make-immutable-vector",
    "vector-ref",
    "vector-length",
    "immutable-vector->list",
    "immutable-vector->string",
    "immutable-vector-copy",
    "immutable-vector-append",
    "immutable-vector-push",
    "immutable-vector-rest",
    "immutable-vector-take",
    "immutable-vector-drop",
];

/// Higher-order functions.
///
/// These call a function they are handed, which is only safe because every
/// identifier is checked wherever it appears — see [`validate_expr`]. Passing
/// `vector-set!` to `map` fails on the argument, not on the call.
const HIGHER_ORDER_FUNCTIONS: &[&str] = &[
    "map",
    "filter",
    "foldl",
    "fold",
    "reduce",
    "apply",
    "for-each",
    "range",
    "first",
    "rest",
    "last",
    "list-sort",
    "#%list-sort",
];

/// Special forms Steel leaves in the expanded tree that carry no global effect.
///
/// `%plain-let` is what both `let` and an immediately-applied `lambda` expand
/// into. `void` is what `when` / `unless` put in the branch they do not take.
const PURE_SPECIAL_FORMS: &[&str] = &["%plain-let", "if", "begin", "and", "or", "void"];

fn is_allowed_name(name: &str) -> bool {
    REGISTERED_FUNCTIONS.contains(&name)
        || DECIMAL_FUNCTIONS.contains(&name)
        || PURE_BUILTINS.contains(&name)
        || HIGHER_ORDER_FUNCTIONS.contains(&name)
        || PURE_SPECIAL_FORMS.contains(&name)
}

/// Names bound by enclosing `lambda` parameters and `let` bindings.
///
/// Expansion renames locals (`x` becomes `##x2`), but this tracks the binding
/// forms rather than trusting that convention.
#[derive(Default)]
struct Scope {
    bound: Vec<String>,
}

impl Scope {
    fn contains(&self, name: &str) -> bool {
        self.bound.iter().any(|bound| bound == name)
    }

    /// Runs `body` with `names` in scope, then pops them again.
    fn with<T>(&mut self, names: Vec<String>, body: impl FnOnce(&mut Self) -> T) -> T {
        let depth = self.bound.len();
        self.bound.extend(names);
        let result = body(self);
        self.bound.truncate(depth);
        result
    }
}

/// Collects the identifier names a binding position introduces.
fn bound_names<'a>(exprs: impl Iterator<Item = &'a ExprKind>) -> Vec<String> {
    exprs
        .filter_map(|expr| match expr {
            ExprKind::Atom(atom) => atom.ident().map(|ident| ident.to_string()),
            _ => None,
        })
        .collect()
}

/// Expands `script` on `engine` and rejects it unless every construct is allowed.
///
/// Expansion is read-only with respect to the engine: it takes the compiler lock
/// and interns sources, but installs no bindings.
fn validate_script_against_whitelist(engine: &mut Engine, script: &str) -> Result<(), String> {
    let expanded = engine.emit_expanded_ast(script, None).map_err(|error| {
        crate::i18n::text_args(
            "server-detail-9b701d2e825e",
            &[("detail0", format!("{}", error))],
        )
    })?;

    let mut scope = Scope::default();
    for expr in &expanded {
        validate_expr(expr, &mut scope)?;
    }

    Ok(())
}

/// Validates the exact transformed script before it is stored.
///
/// Runtime execution trusts scripts loaded from `table_scripts`, avoiding an
/// extra parse, expansion and validation on every table-data write.
pub(crate) fn validate_script_before_storage(script: &str) -> Result<(), tonic::Status> {
    let mut engine = catch_unwind(AssertUnwindSafe(Engine::new)).map_err(|payload| {
        crate::error::internal(format!(
            "Failed to initialize Steel validation engine: {}",
            crate::error::panic_detail(payload.as_ref())
        ))
    })?;
    validate_script_against_whitelist(&mut engine, script).map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-3b17872c1a2f",
            &[("detail0", format!("{}", error))],
        )
    })
}

fn validate_expr(expr: &ExprKind, scope: &mut Scope) -> Result<(), String> {
    match expr {
        // Every identifier is checked, wherever it appears — not just in call
        // position. Otherwise `(map vector-set! rows)` would pass: `map` is
        // allowed and `vector-set!` would never be looked at. Checking arguments
        // too is what makes higher-order functions safe to allow.
        ExprKind::Atom(atom) => match atom.ident() {
            None => Ok(()), // a literal: number, string, boolean, character
            Some(ident) => {
                let name = ident.to_string();
                if scope.contains(&name) || is_allowed_name(&name) {
                    Ok(())
                } else {
                    Err(crate::i18n::text_args(
                        "server-template-de8e03ce1935",
                        &[("v0", format!("{}", name))],
                    ))
                }
            }
        },

        // Bindings and imports are rejected structurally rather than by name, so
        // it does not matter which surface form produced them. This is what
        // stops `struct`: it expands into `Define`s and a `Set`.
        ExprKind::Define(_) => Err("Table scripts may not define values".to_string()),
        ExprKind::Set(_) => Err("Table scripts may not assign to bindings".to_string()),
        ExprKind::Macro(_) | ExprKind::SyntaxRules(_) => {
            Err("Table scripts may not define macros".to_string())
        }
        ExprKind::Require(_) => Err("Table scripts may not require modules".to_string()),
        ExprKind::Return(_) => Err("Table scripts may not use `return`".to_string()),

        ExprKind::If(node) => {
            validate_expr(&node.test_expr, scope)?;
            validate_expr(&node.then_expr, scope)?;
            validate_expr(&node.else_expr, scope)
        }
        ExprKind::Begin(node) => node
            .exprs
            .iter()
            .try_for_each(|expr| validate_expr(expr, scope)),

        // Binding values are evaluated in the enclosing scope; only the body
        // sees the new names.
        ExprKind::Let(node) => {
            for (_, value) in &node.bindings {
                validate_expr(value, scope)?;
            }
            let names = bound_names(node.bindings.iter().map(|(binding, _)| binding));
            scope.with(names, |scope| validate_expr(&node.body_expr, scope))
        }

        ExprKind::LambdaFunction(node) => {
            let names = bound_names(node.args.iter());
            scope.with(names, |scope| validate_expr(&node.body, scope))
        }

        // Quoted data is inert: it is never evaluated, so its contents cannot
        // call anything.
        ExprKind::Quote(_) => Ok(()),

        ExprKind::Vector(node) => node
            .args
            .iter()
            .try_for_each(|expr| validate_expr(expr, scope)),

        ExprKind::List(list) => {
            let Some(head) = list.args.first() else {
                return Ok(());
            };

            // The head must be something we can name-check or a lambda being
            // applied directly. A computed head such as
            // `((if cond + vector-set!) x y)` is rejected: its value is not
            // known until run time, so the allow-list cannot cover it.
            match head {
                ExprKind::Atom(_) | ExprKind::LambdaFunction(_) => {}
                _ => {
                    return Err(
                        "Table scripts may only call named functions, not computed expressions"
                            .to_string(),
                    );
                }
            }

            list.args
                .iter()
                .try_for_each(|expr| validate_expr(expr, scope))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine() -> Engine {
        Engine::new()
    }

    fn check(script: &str) -> Result<(), String> {
        let transformed = crate::steel::decimal_transform::transform(script)?;
        validate_script_against_whitelist(&mut engine(), &transformed)
    }

    #[test]
    fn accepts_the_production_order_line_scripts() {
        check(
            r#"(money-mul (steel_get_column "sales_order_lines" "unit_price")
                          (steel_get_column "sales_order_lines" "quantity"))"#,
        )
        .expect("line-total script must stay valid");
        check(r#"(quantity-add "products" "stock" (steel_get_column "sales_order_lines" "quantity"))"#)
            .expect("stock projection script must stay valid");
    }

    #[test]
    fn accepts_ordinary_arithmetic_and_control_flow() {
        check("(if (> 2 1) (* 5 5) 0)").expect("conditionals must stay valid");
        check("(let ((x 5)) (* x 2))").expect("let must stay valid");
        check(r#"(string-append "a" "b")"#).expect("string building must stay valid");
    }

    #[test]
    fn raw_decimal_operations_are_not_allowlisted() {
        for name in [
            "+", "-", "*", "/", "^", "**", "pow", "sqrt", "ln", "log", "log10", "exp", "sin",
            "cos", "tan", ">", "<", "=", ">=", "<=", "abs", "min", "max", "round",
        ] {
            assert!(
                !is_allowed_name(name),
                "{name} must reach execution only through its decimal replacement"
            );
        }
    }

    #[test]
    fn native_float_builtins_are_not_allowlisted() {
        for name in [
            "expt",
            "exact->inexact",
            "inexact->exact",
            "float?",
            "nan?",
            "inexact?",
            "finite?",
            "infinite?",
        ] {
            assert!(
                !is_allowed_name(name),
                "{name} must not expose native floating-point values to table scripts"
            );
        }
    }

    #[test]
    fn accepts_pure_string_list_hash_and_vector_operations() {
        for script in [
            r#"(starts-with? (trim " abc ") "a")"#,
            r#"(string-join (split-whitespace "a b") "-")"#,
            r#"(second (list "a" "b" "c"))"#,
            r#"(list-contains (list "a" "b") "b")"#,
            r#"(hash-ref (hash 'a "value") 'a)"#,
            r#"(hash-contains? (hash 'a "value") 'a)"#,
            r#"(vector-ref (immutable-vector "a" "b") 0)"#,
            r#"(immutable-vector->list (immutable-vector "a" "b"))"#,
            r#"(positive? 1)"#,
        ] {
            check(script).unwrap_or_else(|error| panic!("{script} must stay valid: {error}"));
        }
    }

    /// None of these appear on the allow-list, and none need to: they are macros
    /// that expand into `if` before validation sees them. Checking the expanded
    /// tree instead of the source is what makes that work — a deny-list over
    /// surface syntax would have to know each one by name.
    #[test]
    fn accepts_control_flow_that_expands_into_if() {
        for script in [
            r#"(if (> 1 2) "a" "b")"#,
            r#"(if (> 1 2) "a" (if (> 3 4) "b" "c"))"#,
            r#"(cond [(> 1 2) "a"] [(> 3 4) "b"] [else "c"])"#,
            r#"(when (> 2 1) 5)"#,
            r#"(unless (> 2 1) 5)"#,
            r#"(case 2 [(1) "one"] [(2) "two"] [else "other"])"#,
            r#"(let* ((x 1) (y 2)) (+ x y))"#,
            r#"(and (> 2 1) (or #f (< 1 2)))"#,
            r#"(not (> 2 1))"#,
        ] {
            check(script).unwrap_or_else(|error| panic!("{script} must stay valid: {error}"));
        }
    }

    #[test]
    fn accepts_higher_order_functions_over_lambdas() {
        for script in [
            r#"(map (lambda (x) (* x 2)) (list 1 2 3))"#,
            r#"(filter (lambda (x) (> x 1)) (list 1 2 3))"#,
            r#"(foldl string-append "" (list "a" "b"))"#,
            r#"(apply string-append (list "a" "b"))"#,
            r#"(reduce string-append "" (list "a" "b"))"#,
            r#"(let ((rate 2)) (map (lambda (line) (* line rate)) (list 1 2)))"#,
        ] {
            check(script).unwrap_or_else(|error| panic!("{script} must be valid: {error}"));
        }
    }

    /// Higher-order functions call whatever they are given, so an identifier in
    /// argument position is as dangerous as one in call position. This is the
    /// case that forced identifier checking everywhere rather than only on heads.
    #[test]
    fn rejects_an_unsafe_function_passed_as_a_value() {
        for script in [
            "(map vector-set! (list 1 2))",
            "(apply vector-set! (list 1 2))",
            "(foldl hash-set! 0 (list 1))",
            "(filter set-box! (list 1))",
        ] {
            let error = check(script).expect_err(&format!("{script} must be rejected"));
            assert!(
                error.contains("identifier"),
                "expected an identifier rejection for {script}, got: {error}"
            );
        }
    }

    /// Lambda parameters and `let` bindings shadow nothing dangerous, but they
    /// do have to be accepted — a script's own names are not on any list.
    #[test]
    fn accepts_locally_bound_names_without_listing_them() {
        check("(let ((subtotal 5) (tax 2)) (+ subtotal tax))")
            .expect("let-bound names must be usable");
        check("(map (lambda (unit-price) (* unit-price 2)) (list 1))")
            .expect("lambda parameters must be usable");
    }

    /// Scope is popped on the way out, so a name bound in one branch is not
    /// visible to a later sibling.
    #[test]
    fn a_binding_does_not_leak_out_of_its_body() {
        check("(begin (let ((x 1)) x) x)").expect_err("a let-bound name must not escape its body");
    }

    /// A realistic computed column: branch on a related value, do money maths in
    /// each arm.
    #[test]
    fn accepts_a_conditional_money_calculation() {
        check(
            r#"(if (money-gt (steel_get_column "sales_order_lines" "line_total")
                             (money-new "100.00" "EUR"))
                   (money-mul (steel_get_column "sales_order_lines" "line_total") 2)
                   (steel_get_column "sales_order_lines" "line_total"))"#,
        )
        .expect("conditional money maths must stay valid");
    }

    /// The form that motivated this module: it passes the deny-list validator and
    /// rebinds a registered native for as long as the engine lives.
    #[test]
    fn rejects_struct_which_the_deny_list_allows() {
        super::super::safety::validate_script_is_read_only("(struct money-mul (a))")
            .expect("the deny-list validator accepts struct, which is why this module exists");

        let error = check("(struct money-mul (a))").expect_err("struct must be rejected");
        assert!(
            error.contains("define"),
            "expected a define rejection, got: {error}"
        );
    }

    #[test]
    fn rejects_mutation_the_deny_list_misses() {
        for script in [
            "(vector-push! (mutable-vector) 1)",
            "(vector-swap! (mutable-vector 1 2) 0 1)",
            "(bytes-push! (bytes 1) 2)",
            "(hashset-insert (hashset) 1)",
        ] {
            check(script).expect_err(&format!("{script} must be rejected"));
        }
    }

    #[test]
    fn rejects_the_forms_the_deny_list_already_caught() {
        for script in [
            "(define zzz 1)",
            "(set! zzz 1)",
            r#"(eval "1")"#,
            r#"(require "steel/base")"#,
        ] {
            check(script).expect_err(&format!("{script} must be rejected"));
        }
    }

    /// Naming a function in head position is the only way to call it, so both
    /// routes around that have to close: computing the head, and binding the
    /// function to a local first.
    #[test]
    fn rejects_indirect_calls_that_would_bypass_the_allow_list() {
        check(r#"((if (> (string-length "ab") 1) + vector-set!) 2 3)"#)
            .expect_err("a computed head must be rejected");
        check("(let ((f vector-set!)) (f 2 3))")
            .expect_err("calling through a local binding must be rejected");
    }

    /// A head the optimiser folds to a constant is judged on what is left, not
    /// on what was written: `(if #t + *)` becomes `+` before validation sees it.
    #[test]
    fn accepts_a_head_the_optimiser_folds_to_an_allowed_function() {
        check(r#"((if #t string-append string-join) "a" "b")"#)
            .expect("folds to an allowed function");
    }

    #[test]
    fn validation_does_not_contaminate_the_engine() {
        let mut engine = engine();
        let before: Vec<_> = engine.globals().clone();
        let _ = validate_script_against_whitelist(&mut engine, "(struct money-mul (a))");
        assert_eq!(
            *engine.globals(),
            before,
            "expanding a script must not install bindings on the engine"
        );
    }
}
