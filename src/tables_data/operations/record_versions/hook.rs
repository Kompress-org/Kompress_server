//! Version actions run in an isolated Steel context after settlement. Only
//! allowlisted expressions reach the VM. Names and record values enter as
//! bindings, never as executable text. Form previews have no such context.
use std::collections::{BTreeMap, BTreeSet};

use common::field_type::FieldType;
use steel::parser::{ast::ExprKind, parser::Parser};
use steel::rvals::SteelVal;
use steel::steel_vm::{engine::Engine, register_fn::RegisterFn};
use tonic::{Code, Status};

use crate::catalog::shared::{column_mapping::TableColumnMapping, row_data::ColumnNames};

#[derive(Debug, PartialEq)]
pub(super) enum Action {
    Manual,
    Button(String),
    Event(Condition, String),
}

#[derive(Debug, PartialEq)]
pub(super) enum Condition {
    Changed(String),
    ChangedTo(String, String),
    Equal(String, String),
    All(Vec<Condition>),
    Any(Vec<Condition>),
    Not(Box<Condition>),
}

pub(super) type Bindings = BTreeMap<String, i64>;
type Changes = BTreeMap<i64, (Option<String>, Option<String>)>;

pub(super) fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-version-hook-invalid")
}

pub(super) fn name(value: &str) -> Result<String, Status> {
    let value = value.trim();
    if value.is_empty() || value.chars().count() > 160 || value.chars().any(char::is_control) {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-version-name-invalid",
        ));
    }
    Ok(value.to_owned())
}

fn args<'a>(expr: &'a ExprKind, function: &str) -> Option<&'a [ExprKind]> {
    let ExprKind::List(list) = expr else {
        return None;
    };
    (list.first_ident()?.resolve() == function).then(|| &list.args[1..])
}

fn literal(expr: &ExprKind) -> Result<String, Status> {
    expr.to_string_literal().ok_or_else(invalid)
}

fn create_version(expr: &ExprKind) -> Result<String, Status> {
    let Some([label]) = args(expr, "create-version") else {
        return Err(invalid());
    };
    name(&literal(label)?)
}

impl Condition {
    fn parse(expr: &ExprKind, depth: u8) -> Result<Self, Status> {
        if depth > 16 {
            return Err(invalid());
        }
        if let Some([field, value]) = args(expr, "changed-to?") {
            return Ok(Self::ChangedTo(literal(field)?, literal(value)?));
        }
        if let Some([field]) = args(expr, "changed?") {
            return Ok(Self::Changed(literal(field)?));
        }
        if let Some([column, value]) = args(expr, "equal?")
            && let Some([field]) = args(column, "steel_get_column")
        {
            return Ok(Self::Equal(literal(field)?, literal(value)?));
        }
        if let Some([child]) = args(expr, "not") {
            return Ok(Self::Not(Box::new(Self::parse(child, depth + 1)?)));
        }
        let all = args(expr, "and");
        let children = all.or_else(|| args(expr, "or")).ok_or_else(invalid)?;
        if children.len() < 2 {
            return Err(invalid());
        }
        let children = children
            .iter()
            .map(|child| Self::parse(child, depth + 1))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(if all.is_some() {
            Self::All(children)
        } else {
            Self::Any(children)
        })
    }

    fn bind(
        &self,
        names: &ColumnNames,
        columns: &[TableColumnMapping],
        out: &mut Bindings,
    ) -> Result<(), Status> {
        let (column, expected) = match self {
            Self::Changed(column) => (column, None),
            Self::ChangedTo(column, value) | Self::Equal(column, value) => (column, Some(value)),
            Self::All(children) | Self::Any(children) => {
                for child in children {
                    child.bind(names, columns, out)?;
                }
                return Ok(());
            }
            Self::Not(child) => return child.bind(names, columns, out),
        };
        let physical = names.physical(column)?;
        let field = columns
            .iter()
            .find(|c| c.physical_name == physical)
            .ok_or_else(invalid)?;
        if field.field_type == FieldType::ChildReference {
            return Err(invalid());
        }
        if let Some(value) = expected {
            match &field.field_type {
                FieldType::Text => (),
                FieldType::EnumLedger(options) if options.position(value).is_some() => (),
                FieldType::Boolean if matches!(value.as_str(), "true" | "false") => (),
                FieldType::Int | FieldType::BigInt if value.parse::<i64>().is_ok() => (),
                _ => return Err(invalid()),
            }
        }
        out.insert(column.clone(), field.id);
        Ok(())
    }

    fn program(&self, program: &mut Program, previous: bool) -> String {
        match self {
            Self::Changed(_) | Self::ChangedTo(_, _) if previous => "#f".into(),
            Self::Changed(field) => format!("(changed? {})", program.literal(field)),
            Self::ChangedTo(field, value) => format!(
                "(changed-to? {} {})",
                program.literal(field),
                program.literal(value)
            ),
            Self::Equal(field, value) => {
                let read = if previous {
                    "previous-column"
                } else {
                    "steel_get_column"
                };
                format!(
                    "(equal? ({read} {}) {})",
                    program.literal(field),
                    program.literal(value)
                )
            }
            Self::All(children) | Self::Any(children) => {
                let op = if matches!(self, Self::All(_)) {
                    "and"
                } else {
                    "or"
                };
                let tests = children
                    .iter()
                    .map(|child| child.program(program, previous))
                    .collect::<Vec<_>>();
                format!("({op} {})", tests.join(" "))
            }
            Self::Not(child) => format!("(not {})", child.program(program, previous)),
        }
    }
}

pub(super) fn parse(script: &str) -> Result<Vec<Action>, Status> {
    if script.len() > 4096 {
        return Err(invalid());
    }
    if script.trim().is_empty() {
        return Ok(Vec::new());
    }
    let expressions = Parser::parse(script).map_err(|_| invalid())?;
    if expressions.is_empty() || expressions.len() > 32 {
        return Err(invalid());
    }
    let mut actions = Vec::new();
    for expr in &expressions {
        let action = if let Some([guard, body]) = args(expr, "when") {
            Action::Event(Condition::parse(guard, 0)?, create_version(body)?)
        } else if let Some([]) = args(expr, "create-version") {
            Action::Manual
        } else {
            Action::Button(create_version(expr)?)
        };
        if actions.contains(&action) {
            return Err(invalid());
        }
        actions.push(action);
    }
    Ok(actions)
}

pub(super) fn bind(actions: &[Action], columns: &[TableColumnMapping]) -> Result<Bindings, Status> {
    let names = ColumnNames::from_mappings(columns)?;
    let mut bindings = Bindings::new();
    for action in actions {
        if let Action::Event(condition, _) = action {
            condition.bind(&names, columns, &mut bindings)?;
        }
    }
    Ok(bindings)
}

struct Program {
    engine: Engine,
    next: usize,
}

impl Program {
    fn literal(&mut self, value: &str) -> String {
        self.next += 1;
        let key = format!("version-literal-{}", self.next);
        self.engine
            .register_value(&key, SteelVal::StringV(value.to_owned().into()));
        key
    }
}

fn fired(
    actions: Vec<Action>,
    bindings: &Bindings,
    changes: &Changes,
) -> Result<BTreeSet<String>, Status> {
    let mut values = BTreeMap::new();
    for (column, id) in bindings {
        values.insert(column.clone(), changes.get(id).ok_or_else(invalid)?.clone());
    }
    let mut engine = Engine::new();
    let values = std::sync::Arc::new(values);
    let transitions = values.clone();
    engine.register_fn("changed-to?", move |column: String, value: String| {
        transitions
            .get(&column)
            .is_some_and(|(old, new)| old != new && new.as_ref() == Some(&value))
    });
    let changes = values.clone();
    engine.register_fn("changed?", move |column: String| {
        changes.get(&column).is_some_and(|(old, new)| old != new)
    });
    let previous = values.clone();
    engine.register_fn("previous-column", move |column: String| {
        previous
            .get(&column)
            .and_then(|pair| pair.0.clone())
            .map_or(SteelVal::BoolV(false), |v| SteelVal::StringV(v.into()))
    });
    engine.register_fn("steel_get_column", move |column: String| {
        values
            .get(&column)
            .and_then(|pair| pair.1.clone())
            .map_or(SteelVal::BoolV(false), |v| SteelVal::StringV(v.into()))
    });
    // The effect is a request. Only the transaction owner can commit it.
    engine.register_fn("create-version", |label: String| label);
    let mut program = Program { engine, next: 0 };
    let mut code = String::new();
    for action in actions {
        let Action::Event(condition, name) = action else {
            continue;
        };
        let before = condition.program(&mut program, true);
        let after = condition.program(&mut program, false);
        let label = program.literal(&name);
        code.push_str(&format!(
            "(if (and {after} (not {before})) (create-version {label}) #f)\n"
        ));
    }
    let mut requests = BTreeSet::new();
    if !code.is_empty() {
        for value in program
            .engine
            .compile_and_run_raw_program(code)
            .map_err(|_| invalid())?
        {
            match value {
                SteelVal::StringV(label) => {
                    requests.insert(label.to_string());
                }
                SteelVal::BoolV(false) => (),
                _ => return Err(invalid()),
            }
        }
    }
    Ok(requests)
}

pub(super) async fn evaluate(
    script: String,
    bindings: Bindings,
    changes: Changes,
) -> Result<BTreeSet<String>, Status> {
    tokio::task::spawn_blocking(move || fired(parse(&script)?, &bindings, &changes))
        .await
        .map_err(crate::error::internal)?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_final_transition_requests_a_version() {
        let code = r#"(create-version "Manual")
            (when (changed-to? "Stav" "k") (create-version "Confirmed"))"#;
        let bindings = Bindings::from([("Stav".into(), 17)]);
        for (old, new, count) in [("v", "k", 1), ("k", "k", 0), ("k", "v", 0)] {
            let rows = BTreeMap::from([(17, (Some(old.into()), Some(new.into())))]);
            let result = fired(parse(code).unwrap(), &bindings, &rows).unwrap();
            assert_eq!(result.len(), count);
            assert!(!result.contains("Manual"));
        }
    }

    #[test]
    fn compound_conditions_only_fire_on_entry_and_deduplicate_same_name() {
        let code = r#"
          (when (and (changed-to? "Status" "ok") (equal? (steel_get_column "Type") "order"))
            (create-version "Issued"))
          (when (equal? (steel_get_column "Status") "ok") (create-version "Issued"))"#;
        let bindings = Bindings::from([("Status".into(), 1), ("Type".into(), 2)]);
        let mut changes = Changes::from([
            (1, (None, Some("ok".into()))),
            (2, (None, Some("order".into()))),
        ]);
        assert_eq!(
            fired(parse(code).unwrap(), &bindings, &changes).unwrap(),
            BTreeSet::from(["Issued".into()])
        );
        changes.insert(1, (Some("ok".into()), Some("ok".into())));
        assert!(
            fired(parse(code).unwrap(), &bindings, &changes)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn rejects_arbitrary_code_and_invalid_action_names() {
        for code in [
            r#"(create-version " ")"#,
            r#"(create-version (steel_get_column "Name"))"#,
            r#"(when #true (create-version "x"))"#,
            r#"(enum-push "a" "b" "c" "d")"#,
        ] {
            assert!(parse(code).is_err());
        }
    }
}
