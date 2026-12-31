//! What the values of a connection are made of.

use super::*;
use api::value::Kind;
use std::collections::BTreeSet;

/// Every value the rows of this group are made with.
pub(in crate::modules::connect_tables) fn values(group: &api::Group) -> Vec<&api::Value> {
    let mut values = Vec::new();
    for target in &group.targets {
        let remembered = target.remember.iter().flat_map(|remember| &remember.keys);
        let found = target.find.iter().flat_map(|test| &test.pairs);
        let pairs = target.pairs.iter().chain(found).chain(remembered);
        values.extend(pairs.filter_map(|pair| pair.value.as_ref()));
    }
    nested(values)
}

/// These values and all those inside of them.
fn nested(mut pending: Vec<&api::Value>) -> Vec<&api::Value> {
    let mut found = Vec::new();
    while let Some(value) = pending.pop() {
        found.push(value);
        let tests = match &value.kind {
            Some(Kind::Multiply(op) | Kind::Divide(op)) => {
                pending.extend(op.left.as_deref());
                pending.extend(op.right.as_deref());
                continue;
            }
            Some(Kind::First(list)) => {
                pending.extend(&list.values);
                continue;
            }
            Some(Kind::Ask(ask)) => {
                pending.extend(ask.initial.as_deref());
                continue;
            }
            Some(Kind::Lookup(lookup)) => &lookup.find,
            Some(Kind::Child(child)) => &child.find,
            Some(Kind::Reduced(reduced)) => &reduced.find,
            _ => continue,
        };
        let pairs = tests.iter().flat_map(|test| &test.pairs);
        pending.extend(pairs.filter_map(|pair| pair.value.as_ref()));
    }
    found
}

pub(super) fn reads_child(value: &api::Value) -> bool {
    nested(vec![value]).iter().any(|v| matches!(v.kind, Some(Kind::Child(_))))
}

pub(super) fn asks(value: &api::Value) -> bool {
    nested(vec![value]).iter().any(|v| matches!(v.kind, Some(Kind::Ask(_))))
}

/// The questions about a number something is counted with, such as the pieces
/// in a package, for which the connection only suggests a fixed one.
pub(super) fn suggested(group: &api::Group) -> BTreeSet<String> {
    let operands = values(group)
        .into_iter()
        .filter_map(|value| match &value.kind {
            Some(Kind::Multiply(op) | Kind::Divide(op)) => {
                Some([op.left.as_deref(), op.right.as_deref()])
            }
            _ => None,
        });
    let asked = operands
        .flatten()
        .flatten()
        .filter_map(|value| match &value.kind {
            Some(Kind::Ask(ask)) => Some(&**ask),
            _ => None,
        });
    let fixed = |ask: &&api::Ask| {
        nested(ask.initial.as_deref().into_iter().collect())
            .iter()
            .any(|value| matches!(value.kind, Some(Kind::Fixed(_))))
    };
    asked.filter(fixed).map(|ask| ask.key.clone()).collect()
}
