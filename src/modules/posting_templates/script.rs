//! Line amounts are Steel scripts. Authors refer to template inputs as `$key`;
//! the stored script is rewritten into the same runtime form table scripts use,
//! so it runs on the shared sandbox, decimal and money builtins.

use std::collections::{BTreeSet, HashMap, HashSet};

use common::proto::komp_ac::table_definition::MoneyRounding;
use steel::compiler::passes::VisitorMutUnitRef;
use steel::parser::ast::{Atom, List, Quote};
use steel::parser::parser::Parser;
use steel::parser::tokens::TokenType;
use tonic::{Code, Status};

use crate::column_types::money::{IsoMoney, money_from_decimal, parse_decimal_exact};
use crate::steel::{ScriptValue, SteelContext};

use super::model::InputKey;

/// The pseudo-table under which input values are exposed to `steel_get_column`.
pub(super) const INPUT_TABLE: &str = "input";

/// Builtins that are valid in table scripts but read other records or record
/// ledger effects. An amount depends on the template inputs only.
const FORBIDDEN: &[&str] = &[
    "steel_get_column",
    "steel_related_aggregate",
    "steel_related_count_rows",
    "steel_related_exists",
    "quantity-add",
    "quantity-subtract",
    "boolean-contribute",
];

pub(super) type ScriptInputs = HashMap<(String, String), ScriptValue>;

#[derive(Clone, Debug)]
pub(super) struct AmountScript {
    executable: String,
    inputs: BTreeSet<InputKey>,
}

impl AmountScript {
    /// Parses a script that is being saved, including the sandbox allow-list
    /// check, which builds a Steel engine and is too slow for every apply.
    pub(super) fn parse(source: &str) -> Result<Self, Status> {
        let script = Self::stored(source)?;
        crate::steel::sandbox::whitelist::validate_script_before_storage(&script.executable)?;
        Ok(script)
    }

    /// Parses a script that passed [`Self::parse`] when it was saved, as table
    /// scripts are trusted once stored.
    pub(super) fn stored(source: &str) -> Result<Self, Status> {
        crate::steel::sandbox::safety::validate_script_is_read_only(source)
            .map_err(|error| script_error(&error))?;
        let (rewritten, names) = rewrite_inputs(source).map_err(|error| script_error(&error))?;
        let inputs = names
            .iter()
            .map(|name| InputKey::parse(name))
            .collect::<Result<_, _>>()?;
        let executable = crate::steel::decimal_transform::transform(&rewritten)
            .map_err(|error| script_error(&error))?;
        Ok(Self { executable, inputs })
    }

    pub(super) fn inputs(&self) -> impl Iterator<Item = &InputKey> {
        self.inputs.iter()
    }

    /// Runs the script and returns its last value as money in `currency`,
    /// rounded half-up to the currency's minor unit like every ledger amount.
    pub(super) async fn evaluate(
        &self,
        inputs: &ScriptInputs,
        currency: &str,
    ) -> Result<IsoMoney, Status> {
        let context = SteelContext::new(
            inputs.clone(),
            HashMap::new(),
            HashSet::new(),
            Some(currency.to_string()),
        )
        .with_money_rounding(MoneyRounding::HalfUp);
        let (values, effects) = crate::steel::execution::execute_script_with_reused_engine(
            self.executable.clone(),
            "STRINGS",
            context,
        )
        .await
        .map_err(|error| script_error(&error.to_string()))?
        .into_strings_and_ledger_effects();
        if !effects.is_empty() {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-972100101be0",
            ));
        }
        let amount = values
            .last()
            .ok_or_else(|| crate::i18n::status(Code::InvalidArgument, "server-ec65697ba18e"))?;
        parse_decimal_exact(amount)
            .and_then(|amount| money_from_decimal(amount, currency))
            .map_err(|error| script_error(&error))
    }
}

fn script_error(detail: &str) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-template-14a4a2e35857",
        &[("detail0", detail.to_string())],
    )
}

/// Replaces each `$key` identifier with a read of that input and returns the
/// referenced keys. Quoted data and string literals are left untouched.
fn rewrite_inputs(script: &str) -> Result<(String, BTreeSet<String>), String> {
    let expressions = Parser::parse(script).map_err(|error| error.to_string())?;
    let mut rewriter = InputRewriter {
        edits: Vec::new(),
        inputs: BTreeSet::new(),
        forbidden: None,
    };
    for expression in &expressions {
        rewriter.visit(expression);
    }
    if let Some(name) = rewriter.forbidden {
        return Err(format!(
            "'{name}' cannot be used in a posting template amount"
        ));
    }
    rewriter.edits.sort_by_key(|(start, _, _)| *start);
    let mut output = String::with_capacity(script.len());
    let mut cursor = 0;
    for (start, end, replacement) in rewriter.edits {
        output.push_str(&script[cursor..start]);
        output.push_str(&replacement);
        cursor = end;
    }
    output.push_str(&script[cursor..]);
    Ok((output, rewriter.inputs))
}

struct InputRewriter {
    edits: Vec<(usize, usize, String)>,
    inputs: BTreeSet<String>,
    forbidden: Option<String>,
}

impl<'a> VisitorMutUnitRef<'a> for InputRewriter {
    fn visit_list(&mut self, list: &'a List) {
        for argument in &list.args {
            self.visit(argument);
        }
    }

    fn visit_atom(&mut self, atom: &'a Atom) {
        let TokenType::Identifier(name) = &atom.syn.ty else {
            return;
        };
        let name = name.resolve();
        if let Some(input) = name.strip_prefix('$') {
            // Every referenced name is returned, and the caller rejects any
            // that is not a valid input key. Only valid keys, which never need
            // escaping, are spliced into the script.
            if InputKey::parse(input).is_ok() {
                let replacement = format!("(steel_get_column \"{INPUT_TABLE}\" \"{input}\")");
                self.edits.push((
                    atom.syn.span.start as usize,
                    atom.syn.span.end as usize,
                    replacement,
                ));
            }
            self.inputs.insert(input.to_string());
        } else if FORBIDDEN.contains(&name) && self.forbidden.is_none() {
            self.forbidden = Some(name.to_string());
        }
    }

    fn visit_quote(&mut self, _quote: &'a Quote) {}
}
