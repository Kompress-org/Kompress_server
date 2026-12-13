//! Turning a script between the words people write and the names the server
//! keeps.
//!
//! A column has two names: the alias its owner chose, which they may change
//! whenever they like, and the real name it was created with, which never
//! changes. Everything outside the server speaks aliases and knows nothing of
//! the other; everything stored inside it speaks real names, so that renaming
//! an alias is a change to one row and nothing else.
//!
//! A script arrives written in aliases, is stored in real names, and is handed
//! back in whatever aliases the columns carry at that moment.
//!
//! Only column positions are translated. A table has one name and no alias, so
//! table positions -- an aggregate's table and its anchor, and the script's own
//! table where it reads its own row -- are left alone.
//!
//! Which positions those are is decided by parsing the script, never by
//! searching its text. A comment or a string that happens to spell out a call
//! is not a call, and the parser is the only thing that knows the difference.
//! Rewriting then replaces exactly the source ranges the parser pointed at, so
//! every other byte -- comments, spacing, unrelated strings -- comes through
//! untouched.

use std::collections::HashMap;

use crate::catalog::shared::row_data::ColumnNames;
use sqlx::{Postgres, Transaction};
use steel::compiler::passes::VisitorMutUnitRef;
use steel::parser::ast::{ExprKind, List, Quote};
use steel::parser::parser::Parser;
use tonic::Status;

use crate::script_support::database_calls::{ArgumentRole, nested_expressions_start_at, roles_of};
use crate::script_support::link_resolution::LinkResolver;
use crate::script_support::source_edit::{SourceEdit, apply_edits};

/// Every column name in one profile, plus the links of the table a script
/// belongs to.
#[derive(Debug, Clone)]
pub struct ScriptNaming {
    links: LinkResolver,
    by_table: HashMap<String, ColumnNames>,
}

impl ScriptNaming {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        source_table_id: i64,
    ) -> Result<Self, Status> {
        let links = LinkResolver::load(tx, source_table_id)
            .await
            .map_err(Status::from)?;

        let rows = sqlx::query!(
            r#"SELECT owner.table_name, column_meta.display_name, column_meta.physical_name
               FROM table_definition_columns column_meta
               JOIN table_definitions owner ON owner.id = column_meta.table_definition_id AND owner.deleted = FALSE
               WHERE owner.schema_id = $1 AND column_meta.child_link_column_id IS NULL"#,
            schema_id,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to load column names: {}", error))
        })?;

        let mut by_table: HashMap<String, ColumnNames> = HashMap::new();
        for row in rows {
            let entry = by_table.entry(row.table_name).or_default();
            entry.insert(&row.display_name, &row.physical_name)?;
        }

        Ok(Self { links, by_table })
    }

    /// The real name of a column of the script's own table.
    pub fn own_column_to_stored(&self, alias: &str) -> Result<String, Status> {
        self.column_to_stored(self.links.source_table(), alias)
    }

    /// The alias a column of the script's own table currently carries.
    pub fn own_column_to_alias(&self, physical: &str) -> Result<String, Status> {
        self.column_to_alias(self.links.source_table(), physical)
    }

    /// The real name of a column of any table in this profile.
    pub fn column_to_stored(&self, table: &str, alias: &str) -> Result<String, Status> {
        self.by_table
            .get(table)
            .and_then(|columns| columns.physical(alias).ok())
            .map(str::to_string)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-82dba91f7063",
                    &[("v0", format!("{}", table)), ("v1", format!("{}", alias))],
                )
            })
    }

    /// The alias a column of any table in this profile currently carries.
    pub fn column_to_alias(&self, table: &str, physical: &str) -> Result<String, Status> {
        self.by_table
            .get(table)
            .and_then(|columns| columns.alias(physical).ok())
            .map(str::to_string)
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "'{}' no longer has the column this script reads",
                    table
                ))
            })
    }

    /// The alias for a stored first argument: a link's current alias, or the
    /// script's own table where no link is travelled.
    pub fn anchor_to_alias(&self, stored: &str) -> Result<String, Status> {
        self.anchor(stored, Direction::ToAlias)
            .map(|(_, anchor)| anchor)
    }

    /// The current alias of a stored link column physical name.
    pub fn link_anchor_to_alias(&self, stored: &str) -> Result<String, Status> {
        self.link_anchor(stored, Direction::ToAlias)
            .map(|(_, anchor)| anchor)
    }

    /// Rewrite a script from the aliases it was written in into the names it is
    /// stored under. An alias that names nothing is an error: this runs after
    /// validation, so by here every name is supposed to resolve.
    pub fn to_stored(&self, script: &str) -> Result<String, Status> {
        self.rewrite(script, Direction::ToStored)
    }

    /// Rewrite a stored script into the aliases its columns carry now. This is
    /// the only form anyone outside the server ever sees.
    pub fn to_alias(&self, script: &str) -> Result<String, Status> {
        self.rewrite(script, Direction::ToAlias)
    }

    /// Rewrites any equivalent public spelling to the exact display aliases
    /// currently stored for the referenced columns and links.
    pub fn to_display(&self, script: &str) -> Result<String, Status> {
        self.rewrite(script, Direction::ToDisplay)
    }

    /// The table a strict link anchor names, and the link rewritten for `direction`.
    fn link_anchor(&self, name: &str, direction: Direction) -> Result<(String, String), Status> {
        let resolved = match direction {
            Direction::ToStored | Direction::ToDisplay => self.links.resolve_link(name),
            Direction::ToAlias => self.links.resolve_stored_link(name),
        }
        .map_err(Status::from)?;

        let link = resolved
            .link
            .ok_or_else(|| crate::error::internal("Strict link resolution returned no link"))?;
        let rewritten = match direction {
            Direction::ToStored => link.physical_name,
            Direction::ToAlias | Direction::ToDisplay => link.display_name,
        };
        Ok((resolved.target_table, rewritten))
    }

    /// The table an anchor names, and the anchor rewritten for `direction`.
    fn anchor(&self, name: &str, direction: Direction) -> Result<(String, String), Status> {
        let resolved = match direction {
            Direction::ToStored | Direction::ToDisplay => self.links.resolve(name),
            Direction::ToAlias => self.links.resolve_stored(name),
        }
        .map_err(Status::from)?;

        let rewritten = match (&resolved.link, direction) {
            // No link travelled: the script reads its own row, and named its
            // own table to do it. A table name is the same in both vocabularies.
            (None, _) => resolved.target_table.clone(),
            (Some(link), Direction::ToStored) => link.physical_name.clone(),
            (Some(link), Direction::ToAlias | Direction::ToDisplay) => link.display_name.clone(),
        };
        Ok((resolved.target_table, rewritten))
    }

    fn column(&self, table: &str, name: &str, direction: Direction) -> Result<String, Status> {
        match direction {
            Direction::ToStored => self.column_to_stored(table, name),
            Direction::ToAlias => self.column_to_alias(table, name),
            Direction::ToDisplay => {
                let physical = self.column_to_stored(table, name)?;
                self.column_to_alias(table, &physical)
            }
        }
    }

    fn rewrite(&self, script: &str, direction: Direction) -> Result<String, Status> {
        let expressions = Parser::parse(script).map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-feee6d9dd0c0",
                &[("detail0", format!("{}", error))],
            )
        })?;

        let mut collector = EditCollector {
            naming: self,
            source: script,
            direction,
            edits: Vec::new(),
            error: None,
        };
        for expression in &expressions {
            collector.visit(expression);
        }
        match collector.error {
            Some(error) => Err(error),
            None => apply_edits(script, collector.edits)
                .map_err(|error| crate::error::internal(error.to_string())),
        }
    }

    /// What one named column or link should be called in `direction`.
    fn rename(
        &self,
        list: &List,
        role: ArgumentRole,
        written: &str,
        direction: Direction,
    ) -> Result<String, Status> {
        match role {
            ArgumentRole::OwnColumn => self.column(self.links.source_table(), written, direction),
            ArgumentRole::Link => self
                .link_anchor(written, direction)
                .map(|(_, anchor)| anchor),
            ArgumentRole::ColumnOfLink { anchor } => {
                let (anchor_name, _) = literal_at(list, anchor)?;
                let (table, _) = self.link_anchor(&anchor_name, direction)?;
                self.column(&table, written, direction)
            }
            ArgumentRole::LinkAnchor => self.anchor(written, direction).map(|(_, anchor)| anchor),
            ArgumentRole::ColumnOfAnchor { anchor } => {
                let (anchor_name, _) = literal_at(list, anchor)?;
                let (table, _) = self.anchor(&anchor_name, direction)?;
                self.column(&table, written, direction)
            }
            ArgumentRole::ColumnOfTable { table } => {
                let (table_name, _) = literal_at(list, table)?;
                self.column(&table_name, written, direction)
            }
        }
    }
}

/// Notes where every column name sits in the source, and what belongs there.
///
/// Traversal is Steel's own, so a call reaches this wherever it is written --
/// inside an `if`, a `let`, an arithmetic expression -- and quoted data never
/// does, because quoted data is not code.
struct EditCollector<'a> {
    naming: &'a ScriptNaming,
    source: &'a str,
    direction: Direction,
    edits: Vec<SourceEdit>,
    error: Option<Status>,
}

impl EditCollector<'_> {
    fn note_call(&mut self, list: &List, function: &str) {
        let Some(call) = roles_of(function) else {
            return;
        };
        // A call of the wrong shape is left to the validator that owns the
        // clearer message for it.
        if list.args.len() != call.argument_count {
            return;
        }
        // When a link alias currently shadows the table's own name, a stored
        // legacy `(steel_get_column ...)` cannot be emitted back verbatim
        // without becoming ambiguous outside the server. Upgrade it to the
        // unambiguous form (`steel_get_own_column` or `steel_get_linked_column`).
        if function == "steel_get_column" && self.direction == Direction::ToAlias {
            match self.note_legacy_column_read_to_alias(list) {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    self.error.get_or_insert(error);
                    return;
                }
            }
        }
        for (index, role) in &call.named_columns {
            let noted = literal_at(list, *index).and_then(|(written, (start, end))| {
                let replacement = self.naming.rename(list, *role, &written, self.direction)?;
                Ok(SourceEdit {
                    start,
                    end,
                    replacement: requote(self.source.get(start..end), &replacement),
                })
            });
            match noted {
                Ok(edit) => self.edits.push(edit),
                Err(error) => {
                    self.error.get_or_insert(error);
                    return;
                }
            }
        }
    }

    fn note_legacy_column_read_to_alias(&mut self, list: &List) -> Result<bool, Status> {
        let (anchor_written, (anchor_start, anchor_end)) = literal_at(list, 1)?;
        let (column_written, (column_start, column_end)) = literal_at(list, 2)?;
        let resolved = self
            .naming
            .links
            .resolve_stored(&anchor_written)
            .map_err(Status::from)?;
        match resolved.link {
            None if self.naming.links.has_alias_shadowing_source_table() => {
                let (head_start, _) = head_span(list)?;
                let column_alias =
                    self.naming
                        .column(&resolved.target_table, &column_written, Direction::ToAlias)?;
                self.edits.push(SourceEdit {
                    start: head_start,
                    end: anchor_end,
                    replacement: "steel_get_own_column".to_string(),
                });
                self.edits.push(SourceEdit {
                    start: column_start,
                    end: column_end,
                    replacement: requote(self.source.get(column_start..column_end), &column_alias),
                });
                Ok(true)
            }
            Some(link) if self.naming.links.alias_shadows_source_table(&link.display_name) => {
                let (head_start, head_end) = head_span(list)?;
                let column_alias =
                    self.naming
                        .column(&resolved.target_table, &column_written, Direction::ToAlias)?;
                self.edits.push(SourceEdit {
                    start: head_start,
                    end: head_end,
                    replacement: "steel_get_linked_column".to_string(),
                });
                self.edits.push(SourceEdit {
                    start: anchor_start,
                    end: anchor_end,
                    replacement: requote(
                        self.source.get(anchor_start..anchor_end),
                        &link.display_name,
                    ),
                });
                self.edits.push(SourceEdit {
                    start: column_start,
                    end: column_end,
                    replacement: requote(self.source.get(column_start..column_end), &column_alias),
                });
                Ok(true)
            }
            _ => Ok(false),
        }
    }
}

impl<'a> VisitorMutUnitRef<'a> for EditCollector<'_> {
    fn visit_list(&mut self, list: &'a List) {
        if self.error.is_some() {
            return;
        }
        if let Some(function) = list
            .first_ident()
            .map(|identifier| identifier.resolve().to_string())
        {
            if let Some(first_nested) = nested_expressions_start_at(&function) {
                self.note_call(list, &function);
                for argument in list.args.iter().skip(first_nested) {
                    self.visit(argument);
                }
                return;
            }
            if roles_of(&function).is_some() {
                self.note_call(list, &function);
                return;
            }
        }
        for argument in &list.args {
            self.visit(argument);
        }
    }

    /// Quoted text is data. Whatever it spells, it is never a call.
    fn visit_quote(&mut self, _quote: &'a Quote) {}
}

/// Which way a name is being translated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Direction {
    /// Aliases in, real names out: on the way into storage.
    ToStored,
    /// Real names in, aliases out: on the way to anyone outside.
    ToAlias,
    /// Equivalent public spelling in, exact current display spelling out.
    ToDisplay,
}

/// The source range of a list's head identifier (its function name).
fn head_span(list: &List) -> Result<(usize, usize), Status> {
    let Some(ExprKind::Atom(atom)) = list.args.first() else {
        return Err(crate::error::internal("A call head is not an atom"));
    };
    Ok((atom.syn.span.start as usize, atom.syn.span.end as usize))
}

/// The literal text of an argument and the source range it occupies.
///
/// The range covers the quotes as written, so the replacement is re-quoted the
/// same way rather than assuming a form.
fn literal_at(list: &List, index: usize) -> Result<(String, (usize, usize)), Status> {
    let argument = list.args.get(index).ok_or_else(|| {
        crate::i18n::status(tonic::Code::InvalidArgument, "server-extra-80c6de87ddaa")
    })?;
    let written = argument.to_string_literal().ok_or_else(|| {
        crate::i18n::status(tonic::Code::InvalidArgument, "server-extra-440218e966cb")
    })?;
    let ExprKind::Atom(atom) = argument else {
        return Err(crate::error::internal("A string literal is not an atom"));
    };
    let span = (atom.syn.span.start as usize, atom.syn.span.end as usize);
    Ok((written, span))
}

/// The replacement text for a literal's range. The parser's range takes in
/// the quotes, so they are put back exactly as they were found.
fn requote(written: Option<&str>, replacement: &str) -> String {
    match written {
        Some(written)
            if written.len() >= 2 && written.starts_with('"') && written.ends_with('"') =>
        {
            format!(
                "\"{}\"",
                replacement.replace('\\', "\\\\").replace('"', "\\\"")
            )
        }
        _ => replacement.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn naming() -> ScriptNaming {
        let mut by_table = HashMap::new();
        let mut faktura = ColumnNames::default();
        for (alias, physical) in [("odberatel", "1"), ("dodavatel", "2"), ("total", "3")] {
            faktura.insert(alias, physical).unwrap();
        }
        let mut adresar = ColumnNames::default();
        for (alias, physical) in [("meno", "1"), ("zlava", "2")] {
            adresar.insert(alias, physical).unwrap();
        }
        by_table.insert("faktura".to_string(), faktura);
        by_table.insert("adresar".to_string(), adresar);

        ScriptNaming {
            links: LinkResolver::from_links(
                "faktura",
                &[("odberatel", "adresar", 2), ("dodavatel", "adresar", 2)],
            ),
            by_table,
        }
    }

    #[test]
    fn a_read_through_a_link_is_stored_by_real_names() {
        let stored = naming()
            .to_stored(r#"(steel_get_column "dodavatel" "meno")"#)
            .expect("both names resolve");

        assert_eq!(stored, r#"(steel_get_column "2" "1")"#);
    }

    #[test]
    fn variable_presence_uses_physical_column_names() {
        let mut names = naming();
        let public = r#"(has-var? "total")"#;
        let stored = names.to_stored(public).unwrap();
        assert_eq!(stored, r#"(has-var? "3")"#);
        assert_eq!(names.to_alias(&stored).unwrap(), public);
        let present = crate::steel::builtins::functions::SteelContext::new(
            HashMap::new(),
            HashMap::new(),
            std::collections::HashSet::from(["3".to_string()]),
            None,
        );
        let absent = crate::steel::builtins::functions::SteelContext::new(
            HashMap::new(),
            HashMap::new(),
            std::collections::HashSet::new(),
            None,
        );
        assert!(present.has_variable("3"));
        assert!(!absent.has_variable("3"));
        for unknown in ["3", "missing"] {
            let script = format!(r#"(has-var? "{unknown}")"#);
            assert!(names.to_display(&script).is_err());
            assert!(names.to_stored(&script).is_err());
        }
        assert!(
            names
                .to_stored(r#"(has-var? (string-append "to" "tal"))"#)
                .is_err()
        );
        names
            .by_table
            .get_mut("faktura")
            .unwrap()
            .insert("3", "4")
            .unwrap();
        assert_eq!(
            names.to_stored(r#"(has-var? "3")"#).unwrap(),
            r#"(has-var? "4")"#
        );
    }

    #[test]
    fn equivalent_script_spelling_becomes_the_exact_display_alias() {
        let mut naming = naming();
        let columns = naming.by_table.get_mut("faktura").unwrap();
        columns.insert("TOTAL🙂", "3").unwrap();

        let displayed = naming
            .to_display(r#"(steel_get_column "faktura" "total")"#)
            .unwrap();

        assert_eq!(displayed, r#"(steel_get_column "faktura" "TOTAL🙂")"#);
    }

    #[test]
    fn two_links_to_one_table_stay_apart() {
        let naming = naming();
        let buyer = naming
            .to_stored(r#"(steel_get_column "odberatel" "zlava")"#)
            .unwrap();
        let seller = naming
            .to_stored(r#"(steel_get_column "dodavatel" "zlava")"#)
            .unwrap();

        assert_ne!(buyer, seller, "each link is stored as its own column");
    }

    #[test]
    fn reading_its_own_row_keeps_the_table_name() {
        let stored = naming()
            .to_stored(r#"(steel_get_column "faktura" "total")"#)
            .expect("a table reads its own row without a link");

        assert_eq!(stored, r#"(steel_get_column "faktura" "3")"#);
    }

    #[test]
    fn an_aggregate_translates_its_column_and_leaves_its_tables() {
        let stored = naming()
            .to_stored(r#"(steel_related_aggregate "sum" "adresar" "zlava" "adresar")"#)
            .expect("the aggregate column resolves");

        assert_eq!(
            stored,
            r#"(steel_related_aggregate "sum" "adresar" "2" "adresar")"#
        );
    }

    #[test]
    fn a_quantity_effect_is_stored_by_real_names() {
        let stored = naming()
            .to_stored(r#"(quantity-add "odberatel" "zlava" 1)"#)
            .expect("both names resolve");

        assert_eq!(stored, r#"(quantity-add "1" "2" 1)"#);
    }

    #[test]
    fn every_shape_survives_the_round_trip() {
        let naming = naming();
        for written in [
            r#"(steel_get_column "dodavatel" "meno")"#,
            r#"(steel_get_column "faktura" "total")"#,
            r#"(decimal-mul (steel_get_column "odberatel" "zlava") (steel_get_column "faktura" "total"))"#,
            r#"(steel_related_aggregate "sum" "adresar" "zlava" "adresar")"#,
            r#"(quantity-add "odberatel" "zlava" 1)"#,
        ] {
            let stored = naming.to_stored(written).expect("stores");
            let shown = naming.to_alias(&stored).expect("shows");
            assert_eq!(
                shown, written,
                "a stored script has to read back as written"
            );
        }
    }

    #[test]
    fn an_unknown_column_is_refused_rather_than_left_alone() {
        let error = naming()
            .to_stored(r#"(steel_get_column "dodavatel" "nic")"#)
            .expect_err("a column that does not exist cannot be stored");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    /// The whole point of parsing rather than searching: text that merely looks
    /// like a call is not one.
    #[test]
    fn a_line_comment_is_never_touched() {
        let script =
            "; (steel_get_column \"nesmysl\" \"nic\")\n(steel_get_column \"dodavatel\" \"meno\")";

        let stored = naming()
            .to_stored(script)
            .expect("a name in a comment names nothing and is not looked up");

        assert_eq!(
            stored,
            "; (steel_get_column \"nesmysl\" \"nic\")\n(steel_get_column \"2\" \"1\")"
        );
    }

    #[test]
    fn a_block_comment_is_never_touched() {
        let script = "#| (steel_get_column \"nesmysl\" \"nic\") |#\n(steel_get_column \"dodavatel\" \"meno\")";

        let stored = naming().to_stored(script).expect("a comment is not code");

        assert!(
            stored.contains("#| (steel_get_column \"nesmysl\" \"nic\") |#"),
            "the comment has to survive word for word, got: {stored}"
        );
    }

    #[test]
    fn a_call_inside_a_string_is_data_not_code() {
        let script = r#"(if #true "(steel_get_column \"nesmysl\" \"nic\")" (steel_get_column "dodavatel" "meno"))"#;

        let stored = naming()
            .to_stored(script)
            .expect("a string is a value, whatever it spells");

        assert!(
            stored.contains(r#""(steel_get_column \"nesmysl\" \"nic\")""#),
            "the string has to survive word for word, got: {stored}"
        );
        assert!(stored.contains(r#"(steel_get_column "2" "1")"#));
    }

    #[test]
    fn a_call_split_over_lines_is_still_one_call() {
        let script = "(steel_get_column\n    \"dodavatel\"\n    \"meno\")";

        let stored = naming().to_stored(script).expect("layout is not syntax");

        assert_eq!(stored, "(steel_get_column\n    \"2\"\n    \"1\")");
    }

    #[test]
    fn several_calls_are_all_rewritten_and_the_spacing_kept() {
        let script = "(*  (steel_get_column \"odberatel\" \"zlava\")\n    (steel_get_column \"dodavatel\" \"meno\"))";

        let stored = naming().to_stored(script).expect("both resolve");

        assert_eq!(
            stored,
            "(*  (steel_get_column \"1\" \"2\")\n    (steel_get_column \"2\" \"1\"))"
        );
    }

    /// Spans are byte offsets. Anything multi-byte before a call moves the
    /// bytes without moving the characters, so this is where an offset mistake
    /// would show up.
    #[test]
    fn multi_byte_text_before_a_call_does_not_shift_it() {
        let script = "; poznámka č. 1 — dodávateľ\n(steel_get_column \"dodavatel\" \"meno\")";

        let stored = naming().to_stored(script).expect("the call still resolves");

        assert_eq!(
            stored,
            "; poznámka č. 1 — dodávateľ\n(steel_get_column \"2\" \"1\")"
        );
    }

    #[test]
    fn a_nested_amount_is_rewritten_too() {
        let script = r#"(quantity-add "odberatel" "zlava" (steel_get_column "dodavatel" "meno"))"#;

        let stored = naming().to_stored(script).expect("both calls resolve");

        assert_eq!(
            stored,
            r#"(quantity-add "1" "2" (steel_get_column "2" "1"))"#
        );
    }

    #[test]
    fn everything_outside_the_names_comes_back_byte_for_byte() {
        let naming = naming();
        let script = "; note č.1\n#| blok |#\n(*  (steel_get_column \"odberatel\" \"zlava\")\n    (steel_related_aggregate \"sum\" \"adresar\" \"zlava\" \"adresar\"))";

        let stored = naming.to_stored(script).expect("stores");
        let shown = naming.to_alias(&stored).expect("shows");

        assert_eq!(shown, script, "a round trip has to be the identity");
    }

    #[test]
    fn a_stored_name_that_no_longer_exists_is_reported_not_hidden() {
        let error = naming()
            .to_alias(r#"(steel_get_column "2" "99")"#)
            .expect_err("a column that is gone is a broken invariant, not a display problem");

        assert_eq!(error.code(), tonic::Code::Internal);
    }

    /// A call is a call wherever it is written. `if` is its own kind of node,
    /// not a plain list, and a walk that only knew about lists would miss this.
    #[test]
    fn a_call_nested_in_a_branch_is_still_rewritten() {
        let script = r#"(if (decimal-gt (steel_get_column "faktura" "total") 0) (steel_get_column "dodavatel" "meno") "")"#;

        let stored = naming().to_stored(script).expect("both calls resolve");

        assert_eq!(
            stored,
            r#"(if (decimal-gt (steel_get_column "faktura" "3") 0) (steel_get_column "2" "1") "")"#
        );
    }

    #[test]
    fn link_shadowing_own_table_name_stays_unambiguous_with_explicit_builtins() {
        let mut by_table = HashMap::new();
        let mut tovar = ColumnNames::default();
        for (alias, physical) in [("Tovar", "1"), ("Cena", "2"), ("Kod", "3")] {
            tovar.insert(alias, physical).unwrap();
        }
        let mut sk_osnova = ColumnNames::default();
        for (alias, physical) in [("Kod", "1"), ("Stock", "2")] {
            sk_osnova.insert(alias, physical).unwrap();
        }
        by_table.insert("Tovar".to_string(), tovar);
        by_table.insert("Sk_Osnova".to_string(), sk_osnova);
        let naming = ScriptNaming {
            links: LinkResolver::from_links("Tovar", &[("Tovar", "Sk_Osnova", 2)]),
            by_table,
        };

        // Explicit own-row and linked-row calls round-trip cleanly.
        let explicit = r#"(string-append (steel_get_own_column "Kod") "|" (steel_get_linked_column "Tovar" "Kod"))"#;
        let stored = naming.to_stored(explicit).expect("explicit calls resolve");
        assert_eq!(
            stored,
            r#"(string-append (steel_get_own_column "3") "|" (steel_get_linked_column "1" "1"))"#
        );
        assert_eq!(naming.to_alias(&stored).unwrap(), explicit);
        assert_eq!(naming.to_display(explicit).unwrap(), explicit);

        // Legacy 2-arg call using the shadowed name is refused on public input.
        let error = naming
            .to_stored(r#"(steel_get_column "Tovar" "Cena")"#)
            .expect_err("ambiguous steel_get_column must be rejected");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("steel_get_own_column"));
        assert!(error.message().contains("steel_get_linked_column"));

        // Pre-existing stored legacy calls upgrade to unambiguous forms on read.
        assert_eq!(
            naming
                .to_alias(r#"(decimal-add (steel_get_column "Tovar" "2") (steel_get_column "1" "2"))"#)
                .unwrap(),
            r#"(decimal-add (steel_get_own_column "Cena") (steel_get_linked_column "Tovar" "Stock"))"#
        );

        // Ledger effects always follow links, so a shadowed link alias is unambiguous.
        let ledger = r#"(quantity-add "Tovar" "Stock" (steel_get_own_column "Cena"))"#;
        let stored_ledger = naming.to_stored(ledger).expect("ledger effect resolves link");
        assert_eq!(
            stored_ledger,
            r#"(quantity-add "1" "2" (steel_get_own_column "2"))"#
        );
        assert_eq!(naming.to_alias(&stored_ledger).unwrap(), ledger);
    }
}
