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
//! table where it reads its own row -- are left alone. The two can never be
//! confused: a real column name is digits, a table name must start with a
//! letter.

use std::collections::HashMap;
use std::sync::OnceLock;

use regex::Regex;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::shared::link_resolution::LinkResolver;

/// One table's two vocabularies.
#[derive(Debug, Clone, Default)]
struct TableColumns {
    physical_by_alias: HashMap<String, String>,
    alias_by_physical: HashMap<String, String>,
}

/// Every column name in one profile, plus the links of the table a script
/// belongs to.
#[derive(Debug, Clone)]
pub struct ScriptNaming {
    links: LinkResolver,
    by_table: HashMap<String, TableColumns>,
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

        let rows = sqlx::query(
            r#"SELECT owner.table_name, column_meta.display_name, column_meta.physical_name
               FROM table_definition_columns column_meta
               JOIN table_definitions owner ON owner.id = column_meta.table_definition_id
               WHERE owner.schema_id = $1"#,
        )
        .bind(schema_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to load column names: {}", error)))?;

        let mut by_table: HashMap<String, TableColumns> = HashMap::new();
        for row in rows {
            let read = |error: sqlx::Error| {
                Status::internal(format!("Failed to read a column name: {}", error))
            };
            let table: String = row.try_get("table_name").map_err(read)?;
            let alias: String = row.try_get("display_name").map_err(read)?;
            let physical: String = row.try_get("physical_name").map_err(read)?;
            let entry = by_table.entry(table).or_default();
            entry.physical_by_alias.insert(alias.clone(), physical.clone());
            entry.alias_by_physical.insert(physical, alias);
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
            .and_then(|columns| columns.physical_by_alias.get(alias))
            .cloned()
            .ok_or_else(|| {
                Status::invalid_argument(format!("'{}' has no column '{}'", table, alias))
            })
    }

    /// The alias a column of any table in this profile currently carries.
    pub fn column_to_alias(&self, table: &str, physical: &str) -> Result<String, Status> {
        self.by_table
            .get(table)
            .and_then(|columns| columns.alias_by_physical.get(physical))
            .cloned()
            .ok_or_else(|| {
                Status::internal(format!(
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

    /// The table an anchor names, and the anchor rewritten for `direction`.
    fn anchor(&self, name: &str, direction: Direction) -> Result<(String, String), Status> {
        let resolved = match direction {
            Direction::ToStored => self.links.resolve(name),
            Direction::ToAlias => self.links.resolve_stored(name),
        }
        .map_err(Status::from)?;

        let rewritten = match (&resolved.link, direction) {
            // No link travelled: the script reads its own row, and named its
            // own table to do it. A table name is the same in both vocabularies.
            (None, _) => resolved.target_table.clone(),
            (Some(link), Direction::ToStored) => link.physical_name.clone(),
            (Some(link), Direction::ToAlias) => link.display_name.clone(),
        };
        Ok((resolved.target_table, rewritten))
    }

    fn column(&self, table: &str, name: &str, direction: Direction) -> Result<String, Status> {
        match direction {
            Direction::ToStored => self.column_to_stored(table, name),
            Direction::ToAlias => self.column_to_alias(table, name),
        }
    }

    fn rewrite(&self, script: &str, direction: Direction) -> Result<String, Status> {
        // A rewrite that fails has to surface, and `replace_all` cannot carry
        // an error out, so the first failure is parked and returned after.
        let mut failure: Option<Status> = None;

        let script = read_column_re().replace_all(script, |caps: &regex::Captures| {
            self.rewrite_read(caps, direction, &mut failure)
        });
        let script = quantity_re().replace_all(&script, |caps: &regex::Captures| {
            self.rewrite_quantity(caps, direction, &mut failure)
        });
        let script = aggregate_re().replace_all(&script, |caps: &regex::Captures| {
            self.rewrite_aggregate(caps, direction, &mut failure)
        });

        match failure {
            Some(error) => Err(error),
            None => Ok(script.into_owned()),
        }
    }

    fn rewrite_read(
        &self,
        caps: &regex::Captures,
        direction: Direction,
        failure: &mut Option<Status>,
    ) -> String {
        let whole = caps[0].to_string();
        let (anchor, column) = (&caps[1], &caps[2]);
        match self
            .anchor(anchor, direction)
            .and_then(|(table, anchor)| Ok((anchor, self.column(&table, column, direction)?)))
        {
            Ok((anchor, column)) => {
                format!(r#"(steel_get_column "{}" "{}")"#, anchor, column)
            }
            Err(error) => {
                failure.get_or_insert(error);
                whole
            }
        }
    }

    fn rewrite_quantity(
        &self,
        caps: &regex::Captures,
        direction: Direction,
        failure: &mut Option<Status>,
    ) -> String {
        let whole = caps[0].to_string();
        let (function, anchor, column) = (&caps[1], &caps[2], &caps[3]);
        match self
            .anchor(anchor, direction)
            .and_then(|(table, anchor)| Ok((anchor, self.column(&table, column, direction)?)))
        {
            Ok((anchor, column)) => format!(r#"({} "{}" "{}""#, function, anchor, column),
            Err(error) => {
                failure.get_or_insert(error);
                whole
            }
        }
    }

    fn rewrite_aggregate(
        &self,
        caps: &regex::Captures,
        direction: Direction,
        failure: &mut Option<Status>,
    ) -> String {
        let whole = caps[0].to_string();
        // An aggregate names the table it gathers from and the table it travels
        // through. Only its column argument has an alias.
        let (operation, table, column, anchor) = (&caps[1], &caps[2], &caps[3], &caps[4]);
        match self.column(table, column, direction) {
            Ok(column) => format!(
                r#"(steel_related_aggregate "{}" "{}" "{}" "{}")"#,
                operation, table, column, anchor
            ),
            Err(error) => {
                failure.get_or_insert(error);
                whole
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Direction {
    ToStored,
    ToAlias,
}

fn read_column_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"\(\s*steel_get_column\s+"([^"]+)"\s+"([^"]+)"\s*\)"#)
            .expect("the steel_get_column pattern is a literal")
    })
}

fn quantity_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"\(\s*(quantity-add|quantity-subtract)\s+"([^"]+)"\s+"([^"]+)""#)
            .expect("the quantity pattern is a literal")
    })
}

fn aggregate_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r#"\(\s*steel_related_aggregate\s+"([^"]+)"\s+"([^"]+)"\s+"([^"]+)"\s+"([^"]+)"\s*\)"#,
        )
        .expect("the aggregate pattern is a literal")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn naming() -> ScriptNaming {
        let mut by_table = HashMap::new();
        let mut faktura = TableColumns::default();
        for (alias, physical) in [("odberatel", "1"), ("dodavatel", "2"), ("total", "3")] {
            faktura.physical_by_alias.insert(alias.into(), physical.into());
            faktura.alias_by_physical.insert(physical.into(), alias.into());
        }
        let mut adresar = TableColumns::default();
        for (alias, physical) in [("meno", "1"), ("zlava", "2")] {
            adresar.physical_by_alias.insert(alias.into(), physical.into());
            adresar.alias_by_physical.insert(physical.into(), alias.into());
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
            r#"(* (steel_get_column "odberatel" "zlava") (steel_get_column "faktura" "total"))"#,
            r#"(steel_related_aggregate "sum" "adresar" "zlava" "adresar")"#,
            r#"(quantity-add "odberatel" "zlava" 1)"#,
        ] {
            let stored = naming.to_stored(written).expect("stores");
            let shown = naming.to_alias(&stored).expect("shows");
            assert_eq!(shown, written, "a stored script has to read back as written");
        }
    }

    #[test]
    fn an_unknown_column_is_refused_rather_than_left_alone() {
        let error = naming()
            .to_stored(r#"(steel_get_column "dodavatel" "nic")"#)
            .expect_err("a column that does not exist cannot be stored");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
}
