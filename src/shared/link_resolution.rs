//! Turning the first argument of a script's database call into a concrete link.
//!
//! A script writes `(steel_get_column "buyer" "name")`. The name `buyer` is
//! whatever the author typed: usually a link's alias, and — when a table links
//! to a target exactly once — allowably the target table's own name. Neither
//! form can be turned into a column by string manipulation, because a table may
//! point at one target several times under different aliases.
//!
//! Every such name is therefore resolved here, against the links a table
//! actually declares, and the resolution is stored so nothing downstream has to
//! repeat it.

use sqlx::{Postgres, Row, Transaction};
use std::collections::HashMap;

/// What a name written in a script turned out to mean.
#[derive(Debug, Clone)]
pub struct ResolvedLink {
    /// The table the name refers to.
    pub target_table_id: i64,
    pub target_table: String,
    /// The link travelled to reach it, or `None` when the name is the script's
    /// own table and no link is travelled at all.
    pub link: Option<LinkColumn>,
}

/// The column carrying a link, identified by the id that survives renames.
#[derive(Debug, Clone)]
pub struct LinkColumn {
    pub column_id: i64,
    pub display_name: String,
    pub physical_name: String,
}

#[derive(Debug)]
pub enum LinkResolutionError {
    /// The name matches no alias and no linked table.
    NotLinked {
        name_in_script: String,
        source_table: String,
    },
    /// The name is a table this one links to more than once, so the author has
    /// to say which link they meant.
    Ambiguous {
        name_in_script: String,
        source_table: String,
        aliases: Vec<String>,
    },
    Database(String),
}

impl From<LinkResolutionError> for tonic::Status {
    fn from(error: LinkResolutionError) -> Self {
        match error {
            LinkResolutionError::NotLinked {
                name_in_script,
                source_table,
            } => tonic::Status::invalid_argument(format!(
                "'{name_in_script}' is neither a link on '{source_table}' nor '{source_table}' itself. \
                 Add a link in the table definition to reach it."
            )),
            LinkResolutionError::Ambiguous {
                name_in_script,
                source_table,
                aliases,
            } => tonic::Status::invalid_argument(format!(
                "'{source_table}' links to '{name_in_script}' {} times, so '{name_in_script}' does not say which \
                 link to follow. Name one of: {}.",
                aliases.len(),
                aliases.join(", ")
            )),
            LinkResolutionError::Database(error) => {
                tonic::Status::internal(format!("Failed to resolve script links: {error}"))
            }
        }
    }
}

#[derive(Debug, Clone)]
struct Link {
    column: LinkColumn,
    target_table_id: i64,
    target_table: String,
}

/// The links one table declares, ready to resolve script names against.
#[derive(Debug, Clone)]
pub struct LinkResolver {
    source_table_id: i64,
    source_table: String,
    by_alias: HashMap<String, Link>,
    by_target: HashMap<String, Vec<Link>>,
}

impl LinkResolver {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        source_table_id: i64,
    ) -> Result<Self, LinkResolutionError> {
        let source_table = sqlx::query_scalar::<_, String>(
            "SELECT table_name FROM table_definitions WHERE id = $1",
        )
        .bind(source_table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| LinkResolutionError::Database(error.to_string()))?;

        let rows = sqlx::query(
            r#"SELECT link_column.id AS column_id,
                      link_column.display_name,
                      link_column.physical_name,
                      target.id AS target_table_id,
                      target.table_name AS target_table
               FROM table_definition_links link
               JOIN table_definitions target ON target.id = link.linked_table_id
               JOIN table_definition_columns link_column ON link_column.id = link.column_id
               WHERE link.source_table_id = $1"#,
        )
        .bind(source_table_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| LinkResolutionError::Database(error.to_string()))?;

        let mut by_alias = HashMap::new();
        let mut by_target: HashMap<String, Vec<Link>> = HashMap::new();
        for row in rows {
            let read = |error: sqlx::Error| LinkResolutionError::Database(error.to_string());
            let link = Link {
                column: LinkColumn {
                    column_id: row.try_get("column_id").map_err(read)?,
                    display_name: row.try_get("display_name").map_err(read)?,
                    physical_name: row.try_get("physical_name").map_err(read)?,
                },
                target_table_id: row.try_get("target_table_id").map_err(read)?,
                target_table: row.try_get("target_table").map_err(read)?,
            };
            by_target
                .entry(link.target_table.clone())
                .or_default()
                .push(link.clone());
            by_alias.insert(link.column.display_name.clone(), link);
        }

        Ok(Self {
            source_table_id,
            source_table,
            by_alias,
            by_target,
        })
    }

    pub fn source_table(&self) -> &str {
        &self.source_table
    }

    /// Resolve one name written in a script.
    ///
    /// An exact alias match wins, because an alias is what the author writes to
    /// pick a link. Otherwise the name is a table name: the script's own table
    /// means no link is travelled, and a linked table resolves only when a
    /// single link reaches it. A table name can never collide with an alias
    /// match here — table names are unique within a profile and a table cannot
    /// link to itself, so the two tiers cannot both claim the same name.
    pub fn resolve(&self, name_in_script: &str) -> Result<ResolvedLink, LinkResolutionError> {
        if let Some(link) = self.by_alias.get(name_in_script) {
            return Ok(ResolvedLink {
                target_table_id: link.target_table_id,
                target_table: link.target_table.clone(),
                link: Some(link.column.clone()),
            });
        }

        if name_in_script == self.source_table {
            return Ok(ResolvedLink {
                target_table_id: self.source_table_id,
                target_table: self.source_table.clone(),
                link: None,
            });
        }

        match self.by_target.get(name_in_script).map(Vec::as_slice) {
            Some([link]) => Ok(ResolvedLink {
                target_table_id: link.target_table_id,
                target_table: link.target_table.clone(),
                link: Some(link.column.clone()),
            }),
            Some(links) if links.len() > 1 => Err(LinkResolutionError::Ambiguous {
                name_in_script: name_in_script.to_string(),
                source_table: self.source_table.clone(),
                aliases: links
                    .iter()
                    .map(|link| link.column.display_name.clone())
                    .collect(),
            }),
            _ => Err(LinkResolutionError::NotLinked {
                name_in_script: name_in_script.to_string(),
                source_table: self.source_table.clone(),
            }),
        }
    }

    /// The table a name refers to, for validations that check columns and types
    /// against the far end of the link.
    pub fn resolve_table(&self, name_in_script: &str) -> Result<String, LinkResolutionError> {
        self.resolve(name_in_script).map(|resolved| resolved.target_table)
    }

    /// A resolver over links given directly, for tests that have no database.
    /// Each entry is `(alias, target table, target table id)`.
    #[cfg(test)]
    pub fn from_links(source_table: &str, links: &[(&str, &str, i64)]) -> Self {
        let mut by_alias = HashMap::new();
        let mut by_target: HashMap<String, Vec<Link>> = HashMap::new();
        for (index, (alias, target_table, target_table_id)) in links.iter().enumerate() {
            let link = Link {
                column: LinkColumn {
                    column_id: index as i64 + 1,
                    display_name: (*alias).to_string(),
                    physical_name: format!("c{}", index + 1),
                },
                target_table_id: *target_table_id,
                target_table: (*target_table).to_string(),
            };
            by_target
                .entry(link.target_table.clone())
                .or_default()
                .push(link.clone());
            by_alias.insert(link.column.display_name.clone(), link);
        }
        Self {
            source_table_id: 1,
            source_table: source_table.to_string(),
            by_alias,
            by_target,
        }
    }

    /// Every alias this table declares, paired with the table it reaches.
    pub fn aliases(&self) -> impl Iterator<Item = (&str, &str)> {
        self.by_alias
            .iter()
            .map(|(alias, link)| (alias.as_str(), link.target_table.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_alias_resolves_to_its_own_link() {
        let resolver = LinkResolver::from_links(
            "faktura",
            &[("odberatel", "adresar", 2), ("dodavatel", "adresar", 2)],
        );

        let buyer = resolver.resolve("odberatel").expect("the alias resolves");
        let seller = resolver.resolve("dodavatel").expect("the alias resolves");

        assert_eq!(buyer.target_table, "adresar");
        assert_eq!(seller.target_table, "adresar");
        assert_ne!(
            buyer.link.expect("a link was travelled").column_id,
            seller.link.expect("a link was travelled").column_id,
            "two links to one table must stay distinct"
        );
    }

    #[test]
    fn a_table_name_resolves_only_while_one_link_reaches_it() {
        let single = LinkResolver::from_links("faktura", &[("odberatel", "adresar", 2)]);
        let resolved = single
            .resolve("adresar")
            .expect("one link makes the table name unambiguous");
        assert_eq!(
            resolved.link.expect("a link was travelled").display_name,
            "odberatel"
        );

        let double = LinkResolver::from_links(
            "faktura",
            &[("odberatel", "adresar", 2), ("dodavatel", "adresar", 2)],
        );
        let error = double
            .resolve("adresar")
            .expect_err("two links make the table name ambiguous");
        let LinkResolutionError::Ambiguous { aliases, .. } = error else {
            panic!("a second link must be reported as ambiguity, not as a missing link");
        };
        assert_eq!(aliases.len(), 2);
    }

    #[test]
    fn the_scripts_own_table_travels_no_link() {
        let resolver = LinkResolver::from_links("faktura", &[("odberatel", "adresar", 2)]);

        let resolved = resolver.resolve("faktura").expect("self-reference resolves");

        assert!(
            resolved.link.is_none(),
            "a script reading its own row follows no link"
        );
    }

    #[test]
    fn an_unlinked_table_is_rejected() {
        let resolver = LinkResolver::from_links("faktura", &[("odberatel", "adresar", 2)]);

        assert!(matches!(
            resolver.resolve("sklad"),
            Err(LinkResolutionError::NotLinked { .. })
        ));
    }
}
