//! Turning the first argument of a script's database call into a concrete link.
//!
//! A script writes `(steel_get_column "buyer" "name")`. The name `buyer` is a
//! link's alias — the only thing that names one link out of the several a table
//! may have pointing at one target. A target table's own name is not accepted
//! in its place: it says where to arrive, never which way to travel, so its
//! meaning would depend on how many links happen to exist at the time.
//!
//! Every such name is therefore resolved here, against the links a table
//! actually declares, and the resolution is stored so nothing downstream has to
//! repeat it.

use common::alias::canonical_alias;
use sqlx::{Postgres, Transaction};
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
    /// The name is a table this one links to, written where a link belongs.
    /// Arriving at a table does not say which way you travelled, so the author
    /// has to name a link.
    TableNamedInsteadOfLink {
        name_in_script: String,
        source_table: String,
        aliases: Vec<String>,
    },
    /// The script named its own table as the link argument of a 2-arg call.
    /// Own-row reads use 1-arg `(steel_get_column "<col>")`.
    OwnTableNamedAsLink {
        source_table: String,
    },
    Database(String),
}

impl From<LinkResolutionError> for tonic::Status {
    fn from(error: LinkResolutionError) -> Self {
        match error {
            LinkResolutionError::NotLinked {
                name_in_script,
                source_table,
            } => crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-final-66a7e14a7775",
                &[
                    ("v0", format!("{}", name_in_script)),
                    ("v1", format!("{}", source_table)),
                    ("v2", format!("{}", source_table)),
                ],
            ),
            LinkResolutionError::TableNamedInsteadOfLink {
                name_in_script,
                source_table,
                aliases,
            } => crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-final-2c50abd9fcad",
                &[
                    ("v0", format!("{}", name_in_script)),
                    ("v1", format!("{}", source_table)),
                    ("v2", format!("{}", aliases.join(", "))),
                ],
            ),
            LinkResolutionError::OwnTableNamedAsLink { source_table } => crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-script-own-table-named-as-link",
                &[("v0", source_table)],
            ),
            LinkResolutionError::Database(error) => {
                crate::error::internal(format!("Failed to resolve script links: {error}"))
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
    /// The same links under the names they are stored by. Aliases are what
    /// people write; this is what the server keeps.
    by_physical: HashMap<String, Link>,
    by_target: HashMap<String, Vec<Link>>,
}

impl LinkResolver {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        source_table_id: i64,
    ) -> Result<Self, LinkResolutionError> {
        let source_table = crate::catalog::repo::tables::name_by_id(&mut **tx, source_table_id)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(|error| LinkResolutionError::Database(error.to_string()))?;

        let rows = sqlx::query!(
            r#"SELECT link_column.id AS column_id,
                      link_column.display_name,
                      link_column.physical_name,
                      target.id AS target_table_id,
                      target.table_name AS target_table
               FROM table_definition_links link
               JOIN table_definitions target ON target.id = link.linked_table_id AND target.deleted = FALSE
               JOIN table_definition_columns link_column ON link_column.id = link.column_id
               WHERE link.source_table_id = $1"#,
            source_table_id,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| LinkResolutionError::Database(error.to_string()))?;

        let mut by_alias = HashMap::new();
        let mut by_physical = HashMap::new();
        let mut by_target: HashMap<String, Vec<Link>> = HashMap::new();
        for row in rows {
            let link = Link {
                column: LinkColumn {
                    column_id: row.column_id,
                    display_name: row.display_name,
                    physical_name: row.physical_name,
                },
                target_table_id: row.target_table_id,
                target_table: row.target_table,
            };
            by_target
                .entry(link.target_table.clone())
                .or_default()
                .push(link.clone());
            by_physical.insert(link.column.physical_name.clone(), link.clone());
            by_alias.insert(canonical_alias(&link.column.display_name), link);
        }

        Ok(Self {
            source_table_id,
            source_table,
            by_alias,
            by_physical,
            by_target,
        })
    }

    pub fn source_table(&self) -> &str {
        &self.source_table
    }

    pub fn own_table(&self) -> ResolvedLink {
        ResolvedLink {
            target_table_id: self.source_table_id,
            target_table: self.source_table.clone(),
            link: None,
        }
    }

    /// Resolve a link name written in a script, never the script's own table.
    ///
    /// A declared link alias always resolves to its link (even when the alias
    /// matches the script's own table name). Own-row reads use 1-argument
    /// `(steel_get_column "<col>")` and never pass through link resolution.
    pub fn resolve(&self, name_in_script: &str) -> Result<ResolvedLink, LinkResolutionError> {
        if let Some(link) = self.by_alias.get(&canonical_alias(name_in_script)) {
            return Ok(ResolvedLink {
                target_table_id: link.target_table_id,
                target_table: link.target_table.clone(),
                link: Some(link.column.clone()),
            });
        }

        // Known target tables are kept only to answer this case well: the
        // author named a destination, so tell them which links go there.
        if let Some(links) = self.by_target.get(name_in_script) {
            return Err(LinkResolutionError::TableNamedInsteadOfLink {
                name_in_script: name_in_script.to_string(),
                source_table: self.source_table.clone(),
                aliases: links
                    .iter()
                    .map(|link| link.column.display_name.clone())
                    .collect(),
            });
        }

        if canonical_alias(name_in_script) == canonical_alias(&self.source_table) {
            return Err(LinkResolutionError::OwnTableNamedAsLink {
                source_table: self.source_table.clone(),
            });
        }

        Err(LinkResolutionError::NotLinked {
            name_in_script: name_in_script.to_string(),
            source_table: self.source_table.clone(),
        })
    }

    /// Resolve a stored link column's physical name, never falling back to the
    /// script's own table. This is the counterpart of [`Self::resolve`], which
    /// reads what a person wrote.
    pub fn resolve_stored(&self, stored_name: &str) -> Result<ResolvedLink, LinkResolutionError> {
        if let Some(link) = self.by_physical.get(stored_name) {
            return Ok(ResolvedLink {
                target_table_id: link.target_table_id,
                target_table: link.target_table.clone(),
                link: Some(link.column.clone()),
            });
        }

        Err(LinkResolutionError::NotLinked {
            name_in_script: stored_name.to_string(),
            source_table: self.source_table.clone(),
        })
    }

    /// The table a name refers to, for validations that check columns and types
    /// against the far end of the link.
    pub fn resolve_table(&self, name_in_script: &str) -> Result<String, LinkResolutionError> {
        self.resolve(name_in_script)
            .map(|resolved| resolved.target_table)
    }

    /// A resolver over links given directly, for tests that have no database.
    /// Each entry is `(alias, target table, target table id)`.
    #[cfg(test)]
    pub fn from_links(source_table: &str, links: &[(&str, &str, i64)]) -> Self {
        let mut by_alias = HashMap::new();
        let mut by_physical = HashMap::new();
        let mut by_target: HashMap<String, Vec<Link>> = HashMap::new();
        for (index, (alias, target_table, target_table_id)) in links.iter().enumerate() {
            let link = Link {
                column: LinkColumn {
                    column_id: index as i64 + 1,
                    display_name: (*alias).to_string(),
                    physical_name: (index + 1).to_string(),
                },
                target_table_id: *target_table_id,
                target_table: (*target_table).to_string(),
            };
            by_target
                .entry(link.target_table.clone())
                .or_default()
                .push(link.clone());
            by_physical.insert(link.column.physical_name.clone(), link.clone());
            by_alias.insert(canonical_alias(&link.column.display_name), link);
        }
        Self {
            source_table_id: 1,
            source_table: source_table.to_string(),
            by_alias,
            by_physical,
            by_target,
        }
    }

    /// Every alias this table declares, paired with the table it reaches.
    pub(crate) fn physical_links(&self) -> impl Iterator<Item = (&str, &str)> {
        self.by_physical
            .iter()
            .map(|(physical, link)| (physical.as_str(), link.target_table.as_str()))
    }

    pub fn aliases(&self) -> impl Iterator<Item = (&str, &str)> {
        self.by_alias.values().map(|link| {
            (
                link.column.display_name.as_str(),
                link.target_table.as_str(),
            )
        })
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
    fn naming_the_target_table_is_refused_however_many_links_reach_it() {
        for links in [
            &[("odberatel", "adresar", 2)][..],
            &[("odberatel", "adresar", 2), ("dodavatel", "adresar", 2)][..],
        ] {
            let resolver = LinkResolver::from_links("faktura", links);

            let error = resolver
                .resolve("adresar")
                .expect_err("a destination does not name the way there");
            let LinkResolutionError::TableNamedInsteadOfLink { aliases, .. } = error else {
                panic!("naming a linked table must point the author at its links");
            };
            assert_eq!(aliases.len(), links.len(), "every link there is offered");
        }
    }

    #[test]
    fn own_table_is_rejected_as_two_arg_link_name() {
        let resolver = LinkResolver::from_links("faktura", &[("odberatel", "adresar", 2)]);

        assert!(matches!(
            resolver.resolve("faktura"),
            Err(LinkResolutionError::OwnTableNamedAsLink { ref source_table }) if source_table == "faktura"
        ));
        assert!(matches!(
            resolver.resolve_stored("faktura"),
            Err(LinkResolutionError::NotLinked { .. })
        ));
    }

    #[test]
    fn an_unlinked_table_is_rejected() {
        let resolver = LinkResolver::from_links("faktura", &[("odberatel", "adresar", 2)]);

        assert!(matches!(
            resolver.resolve("sklad"),
            Err(LinkResolutionError::NotLinked { .. })
        ));
    }

    #[test]
    fn link_sharing_own_table_name_resolves_as_link_while_own_table_stays_separate() {
        let resolver = LinkResolver::from_links("Tovar", &[("Tovar", "Sk_Osnova", 2)]);

        let linked = resolver
            .resolve("Tovar")
            .expect("2-arg steel_get_column with shadowing link alias resolves to the link");
        assert_eq!(linked.target_table, "Sk_Osnova");
        assert!(linked.link.is_some());

        let stored_link = resolver
            .resolve_stored("1")
            .expect("stored physical link resolves strictly");
        assert_eq!(stored_link.target_table, "Sk_Osnova");
        assert!(matches!(
            resolver.resolve_stored("Tovar"),
            Err(LinkResolutionError::NotLinked { .. })
        ));
    }
}
