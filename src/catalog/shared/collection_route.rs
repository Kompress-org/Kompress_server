use sqlx::PgConnection;
use std::collections::HashSet;
use tonic::{Code, Status};

use crate::table_definition::lifecycle_policy::load_table_lifecycle_policy;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Via {
    pub table: i64,
    pub column: i64,
    pub link: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CollectionRoute {
    pub column: i64,
    pub link: String,
    pub via: Option<Via>,
}

/// Only changes to the links themselves require a valid plan. Existing
/// unresolved designs must not prevent inspecting restrictions or repairing links.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RouteCheck {
    Columns,
    DeleteTable,
    ChangeLinks,
}

impl RouteCheck {
    pub(crate) async fn tables(self, db: &mut PgConnection, table: i64) -> Result<Vec<i64>, Status> {
        if self != Self::DeleteTable {
            return Ok(vec![table]);
        }
        // Direct uses have already been checked. A shared target is reached
        // through a link from a collection table.
        sqlx::query_scalar("SELECT DISTINCT source_table_id FROM table_definition_links WHERE linked_table_id = $1")
            .bind(table).fetch_all(db).await.map_err(crate::error::internal)
    }

    pub(crate) fn resolve<T>(self, result: Result<T, Status>) -> Result<Option<T>, Status> {
        match result {
            Err(error) if self != Self::ChangeLinks && unresolved(&error) => Ok(None),
            other => other.map(Some),
        }
    }
}

pub(crate) fn unresolved(error: &Status) -> bool {
    matches!(error.code(), Code::InvalidArgument | Code::FailedPrecondition | Code::NotFound)
}

#[derive(sqlx::FromRow)]
struct StoredLink {
    id: i64,
    physical_name: String,
    display_name: String,
    target: i64,
}

async fn stored_links(db: &mut PgConnection, table: i64) -> Result<Vec<StoredLink>, Status> {
    sqlx::query_as(
        "SELECT col.id, col.physical_name, col.display_name, link.linked_table_id AS target
         FROM table_definition_links link JOIN table_definition_columns col ON col.id = link.column_id
         WHERE link.source_table_id = $1 AND col.child_link_column_id IS NULL
           AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = col.id)
         ORDER BY col.ordinal, col.id",
    ).bind(table).fetch_all(db).await.map_err(crate::error::internal)
}

pub(crate) async fn collection_route(
    db: &mut PgConnection,
    table: i64,
    parent: i64,
) -> Result<CollectionRoute, Status> {
    let links = stored_links(db, table).await?;
    let direct = links
        .iter()
        .filter(|c| c.target == parent)
        .collect::<Vec<_>>();
    let ambiguous = |names: Vec<String>| {
        crate::i18n::status_args(
            Code::InvalidArgument,
            "server-collection-ambiguous",
            &[("columns", names.join(", "))],
        )
    };
    if !direct.is_empty() {
        let link = if let [only] = direct.as_slice() {
            only
        } else {
            let policy = load_table_lifecycle_policy(&mut *db, table).await?;
            if let Some(link) = policy.owner_link_column
                && let Some(owner) = direct.iter().find(|column| column.physical_name == link)
            {
                return Ok(CollectionRoute { column: owner.id, link, via: None });
            }
            let required = required_columns(db, table).await?;
            let mut preferred = direct
                .iter()
                .filter(|c| required.contains(&c.physical_name));
            preferred
                .next()
                .filter(|_| preferred.next().is_none())
                .ok_or_else(|| ambiguous(direct.iter().map(|c| c.display_name.clone()).collect()))?
        };
        return Ok(CollectionRoute {
            column: link.id,
            link: link.physical_name.clone(),
            via: None,
        });
    }
    let parent_links = stored_links(db, parent).await?;
    let mut candidates = Vec::new();
    for row in &links {
        let target = row.target;
        for via in parent_links
            .iter()
            .filter(|c| c.target == target)
        {
            candidates.push((row, via, target));
        }
    }
    match candidates.as_slice() {
        [] => Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-collection-no-route",
        )),
        [(row, via, target)] => Ok(CollectionRoute {
            column: row.id,
            link: row.physical_name.clone(),
            via: Some(Via {
                table: *target,
                column: via.id,
                link: via.physical_name.clone(),
            }),
        }),
        _ => Err(ambiguous(
            candidates
                .iter()
                .map(|(row, via, _)| format!("{} / {}", row.display_name, via.display_name))
                .collect(),
        )),
    }
}

pub(crate) async fn required_columns(
    db: &mut PgConnection,
    table: i64,
) -> Result<HashSet<String>, Status> {
    let rules = sqlx::query!(
        "SELECT data_key, config FROM table_validation_rules WHERE table_def_id = $1",
        table,
    )
    .fetch_all(db)
    .await
    .map_err(crate::error::internal)?;
    let mut required = HashSet::new();
    for rule in rules {
        let validation = crate::table_validation::config::deserialize_field_validation(
            rule.data_key,
            rule.config,
        )
        .map_err(crate::error::internal)?;
        if validation.required {
            required.insert(validation.data_key);
        }
    }
    Ok(required)
}
