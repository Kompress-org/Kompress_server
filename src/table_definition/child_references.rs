//! Server-managed `child_reference` columns: the reverse side of a LINK.
//!
//! A table holding a LINK to another table gives that other table a read-only
//! column naming it. The column is metadata only: it owns a row in
//! `table_definition_columns`, so it has an identity, a name the user may
//! change, a position and form visibility, but no PostgreSQL column and no
//! place in `table_definitions.columns`. It lives exactly as long as its link.
//!
//! On a global parent, the column of a profile-local child is scoped to that
//! child's profile, so profiles never see one another's children. Every other
//! child reference is unscoped and shares its table's ordinal and name space.

use std::collections::HashSet;

use common::alias::{MAX_ALIAS_BYTES, canonical_alias};
use common::field_type::FieldType;
use common::proto::komp_ac::table_definition::ChildReferenceDefinition;
use sqlx::{PgExecutor, Postgres, Row, Transaction};
use tonic::Status;

use crate::table_definition::operations::post_table_definition::validate_column_alias;

/// How a child reference column was presented where it is copied from.
pub(crate) struct Presentation {
    pub display_name: String,
    pub ordinal: i32,
    pub hidden_from_forms: bool,
}

/// A child reference column as one profile sees it.
#[derive(Clone, Debug)]
pub(crate) struct ChildReferenceColumn {
    pub column_id: i64,
    pub parent_table_id: i64,
    pub ordinal: i32,
    pub physical_name: String,
    pub display_name: String,
    pub hidden_from_forms: bool,
    /// Kept for one profile only: a profile-local child of a global parent.
    pub scoped: bool,
    pub child_table_id: i64,
    pub child_table_name: String,
    pub child_link_column: String,
}

impl ChildReferenceColumn {
    /// The child as a client is told it. `profile_name` is the profile the
    /// columns were loaded for, which is where the child is counted and opened:
    /// a child local to it lives there, and a global child resolves from it.
    pub(crate) fn definition(&self, profile_name: &str) -> ChildReferenceDefinition {
        ChildReferenceDefinition {
            profile_name: profile_name.to_string(),
            table_name: self.child_table_name.clone(),
            link_column: self.child_link_column.clone(),
        }
    }

    /// Where the column stands among its table's columns: unscoped columns by
    /// ordinal, then the columns scoped to the profile by ordinal.
    pub(crate) fn order_key(&self) -> (bool, i32) {
        (self.scoped, self.ordinal)
    }
}

/// The internal identifier of a child reference column. It is never a
/// PostgreSQL column.
pub(crate) fn physical_name(link_column_id: i64) -> String {
    format!("__child_ref_{link_column_id}")
}

/// The id of the profile a caller names.
pub(crate) async fn profile_schema_id<'e, E: PgExecutor<'e>>(
    executor: E,
    profile_name: &str,
) -> Result<i64, Status> {
    sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(executor)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-template-e927b7623722",
                &[("v0", profile_name.to_string())],
            )
        })
}

/// Gives every parent `child_table_id` links to a child reference column for
/// each of its links that has none, and drops the column of a link that now
/// points at another table.
pub(crate) async fn sync_for_child_table(
    tx: &mut Transaction<'_, Postgres>,
    child_table_id: i64,
) -> Result<(), Status> {
    let links = sqlx::query_scalar::<_, i64>(
        r#"SELECT link.column_id
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           WHERE link.source_table_id = $1
           ORDER BY link_column.ordinal, link.column_id"#,
    )
    .bind(child_table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    for link_column_id in links {
        ensure_for_link(tx, link_column_id, None).await?;
    }
    Ok(())
}

/// Makes sure the link `link_column_id` has its child reference column on
/// the table it points at. A `preferred` presentation is kept where it fits:
/// its name when no visible column holds it, its position when it is free.
pub(crate) async fn ensure_for_link(
    tx: &mut Transaction<'_, Postgres>,
    link_column_id: i64,
    preferred: Option<&Presentation>,
) -> Result<(), Status> {
    let Some(link) = sqlx::query(
        r#"SELECT link.linked_table_id, link_column.display_name AS link_name,
                  child.schema_id AS child_schema_id, child.is_global AS child_global,
                  child.table_name AS child_table_name, parent.is_global AS parent_global
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions child ON child.id = link.source_table_id
           JOIN table_definitions parent ON parent.id = link.linked_table_id
           WHERE link.column_id = $1"#,
    )
    .bind(link_column_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    else {
        return Ok(());
    };
    let read = |error: sqlx::Error| crate::error::internal(error);
    let parent_id: i64 = link.try_get("linked_table_id").map_err(read)?;
    let link_name: String = link.try_get("link_name").map_err(read)?;
    let child_schema_id: i64 = link.try_get("child_schema_id").map_err(read)?;
    let child_global: bool = link.try_get("child_global").map_err(read)?;
    let child_table_name: String = link.try_get("child_table_name").map_err(read)?;
    let parent_global: bool = link.try_get("parent_global").map_err(read)?;

    // A link that was pointed at another table leaves its old parent.
    sqlx::query(
        "DELETE FROM table_definition_columns
         WHERE child_link_column_id = $1 AND table_definition_id <> $2",
    )
    .bind(link_column_id)
    .bind(parent_id)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_definition_columns WHERE child_link_column_id = $1)",
    )
    .bind(link_column_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if exists {
        return Ok(());
    }

    let scope_schema_id = (parent_global && !child_global).then_some(child_schema_id);
    // An unscoped column is seen in every scope, so it may take no name any
    // column of the table holds; a scoped one only avoids what its profile sees.
    let taken = sqlx::query_scalar::<_, String>(
        r#"SELECT canonical_display_name FROM table_definition_columns
           WHERE table_definition_id = $1
             AND ($2::BIGINT IS NULL OR scope_schema_id IS NULL OR scope_schema_id = $2)"#,
    )
    .bind(parent_id)
    .bind(scope_schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .collect::<HashSet<_>>();
    let display_name = preferred
        .map(|preferred| preferred.display_name.clone())
        .into_iter()
        .chain((0..=MAX_CANDIDATES).map(|n| candidate_name(&child_table_name, &link_name, n)))
        .find(|name| validate_column_alias(name).is_ok() && !taken.contains(&canonical_alias(name)))
        .ok_or_else(|| {
            crate::error::internal(format!(
                "No free column name for the children of '{child_table_name}'"
            ))
        })?;

    let preferred_ordinal = match preferred {
        Some(preferred) if preferred.ordinal > 0 => sqlx::query_scalar::<_, bool>(
            r#"SELECT NOT EXISTS (
                   SELECT 1 FROM table_definition_columns
                   WHERE table_definition_id = $1
                     AND scope_schema_id IS NOT DISTINCT FROM $2
                     AND ordinal = $3
               )"#,
        )
        .bind(parent_id)
        .bind(scope_schema_id)
        .bind(preferred.ordinal)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .then_some(preferred.ordinal),
        _ => None,
    };
    let ordinal = match preferred_ordinal {
        Some(ordinal) => ordinal,
        None => next_ordinal(&mut **tx, parent_id, scope_schema_id).await?,
    };

    sqlx::query(
        r#"INSERT INTO table_definition_columns (
               table_definition_id, ordinal, physical_name, display_name, canonical_display_name,
               field_type, hidden_from_forms, scope_schema_id, child_link_column_id
           )
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"#,
    )
    .bind(parent_id)
    .bind(ordinal)
    .bind(physical_name(link_column_id))
    .bind(&display_name)
    .bind(canonical_alias(&display_name))
    .bind(FieldType::ChildReference.to_string())
    .bind(preferred.is_some_and(|preferred| preferred.hidden_from_forms))
    .bind(scope_schema_id)
    .bind(link_column_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to save child reference column: {error}"))
    })?;
    Ok(())
}

/// The child reference columns `schema_id` sees on `parent_table_ids`, with the
/// child each one names. Whether the caller may see each child is the
/// caller's to decide.
pub(crate) async fn load_in_scope<'e, E: PgExecutor<'e>>(
    executor: E,
    parent_table_ids: &[i64],
    schema_id: i64,
) -> Result<Vec<ChildReferenceColumn>, Status> {
    let rows = sqlx::query(
        r#"SELECT reference.id, reference.table_definition_id, reference.ordinal,
                  reference.physical_name, reference.display_name, reference.hidden_from_forms,
                  reference.scope_schema_id IS NOT NULL AS scoped,
                  child.id AS child_table_id, child.table_name AS child_table_name,
                  link_column.display_name AS child_link_column
           FROM table_definition_columns reference
           JOIN table_definition_links link ON link.column_id = reference.child_link_column_id
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions child ON child.id = link.source_table_id
           WHERE reference.table_definition_id = ANY($1)
             AND (reference.scope_schema_id IS NULL OR reference.scope_schema_id = $2)
             AND child.deleted = FALSE
           ORDER BY reference.table_definition_id, reference.scope_schema_id NULLS FIRST,
                    reference.ordinal"#,
    )
    .bind(parent_table_ids)
    .bind(schema_id)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(ChildReferenceColumn {
                column_id: row.try_get("id")?,
                parent_table_id: row.try_get("table_definition_id")?,
                ordinal: row.try_get("ordinal")?,
                physical_name: row.try_get("physical_name")?,
                display_name: row.try_get("display_name")?,
                hidden_from_forms: row.try_get("hidden_from_forms")?,
                scoped: row.try_get("scoped")?,
                child_table_id: row.try_get("child_table_id")?,
                child_table_name: row.try_get("child_table_name")?,
                child_link_column: row.try_get("child_link_column")?,
            })
        })
        .collect::<Result<_, sqlx::Error>>()
        .map_err(crate::error::internal)
}

/// How the child reference column of a link is presented, if it has one.
pub(crate) async fn presentation_of_link<'e, E: PgExecutor<'e>>(
    executor: E,
    link_column_id: i64,
) -> Result<Option<Presentation>, Status> {
    Ok(sqlx::query_as::<_, (String, i32, bool)>(
        "SELECT display_name, ordinal, hidden_from_forms FROM table_definition_columns
         WHERE child_link_column_id = $1",
    )
    .bind(link_column_id)
    .fetch_optional(executor)
    .await
    .map_err(crate::error::internal)?
    .map(|(display_name, ordinal, hidden_from_forms)| Presentation {
        display_name,
        ordinal,
        hidden_from_forms,
    }))
}

/// Canonical names of every child reference column on a table, in every
/// scope. A column of the table itself is seen wherever the table is, so it
/// may take none of them.
pub(crate) async fn canonical_names_on_table<'e, E: PgExecutor<'e>>(
    executor: E,
    table_id: i64,
) -> Result<HashSet<String>, Status> {
    Ok(sqlx::query_scalar::<_, String>(
        "SELECT canonical_display_name FROM table_definition_columns
         WHERE table_definition_id = $1 AND child_link_column_id IS NOT NULL",
    )
    .bind(table_id)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .collect())
}

/// Puts the child reference columns whose positions were staged as negative
/// ordinals back after the table's columns, in the order they had.
pub(crate) async fn place_staged_after_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    sqlx::query(
        r#"UPDATE table_definition_columns reference
           SET ordinal = placed.ordinal
           FROM (
               SELECT staged.id,
                      COALESCE((
                          SELECT MAX(other.ordinal) FROM table_definition_columns other
                          WHERE other.table_definition_id = staged.table_definition_id
                            AND other.scope_schema_id IS NOT DISTINCT FROM staged.scope_schema_id
                            AND other.ordinal > 0
                      ), 0)
                      + ROW_NUMBER() OVER (
                          PARTITION BY staged.scope_schema_id ORDER BY staged.ordinal DESC
                      ) AS ordinal
               FROM table_definition_columns staged
               WHERE staged.table_definition_id = $1
                 AND staged.child_link_column_id IS NOT NULL
                 AND staged.ordinal < 0
           ) placed
           WHERE reference.id = placed.id"#,
    )
    .bind(table_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to place child reference columns: {error}"))
    })?;
    Ok(())
}

async fn next_ordinal<'e, E: PgExecutor<'e>>(
    executor: E,
    table_id: i64,
    scope_schema_id: Option<i64>,
) -> Result<i32, Status> {
    sqlx::query_scalar::<_, i32>(
        r#"SELECT (COALESCE(MAX(ordinal), 0) + 1)::INTEGER FROM table_definition_columns
           WHERE table_definition_id = $1 AND scope_schema_id IS NOT DISTINCT FROM $2"#,
    )
    .bind(table_id)
    .bind(scope_schema_id)
    .fetch_one(executor)
    .await
    .map_err(crate::error::internal)
}

/// How many numbered names are tried before giving up.
const MAX_CANDIDATES: usize = 1000;

/// The name a child reference column starts with when its child's table name
/// is free.
pub(crate) fn plain_name(child_table: &str) -> String {
    candidate_name(child_table, "", 0)
}

/// The name a blueprint knows a child reference column by: `child (link)`,
/// which no other link to the same table shares.
pub(crate) fn blueprint_name(child_table: &str, link_column: &str) -> String {
    candidate_name(child_table, link_column, 1)
}

/// The `n`th name a child reference column may take: the child's table name,
/// then `child (link)`, then `child (link n)`. Each fits a column alias.
fn candidate_name(child_table: &str, link_column: &str, n: usize) -> String {
    if n == 0 {
        return truncate(child_table, MAX_ALIAS_BYTES).to_string();
    }
    let number = if n == 1 {
        String::new()
    } else {
        format!(" {n}")
    };
    // Room for " (", ")" and the first character of the table name.
    let link_room = MAX_ALIAS_BYTES.saturating_sub(3 + 4 + number.len());
    let suffix = format!(" ({}{number})", truncate(link_column, link_room));
    let child = truncate(child_table, MAX_ALIAS_BYTES.saturating_sub(suffix.len()));
    format!("{child}{suffix}")
}

fn truncate(text: &str, max_bytes: usize) -> &str {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].trim_end()
}

#[cfg(test)]
mod tests {
    use super::{candidate_name, physical_name};
    use common::alias::MAX_ALIAS_BYTES;

    #[test]
    fn names_start_from_the_child_table_and_then_name_the_link() {
        assert_eq!(candidate_name("Faktury", "Odberatel", 0), "Faktury");
        assert_eq!(
            candidate_name("Faktury", "Odberatel", 1),
            "Faktury (Odberatel)"
        );
        assert_eq!(
            candidate_name("Faktury", "Odberatel", 2),
            "Faktury (Odberatel 2)"
        );
    }

    #[test]
    fn long_names_still_fit_a_column_alias() {
        let child = "Č".repeat(40);
        let link = "ľ".repeat(40);
        for n in [0, 1, 2, 999] {
            let name = candidate_name(&child, &link, n);
            assert!(name.len() <= MAX_ALIAS_BYTES, "{name}");
            assert!(name.starts_with('Č'), "{name}");
        }
        assert_ne!(
            candidate_name(&child, &link, 2),
            candidate_name(&child, &link, 3)
        );
    }

    #[test]
    fn the_internal_identifier_names_the_link() {
        assert_eq!(physical_name(42), "__child_ref_42");
    }
}
