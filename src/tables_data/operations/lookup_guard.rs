use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use crate::catalog::shared::table_resolution::ResolvedTable;
use sqlx::{Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

pub(super) async fn row_has_lookup_references(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
) -> Result<bool, Status> {
    for link in load_incoming_links(tx, target.table_definition_id).await? {
        let sql = format!("SELECT EXISTS (SELECT 1 FROM {} WHERE {} = $1 AND NOT deleted)",
            link.read_source, quote(&link.link_column));
        if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
            .bind(row_id).fetch_one(&mut **tx).await.map_err(crate::error::database)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A saved link can already contain a joined name. Check all the display links
/// behind each part before asking the picker for that part of the name.
async fn label_sources(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
) -> Result<Vec<(String, Vec<i64>)>, Status> {
    sqlx::query_as(
        "WITH RECURSIVE parts(name, ordinal, target) AS (
             SELECT c.display_name, array_position(t.row_display_columns, c.display_name), l.linked_table_id
             FROM active_table_definitions t
             JOIN table_definition_columns c ON c.table_definition_id = t.id AND c.display_name = ANY(t.row_display_columns)
             LEFT JOIN table_definition_links l ON l.column_id = c.id
             WHERE t.id = $1
             UNION
             SELECT p.name, p.ordinal, l.linked_table_id
             FROM parts p
             JOIN active_table_definitions t ON t.id = p.target
             JOIN table_definition_columns c ON c.table_definition_id = t.id AND c.display_name = ANY(t.row_display_columns)
             JOIN table_definition_links l ON l.column_id = c.id
         )
         SELECT name, array_remove(array_agg(target), NULL) FROM parts GROUP BY name, ordinal ORDER BY ordinal",
    )
    .bind(table)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::database)
}

/// On a refused delete, identify a live reference only if the caller can read both records.
pub(super) async fn lookup_refusal(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row: i64,
    actor: Option<Uuid>,
) -> Result<Status, Status> {
    use crate::catalog::shared::link_paths;
    use crate::column_types::temporal::InstantText;

    let generic = || crate::i18n::status(tonic::Code::FailedPrecondition, "server-row-has-lookup-references");
    let Some(role) = sqlx::query_scalar::<_, String>("SELECT role FROM users WHERE id = $1")
        .bind(actor).fetch_optional(&mut **tx).await.map_err(crate::error::database)?
    else { return Ok(generic()) };
    let links = load_incoming_links(tx, target.table_definition_id).await?;
    let parts = label_sources(tx, target.table_definition_id).await?;
    let ids = std::iter::once(target.table_definition_id)
        .chain(links.iter().map(|link| link.source_table_id))
        .chain(parts.iter().flat_map(|(_, sources)| sources.iter().copied()))
        .collect::<Vec<_>>();
    let visible = crate::auth::rbac::guard::readable_table_definitions(&mut **tx, &role, &ids).await?;
    if !visible.contains(&target.table_definition_id) {
        return Ok(generic());
    }
    for link in links {
        if !visible.contains(&link.source_table_id) {
            continue;
        }
        let sql = format!("SELECT id FROM {} WHERE {} = $1 AND NOT deleted ORDER BY id LIMIT 1",
            link.read_source, quote(&link.link_column));
        let Some(id) = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(row).fetch_optional(&mut **tx).await.map_err(crate::error::database)?
        else { continue };
        let Some(table) = crate::catalog::repo::tables::name_by_id(&mut **tx, link.source_table_id)
            .await.map_err(crate::error::database)?
        else { continue };
        let columns = parts.into_iter()
            .filter(|(_, sources)| sources.iter().all(|id| visible.contains(id)))
            .map(|(name, _)| name)
            .collect::<Vec<_>>();
        let mut labels = link_paths::label_rows(
            tx, target.table_definition_id, &[(row, 0)], Some(&columns),
            link_paths::MAX_DEPTH, InstantText::Canonical,
        ).await?;
        let label = link_paths::joined(&labels.remove(&(row, 0)).unwrap_or_default());
        let label = if label.is_empty() { format!("#{row}") } else { label };
        return Ok(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-row-held-by-record", &[
            ("target", target.table_name.clone()), ("label", label), ("table", table), ("id", id.to_string()),
        ]));
    }
    Ok(generic())
}

struct IncomingLink {
    read_source: String,
    source_table_id: i64,
    link_column: String,
}

async fn load_incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    target_table_id: i64,
) -> Result<Vec<IncomingLink>, Status> {
    let rows = sqlx::query_as::<_, (i64, String)>(
        "SELECT l.source_table_id, c.physical_name
         FROM table_definition_links l
         JOIN active_table_definitions d ON d.id = l.source_table_id
         JOIN table_definition_columns c ON c.id = l.column_id
         WHERE l.linked_table_id = $1 AND l.mode = $2",
    )
    .bind(target_table_id)
    .bind(common::proto::kompress::table_definition::LinkMode::Lookup as i32)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::database)?;
    let mut links = Vec::with_capacity(rows.len());
    for (source_table_id, link_column) in rows {
        let source = crate::catalog::shared::table_source::load(&mut **tx, source_table_id).await?;
        links.push(IncomingLink { read_source: source.read_sql(), source_table_id, link_column });
    }
    Ok(links)
}
