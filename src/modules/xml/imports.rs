//! Imported documents, kept as they came with how well they fitted their
//! mapping, so nothing a document holds is lost when the tables cannot take
//! all of it.

use common::proto::kompress::xml as api;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::links::UnfilledLink;
use super::read::{Misfit, MisfitKind, Misfits};

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub(crate) enum Outcome {
    /// Every value has its place.
    Exact,
    /// What fits is imported; the rest needs revision.
    Partial,
    /// Nothing is imported.
    Rejected,
}

impl Outcome {
    pub(crate) fn of(misfits: &Misfits) -> Self {
        if misfits.is_empty() {
            Self::Exact
        } else {
            Self::Partial
        }
    }

    fn to_proto(self) -> api::XmlImportOutcome {
        match self {
            Self::Exact => api::XmlImportOutcome::Exact,
            Self::Partial => api::XmlImportOutcome::Partial,
            Self::Rejected => api::XmlImportOutcome::Rejected,
        }
    }
}

/// One document to keep.
pub(crate) struct Kept<'a> {
    pub schema_id: i64,
    pub table_id: i64,
    pub mapping_name: &'a str,
    pub outcome: Outcome,
    pub record_id: Option<i64>,
    pub(super) unfilled_links: &'a [UnfilledLink],
    pub misfits: &'a Misfits,
    pub error: &'a str,
    pub xml: &'a str,
    pub imported_by: Uuid,
}

pub(crate) async fn keep(connection: &mut PgConnection, kept: Kept<'_>) -> Result<i64, Status> {
    sqlx::query_scalar!(
        "INSERT INTO xml_imports
             (schema_id, table_id, mapping_name, outcome, record_id, problems, problem_count, error, xml, imported_by, unfilled_links)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
         RETURNING id",
        kept.schema_id,
        kept.table_id,
        kept.mapping_name,
        kept.outcome as _,
        kept.record_id,
        sqlx::types::Json(&kept.misfits.listed) as _,
        i32::try_from(kept.misfits.total).unwrap_or(i32::MAX),
        kept.error,
        kept.xml,
        kept.imported_by,
        sqlx::types::Json(kept.unfilled_links) as _,
    )
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

const COLUMNS: &str = "kept.id, kept.mapping_name, definition.table_name, kept.outcome,
     kept.record_id, kept.unfilled_links, kept.problems, kept.problem_count, kept.error, kept.imported_at, kept.revised_at";

pub(super) struct StoredImport {
    pub import: api::XmlImport,
    reports: Vec<UnfilledLink>,
}

impl StoredImport {
    /// The importing caller already had to be able to read every target.
    pub(super) fn into_proto(mut self) -> api::XmlImport {
        self.import.unfilled_links = self.reports.into_iter().map(UnfilledLink::into_proto).collect();
        self.import
    }
}

/// A mapping may have changed or disappeared since this document was kept.
/// Check the original target identities against today's grants in one batch.
pub(super) async fn restrict_reports(
    pool: &sqlx::PgPool,
    role: &str,
    imports: &mut [StoredImport],
) -> Result<(), Status> {
    restrict_links(pool, role, imports.iter_mut().map(|item| &mut item.reports).collect()).await
}

pub(crate) async fn restrict_links(
    pool: &sqlx::PgPool,
    role: &str,
    reports: Vec<&mut Vec<UnfilledLink>>,
) -> Result<(), Status> {
    let ids = reports.iter().flat_map(|links| links.iter().map(|report| report.target_id))
        .collect::<std::collections::BTreeSet<_>>();
    if ids.is_empty() {
        return Ok(());
    }
    let ids = ids.into_iter().collect::<Vec<_>>();
    let readable = crate::auth::rbac::guard::readable_table_definitions(pool, role, &ids).await?;
    for links in reports {
        links.retain(|report| readable.contains(&report.target_id));
    }
    Ok(())
}

fn decode(row: &sqlx::postgres::PgRow) -> Result<StoredImport, Status> {
    let outcome: Outcome = row.try_get("outcome").map_err(crate::error::internal)?;
    let problems: sqlx::types::Json<Vec<Misfit>> =
        row.try_get("problems").map_err(crate::error::internal)?;
    let problem_count: i32 = row
        .try_get("problem_count")
        .map_err(crate::error::internal)?;
    let imported_at: jiff_sqlx::Timestamp =
        row.try_get("imported_at").map_err(crate::error::internal)?;
    let revised_at: Option<jiff_sqlx::Timestamp> =
        row.try_get("revised_at").map_err(crate::error::internal)?;
    let import = api::XmlImport {
        id: row.try_get("id").map_err(crate::error::internal)?,
        mapping_name: row
            .try_get("mapping_name")
            .map_err(crate::error::internal)?,
        table_name: row.try_get("table_name").map_err(crate::error::internal)?,
        outcome: outcome.to_proto() as i32,
        record_id: row.try_get("record_id").map_err(crate::error::internal)?,
        unfilled_links: Vec::new(),
        problems: problems
            .0
            .into_iter()
            .map(|misfit| {
                let (kind, expected) = match misfit.kind {
                    MisfitKind::Unmapped => (api::XmlImportProblemKind::Unmapped, String::new()),
                    MisfitKind::Differs { expected } => {
                        (api::XmlImportProblemKind::Differs, expected)
                    }
                };
                api::XmlImportProblem {
                    path: misfit.path,
                    value: misfit.value,
                    kind: kind as i32,
                    expected,
                }
            })
            .collect(),
        problem_count: u32::try_from(problem_count).unwrap_or_default(),
        error: row.try_get("error").map_err(crate::error::internal)?,
        needs_revision: outcome != Outcome::Exact && revised_at.is_none(),
        imported_at: imported_at.to_jiff().to_string(),
        revised_at: revised_at
            .map(|at| at.to_jiff().to_string())
            .unwrap_or_default(),
    };
    let reports: sqlx::types::Json<Vec<UnfilledLink>> =
        row.try_get("unfilled_links").map_err(crate::error::internal)?;
    Ok(StoredImport { import, reports: reports.0 })
}

pub(super) async fn get(
    connection: &mut PgConnection,
    schema_id: i64,
    id: i64,
) -> Result<StoredImport, Status> {
    // Only the COLUMNS constant is interpolated.
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM xml_imports kept
         JOIN table_definitions definition ON definition.id = kept.table_id
         WHERE kept.schema_id = $1 AND kept.id = $2"
    )))
    .bind(schema_id)
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(not_found)?;
    decode(&row)
}

pub(crate) async fn xml(connection: &mut PgConnection, id: i64) -> Result<String, Status> {
    sqlx::query_scalar!("SELECT xml FROM xml_imports WHERE id = $1", id)
        .fetch_one(connection)
        .await
        .map_err(crate::error::internal)
}

/// Imports into a table, newest first, older than `before`.
pub(super) async fn page(
    connection: &mut PgConnection,
    table_id: i64,
    needs_revision: bool,
    before: Option<i64>,
    limit: i64,
) -> Result<Vec<StoredImport>, Status> {
    // Only the COLUMNS constant is interpolated.
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM xml_imports kept
         JOIN table_definitions definition ON definition.id = kept.table_id
         WHERE kept.table_id = $1
           AND ($2 = FALSE OR (kept.outcome <> $3 AND kept.revised_at IS NULL))
           AND ($4::BIGINT IS NULL OR kept.id < $4)
         ORDER BY kept.id DESC
         LIMIT $5"
    )))
    .bind(table_id)
    .bind(needs_revision)
    .bind(Outcome::Exact)
    .bind(before)
    .bind(limit)
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)?;
    rows.iter().map(decode).collect()
}

pub(crate) async fn revise(
    connection: &mut PgConnection,
    id: i64,
    revised_by: Uuid,
) -> Result<(), Status> {
    sqlx::query!(
        "UPDATE xml_imports SET revised_by = $2, revised_at = CURRENT_TIMESTAMP
         WHERE id = $1 AND revised_at IS NULL",
        id,
        revised_by,
    )
    .execute(connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

pub(crate) fn not_found() -> Status {
    crate::i18n::status(tonic::Code::NotFound, "server-6b3f8e2a9c47")
}
