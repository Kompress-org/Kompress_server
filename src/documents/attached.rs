//! Text templates on tables that another module issues documents from. These
//! tables can be shared by all profiles, the documents belong to the profile
//! that attached the template.

use std::collections::BTreeMap;

use sqlx::{PgConnection, Postgres, Transaction};
use tonic::{Code, Status};

use super::{DocumentFormat, issue, repo};
use crate::error::database;
use crate::tables_data::row_locks::{self, RowLockLevel};

/// Where in a template the rows of a table stand.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Place {
    Main,
    List,
}

/// A table that a template can be attached to: an ordinary table of the profile
/// itself, or a shared one that its module issues documents from.
pub(super) async fn table_id(
    db: &mut PgConnection,
    schema: i64,
    name: &str,
    place: Place,
) -> Result<Option<i64>, Status> {
    let found = sqlx::query_as::<_, (i64, bool)>(
        "SELECT id, is_global FROM table_definitions WHERE (schema_id = $1 OR is_global) AND table_name = $2
         AND NOT deleted AND table_kind = 'dynamic' ORDER BY is_global LIMIT 1",
    )
    .bind(schema)
    .bind(name)
    .fetch_optional(&mut *db)
    .await
    .map_err(database)?;
    let Some((id, true)) = found else {
        return Ok(found.map(|(id, _)| id));
    };
    let issued = crate::capabilities::registry().issued_tables(db).await?;
    let tables = match place {
        Place::Main => issued.roots,
        Place::List => issued.lists,
    };
    Ok(tables.contains(&id).then_some(id))
}

pub(crate) struct Attached {
    pub schema: i64,
    pub profile: String,
    pub template: String,
    pub version: i64,
}

async fn installed(db: &mut PgConnection) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT to_regclass('active_templates') IS NOT NULL")
        .fetch_one(db)
        .await
        .map_err(database)
}

/// Only library templates are offered to the invoice delivery workflow.
pub(crate) async fn attached_to(db: &mut PgConnection, root: i64) -> Result<Vec<Attached>, Status> {
    if !installed(db).await? {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as::<_, (i64, String, String, i64)>(
        "SELECT a.schema_id, s.name, a.template_name, a.applied_template_version_id
         FROM active_templates a JOIN schemas s ON s.id = a.schema_id
         JOIN doc_templates t ON t.id = a.template_id AND t.schema_id = doc_library_schema_id()
         WHERE a.root_table_definition_id = $1 AND a.existing_tables IS NOT NULL
         ORDER BY lower(s.name), lower(a.template_name)",
    )
    .bind(root)
    .fetch_all(db)
    .await
    .map_err(database)?;
    let attached = |(schema, profile, template, version)| Attached {
        schema,
        profile,
        template,
        version,
    };
    Ok(rows.into_iter().map(attached).collect())
}

/// Whether the role may read every table the template reads. A template that
/// lost a column still counts, opening it names the column.
pub(crate) async fn may_use(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    attached: &Attached,
    root: i64,
) -> Result<bool, Status> {
    let allowed = super::autogenerate::authorize_attachment(
        tx,
        role,
        attached.schema,
        attached.version,
        root,
    )
    .await;
    match allowed.map_err(repo::status) {
        Ok(()) => Ok(true),
        Err(error) if error.code() == Code::PermissionDenied => Ok(false),
        Err(error)
            if matches!(
                error.code(),
                Code::FailedPrecondition | Code::InvalidArgument
            ) =>
        {
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

/// The last issued edition of a document.
#[derive(Clone, sqlx::FromRow)]
pub(crate) struct Issued {
    pub record: i64,
    pub run: i64,
    pub profile: String,
    pub template: String,
    pub revision: i32,
    pub at: jiff_sqlx::Timestamp,
}

const ISSUED: &str = "SELECT DISTINCT ON (cycle.document_run_id)
        (snapshot.source_records->0->>'record_id')::bigint AS record, cycle.document_run_id AS run,
        profile.name AS profile, template.template_name AS template, cycle.last_revision AS revision, cycle.finalized_at AS at
     FROM doc_draft_cycles cycle
     JOIN doc_snapshots snapshot ON snapshot.schema_id = cycle.schema_id
       AND snapshot.document_run_id = cycle.document_run_id AND snapshot.version_number = cycle.last_revision
     JOIN doc_versions version ON version.id = snapshot.template_version_id
     JOIN doc_templates template ON template.id = version.template_id
     JOIN schemas profile ON profile.id = cycle.schema_id
     WHERE cycle.finalized_at IS NOT NULL AND cycle.discarded_at IS NULL
       AND template.schema_id = doc_library_schema_id()";
const LAST_EDITION: &str = "ORDER BY cycle.document_run_id, cycle.document_version DESC";

pub(crate) async fn issued_runs(
    db: &mut PgConnection,
    runs: &[i64],
) -> Result<BTreeMap<i64, Issued>, Status> {
    if runs.is_empty() {
        return Ok(BTreeMap::new());
    }
    let query = format!("{ISSUED} AND cycle.document_run_id = ANY($1) {LAST_EDITION}");
    let rows = sqlx::query_as::<_, Issued>(sqlx::AssertSqlSafe(query))
        .bind(runs)
        .fetch_all(db)
        .await
        .map_err(database)?;
    Ok(rows
        .into_iter()
        .map(|issued| (issued.run, issued))
        .collect())
}

/// The document each of these records was issued with first.
pub(crate) async fn issued_with(
    db: &mut PgConnection,
    root: i64,
    records: &[i64],
) -> Result<BTreeMap<i64, Issued>, Status> {
    if records.is_empty() || !installed(db).await? {
        return Ok(BTreeMap::new());
    }
    let query = format!(
        "{ISSUED} AND (snapshot.source_records->0->>'table_def_id')::bigint = $1
           AND (snapshot.source_records->0->>'record_id')::bigint = ANY($2) {LAST_EDITION}"
    );
    let rows = sqlx::query_as::<_, Issued>(sqlx::AssertSqlSafe(query))
        .bind(root)
        .bind(records)
        .fetch_all(db)
        .await
        .map_err(database)?;
    let mut first = BTreeMap::<i64, Issued>::new();
    for issued in rows {
        let earlier = first
            .get(&issued.record)
            .is_some_and(|known| known.at.to_jiff() <= issued.at.to_jiff());
        if !earlier {
            first.insert(issued.record, issued);
        }
    }
    Ok(first)
}

/// Whether a document closed a row by itself, as a condition for a larger query.
/// Approved books can seal a record as well, that alone does not count.
pub(crate) fn closed_by_document_sql(schema: &str, table: &str, row: &str) -> String {
    let [text, typst] =
        [DocumentFormat::PlainText, DocumentFormat::Typst].map(DocumentFormat::module_id);
    format!(
        "EXISTS (SELECT 1 FROM table_row_locks closing
                 WHERE closing.schema_id = {schema} AND closing.table_definition_id = {table} AND closing.row_id = {row}
                   AND closing.lock_level = 'sealed' AND closing.owner_module IN ('{text}', '{typst}'))"
    )
}

/// Records of one table that a document closed by itself, with that document,
/// newest record first.
pub(crate) async fn closed_records(
    db: &mut PgConnection,
    schema: i64,
    table: i64,
    only: Option<i64>,
    before: i64,
    limit: i64,
) -> Result<Vec<(i64, i64)>, Status> {
    sqlx::query_as(
        "SELECT row_id, split_part(owner_ref, ':', 2)::bigint FROM table_row_locks
         WHERE schema_id = $1 AND table_definition_id = $2 AND lock_level = 'sealed' AND owner_module = ANY($3)
           AND ($4::bigint IS NULL OR row_id = $4) AND ($5 = 0 OR row_id < $5)
         ORDER BY row_id DESC LIMIT $6",
    )
    .bind(schema)
    .bind(table)
    .bind([DocumentFormat::PlainText, DocumentFormat::Typst].map(DocumentFormat::module_id))
    .bind(only)
    .bind(before)
    .bind(limit)
    .fetch_all(db)
    .await
    .map_err(database)
}

pub(crate) async fn closed_by_document(
    db: &mut PgConnection,
    schema: i64,
    table: i64,
    record: i64,
) -> Result<Option<i64>, Status> {
    Ok(closed_records(db, schema, table, Some(record), 0, 1)
        .await?
        .pop()
        .map(|(_, run)| run))
}

/// Issuing such a record is the work of its module, which closes it in the same
/// step. Afterwards a person can still issue a copy or another paper.
pub(super) async fn require_closed(
    tx: &mut Transaction<'_, Postgres>,
    draft: &repo::DocumentDataSnapshotRow,
) -> Result<(), Status> {
    let root = draft.source_records.first().ok_or_else(issue::invalid)?;
    if !crate::capabilities::registry()
        .issued_tables(tx)
        .await?
        .roots
        .contains(&root.table_def_id)
    {
        return Ok(());
    }
    let source = crate::catalog::shared::table_source::load(&mut **tx, root.table_def_id).await?;
    let original =
        closed_by_document(tx, source.schema_id, root.table_def_id, root.record_id).await?;
    let locks =
        row_locks::list_row_locks(tx, source.schema_id, root.table_def_id, root.record_id).await?;
    let accepted = locks
        .iter()
        .any(|lock| lock.held_for_delivery() && lock.lock_level == RowLockLevel::Sealed);
    if original.is_none() && !accepted {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-document-invoice-page",
        ));
    }
    // A second edition would be a second original.
    let same: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM doc_snapshots s JOIN doc_versions v ON v.id = s.template_version_id
                        JOIN doc_versions now ON now.template_id = v.template_id
                        WHERE s.document_run_id = $1 AND now.id = $2)",
    )
    .bind(original)
    .bind(draft.template_version_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(database)?;
    if same {
        return Err(issue::closed());
    }
    Ok(())
}

/// The draft must be one of exactly this record, and the person has to be able
/// to read what it shows. Returns the version of the template it was made with.
pub(crate) async fn authorize_draft(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    input: &repo::FinalizeDocumentInput,
    root: i64,
    record: i64,
) -> Result<i64, Status> {
    let context = repo::profile_context(tx, &input.profile_name)
        .await
        .map_err(repo::status)?;
    let draft = repo::snapshot_on(
        tx,
        &context,
        input.document_run_id,
        repo::SnapshotSelection::Working,
    )
    .await
    .map_err(repo::status)?;
    let missing = || crate::i18n::status(Code::NotFound, "server-2717993aecde");
    let draft = draft.ok_or_else(missing)?;
    if !draft
        .source_records
        .first()
        .is_some_and(|source| source.table_def_id == root && source.record_id == record)
    {
        return Err(missing());
    }
    super::autogenerate::authorize_attachment(
        tx,
        role,
        draft.schema_id,
        draft.template_version_id,
        root,
    )
    .await
    .map_err(repo::status)?;
    Ok(draft.template_version_id)
}
