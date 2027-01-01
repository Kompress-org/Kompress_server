//! Attachments belong to the profile that enabled the template, including
//! attachments that read shared tables exposed by another module.

use sqlx::{PgConnection, Postgres, Transaction};
use tonic::{Code, Status};

use super::{DocumentFormat, repo};
use crate::error::database;

/// Where in a template the rows of a table stand.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Place {
    Main,
    List,
}

/// A table that a template can be attached to: an ordinary table of the profile
/// itself, or a shared one its module exposes as a template source.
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
    pub template_revision_id: i64,
    pub format: DocumentFormat,
}

pub(crate) async fn installed(db: &mut PgConnection) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT to_regclass('active_templates') IS NOT NULL")
        .fetch_one(db)
        .await
        .map_err(database)
}

/// Library attachments available to other modules. Profile designs stay local.
pub(crate) async fn attached_to(db: &mut PgConnection, root: i64) -> Result<Vec<Attached>, Status> {
    if !installed(db).await? {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as::<_, (i64, String, String, i64, DocumentFormat)>(
        "SELECT a.schema_id, s.name, a.template_name, a.applied_template_version_id, t.format
         FROM active_templates a JOIN schemas s ON s.id = a.schema_id
         JOIN doc_templates t ON t.id = a.template_id AND t.schema_id = doc_library_schema_id()
         WHERE a.root_table_definition_id = $1 AND a.existing_tables IS NOT NULL
         ORDER BY lower(s.name), lower(a.template_name)",
    )
    .bind(root)
    .fetch_all(db)
    .await
    .map_err(database)?;
    let attached = |(schema, profile, template, template_revision_id, format)| Attached {
        schema,
        profile,
        template,
        template_revision_id,
        format,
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
        attached.template_revision_id,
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
