use std::collections::BTreeSet;

use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

use super::{evaluate, storage, tables};

/// A complete template can be inserted as one record batch. Its active
/// header and lines must validate together before the transaction commits.
#[derive(Default)]
pub(crate) struct Deferred(std::sync::Mutex<BTreeSet<(i64, i64)>>);

pub(super) async fn finish(tx: &mut Transaction<'_, Postgres>, pending: &Deferred) -> Result<(), Status> {
    let ids = pending.0.lock().map_err(|_| crate::error::internal("Template batch lock poisoned"))?.clone();
    validate(tx, ids).await
}

/// Template edits go through the generic table API. After each write, every
/// template the row belonged to before or after it is checked again.
pub(super) async fn row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, Deferred>,
) -> Result<(), Status> {
    let name = context.table.table_name;
    if !tables::EDITABLE.contains(&name) {
        return Ok(());
    }
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        return storage::lock(tx, schema, true).await;
    }
    let id = context
        .record_id
        .ok_or_else(|| crate::error::internal("Posting template row write has no record ID"))?;
    let mut templates = BTreeSet::new();
    if name == tables::TEMPLATES {
        if context.mutation == RowMutation::Delete {
            return Ok(());
        }
        templates.insert(id);
    } else {
        let query = format!("SELECT template_id FROM {name} WHERE schema_id = $1 AND id = $2");
        let current: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
            .bind(schema)
            .bind(id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        templates.insert(current);
        if let Some(previous) = context.previous.and_then(|row| row.get("template_id")) {
            templates.insert(previous.link_id().ok_or_else(|| {
                crate::error::internal("Posting template line has no template id")
            })?);
        }
    }
    let mut ids = templates.into_iter().map(|id| (schema, id)).collect();
    if let Some(pending) = context.options {
        pending.0.lock().map_err(|_| crate::error::internal("Template batch lock poisoned"))?
            .append(&mut ids);
        return Ok(());
    }
    validate(tx, ids).await
}

async fn validate(tx: &mut Transaction<'_, Postgres>, ids: BTreeSet<(i64, i64)>) -> Result<(), Status> {
    for (schema, template_id) in ids {
        let exists: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM post_templates WHERE schema_id = $1 AND id = $2 AND deleted = FALSE) AS "exists!""#,
            schema,
            template_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if !exists {
            continue;
        }
        let template =
            storage::load(&mut **tx, schema, template_id, storage::Scripts::Validate).await?;
        if template.active {
            template.validate_complete()?;
            evaluate::check_scripts(&template).await?;
        } else {
            template.validate_structure()?;
        }
    }
    Ok(())
}
