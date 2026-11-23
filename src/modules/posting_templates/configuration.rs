use std::collections::BTreeSet;

use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

use super::{evaluate, storage, tables};

/// Template edits go through the generic table API. After each write, every
/// template the row belonged to before or after it is checked again.
pub(super) async fn row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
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
    for template_id in templates {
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
