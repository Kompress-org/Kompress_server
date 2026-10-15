use sqlx::{Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
pub(crate) enum AliasKind {
    Column,
    Option,
}

impl AliasKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Column => "column",
            Self::Option => "option",
        }
    }
}

#[derive(Debug)]
pub(crate) struct AliasChange {
    pub kind: AliasKind,
    pub column_id: i64,
    pub column_name: String,
    pub option_value: Option<String>,
    pub old_alias: Option<String>,
    pub new_alias: Option<String>,
}

pub(crate) struct AliasChangeContext<'a> {
    pub profile_name: &'a str,
    pub table_definition_id: i64,
    pub table_name: &'a str,
    pub actor_id: Option<Uuid>,
}

/// Appends one logical change set inside the alias mutation's transaction.
/// Initial values and unchanged aliases are deliberately not history events.
pub(crate) async fn record_alias_changes(
    tx: &mut Transaction<'_, Postgres>,
    context: AliasChangeContext<'_>,
    changes: impl IntoIterator<Item = AliasChange>,
) -> Result<(), Status> {
    let changes = changes
        .into_iter()
        .filter(|change| change.old_alias != change.new_alias)
        .collect::<Vec<_>>();
    if changes.is_empty() {
        return Ok(());
    }

    let actor_name = match context.actor_id {
        Some(actor_id) => {
            sqlx::query_scalar::<_, String>("SELECT username FROM users WHERE id = $1")
                .bind(actor_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(|error| {
                    crate::error::internal(format!("Failed to load alias audit actor: {error}"))
                })?
        }
        None => None,
    };
    let change_set_id = Uuid::new_v4();
    for change in changes {
        if change.column_id <= 0 {
            return Err(crate::error::internal(
                "Alias history requires a positive column id",
            ));
        }
        if change.kind == AliasKind::Column && change.option_value.is_some()
            || change.kind == AliasKind::Option && change.option_value.is_none()
        {
            return Err(crate::error::internal(
                "Alias history subject is inconsistent",
            ));
        }
        sqlx::query(
            r#"INSERT INTO alias_change_history (
                   change_set_id, alias_kind, profile_name, table_definition_id,
                   table_name, column_id, column_name, option_value,
                   old_alias, new_alias, changed_by_user_id, changed_by_user_name
               ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)"#,
        )
        .bind(change_set_id)
        .bind(change.kind.as_str())
        .bind(context.profile_name)
        .bind(context.table_definition_id)
        .bind(context.table_name)
        .bind(change.column_id)
        .bind(change.column_name)
        .bind(change.option_value)
        .bind(change.old_alias)
        .bind(change.new_alias)
        .bind(context.actor_id)
        .bind(&actor_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to record alias history: {error}"))
        })?;
    }
    Ok(())
}
