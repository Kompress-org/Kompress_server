use common::proto::kompress::accounting::{
    CloseJournalRequest, GetJournalRequest, Journal, ReopenJournalRequest,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::OperationContext;
use crate::tables_data::write_transaction;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JournalInput {
    journal_id: i64,
}

pub(super) async fn execute(
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    operation: &str,
    input: &Value,
) -> Result<Value, Status> {
    crate::auth::rbac::authorize_journal_for_role(
        context.role,
        context.profile_name,
        crate::auth::rbac::action::UPDATE,
    )?;
    let input: JournalInput = serde_json::from_value(input.clone()).map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-9df9b16ece5d",
            &[("detail0", format!("{}", error))],
        )
    })?;
    match operation {
        "close_journal" => {
            super::posting::close_journal_in_transaction(
                tx,
                &CloseJournalRequest {
                    profile_name: context.profile_name.to_string(),
                    journal_id: input.journal_id,
                },
                context.actor_id,
            )
            .await?
        }
        "reopen_journal" => {
            super::posting::reopen_journal_in_transaction(
                tx,
                &ReopenJournalRequest {
                    profile_name: context.profile_name.to_string(),
                    journal_id: input.journal_id,
                },
                Some(context.actor_id),
            )
            .await?
        }
        _ => {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-1d95639a0b30",
            ));
        }
    }
    Ok(json!({"journal_id": input.journal_id}))
}

pub(super) async fn journal_lifecycle(
    pool: &PgPool,
    context: &OperationContext<'_>,
    operation: &str,
    journal_id: i64,
) -> Result<Journal, Status> {
    write_transaction::retry(|| journal_lifecycle_attempt(pool, context, operation, journal_id))
        .await?;
    super::get_journal(
        pool,
        GetJournalRequest {
            profile_name: context.profile_name.to_string(),
            journal_id,
            include_deleted: false,
        },
    )
    .await
}

async fn journal_lifecycle_attempt(
    pool: &PgPool,
    context: &OperationContext<'_>,
    operation: &str,
    journal_id: i64,
) -> Result<(), Status> {
    let mut tx = write_transaction::begin(pool).await?;
    crate::capabilities::registry()
        .execute(
            &mut tx,
            context,
            "accounting",
            operation,
            &json!({"journal_id": journal_id}),
        )
        .await?;
    write_transaction::commit(tx, Some(context.actor_id)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operation_input_cannot_replace_the_authenticated_profile_or_actor() {
        assert!(serde_json::from_value::<JournalInput>(json!({"journal_id": 1})).is_ok());
        for extra in ["profile_name", "actor_id", "role"] {
            assert!(
                serde_json::from_value::<JournalInput>(
                    json!({"journal_id": 1, (extra): "override"})
                )
                .is_err()
            );
        }
        assert!(serde_json::from_value::<JournalInput>(json!({"journal_id": "1"})).is_err());
    }
}
