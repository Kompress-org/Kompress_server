use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::{
    Capability, Extensions, HookFuture, RowContext, RowInput, RowMutation, RowPhase, RowResponse,
};

pub(crate) struct AccountingCapability;

pub(crate) struct PostingOptions(pub common::proto::komp_ac::exchange_rates::ExchangeRateSelection);

struct PostingOutput(Option<i64>);
struct AccountDefinitionPath(String);

impl Capability for AccountingCapability {
    fn id(&self) -> &'static str {
        "accounting"
    }

    fn row_input<'a>(
        &'a self,
        pool: &'a PgPool,
        input: &'a mut RowInput<'_>,
        _state: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async move {
            if input.mutation == RowMutation::Update {
                if let Some(column) =
                    super::account_column_physical_name(pool, input.table.table_definition_id)
                        .await?
                    && input.data.contains_key(&column)
                {
                    return Err(Status::failed_precondition(
                        "An ACCOUNT value cannot be changed after its row has been created",
                    ));
                }
            }
            if let Some(column) = input.columns.iter().find(|column| {
                crate::table_definition::models::is_accounting_transfer_source_type(
                    &column.field_type,
                ) && input.data.contains_key(&column.name)
            }) {
                return Err(Status::invalid_argument(format!(
                    "Accounting transfer source column '{}' is read-only",
                    input.names.alias(&column.name)?,
                )));
            }
            let logical_types = input
                .columns
                .iter()
                .map(|column| (column.name.clone(), column.field_type.clone()))
                .collect();
            if input.mutation == RowMutation::Insert {
                crate::column_types::apply_account_balance_side_defaults(
                    input.data,
                    &logical_types,
                );
            }
            crate::column_types::validate_account_group_values(input.data, &logical_types)?;
            let binding = crate::tables_data::account_binding::load_account_binding(
                pool,
                input.table.table_definition_id,
            )
            .await?;
            crate::tables_data::account_binding::resolve_account_input(
                pool,
                input.table.profile_name,
                input.table.table_definition_id,
                binding.as_ref(),
                input.mutation == RowMutation::Insert,
                input.data,
            )
            .await
        })
    }

    fn prepare_write<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        input: &'a mut RowInput<'_>,
        state: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async move {
            if input.mutation == RowMutation::Insert {
                if let Some(path) = super::resolve_account_definition_input(
                    tx,
                    input.table.profile_name,
                    input.table.table_definition_id,
                    input.data,
                )
                .await?
                {
                    state.insert(AccountDefinitionPath(path));
                }
            }
            Ok(())
        })
    }

    fn storage_error(&self, error: &sqlx::Error, state: &Extensions) -> Option<Status> {
        let error = error.as_database_error()?;
        if error.code().as_deref() == Some("23505")
            && error.constraint() == Some("account_catalog_account_unique")
        {
            return state.get::<AccountDefinitionPath>().map(|path| {
                Status::already_exists(format!("Account path '{}' already exists", path.0))
            });
        }
        None
    }

    fn row<'a, 'db>(
        &'a self,
        tx: &'a mut Transaction<'db, Postgres>,
        phase: RowPhase,
        context: &'a RowContext<'_>,
        output: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async move {
            let table = context.table;
            let record_id = || {
                context
                    .record_id
                    .ok_or_else(|| crate::error::internal("Stored row hook has no record ID"))
            };
            match (phase, context.mutation) {
                (RowPhase::BeforeWrite, RowMutation::Insert) => {}
                (RowPhase::BeforeWrite, RowMutation::Update) => {
                    let previous = context
                        .previous
                        .ok_or_else(|| crate::error::internal("Update hook has no previous row"))?;
                    let changes = context
                        .changes
                        .ok_or_else(|| crate::error::internal("Update hook has no changes"))?;
                    super::periods::revaluation::guard_config_edit(
                        tx,
                        table.table_definition_id,
                        previous,
                        changes,
                    )
                    .await?;
                }
                (RowPhase::BeforeWrite, RowMutation::Delete) => {
                    super::periods::revaluation::guard_rule_delete(tx, table.table_definition_id)
                        .await?;
                    super::remove_account_row(
                        tx,
                        table.profile_name,
                        table.table_definition_id,
                        record_id()?,
                    )
                    .await?;
                }
                (RowPhase::AfterWrite, RowMutation::Delete) => {
                    super::soft_delete_source_lines(tx, table.table_definition_id, record_id()?)
                        .await?;
                }
                (RowPhase::AfterWrite, mutation) => {
                    super::periods::revaluation::validate_catalogue(
                        tx,
                        table.profile_name,
                        table.table_definition_id,
                    )
                    .await?;
                    let selection = context
                        .options
                        .get::<PostingOptions>()
                        .map(|options| options.0.clone());
                    let journal_id = if mutation == RowMutation::Insert {
                        super::post_after_insert(
                            tx,
                            table.schema_id,
                            table.table_definition_id,
                            table.table_name,
                            table.qualified_table,
                            record_id()?,
                            context.revision,
                            selection,
                            context.actor_id,
                        )
                        .await?
                    } else {
                        super::repost_after_update(
                            tx,
                            table.schema_id,
                            table.table_definition_id,
                            table.table_name,
                            table.qualified_table,
                            record_id()?,
                            context.revision,
                            selection,
                            context.actor_id,
                        )
                        .await?
                    };
                    output.insert(PostingOutput(journal_id));
                }
            }
            Ok(())
        })
    }

    fn decorate_response(&self, output: &Extensions, response: &mut RowResponse<'_>) {
        if let Some(posting) = output.get::<PostingOutput>() {
            match response {
                RowResponse::Insert(response) => response.journal_id = posting.0,
                RowResponse::Update(response) => response.journal_id = posting.0,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use common::proto::komp_ac::tables_data::{PostTableDataResponse, PutTableDataResponse};

    use super::*;

    #[test]
    fn posting_results_are_exposed_by_the_domain_for_both_write_paths() {
        let mut output = Extensions::default();
        output.insert(PostingOutput(Some(42)));
        let mut inserted = PostTableDataResponse::default();
        let mut updated = PutTableDataResponse::default();
        AccountingCapability.decorate_response(&output, &mut RowResponse::Insert(&mut inserted));
        AccountingCapability.decorate_response(&output, &mut RowResponse::Update(&mut updated));
        assert_eq!(inserted.journal_id, Some(42));
        assert_eq!(updated.journal_id, Some(42));

        output.insert(PostingOutput(None));
        AccountingCapability.decorate_response(&output, &mut RowResponse::Insert(&mut inserted));
        assert_eq!(inserted.journal_id, None);
    }
}
