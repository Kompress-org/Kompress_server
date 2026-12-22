use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::*;

impl CapabilityRegistry {
    pub(crate) fn validate_row_options(
        &self,
        options: Option<&ModuleRowOptions>,
    ) -> Result<(), Status> {
        if let Some(options) = options {
            self.require_modules(&options.module_ids())?;
        }
        Ok(())
    }

    pub(crate) fn storage_error(
        &self,
        error: &sqlx::Error,
        state: &[ModuleWriteState],
    ) -> Option<Status> {
        state.iter().find_map(|entry| entry.storage_error(error))
    }

    pub(crate) fn decorate_response(
        &self,
        output: &[ModuleWriteOutput],
        response: &mut RowResponse<'_>,
    ) {
        for entry in output {
            entry.decorate_response(response);
        }
    }

    fn validate_table_module_write(&self, table_name: &str, selected: &Self) -> Result<(), Status> {
        let canonical = common::alias::canonical_table_name(table_name);
        for entry in &self.entries {
            if entry.row_write_tables().contains(&canonical.as_str())
                && !selected.entries.iter().any(|provider| {
                    provider.migration_id() == entry.migration_id()
                        && provider.row_write_tables().contains(&canonical.as_str())
                })
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-7f146a4aa080",
                    &[
                        ("v0", format!("{}", entry.id())),
                        ("v1", format!("{}", table_name)),
                    ],
                ));
            }
        }
        Ok(())
    }

    pub(crate) async fn row_input(
        &self,
        connection: &mut PgConnection,
        input: &mut RowInput<'_>,
    ) -> Result<(), Status> {
        let selected =
            super::selection::for_profile_on(&mut *connection, input.table.profile_name).await?;
        selected.validate()?;
        selected.validate_row_options(input.options)?;
        self.validate_table_module_write(input.table.table_name, &selected)?;
        for entry in &selected.entries {
            entry.row_input(&mut *connection, input).await?;
        }
        Ok(())
    }

    pub(crate) async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_>,
    ) -> Result<Vec<ModuleWriteOutput>, Status> {
        self.row_except(tx, phase, context, None).await
    }

    /// Reconnecting a lookup or releasing a lock changes calculated inputs.
    /// Only opted-in modules should run here. In particular this is not a
    /// request to create a document revision or post a ledger entry.
    pub(crate) async fn refresh(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &RowContext<'_>,
    ) -> Result<(), Status> {
        let selected = for_profile_on(tx, context.table.profile_name).await?;
        for entry in selected.entries {
            if matches!(entry, Module::Vat(_)) {
                entry.row(tx, RowPhase::AfterWrite, context).await?;
            }
        }
        Ok(())
    }

    /// A module writing calculated values can notify the other row hooks
    /// without running its own calculation recursively.
    pub(crate) async fn row_except(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_>,
        writer: Option<&str>,
    ) -> Result<Vec<ModuleWriteOutput>, Status> {
        let selected =
            super::selection::for_profile_on(&mut **tx, context.table.profile_name).await?;
        selected.validate()?;
        selected.validate_row_options(context.options)?;
        self.validate_table_module_write(context.table.table_name, &selected)?;
        let mut output = Vec::new();
        for entry in &selected.entries {
            // The original line write handles owned collections. Linked collections
            // are read when opening the draft, not on each calculated totals update.
            if writer.is_some() && matches!(entry, Module::DocumentsTypst(_) | Module::DocumentsText(_)) {
                continue;
            }
            if Some(entry.id()) != writer && let Some(result) = entry.row(tx, phase, context).await? {
                output.push(result);
            }
        }
        Ok(output)
    }

    pub(crate) async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_>,
    ) -> Result<Vec<ModuleWriteState>, Status> {
        let selected =
            super::selection::for_profile_on(&mut **tx, input.table.profile_name).await?;
        selected.validate()?;
        selected.validate_row_options(input.options)?;
        self.validate_table_module_write(input.table.table_name, &selected)?;
        let mut state = Vec::with_capacity(selected.entries.len());
        for entry in &selected.entries {
            state.push(entry.prepare_write(tx, input).await?);
        }
        Ok(state)
    }
}

#[cfg(test)]
mod carry_accounts_tests {
    use super::*;

    #[test]
    fn carry_accounts_writes_accept_either_selected_provider_and_require_one() {
        let installed = registry();
        for provider in ["carry_basic", "carry_exact"] {
            let selected = installed.selected(&["accounting".into(), provider.into()]).unwrap();
            for table in ["carry_account_settings", "carry_account_rules"] {
                installed.validate_table_module_write(table, &selected).unwrap();
            }
        }
        for modules in [vec!["accounting".into()], vec!["accounting".into(), "carry_manual".into()]] {
            let selected = installed.selected(&modules).unwrap();
            assert!(installed.validate_table_module_write("carry_account_settings", &selected).is_err());
        }
    }
}
