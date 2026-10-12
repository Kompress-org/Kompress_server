use sqlx::{PgPool, Postgres, Transaction};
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

    pub(crate) fn row_options(
        &self,
        request: &super::RowOptionsRequest,
    ) -> Result<super::RowOptions, Status> {
        self.validate()?;
        if !self.contains(request.module_id()) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-4115d9f2b131",
            ));
        }
        Ok(request.prepare())
    }

    fn validate_table_module_write(&self, table_name: &str, selected: &Self) -> Result<(), Status> {
        let canonical = common::alias::canonical_table_name(table_name);
        for entry in &self.entries {
            if entry.row_write_tables().contains(&canonical.as_str())
                && !selected.contains(entry.id())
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
        pool: &PgPool,
        input: &mut RowInput<'_>,
    ) -> Result<(), Status> {
        let selected = super::selection::for_profile(pool, input.table.profile_name).await?;
        selected.validate()?;
        selected.validate_row_options(input.options)?;
        self.validate_table_module_write(input.table.table_name, &selected)?;
        for entry in &selected.entries {
            entry.row_input(pool, input).await?;
        }
        Ok(())
    }

    pub(crate) async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_>,
    ) -> Result<Vec<ModuleWriteOutput>, Status> {
        let selected =
            super::selection::for_profile_on(&mut **tx, context.table.profile_name).await?;
        selected.validate()?;
        selected.validate_row_options(context.options)?;
        self.validate_table_module_write(context.table.table_name, &selected)?;
        let mut output = Vec::new();
        for entry in &selected.entries {
            if let Some(result) = entry.row(tx, phase, context).await? {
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
