use std::collections::BTreeSet;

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

    // Keep the largest module future out of every phase that runs row hooks.
    pub(crate) fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_>,
    ) -> impl Future<Output = Result<Vec<ModuleWriteOutput>, Status>> {
        Box::pin(self.run_row(tx, phase, context))
    }

    async fn run_row(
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

    pub(crate) async fn reserved_postings(
        &self,
        connection: &mut PgConnection,
        schema: i64,
    ) -> Result<BTreeSet<(i64, String)>, Status> {
        let mut reserved = BTreeSet::new();
        for entry in &self.entries {
            reserved.extend(entry.reserved_postings(connection, schema).await?);
        }
        Ok(reserved)
    }

    pub(crate) async fn column_lock_source(
        &self,
        connection: &mut PgConnection,
        lock: &crate::tables_data::row_locks::RowLockRecord,
    ) -> Result<Option<i64>, Status> {
        let Some(owner) = self.entries.iter().find(|module| module.id() == lock.owner_module) else {
            return Ok(None);
        };
        owner.column_lock_source(connection, lock).await
    }

    // Boxed so a save does not reserve the stack for explaining a refusal.
    pub(crate) fn column_lock_inputs(
        &self,
        connection: &mut PgConnection,
        lock: &crate::tables_data::row_locks::RowLockRecord,
    ) -> impl Future<Output = Result<Vec<crate::table_validation::calculated::InputSource>, Status>> {
        Box::pin(async move {
            let Some(owner) = self.entries.iter().find(|module| module.id() == lock.owner_module) else {
                return Ok(Vec::new());
            };
            owner.column_lock_inputs(connection, lock).await
        })
    }

    pub(crate) async fn review_display_columns(
        &self,
        connection: &mut PgConnection,
        table: i64,
    ) -> Result<Vec<i64>, Status> {
        for entry in &self.entries {
            let ids = entry.review_display_columns(connection, table).await?;
            if !ids.is_empty() {
                return Ok(ids);
            }
        }
        Ok(Vec::new())
    }

    pub(crate) async fn packed_rows(
        &self,
        connection: &mut PgConnection,
        table: i64,
        ids: &[i64],
    ) -> Result<BTreeSet<i64>, Status> {
        let mut rows = BTreeSet::new();
        for entry in &self.entries {
            rows.extend(entry.packed_rows(connection, table, ids).await?);
        }
        Ok(rows)
    }

    pub(crate) async fn unchangeable_rows(
        &self,
        connection: &mut PgConnection,
        table: i64,
        ids: &[i64],
    ) -> Result<BTreeSet<i64>, Status> {
        let mut rows = BTreeSet::new();
        for entry in &self.entries {
            rows.extend(entry.unchangeable_rows(connection, table, ids).await?);
        }
        Ok(rows)
    }

    pub(crate) async fn record_warnings(
        &self,
        connection: &mut PgConnection,
        role: &str,
        table: i64,
        ids: &[i64],
    ) -> Result<std::collections::BTreeMap<i64, Vec<common::proto::kompress::common::RecordWarning>>, Status> {
        let mut warnings = std::collections::BTreeMap::<_, Vec<_>>::new();
        for entry in &self.entries {
            for (id, warning) in entry.record_warnings(connection, role, table, ids).await? {
                warnings.entry(id).or_default().push(warning);
            }
        }
        Ok(warnings)
    }

    /// No transaction may be open meanwhile. The answer can take seconds.
    pub(crate) fn recheck_warnings(
        &self,
        db: &crate::db::DatabaseContext,
        role: &str,
        table: i64,
        id: i64,
    ) -> impl Future<Output = Result<Vec<common::proto::kompress::common::RecordWarning>, Status>> {
        Box::pin(async move {
            let mut warnings = Vec::new();
            for entry in &self.entries {
                warnings.extend(entry.recheck_warnings(db, role, table, id).await?);
            }
            Ok(warnings)
        })
    }

    pub(crate) async fn follows_import(
        &self,
        connection: &mut PgConnection,
        table: i64,
    ) -> Result<bool, Status> {
        for entry in &self.entries {
            if entry.follows_import(connection, table).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) async fn record_inputs(
        &self,
        connection: &mut PgConnection,
        columns: &BTreeSet<(i64, String)>,
    ) -> Result<BTreeSet<(i64, String)>, Status> {
        let mut inputs = BTreeSet::new();
        if !columns.is_empty() {
            for entry in &self.entries {
                inputs.extend(entry.record_inputs(connection, columns).await?);
            }
        }
        Ok(inputs)
    }

    /// Which of these rows modules made by themselves, and what makes rows in this table
    /// at all. Boxed like `record_event`, because deleting a row asks this as well.
    pub(crate) fn made_rows(
        &self,
        connection: &mut PgConnection,
        table: i64,
        rows: &[i64],
    ) -> impl Future<Output = Result<MadeRows, Status>> {
        Box::pin(async move {
            let mut made = MadeRows::default();
            for entry in &self.entries {
                let found = entry.made_rows(connection, table, rows).await?;
                made.makers.extend(found.makers);
                made.searched_from.extend(found.searched_from);
                made.rows.extend(found.rows);
            }
            Ok(made)
        })
    }

    /// The tables that modules issue documents from, in every profile.
    pub(crate) async fn issued_tables(&self, connection: &mut PgConnection) -> Result<IssuedTables, Status> {
        let mut tables = IssuedTables::default();
        for entry in &self.entries {
            let found = entry.issued_tables(connection).await?;
            tables.roots.extend(found.roots);
            tables.lists.extend(found.lists);
        }
        Ok(tables)
    }

    // Boxed once here, so a save keeps only a pointer while its linked saves run.
    pub(crate) fn record_event(
        &self,
        tx: &mut crate::tables_data::operations::row_batch::TransactionScope<'_, '_>,
        table: i64,
        row: i64,
        mut event: RecordEvent<'_>,
    ) -> impl Future<Output = Result<(), Status>> {
        Box::pin(async move {
            for entry in &self.entries {
                entry.record_event(tx, table, row, &mut event).await?;
            }
            Ok(())
        })
    }

    /// The rows among `ids` that a module of the profile holds as they are.
    pub(crate) async fn held_rows(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: &TableContext<'_>,
        ids: &[i64],
    ) -> Result<BTreeSet<i64>, Status> {
        let selected = super::selection::for_profile_on(&mut **tx, table.profile_name).await?;
        let mut held = BTreeSet::new();
        for entry in &selected.entries {
            held.extend(entry.held_rows(tx, table, ids).await?);
        }
        Ok(held)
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
