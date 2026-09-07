use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;

use common::proto::komp_ac::table_definition::PostTableDefinitionRequest;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

use super::{
    DefinitionPhase, Extensions, OperationContext, RowContext, RowInput, RowPhase, RowResponse, TableContext,
};
use crate::table_definition::managed_table::ManagedColumnDefinition;

pub(crate) type HookFuture<'a, T = ()> =
    Pin<Box<dyn Future<Output = Result<T, Status>> + Send + 'a>>;

/// A capability owns domain rules and storage. These hooks expose lifecycle
/// boundaries, not the server's entire application state. Implement only the
/// boundaries the domain needs. Database access is intentionally SQLx: module
/// storage can participate in the exact transaction used for ordinary records.
pub(crate) trait Capability: Sync {
    fn id(&self) -> &'static str;

    fn operations(&self) -> &'static [&'static str] {
        &[]
    }

    fn prepare_definition(
        &self,
        _request: &mut PostTableDefinitionRequest,
        _global: bool,
        _state: &mut Extensions,
    ) -> Result<(), Status> {
        Ok(())
    }

    fn definition<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _phase: DefinitionPhase,
        _table: TableContext<'a>,
        _columns: &'a [ManagedColumnDefinition],
        _state: &'a Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn row_input<'a>(
        &'a self,
        _pool: &'a PgPool,
        _input: &'a mut RowInput<'_>,
        _state: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn row<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _phase: RowPhase,
        _context: &'a RowContext<'_>,
        _output: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn prepare_write<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _input: &'a mut RowInput<'_>,
        _state: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn storage_error(&self, _error: &sqlx::Error, _state: &Extensions) -> Option<Status> {
        None
    }

    fn decorate_response(&self, _output: &Extensions, _response: &mut RowResponse<'_>) {}

    fn execute<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _context: &'a OperationContext<'_>,
        _operation: &'a str,
        _input: &'a serde_json::Value,
    ) -> HookFuture<'a, serde_json::Value> {
        Box::pin(async { Err(Status::unimplemented("Operation is not implemented")) })
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CapabilityRegistry<'a> {
    entries: &'a [&'a dyn Capability],
}

impl<'a> CapabilityRegistry<'a> {
    pub(crate) const fn new(entries: &'a [&'a dyn Capability]) -> Self {
        Self { entries }
    }

    /// Reject ambiguous dispatch before invoking any module. Order is explicit:
    /// cross-domain workflows should use named operations, not hidden hook order.
    pub(crate) fn validate(&self) -> Result<(), Status> {
        let mut ids = HashSet::new();
        for entry in self.entries {
            if !valid_name(entry.id()) || !ids.insert(entry.id()) {
                return Err(Status::failed_precondition(
                    "Invalid or duplicate capability ID",
                ));
            }
            let mut operations = HashSet::new();
            for operation in entry.operations() {
                if !valid_name(operation) || !operations.insert(operation) {
                    return Err(Status::failed_precondition(
                        "Invalid or duplicate capability operation",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn prepare_definition(
        &self,
        request: &mut PostTableDefinitionRequest,
        global: bool,
    ) -> Result<Extensions, Status> {
        self.validate()?;
        let mut state = Extensions::default();
        for entry in self.entries {
            entry.prepare_definition(request, global, &mut state)?;
        }
        Ok(state)
    }

    pub(crate) async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: TableContext<'_>,
        columns: &[ManagedColumnDefinition],
        state: &Extensions,
    ) -> Result<(), Status> {
        self.validate()?;
        for entry in self.entries {
            entry.definition(tx, phase, table, columns, state).await?;
        }
        Ok(())
    }

    pub(crate) async fn row_input(
        &self,
        pool: &PgPool,
        input: &mut RowInput<'_>,
    ) -> Result<Extensions, Status> {
        self.validate()?;
        let mut state = Extensions::default();
        for entry in self.entries {
            entry.row_input(pool, input, &mut state).await?;
        }
        Ok(state)
    }

    pub(crate) async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_>,
    ) -> Result<Extensions, Status> {
        self.validate()?;
        let mut output = Extensions::default();
        for entry in self.entries {
            entry.row(tx, phase, context, &mut output).await?;
        }
        Ok(output)
    }

    pub(crate) async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_>,
    ) -> Result<Extensions, Status> {
        self.validate()?;
        let mut state = Extensions::default();
        for entry in self.entries {
            entry.prepare_write(tx, input, &mut state).await?;
        }
        Ok(state)
    }

    pub(crate) fn storage_error(&self, error: &sqlx::Error, state: &Extensions) -> Option<Status> {
        self.entries.iter().find_map(|entry| entry.storage_error(error, state))
    }

    pub(crate) fn decorate_response(&self, output: &Extensions, response: &mut RowResponse<'_>) {
        for entry in self.entries {
            entry.decorate_response(output, response);
        }
    }

    pub(crate) fn operation_owner(
        &self,
        capability: &str,
        operation: &str,
    ) -> Result<&'a dyn Capability, Status> {
        self.validate()?;
        let entry = self
            .entries
            .iter()
            .copied()
            .find(|entry| entry.id() == capability)
            .ok_or_else(|| Status::not_found("Unknown capability"))?;
        if !entry.operations().contains(&operation) {
            return Err(Status::not_found("Unknown capability operation"));
        }
        Ok(entry)
    }

    /// Composable inside a larger domain workflow. The caller owns transaction
    /// commit/rollback and must propagate errors; this method never commits.
    pub(crate) async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &OperationContext<'_>,
        capability: &str,
        operation: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Status> {
        self.operation_owner(capability, operation)?
            .execute(tx, context, operation, input)
            .await
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}
