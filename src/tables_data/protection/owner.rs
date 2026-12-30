use super::*;
use crate::{
    documents,
    modules::{bank_reconciliation, connect_tables, einvoicing, sales, single_entry_accounting},
};
use common::proto::kompress::connect_tables::Connection;
use sqlx::types::Json;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Owner {
    Manual,
    Retired,
    Sales,
    Taken(Key),
    Filled {
        source: Key,
        follows: bool,
        immediate: bool,
    },
    Connected(Key),
    Document,
    Invoice,
    InvoicePosting(Key),
    Pending,
    Period,
    SingleEntry,
    Bank,
    Inventory,
    Approval,
    Unknown,
}

impl Owner {
    pub(super) fn policy(self) -> (Cause, Outcome) {
        use Outcome::*;
        match self {
            Self::Manual => (Cause::ManualLock, EditOnce),
            Self::Retired => (Cause::Retired, ResolveFirst),
            Self::Sales => (Cause::SalesDocument, EditOnce),
            Self::Taken(_) => (Cause::TakenByRecord, EditOnce),
            Self::Filled { immediate, .. } => (
                Cause::FilledFromRecord,
                if immediate { ResolveFirst } else { EditOnce },
            ),
            Self::Connected(_) => (Cause::ConnectedDocumentIssued, EditOnce),
            Self::Document => (Cause::DocumentIssued, EditOnce),
            Self::Invoice | Self::InvoicePosting(_) => (Cause::InvoiceIssued, CreateCopy),
            Self::Pending => (Cause::DeliveryPending, ResolveFirst),
            Self::Period => (Cause::PeriodClosed, ResolveFirst),
            Self::SingleEntry => (Cause::SingleEntryPeriodClosed, ResolveFirst),
            Self::Bank => (Cause::BankMatch, ResolveFirst),
            Self::Inventory => (Cause::InventoryResult, Final),
            Self::Approval => (Cause::ProfileApproved, Final),
            Self::Unknown => (Cause::Unspecified, Final),
        }
    }

    pub(super) fn source(self) -> Option<Key> {
        match self {
            Self::Taken(key) | Self::Connected(key) | Self::Filled { source: key, .. } => Some(key),
            _ => None,
        }
    }

    pub(super) async fn parse(db: &mut PgConnection, lock: &RowLockRecord) -> Result<Self, Status> {
        use RowLockLevel::*;
        let reference = lock.owner_ref.as_str();
        let number = |prefix| {
            reference
                .strip_prefix(prefix)
                .and_then(|id| id.parse::<i64>().ok())
                .is_some()
        };
        Ok(
            match (lock.owner_module.as_str(), reference, lock.lock_level) {
                ("manual", "freeze", Frozen) => Self::Manual,
                ("manual", "retired", Frozen) => Self::Retired,
                (sales::ID, "document_state", Columns | Frozen) => Self::Sales,
                (connect_tables::ID, _, Frozen) => {
                    let parts: Vec<_> = reference.split(':').collect();
                    match parts.as_slice() {
                        ["sealed", connection, table, row] if connection.parse::<i64>().is_ok() => {
                            match (table.parse(), row.parse()) {
                                (Ok(table), Ok(row)) => Self::Connected((table, row)),
                                _ => Self::Unknown,
                            }
                        }
                        _ => Self::Unknown,
                    }
                }
                (connect_tables::ID, _, Columns) => connection(db, lock).await?,
                (documents::ID, _, Sealed)
                | ("einvoicing_issue", _, Sealed)
                | (einvoicing::ID, _, Sealed) => Self::Invoice,
                (documents::ID, _, Frozen) => Self::Document,
                (documents::ID, _, Columns) => {
                    let invoice: Option<Key> = sqlx::query_as(
                        "SELECT table_definition_id, row_id FROM table_row_locks
                     WHERE owner_module = $1 AND owner_ref = $2 AND lock_level = 'sealed'",
                    )
                    .bind(documents::ID)
                    .bind(reference)
                    .fetch_optional(db)
                    .await
                    .map_err(internal)?;
                    invoice.map_or(Self::Document, Self::InvoicePosting)
                }
                (einvoicing::ID, _, Frozen) => Self::Pending,
                ("accounting", "profile_approval", Sealed) => Self::Approval,
                ("accounting", _, Frozen) if number("period:") => Self::Period,
                (single_entry_accounting::ID, _, Frozen) if number("period:") => Self::SingleEntry,
                (bank_reconciliation::ID, _, Columns) if number("match:") => Self::Bank,
                ("inventory_valuation", _, Columns) if number("result_use:") => Self::Inventory,
                _ => Self::Unknown,
            },
        )
    }
}

async fn connection(db: &mut PgConnection, lock: &RowLockRecord) -> Result<Owner, Status> {
    let Some((id, row)) = connect_tables::lock_owner(lock) else {
        return Ok(Owner::Unknown);
    };
    let saved: Option<(Json<Connection>,i64,i64,bool,Json<BTreeSet<(String,i64)>>)> = sqlx::query_as(
        "SELECT c.definition, r.target_table, r.target_id, (r.taken->>'sealed')::boolean, r.taken->'created'
         FROM table_connection_reviews r JOIN table_connections c ON c.id = r.connection_id
         WHERE r.connection_id = $1 AND r.source_id = $2"
    ).bind(id).bind(row).fetch_optional(db).await.map_err(internal)?;
    let Some((Json(def), table, target, sealed, Json(created))) = saved else {
        return Ok(Owner::Unknown);
    };
    let Some(root) = &def.source else {
        return Ok(Owner::Unknown);
    };
    let made = def.groups.iter().flat_map(|g| &g.targets).any(|t| {
        t.table
            .as_ref()
            .is_some_and(|t| t.id == lock.table_definition_id)
            && created.contains(&(t.key.clone(), lock.row_id))
    });
    if !made {
        return Ok(Owner::Taken((table, target)));
    }
    let follows = def.follow && !sealed;
    let immediate =
        follows && connect_tables::starts(&def).any(|t| t.id == lock.table_definition_id);
    Ok(Owner::Filled {
        source: (root.id, row),
        follows,
        immediate,
    })
}

pub(crate) async fn issue_level(
    db: &mut PgConnection,
    table: i64,
    module: &str,
) -> Result<RowLockLevel, Status> {
    Ok(match module {
        connect_tables::ID => RowLockLevel::Frozen,
        documents::ID
            if !crate::capabilities::registry()
                .issued_tables(db)
                .await?
                .roots
                .contains(&table) =>
        {
            RowLockLevel::Frozen
        }
        _ => RowLockLevel::Sealed,
    })
}
