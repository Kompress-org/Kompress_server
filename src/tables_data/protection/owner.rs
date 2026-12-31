use super::*;
use crate::{
    documents,
    modules::{bank_reconciliation, connect_tables, einvoicing, sales, single_entry_accounting},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owner {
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
    Period(i64),
    SingleEntry(i64),
    Bank,
    Inventory,
    Approval,
    Unknown,
}

impl Owner {
    pub(super) fn policy(self) -> (Cause, Outcome) {
        use Outcome::*;
        match self {
            Self::Manual => (Cause::ManualLock, Unlock),
            Self::Retired => (Cause::Retired, ResolveFirst),
            Self::Sales => (Cause::SalesDocument, Unlock),
            Self::Taken(_) => (Cause::TakenByRecord, Unlock),
            Self::Filled { immediate, .. } => (
                Cause::FilledFromRecord,
                if immediate { ResolveFirst } else { Unlock },
            ),
            Self::Connected(_) => (Cause::ConnectedDocumentIssued, Unlock),
            Self::Document => (Cause::DocumentIssued, Unlock),
            Self::Invoice | Self::InvoicePosting(_) => (Cause::InvoiceIssued, CreateCopy),
            Self::Pending => (Cause::DeliveryPending, ResolveFirst),
            Self::Period(_) => (Cause::PeriodClosed, ResolveFirst),
            Self::SingleEntry(_) => (Cause::SingleEntryPeriodClosed, ResolveFirst),
            Self::Bank => (Cause::BankMatch, ResolveFirst),
            Self::Inventory => (Cause::InventoryResult, Final),
            Self::Approval => (Cause::ProfileApproved, Final),
            Self::Unknown => (Cause::Unspecified, Final),
        }
    }

    pub(super) fn source(self) -> Option<Key> {
        match self {
            Self::Taken(key) | Self::Connected(key) | Self::InvoicePosting(key)
            | Self::Filled { source: key, .. } => Some(key),
            _ => None,
        }
    }

    pub(super) fn period_id(self) -> Option<i64> {
        match self {
            Self::Period(id) | Self::SingleEntry(id) => Some(id),
            _ => None,
        }
    }

    pub(super) async fn period_label(
        self,
        db: &mut PgConnection,
        role: &str,
        source: &TableSource,
    ) -> Result<String, Status> {
        let (id, sql) = match self {
            Self::Period(id) => {
                match rbac::authorize_journal_for_role(role, &source.schema, action::READ) {
                    Ok(()) => {}
                    Err(error) if error.code() == Code::PermissionDenied => return Ok(String::new()),
                    Err(error) => return Err(error),
                }
                (id, "SELECT period_start, period_end FROM periods WHERE schema_id = $1 AND id = $2")
            }
            Self::SingleEntry(id) => {
                let table = crate::catalog::repo::tables::id_in_schema(&mut *db, source.schema_id, "se_periods")
                    .await.map_err(internal)?;
                let Some(table) = table else { return Ok(String::new()) };
                if !readable(db, role, table).await? {
                    return Ok(String::new());
                }
                (id, "SELECT starts_on, ends_on FROM se_periods WHERE schema_id = $1 AND id = $2")
            }
            _ => return Ok(String::new()),
        };
        let dates: Option<(jiff_sqlx::Date, jiff_sqlx::Date)> = sqlx::query_as(sql)
            .bind(source.schema_id).bind(id).fetch_optional(db).await.map_err(internal)?;
        Ok(dates.map_or_else(String::new, |(start, end)| crate::i18n::text_args(
            "server-protection-period",
            &[("start", start.to_jiff().to_string()), ("end", end.to_jiff().to_string())],
        )))
    }

    pub(crate) async fn parse(db: &mut PgConnection, lock: &RowLockRecord) -> Result<Self, Status> {
        use RowLockLevel::*;
        let reference = lock.owner_ref.as_str();
        let number = |prefix: &str| reference.strip_prefix(prefix).and_then(|id| id.parse::<i64>().ok());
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
                (connect_tables::ID, _, Columns) => {
                    if let Some(key) = connect_tables::issued_holder(lock) {
                        Self::Taken(key)
                    } else {
                        connection(db, lock).await?
                    }
                }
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
                ("accounting", _, Frozen) => number("period:").map_or(Self::Unknown, Self::Period),
                (single_entry_accounting::ID, _, Frozen) => number("period:").map_or(Self::Unknown, Self::SingleEntry),
                (bank_reconciliation::ID, _, Columns) if number("match:").is_some() => Self::Bank,
                ("inventory_valuation", _, Columns) if number("result_use:").is_some() => Self::Inventory,
                _ => Self::Unknown,
            },
        )
    }
}

async fn connection(db: &mut PgConnection, lock: &RowLockRecord) -> Result<Owner, Status> {
    let Some((id, row)) = connect_tables::lock_owner(lock) else {
        return Ok(Owner::Unknown);
    };
    Ok(connect_tables::protection(db, lock, id, row)
        .await?
        .unwrap_or(Owner::Unknown))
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

pub(in crate::tables_data) async fn guard_removal(
    db: &mut PgConnection,
    schema: i64,
    table: i64,
    row: i64,
) -> Result<(), Status> {
    let locks = row_locks::stored_row_locks(db, schema, table, row).await?;
    row_locks::reject_sealed(&locks)?;
    for lock in locks.iter().filter(|lock| lock.lock_level == RowLockLevel::Frozen) {
        if matches!(Owner::parse(db, lock).await?, Owner::Connected(_) | Owner::Document) {
            return Err(row_locks::sealed(&lock.reason));
        }
    }
    if !connect_tables::issued_from(db, table, row).await?.is_empty() {
        return Err(row_locks::sealed(""));
    }
    Ok(())
}
