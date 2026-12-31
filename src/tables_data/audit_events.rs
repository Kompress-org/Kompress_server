use serde_json::Value;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowAuditEventKind {
    VersionSaved,
    RowFrozen,
    RowUnfrozen,
    RowSealed,
    RowRetired,
    RowUnretired,
    RowSoftDeleted,
    PeriodClosed,
    PeriodReopened,
    ProfileApproved,
    RecordUnlocked,
    RecordRelocked,
    UnlockedChange,
    IssuedCopied,
}

impl RowAuditEventKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::VersionSaved => "version_saved",
            Self::RowFrozen => "row_frozen",
            Self::RowUnfrozen => "row_unfrozen",
            Self::RowSealed => "row_sealed",
            Self::RowRetired => "row_retired",
            Self::RowUnretired => "row_unretired",
            Self::RowSoftDeleted => "row_soft_deleted",
            Self::PeriodClosed => "period_closed",
            Self::PeriodReopened => "period_reopened",
            Self::ProfileApproved => "profile_approved",
            Self::RecordUnlocked => "record_unlocked",
            Self::RecordRelocked => "record_relocked",
            Self::UnlockedChange => "unlocked_change",
            Self::IssuedCopied => "issued_copied",
        }
    }

    pub const fn is_accounting_event(self) -> bool {
        matches!(
            self,
            Self::PeriodClosed | Self::PeriodReopened | Self::ProfileApproved
        )
    }

    pub fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "version_saved" => Ok(Self::VersionSaved),
            "row_frozen" => Ok(Self::RowFrozen),
            "row_unfrozen" => Ok(Self::RowUnfrozen),
            "row_sealed" => Ok(Self::RowSealed),
            "row_retired" => Ok(Self::RowRetired),
            "row_unretired" => Ok(Self::RowUnretired),
            "row_soft_deleted" => Ok(Self::RowSoftDeleted),
            "period_closed" => Ok(Self::PeriodClosed),
            "period_reopened" => Ok(Self::PeriodReopened),
            "profile_approved" => Ok(Self::ProfileApproved),
            "record_unlocked" => Ok(Self::RecordUnlocked),
            "record_relocked" => Ok(Self::RecordRelocked),
            "unlocked_change" => Ok(Self::UnlockedChange),
            "issued_copied" => Ok(Self::IssuedCopied),
            _ => Err(crate::i18n::status(tonic::Code::DataLoss, "server-2ca8aa2c1021")),
        }
    }
}

#[derive(Debug)]
pub struct RowAuditEventSpec {
    pub schema_id: i64,
    pub table_definition_id: Option<i64>,
    pub row_id: Option<i64>,
    pub event_kind: RowAuditEventKind,
    pub actor_id: Option<Uuid>,
    pub row_revision: Option<i64>,
    pub version_number: Option<i64>,
    pub reason: String,
    pub details: Value,
}

#[derive(Debug)]
pub struct RowAuditEventRecord {
    pub id: i64,
    pub actor_name: String,
    pub occurred_at: jiff::Timestamp,
    pub event: RowAuditEventSpec,
}

pub async fn record_row_audit_event(
    conn: &mut PgConnection,
    spec: RowAuditEventSpec,
) -> Result<i64, Status> {
    sqlx::query_scalar(
        "INSERT INTO row_audit_events
             (schema_id, table_definition_id, row_id, event_kind, actor_id,
              row_revision, version_number, reason, details)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         RETURNING id",
    )
    .bind(spec.schema_id)
    .bind(spec.table_definition_id)
    .bind(spec.row_id)
    .bind(spec.event_kind.as_str())
    .bind(spec.actor_id.filter(|actor| !actor.is_nil()))
    .bind(spec.row_revision)
    .bind(spec.version_number)
    .bind(spec.reason)
    .bind(spec.details)
    .fetch_one(conn)
    .await
    .map_err(crate::error::internal)
}

pub async fn list_row_audit_events(
    conn: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<RowAuditEventRecord>, Status> {
    list_events(
        conn,
        schema_id,
        Some(table_definition_id),
        Some(row_id),
        None,
        None,
        true,
        true,
    )
    .await
}

pub async fn list_schema_audit_events(
    conn: &mut PgConnection,
    schema_id: i64,
    event_kind_filter: Option<RowAuditEventKind>,
) -> Result<Vec<RowAuditEventRecord>, Status> {
    list_events(conn, schema_id, None, None, event_kind_filter, None, true, true).await
}

pub async fn list_row_audit_events_limited(
    conn: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    limit: u32,
) -> Result<Vec<RowAuditEventRecord>, Status> {
    list_events(
        conn,
        schema_id,
        Some(table_definition_id),
        Some(row_id),
        None,
        Some(audit_event_limit(limit)),
        true,
        true,
    )
    .await
}

pub async fn list_schema_audit_events_limited(
    conn: &mut PgConnection,
    schema_id: i64,
    event_kind_filter: Option<RowAuditEventKind>,
    limit: u32,
    include_table_events: bool,
    include_accounting_events: bool,
) -> Result<Vec<RowAuditEventRecord>, Status> {
    list_events(
        conn,
        schema_id,
        None,
        None,
        event_kind_filter,
        Some(audit_event_limit(limit)),
        include_table_events,
        include_accounting_events,
    )
    .await
}

fn audit_event_limit(limit: u32) -> i64 {
    if limit == 0 {
        200
    } else {
        i64::from(limit.min(1000))
    }
}

#[allow(clippy::too_many_arguments)]
async fn list_events(
    conn: &mut PgConnection,
    schema_id: i64,
    table_definition_id: Option<i64>,
    row_id: Option<i64>,
    event_kind: Option<RowAuditEventKind>,
    limit: Option<i64>,
    include_table_events: bool,
    include_accounting_events: bool,
) -> Result<Vec<RowAuditEventRecord>, Status> {
    let rows: Vec<StoredEvent> = sqlx::query_as(
        "SELECT e.id, table_definition_id, row_id, event_kind, actor_id, occurred_at,
                row_revision, version_number, reason, details, COALESCE(u.username, '') AS actor_name
         FROM row_audit_events e LEFT JOIN users u ON u.id = e.actor_id
         WHERE schema_id = $1 AND ($2::BIGINT IS NULL OR table_definition_id = $2)
           AND ($3::BIGINT IS NULL OR row_id = $3)
           AND ($4::TEXT IS NULL OR event_kind = $4)
           AND ($6::BOOL OR event_kind IN ('period_closed', 'period_reopened', 'profile_approved'))
           AND ($7::BOOL OR event_kind NOT IN ('period_closed', 'period_reopened', 'profile_approved'))
         ORDER BY occurred_at DESC, e.id DESC
         LIMIT $5",
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(row_id)
    .bind(event_kind.map(RowAuditEventKind::as_str))
    .bind(limit)
    .bind(include_table_events)
    .bind(include_accounting_events)
    .fetch_all(conn)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(RowAuditEventRecord {
                id: row.id,
                actor_name: row.actor_name,
                occurred_at: row.occurred_at.to_jiff(),
                event: RowAuditEventSpec {
                    schema_id,
                    table_definition_id: row.table_definition_id,
                    row_id: row.row_id,
                    event_kind: RowAuditEventKind::parse(&row.event_kind)?,
                    actor_id: row.actor_id,
                    row_revision: row.row_revision,
                    version_number: row.version_number,
                    reason: row.reason,
                    details: row.details,
                },
            })
        })
        .collect()
}

#[derive(sqlx::FromRow)]
struct StoredEvent {
    id: i64,
    table_definition_id: Option<i64>,
    row_id: Option<i64>,
    event_kind: String,
    actor_id: Option<Uuid>,
    actor_name: String,
    occurred_at: jiff_sqlx::Timestamp,
    row_revision: Option<i64>,
    version_number: Option<i64>,
    reason: String,
    details: Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_event_kinds_round_trip() {
        for kind in [
            RowAuditEventKind::VersionSaved,
            RowAuditEventKind::RowFrozen,
            RowAuditEventKind::RowUnfrozen,
            RowAuditEventKind::RowSealed,
            RowAuditEventKind::RowRetired,
            RowAuditEventKind::RowUnretired,
            RowAuditEventKind::RowSoftDeleted,
            RowAuditEventKind::PeriodClosed,
            RowAuditEventKind::PeriodReopened,
            RowAuditEventKind::ProfileApproved,
            RowAuditEventKind::RecordUnlocked,
            RowAuditEventKind::RecordRelocked,
            RowAuditEventKind::UnlockedChange,
            RowAuditEventKind::IssuedCopied,
        ] {
            assert_eq!(RowAuditEventKind::parse(kind.as_str()).unwrap(), kind);
        }
        for invalid in ["", "   ", "unknown_event"] {
            let err = RowAuditEventKind::parse(invalid).unwrap_err();
            assert_eq!(err.code(), tonic::Code::DataLoss);
        }
    }
}
