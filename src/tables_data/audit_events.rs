use serde_json::Value;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::EnumString, strum::IntoStaticStr)]
pub enum RecordAuditEventKind {
    #[strum(serialize = "version_saved")]
    VersionSaved,
    #[strum(serialize = "row_frozen")]
    RecordLocked,
    #[strum(serialize = "row_unfrozen")]
    RecordUnlocked,
    #[strum(serialize = "row_sealed")]
    RecordSealed,
    #[strum(serialize = "row_retired")]
    RecordRetired,
    #[strum(serialize = "row_unretired")]
    RecordRestored,
    #[strum(serialize = "row_soft_deleted")]
    RecordSoftDeleted,
    #[strum(serialize = "period_closed")]
    PeriodClosed,
    #[strum(serialize = "period_reopened")]
    PeriodReopened,
    #[strum(serialize = "profile_approved")]
    ProfileApproved,
}

impl RecordAuditEventKind {
    pub fn as_str(self) -> &'static str {
        self.into()
    }

    pub const fn is_accounting_event(self) -> bool {
        matches!(
            self,
            Self::PeriodClosed | Self::PeriodReopened | Self::ProfileApproved
        )
    }

    pub fn parse(value: &str) -> Result<Self, Status> {
        value
            .parse()
            .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-2ca8aa2c1021"))
    }
}

#[derive(Debug)]
pub struct RecordAuditEventSpec {
    pub schema_id: i64,
    pub table_definition_id: Option<i64>,
    pub row_id: Option<i64>,
    pub event_kind: RecordAuditEventKind,
    pub actor_id: Option<Uuid>,
    pub row_revision: Option<i64>,
    pub version_number: Option<i64>,
    pub reason: String,
    pub details: Value,
}

#[derive(Debug)]
pub struct RecordAuditEventRecord {
    pub id: i64,
    pub occurred_at: jiff::Timestamp,
    pub event: RecordAuditEventSpec,
}

pub async fn record_audit_event(
    conn: &mut PgConnection,
    spec: RecordAuditEventSpec,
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

pub async fn list_record_audit_events(
    conn: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<RecordAuditEventRecord>, Status> {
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
    event_kind_filter: Option<RecordAuditEventKind>,
) -> Result<Vec<RecordAuditEventRecord>, Status> {
    list_events(conn, schema_id, None, None, event_kind_filter, None, true, true).await
}

pub async fn list_record_audit_events_limited(
    conn: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    limit: u32,
) -> Result<Vec<RecordAuditEventRecord>, Status> {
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
    event_kind_filter: Option<RecordAuditEventKind>,
    limit: u32,
    include_table_events: bool,
    include_accounting_events: bool,
) -> Result<Vec<RecordAuditEventRecord>, Status> {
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
    event_kind: Option<RecordAuditEventKind>,
    limit: Option<i64>,
    include_table_events: bool,
    include_accounting_events: bool,
) -> Result<Vec<RecordAuditEventRecord>, Status> {
    let rows: Vec<StoredEvent> = sqlx::query_as(
        "SELECT id, table_definition_id, row_id, event_kind, actor_id, occurred_at,
                row_revision, version_number, reason, details
         FROM row_audit_events
         WHERE schema_id = $1 AND ($2::BIGINT IS NULL OR table_definition_id = $2)
           AND ($3::BIGINT IS NULL OR row_id = $3)
           AND ($4::TEXT IS NULL OR event_kind = $4)
           AND ($6::BOOL OR event_kind IN ('period_closed', 'period_reopened', 'profile_approved'))
           AND ($7::BOOL OR event_kind NOT IN ('period_closed', 'period_reopened', 'profile_approved'))
         ORDER BY occurred_at DESC, id DESC
         LIMIT $5",
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .bind(row_id)
    .bind(event_kind.map(RecordAuditEventKind::as_str))
    .bind(limit)
    .bind(include_table_events)
    .bind(include_accounting_events)
    .fetch_all(conn)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(RecordAuditEventRecord {
                id: row.id,
                occurred_at: row.occurred_at.to_jiff(),
                event: RecordAuditEventSpec {
                    schema_id,
                    table_definition_id: row.table_definition_id,
                    row_id: row.row_id,
                    event_kind: RecordAuditEventKind::parse(&row.event_kind)?,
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
        for (kind, stored) in [
            (RecordAuditEventKind::VersionSaved, "version_saved"),
            (RecordAuditEventKind::RecordLocked, "row_frozen"),
            (RecordAuditEventKind::RecordUnlocked, "row_unfrozen"),
            (RecordAuditEventKind::RecordSealed, "row_sealed"),
            (RecordAuditEventKind::RecordRetired, "row_retired"),
            (RecordAuditEventKind::RecordRestored, "row_unretired"),
            (RecordAuditEventKind::RecordSoftDeleted, "row_soft_deleted"),
            (RecordAuditEventKind::PeriodClosed, "period_closed"),
            (RecordAuditEventKind::PeriodReopened, "period_reopened"),
            (RecordAuditEventKind::ProfileApproved, "profile_approved"),
        ] {
            assert_eq!(kind.as_str(), stored);
            assert_eq!(RecordAuditEventKind::parse(stored).unwrap(), kind);
        }
        for invalid in ["", "   ", "unknown_event"] {
            let err = RecordAuditEventKind::parse(invalid).unwrap_err();
            assert_eq!(err.code(), tonic::Code::DataLoss);
        }
    }
}
