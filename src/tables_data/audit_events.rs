use super::row_locks::LockState;
use serde_json::Value;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

/// The stored detail with the state a change left the record in.
pub(crate) const RESULTING_LOCK_STATE: &str = "resulting_freeze_state";

/// What happened to a record, a period or the profile. A manual lock is one of
/// several holders, so its removal does not say that the record is open.
#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::EnumString, strum::IntoStaticStr)]
pub enum AuditEventKind {
    #[strum(serialize = "version_saved")]
    VersionSaved,
    #[strum(serialize = "row_frozen")]
    ManualRecordLockAdded,
    #[strum(serialize = "row_unfrozen")]
    ManualRecordLockRemoved,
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

impl AuditEventKind {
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
pub struct AuditEventSpec {
    pub schema_id: i64,
    pub table_definition_id: Option<i64>,
    pub row_id: Option<i64>,
    pub event_kind: AuditEventKind,
    pub actor_id: Option<Uuid>,
    pub record_revision: Option<i64>,
    pub version_number: Option<i64>,
    pub reason: String,
    pub details: Value,
}

impl AuditEventSpec {
    /// The protection of the record after the change, whoever holds it. Only
    /// events that change it have one.
    pub fn resulting_lock_state(&self) -> Result<Option<LockState>, Status> {
        self.details.get(RESULTING_LOCK_STATE).and_then(Value::as_str).map(LockState::parse).transpose()
    }
}

#[derive(Debug)]
pub struct AuditEventRecord {
    pub id: i64,
    pub occurred_at: jiff::Timestamp,
    pub event: AuditEventSpec,
}

pub async fn record_audit_event(
    conn: &mut PgConnection,
    spec: AuditEventSpec,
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
    .bind(spec.record_revision)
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
) -> Result<Vec<AuditEventRecord>, Status> {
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

pub async fn list_profile_audit_events(
    conn: &mut PgConnection,
    schema_id: i64,
    event_kind_filter: Option<AuditEventKind>,
) -> Result<Vec<AuditEventRecord>, Status> {
    list_events(conn, schema_id, None, None, event_kind_filter, None, true, true).await
}

pub async fn list_record_audit_events_limited(
    conn: &mut PgConnection,
    schema_id: i64,
    table_definition_id: i64,
    row_id: i64,
    limit: u32,
) -> Result<Vec<AuditEventRecord>, Status> {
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

pub async fn list_profile_audit_events_limited(
    conn: &mut PgConnection,
    schema_id: i64,
    event_kind_filter: Option<AuditEventKind>,
    limit: u32,
    include_table_events: bool,
    include_accounting_events: bool,
) -> Result<Vec<AuditEventRecord>, Status> {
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
    event_kind: Option<AuditEventKind>,
    limit: Option<i64>,
    include_table_events: bool,
    include_accounting_events: bool,
) -> Result<Vec<AuditEventRecord>, Status> {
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
    .bind(event_kind.map(AuditEventKind::as_str))
    .bind(limit)
    .bind(include_table_events)
    .bind(include_accounting_events)
    .fetch_all(conn)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(AuditEventRecord {
                id: row.id,
                occurred_at: row.occurred_at.to_jiff(),
                event: AuditEventSpec {
                    schema_id,
                    table_definition_id: row.table_definition_id,
                    row_id: row.row_id,
                    event_kind: AuditEventKind::parse(&row.event_kind)?,
                    actor_id: row.actor_id,
                    record_revision: row.row_revision,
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
            (AuditEventKind::VersionSaved, "version_saved"),
            (AuditEventKind::ManualRecordLockAdded, "row_frozen"),
            (AuditEventKind::ManualRecordLockRemoved, "row_unfrozen"),
            (AuditEventKind::RecordSealed, "row_sealed"),
            (AuditEventKind::RecordRetired, "row_retired"),
            (AuditEventKind::RecordRestored, "row_unretired"),
            (AuditEventKind::RecordSoftDeleted, "row_soft_deleted"),
            (AuditEventKind::PeriodClosed, "period_closed"),
            (AuditEventKind::PeriodReopened, "period_reopened"),
            (AuditEventKind::ProfileApproved, "profile_approved"),
        ] {
            assert_eq!(kind.as_str(), stored);
            assert_eq!(AuditEventKind::parse(stored).unwrap(), kind);
        }
        for invalid in ["", "   ", "unknown_event"] {
            let err = AuditEventKind::parse(invalid).unwrap_err();
            assert_eq!(err.code(), tonic::Code::DataLoss);
        }
    }

    #[test]
    fn the_resulting_state_comes_from_the_stored_detail() {
        let event = |details| AuditEventSpec {
            schema_id: 1, table_definition_id: Some(2), row_id: Some(3),
            event_kind: AuditEventKind::ManualRecordLockRemoved, actor_id: None, record_revision: Some(4),
            version_number: None, reason: String::new(), details,
        };
        for (stored, state) in [("open", LockState::Open), ("frozen", LockState::Locked), ("sealed", LockState::Sealed)] {
            let event = event(serde_json::json!({ "resulting_freeze_state": stored }));
            assert_eq!(event.resulting_lock_state().unwrap(), Some(state));
        }
        assert_eq!(event(serde_json::json!({ "period_id": 1 })).resulting_lock_state().unwrap(), None);
        assert!(event(serde_json::json!({ "resulting_freeze_state": "ajar" })).resulting_lock_state().is_err());
    }
}
