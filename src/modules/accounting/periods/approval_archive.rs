//! The approval certificate a profile keeps in its legal archive.
//!
//! Approval archives the certificate itself when the archive is enabled; a
//! profile that enables the archive only later backfills it here once.

use serde_json::json;
use sqlx::{PgConnection, PgPool};
use tonic::Status;
use uuid::Uuid;

use crate::modules::legal_archive::{self, EntryKind};
use crate::tables_data::audit_events::RowAuditEventKind;
use crate::tables_data::write_transaction;

const CERTIFICATE_KIND: &str = "accounting_profile_approval";

pub(crate) struct ApprovalCertificateInput<'a> {
    pub schema_id: i64,
    pub profile_name: &'a str,
    pub approved_by: Uuid,
    /// When the profile was approved, not when the certificate is archived.
    pub approved_at: jiff::Timestamp,
    pub approval_details: serde_json::Value,
}

/// Archives the approval certificate and returns its archive id.
pub(crate) async fn store_certificate_on(
    tx: &mut PgConnection,
    input: ApprovalCertificateInput<'_>,
    archived_by: Uuid,
) -> Result<i64, Status> {
    let approved_at = input.approved_at.to_string();
    let metadata = json!({
        "kind": CERTIFICATE_KIND,
        "schema_id": input.schema_id,
        "approved_by": input.approved_by,
        "approved_at": approved_at,
    });
    let certificate = json!({
        "schema_id": input.schema_id,
        "profile": input.profile_name,
        "approved_at": approved_at,
        "approval": input.approval_details,
    });
    legal_archive::service::store_on(
        tx,
        input.schema_id,
        legal_archive::service::Store {
            kind: EntryKind::File,
            title: format!("accounting-approval-schema-{}.json", input.schema_id),
            media_type: "application/json".into(),
            content: crate::tables_data::operations::row_versioning::canonical_json_bytes(
                &certificate,
            ),
            search_text: String::new(),
            source: None,
            metadata,
            archived_by: Some(archived_by),
        },
    )
    .await
}

/// The profile's archived approval certificate, if there is one.
pub(crate) async fn find_existing_certificate_on(
    tx: &mut PgConnection,
    schema_id: i64,
) -> Result<Option<i64>, Status> {
    sqlx::query_scalar(
        "SELECT id FROM legal_archive
         WHERE schema_id = $1 AND kind = $2 AND metadata->>'kind' = $3
         ORDER BY id ASC LIMIT 1",
    )
    .bind(schema_id)
    .bind(EntryKind::File.as_str())
    .bind(CERTIFICATE_KIND)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to find the approval certificate: {error}"))
    })
}

/// Archives the certificate of an approval given before the archive was
/// enabled. Returns the archive id and whether it was archived already.
pub async fn archive_profile_approval(
    db_pool: &PgPool,
    profile_name: &str,
    archived_by: Uuid,
) -> Result<(i64, bool), Status> {
    write_transaction::retry(|| archive_profile_approval_attempt(db_pool, profile_name, archived_by))
        .await
}

async fn archive_profile_approval_attempt(
    db_pool: &PgPool,
    profile_name: &str,
    archived_by: Uuid,
) -> Result<(i64, bool), Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    let schema_id = legal_archive::service::require_enabled(&mut tx, profile_name).await?;
    // Approval takes the same lock, so a concurrent approval or backfill
    // cannot archive a second certificate.
    super::lifecycle::lock_schema_periods_exclusive(&mut tx, schema_id).await?;

    let Some((approved_at, approved_by)) =
        super::lifecycle::load_profile_approval(&mut tx, schema_id).await?
    else {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-3c9d09f6d633"));
    };

    if let Some(archive_id) = find_existing_certificate_on(&mut tx, schema_id).await? {
        tx.rollback().await.map_err(|error| {
            crate::error::internal(format!("Failed to finish approval archive: {error}"))
        })?;
        return Ok((archive_id, true));
    }

    let approval_details = match approval_event_details(&mut tx, schema_id).await? {
        Some(details) => details,
        None => {
            let closed_period_count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM periods WHERE schema_id = $1")
                    .bind(schema_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(|error| {
                        crate::error::internal(format!("Failed to count approved periods: {error}"))
                    })?;
            json!({
                "approved_by": approved_by,
                "closed_period_count": closed_period_count,
            })
        }
    };

    let archive_id = store_certificate_on(
        &mut tx,
        ApprovalCertificateInput {
            schema_id,
            profile_name,
            approved_by,
            approved_at: approved_at.to_jiff(),
            approval_details,
        },
        archived_by,
    )
    .await?;
    write_transaction::commit(tx, Some(archived_by)).await?;
    Ok((archive_id, false))
}

/// The details recorded with the profile's approval event.
async fn approval_event_details(
    tx: &mut PgConnection,
    schema_id: i64,
) -> Result<Option<serde_json::Value>, Status> {
    sqlx::query_scalar(
        "SELECT details FROM row_audit_events
         WHERE schema_id = $1 AND event_kind = $2
         ORDER BY id DESC LIMIT 1",
    )
    .bind(schema_id)
    .bind(RowAuditEventKind::ProfileApproved.as_str())
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load the approval event: {error}")))
}
