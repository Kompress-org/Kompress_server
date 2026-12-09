use common::proto::kompress::accounting::{
    AccountingPeriodType, ApproveProfileRequest, CloseAccountingPeriodRequest,
    ConfigureAccountingPeriodRequest, GetProfileApprovalRequest, ReopenAccountingPeriodRequest,
};
use server::modules::accounting::{
    approve_profile, archive_profile_approval, configure_accounting_period, get_profile_approval,
    reopen_accounting_period,
};
use server::modules::legal_archive::storage::verify_chain_on;
use server::table_definition::lifecycle_policy::{
    TableLifecyclePolicy, TableLifecyclePreset, UnfreezePolicy,
};
use server::tables_data::audit_events::{
    RowAuditEventKind, list_row_audit_events, list_schema_audit_events,
};
use server::tables_data::{retire_row, unretire_row, verify_row_version_digest};
use uuid::Uuid;

use super::lifecycle_policy_test::{Fixture, column, suffixed, text};
use crate::common::{close_balance_only_fixture, enable_profile_modules, provision_accounting};

#[tokio::test]
async fn row_lifecycle_is_audited_and_snapshots_have_digests() {
    let fixture = Fixture::new().await;
    let table = suffixed("audited");
    fixture.define(&table, vec![column("name", "text")]).await;
    fixture
        .set_policy(
            &table,
            TableLifecyclePolicy {
                unfreeze_policy: UnfreezePolicy::AuditedWithReason,
                ..TableLifecyclePolicy::default()
            },
        )
        .await
        .unwrap();
    let row_id = fixture
        .post(&table, vec![("name", text("Item"))])
        .await
        .unwrap();
    fixture.freeze(&table, row_id).await.unwrap();
    fixture
        .unfreeze(&table, row_id, "correct the name")
        .await
        .unwrap();
    retire_row(
        &fixture.pool,
        &fixture.profile,
        &table,
        row_id,
        fixture.revision(&table, row_id).await,
        None,
        "retired",
        &fixture.indexer,
    )
    .await
    .unwrap();
    unretire_row(
        &fixture.pool,
        &fixture.profile,
        &table,
        row_id,
        fixture.revision(&table, row_id).await,
        None,
        "restored",
        &fixture.indexer,
    )
    .await
    .unwrap();
    fixture.delete(&table, row_id).await.unwrap();

    let mut conn = fixture.pool.acquire().await.unwrap();
    let (schema_id, table_id): (i64, i64) = sqlx::query_as(
        "SELECT definition.schema_id, definition.id FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = $2",
    )
    .bind(&fixture.profile)
    .bind(&table)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    let events = list_row_audit_events(&mut conn, schema_id, table_id, row_id)
        .await
        .unwrap();
    for kind in [
        RowAuditEventKind::RowFrozen,
        RowAuditEventKind::RowUnfrozen,
        RowAuditEventKind::RowRetired,
        RowAuditEventKind::RowUnretired,
        RowAuditEventKind::VersionSaved,
        RowAuditEventKind::RowSoftDeleted,
    ] {
        assert_eq!(
            events
                .iter()
                .filter(|record| record.event.event_kind == kind)
                .count(),
            1
        );
    }
    let unfrozen = events
        .iter()
        .find(|record| record.event.event_kind == RowAuditEventKind::RowUnfrozen)
        .unwrap();
    assert_eq!(unfrozen.event.reason, "correct the name");
    assert_eq!(unfrozen.event.details["resulting_freeze_state"], "open");
    let snapshot = events
        .iter()
        .find(|record| record.event.event_kind == RowAuditEventKind::VersionSaved)
        .unwrap();
    assert!(snapshot.event.row_revision.is_some());
    let version = snapshot.event.version_number.unwrap();
    assert_eq!(unfrozen.event.details["saved_version"], version);
    for (kind, state) in [
        (RowAuditEventKind::RowFrozen, "frozen"),
        (RowAuditEventKind::RowRetired, "frozen"),
        (RowAuditEventKind::RowUnretired, "open"),
    ] {
        let event = events
            .iter()
            .find(|record| record.event.event_kind == kind)
            .unwrap();
        assert_eq!(event.event.details["resulting_freeze_state"], state, "{kind:?}");
    }
    let stored: String = sqlx::query_scalar(
        "SELECT snapshot_sha256 FROM table_row_versions
         WHERE table_definition_id = $1 AND source_row_id = $2 AND version_number = $3",
    )
    .bind(table_id)
    .bind(row_id)
    .bind(version)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(stored.len(), 64);
    assert_eq!(
        verify_row_version_digest(&mut conn, table_id, row_id, version)
            .await
            .unwrap(),
        stored
    );

    for mutation in [
        "UPDATE row_audit_events SET reason = 'changed' WHERE schema_id = $1",
        "DELETE FROM row_audit_events WHERE schema_id = $1",
    ] {
        let error = sqlx::query(mutation)
            .bind(schema_id)
            .execute(&mut *conn)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55000")
        );
    }
    // TRUNCATE has no tenant predicate. Roll back even if the trigger regresses.
    let mut tx = fixture.pool.begin().await.unwrap();
    let result = sqlx::query("TRUNCATE row_audit_events")
        .execute(&mut *tx)
        .await;
    tx.rollback().await.unwrap();
    assert_eq!(
        result
            .unwrap_err()
            .as_database_error()
            .unwrap()
            .code()
            .as_deref(),
        Some("55000")
    );
}

#[tokio::test]
#[serial_test::serial]
async fn period_reopen_preserves_closure_and_approval_seals_a_certificate() {
    let fixture = Fixture::new().await;
    provision_accounting(&fixture.pool, &fixture.profile).await;
    enable_profile_modules(&fixture.pool, &fixture.profile, &["legal_archive"]).await;
    let actor: Uuid = sqlx::query_scalar(
        "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id",
    )
    .bind(suffixed("audit_actor"))
    .fetch_one(&*fixture.pool)
    .await
    .unwrap();
    let period = configure_accounting_period(
        &fixture.pool,
        ConfigureAccountingPeriodRequest {
            profile_name: fixture.profile.clone(),
            period_start: "2027-01-01".into(),
            period_type: AccountingPeriodType::Month.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let close = CloseAccountingPeriodRequest {
        period_id: period.id,
        ..Default::default()
    };
    let first_close = close_balance_only_fixture(&fixture.pool, close.clone(), actor)
        .await
        .unwrap();
    reopen_accounting_period(
        &fixture.pool,
        ReopenAccountingPeriodRequest {
            period_id: period.id,
            ..Default::default()
        },
        actor,
    )
    .await
    .unwrap();
    close_balance_only_fixture(&fixture.pool, close, actor)
        .await
        .unwrap();
    approve_profile(
        &fixture.pool,
        ApproveProfileRequest {
            profile_name: fixture.profile.clone(),
        },
        actor,
    )
    .await
    .unwrap();

    let mut conn = fixture.pool.acquire().await.unwrap();
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(&fixture.profile)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    let events = list_schema_audit_events(&mut conn, schema_id, None)
        .await
        .unwrap();
    let kinds: Vec<_> = events
        .iter()
        .map(|record| record.event.event_kind)
        .collect();
    assert_eq!(
        kinds,
        [
            RowAuditEventKind::ProfileApproved,
            RowAuditEventKind::PeriodClosed,
            RowAuditEventKind::PeriodReopened,
            RowAuditEventKind::PeriodClosed,
        ]
    );
    let prior = &events[2].event.details;
    assert_eq!(prior["period_id"], period.id);
    assert_eq!(prior["previous_closed_at"], first_close.closed_at);
    assert_eq!(prior["previous_closed_by"], actor.to_string());
    assert_eq!(prior["reopened_child_period_ids"], serde_json::json!([]));
    assert_eq!(verify_chain_on(&mut conn, schema_id).await.unwrap(), 1);
    let (title, retained): (String, bool) = sqlx::query_as(
        "SELECT title, retain_until IS NOT DISTINCT FROM (CURRENT_DATE + INTERVAL '10 years')::DATE
         FROM legal_archive WHERE schema_id = $1",
    )
    .bind(schema_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        title,
        format!("accounting-approval-schema-{schema_id}.json")
    );
    assert!(retained);
}

#[tokio::test]
#[serial_test::serial]
async fn approval_given_before_the_archive_is_archived_once_on_request() {
    let fixture = Fixture::new().await;
    provision_accounting(&fixture.pool, &fixture.profile).await;
    let insert_user = "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id";
    let approver: Uuid = sqlx::query_scalar(insert_user)
        .bind(suffixed("approver"))
        .fetch_one(&*fixture.pool)
        .await
        .unwrap();
    let archivist: Uuid = sqlx::query_scalar(insert_user)
        .bind(suffixed("archivist"))
        .fetch_one(&*fixture.pool)
        .await
        .unwrap();
    let period = configure_accounting_period(
        &fixture.pool,
        ConfigureAccountingPeriodRequest {
            profile_name: fixture.profile.clone(),
            period_start: "2027-01-01".into(),
            period_type: AccountingPeriodType::Month.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    close_balance_only_fixture(
        &fixture.pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            ..Default::default()
        },
        approver,
    )
    .await
    .unwrap();
    approve_profile(
        &fixture.pool,
        ApproveProfileRequest {
            profile_name: fixture.profile.clone(),
        },
        approver,
    )
    .await
    .unwrap();
    let approval = get_profile_approval(
        &fixture.pool,
        GetProfileApprovalRequest {
            profile_name: fixture.profile.clone(),
        },
    )
    .await
    .unwrap();
    assert!(approval.approved);

    let mut conn = fixture.pool.acquire().await.unwrap();
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(&fixture.profile)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    let disabled = archive_profile_approval(&fixture.pool, &fixture.profile, archivist)
        .await
        .unwrap_err();
    assert_eq!(disabled.code(), tonic::Code::FailedPrecondition);

    // The archive's storage may only exist once the module is enabled.
    enable_profile_modules(&fixture.pool, &fixture.profile, &["legal_archive"]).await;
    let archived: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM legal_archive WHERE schema_id = $1")
            .bind(schema_id)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(archived, 0);
    let (archive_id, already_archived) =
        archive_profile_approval(&fixture.pool, &fixture.profile, archivist)
            .await
            .unwrap();
    assert!(!already_archived);

    type ArchivedCertificate = (String, serde_json::Value, Vec<u8>, Option<Uuid>);
    let (title, metadata, content, archived_by): ArchivedCertificate = sqlx::query_as(
        "SELECT title, metadata, content, archived_by FROM legal_archive
         WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema_id)
    .bind(archive_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(title, format!("accounting-approval-schema-{schema_id}.json"));
    assert_eq!(archived_by, Some(archivist));
    assert_eq!(metadata["kind"], "accounting_profile_approval");
    assert_eq!(metadata["approved_by"], approver.to_string());
    assert_eq!(metadata["approved_at"], approval.approved_at);
    let certificate: serde_json::Value = serde_json::from_slice(&content).unwrap();
    assert_eq!(certificate["profile"], fixture.profile);
    assert_eq!(certificate["approved_at"], approval.approved_at);
    assert_eq!(certificate["approval"]["approved_by"], approver.to_string());
    assert_eq!(certificate["approval"]["closed_period_count"], 1);
    assert_eq!(verify_chain_on(&mut conn, schema_id).await.unwrap(), 1);

    let repeated = archive_profile_approval(&fixture.pool, &fixture.profile, archivist)
        .await
        .unwrap();
    assert_eq!(repeated, (archive_id, true));
    let archived: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM legal_archive WHERE schema_id = $1")
            .bind(schema_id)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(archived, 1);
}

#[tokio::test]
async fn append_only_inserts_are_audited_as_sealed_on_insert() {
    let fixture = Fixture::new().await;
    let table = suffixed("append_only_audit");
    fixture.define(&table, vec![column("title", "text")]).await;
    fixture
        .set_policy(
            &table,
            TableLifecyclePolicy::from_preset(TableLifecyclePreset::AppendOnly),
        )
        .await
        .unwrap();
    let row_id = fixture
        .post(&table, vec![("title", text("Logged"))])
        .await
        .unwrap();

    let mut conn = fixture.pool.acquire().await.unwrap();
    let (schema_id, table_id): (i64, i64) = sqlx::query_as(
        "SELECT definition.schema_id, definition.id FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = $2",
    )
    .bind(&fixture.profile)
    .bind(&table)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    let events = list_row_audit_events(&mut conn, schema_id, table_id, row_id)
        .await
        .unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    let sealed = &events[0].event;
    assert_eq!(sealed.event_kind, RowAuditEventKind::RowSealed);
    assert_eq!(sealed.reason, "append_only_table");
    assert_eq!(sealed.details["sealed_on_insert"], true);
    assert_eq!(sealed.details["resulting_freeze_state"], "sealed");
    assert_eq!(sealed.version_number, Some(1));
    assert_eq!(
        sealed.row_revision,
        Some(fixture.revision(&table, row_id).await)
    );
}
