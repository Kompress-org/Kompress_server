use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use common::proto::kompress::document_data::{
    DocumentRevisionRequest, FinalizeDocumentRequest, InvoiceXmlReview,
    document_data_service_server::DocumentDataService,
};

use super::{PROFILE, api, archive, sapi_stub, service, setup};
use crate::auth::{jwt::Claims, rbac};
use crate::digest::sha256_hex;
use crate::modules::einvoicing::{postman, review::issue_tests::draft, worker};
use crate::modules::legal_archive;

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn only_the_worker_learns_sent_and_a_restart_retries_only_the_archive(pool: sqlx::PgPool) {
    send_and_archive(pool, Scenario::Poll).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn immediate_sent_archives_as_the_dispatcher(pool: sqlx::PgPool) {
    send_and_archive(pool, Scenario::Immediate).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn immediate_sent_with_an_mls_rejection_is_not_confirmed(pool: sqlx::PgPool) {
    send_and_archive(pool, Scenario::Rejected).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn late_confirmation_seals_an_unchanged_unlocked_row_and_archives_even_if_disabled(pool: sqlx::PgPool) {
    send_and_archive(pool, Scenario::Released).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn late_confirmation_preserves_the_issue_after_an_edit(pool: sqlx::PgPool) {
    send_and_archive(pool, Scenario::Edited).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn late_confirmation_preserves_the_issue_after_deletion(pool: sqlx::PgPool) {
    send_and_archive(pool, Scenario::Deleted).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn late_confirmation_cannot_seal_a_newer_issue(pool: sqlx::PgPool) {
    send_and_archive(pool, Scenario::Reissued).await;
}

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Poll,
    Immediate,
    Rejected,
    Released,
    Edited,
    Deleted,
    Reissued,
}

async fn send_and_archive(pool: sqlx::PgPool, scenario: Scenario) {
    let immediate = scenario == Scenario::Immediate;
    let (db, writer) = setup(
        &pool,
        &["documents_text", "xml", "einvoicing", "legal_archive"],
    )
    .await;
    let invoice = draft(&db).await;
    let down = Arc::new(AtomicBool::new(false));
    let unavailable = down.clone();
    let (url, requests) = sapi_stub(Box::new(move |request, earlier| {
        if unavailable.load(Ordering::SeqCst) {
            return (503, "{}".into());
        }
        let body = match (request.method.as_str(), request.path.as_str()) {
            ("GET", "/sapi/account") => r#"{"peppol_id":"0245:2020123456","sandbox":true}"#,
            ("POST", "/sapi/validate") => r#"{"valid":true,"errors":0,"issues":[]}"#,
            ("POST", "/sapi/invoices") if scenario == Scenario::Rejected => return (202,
                r#"{"id":812,"invoiceRef":"FA-17","status":"SENT","mlsStatus":"REJECTED","sandbox":true}"#.into()),
            ("POST", "/sapi/invoices") if immediate => return (202, r#"{"id":812,"invoiceRef":"FA-17","status":"SENT","sandbox":true}"#.into()),
            ("POST", "/sapi/invoices") => return (202, r#"{"id":812,"invoiceRef":"FA-17","status":"QUEUED","sandbox":true}"#.into()),
            ("GET", "/sapi/invoices/812/xml") => &earlier.iter().find(|r| r.path == "/sapi/invoices").unwrap().body,
            ("GET", "/sapi/invoices/812") => r#"{"id":812,"invoice_ref":"FA-17","status":"SENT","sandbox":true}"#,
            ("GET", "/sapi/invoices/812/evidence") => r#"{"id":812,"sender_id":"0245:2020123456","receiver_id":"0245:2020654321","simulated":true}"#,
            _ => return (404, "{}".into()),
        };
        (200, body.to_owned())
    })).await;
    service::put_channel(
        &db,
        api::Channel {
            profile_name: PROFILE.into(),
            name: "out".into(),
            format: "BIS".into(),
            mapping: "UBL".into(),
            protocol: api::Protocol::Ipostar.into(),
            participant_id: "0245:2020123456".into(),
            credentials: [("api_key".into(), url.trim_end_matches('/').into())].into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    sqlx::query(
        "UPDATE einvoicing_local_validators SET revision = 1, enabled = FALSE WHERE singleton",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1")
        .bind(writer.actor)
        .execute(&pool)
        .await
        .unwrap();
    let object = rbac::resolve_table_object(&pool, PROFILE, "sales")
        .await
        .unwrap()
        .unwrap();
    for action in [rbac::action::READ, rbac::action::UPDATE] {
        sqlx::query(
            "INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2)",
        )
        .bind(&object)
        .bind(action)
        .execute(&pool)
        .await
        .unwrap();
    }
    let _ = rbac::init_rbac(&pool).await;
    rbac::reload(&pool).await.unwrap();
    let revision = DocumentRevisionRequest {
        profile_name: PROFILE.into(),
        document_id: invoice.document_run_id,
        expected_version_number: invoice.version_number,
    };
    let today = jiff::civil::date(2027, 3, 1);
    let checked = service::check_document(
        &db,
        &api::CheckDocumentRequest {
            profile_name: PROFILE.into(),
            channel: "out".into(),
            document_revision: Some(revision.clone()),
        },
        today,
    )
    .await
    .unwrap();
    let mut message = tonic::Request::new(FinalizeDocumentRequest {
        revision: Some(revision.clone()),
        pdf: None,
        invoice_xml: Some(InvoiceXmlReview {
            channel: "out".into(),
            review_sha256: checked.review_sha256,
        }),
    });
    message.extensions_mut().insert(Claims {
        sub: writer.actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    let documents = crate::documents::grpc::DocumentDataServiceImpl {
        db_pool: pool.clone(),
    };
    documents.finalize_document(message).await.unwrap();
    let response = service::send_document(
        &db,
        &api::SendDocumentRequest {
            profile_name: PROFILE.into(),
            channel: "out".into(),
            document_revision: Some(revision.clone()),
            ..Default::default()
        },
        Some(writer.actor),
        today,
    )
    .await
    .unwrap();
    let delivery = response.delivery.expect("issued invoice was sent");
    if scenario == Scenario::Rejected {
        assert!(delivery.confirmed_at.is_empty() && delivery.can_reconcile && response.archive_id.is_none());
        assert_eq!(delivery.tracking.unwrap().mls(), api::MlsStatus::Rejected);
        return;
    }
    if immediate {
        assert!(!delivery.confirmed_at.is_empty());
        let entry = legal_archive::service::get_entry(&db, PROFILE, response.archive_id.unwrap()).await.unwrap();
        assert_eq!(entry.archived_by, writer.actor.to_string());
        assert_eq!(entry.content, checked.xml.as_bytes());
        return;
    }
    assert_eq!(
        delivery.tracking.unwrap().transfer(),
        api::TransferStatus::Queued
    );
    assert_eq!(delivery.sent_by, writer.actor.to_string());
    assert!(delivery.confirmed_at.is_empty() && delivery.archive_id.is_none());
    let id = delivery.id;
    if scenario != Scenario::Poll {
        let root = &invoice.source_records[0];
        let source = crate::catalog::shared::table_source::load(&pool, root.table_def_id).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let locks = crate::tables_data::row_locks::list_row_locks(
            &mut tx, invoice.schema_id, root.table_def_id, root.record_id,
        ).await.unwrap();
        for lock in locks {
            crate::tables_data::row_locks::release_row_lock(
                &mut tx, &source, invoice.schema_id, root.table_def_id, root.record_id, &lock.owner_module, &lock.owner_ref,
            ).await.unwrap();
        }
        let change = match scenario {
            Scenario::Edited => {
                let name: String = sqlx::query_scalar("SELECT physical_name FROM table_definition_columns
                    WHERE table_definition_id = $1 AND display_name = 'Number'")
                    .bind(root.table_def_id).fetch_one(&mut *tx).await.unwrap();
                Some(format!("{} = 'FA-18'", crate::catalog::shared::table_source::quote(&name)))
            }
            Scenario::Deleted => Some("deleted = TRUE".into()),
            Scenario::Released => None,
            Scenario::Reissued => {
                sqlx::query("INSERT INTO doc_draft_cycles (schema_id, document_run_id, document_version, first_revision,
                             last_revision, issued_sources, finalized_at)
                             SELECT schema_id, document_run_id, document_version + 1, last_revision + 1, last_revision + 1,
                                    issued_sources, clock_timestamp() FROM doc_draft_cycles WHERE document_run_id = $1")
                    .bind(revision.document_id).execute(&mut *tx).await.unwrap();
                sqlx::query("INSERT INTO doc_snapshots (schema_id, document_run_id, template_version_id, source_records,
                             data, data_sha256, change_kind, version_number, created_at)
                             SELECT schema_id, document_run_id, template_version_id, source_records, data, data_sha256,
                                    change_kind, version_number + 1, clock_timestamp() FROM doc_snapshots WHERE id = $1")
                    .bind(invoice.id).execute(&mut *tx).await.unwrap();
                None
            }
            _ => unreachable!(),
        };
        if let Some(change) = change {
            sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {} SET {change} WHERE id = $1", source.physical_relation())))
                .bind(root.record_id).execute(&mut *tx).await.unwrap();
        }
        tx.commit().await.unwrap();
        let confirmed = postman::sync(&db, &api::SyncDeliveryRequest { profile_name: PROFILE.into(), delivery_id: id })
            .await.unwrap();
        assert!(!confirmed.confirmed_at.is_empty());
        let sealed: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_row_locks WHERE owner_ref = $1 AND lock_level = 'sealed')",
        ).bind(delivery.submission_key).fetch_one(&pool).await.unwrap();
        assert_eq!(sealed, scenario == Scenario::Released);
        sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE").execute(&pool).await.unwrap();
        assert!(worker::attempt(&db).await.unwrap());
        let archived: Vec<Vec<u8>> = sqlx::query_scalar("SELECT content FROM legal_archive ORDER BY id")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(archived, [b"FA-17".to_vec(), checked.xml.into_bytes()]);
        return;
    }
    let due = async || {
        sqlx::query(
            "UPDATE einvoicing_deliveries SET next_attempt_at = CURRENT_TIMESTAMP WHERE id = $1",
        )
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    };
    due().await;
    let count = || requests.lock().unwrap().len();
    let sent = count();
    sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE")
        .execute(&pool)
        .await
        .unwrap();
    assert!(!worker::attempt(&db).await.unwrap());
    assert_eq!(count(), sent);
    sqlx::query("UPDATE einvoicing_channels SET disabled = FALSE")
        .execute(&pool)
        .await
        .unwrap();
    down.store(true, Ordering::SeqCst);
    let (one, two) = tokio::join!(worker::attempt(&db), worker::attempt(&db));
    assert_ne!(one.unwrap(), two.unwrap());
    assert_eq!(count(), sent + 1);
    assert!(!worker::attempt(&db).await.unwrap());

    down.store(false, Ordering::SeqCst);
    due().await;
    assert!(worker::attempt(&db).await.unwrap());
    let confirmed = count();
    let list = async || {
        service::list_deliveries(&db, PROFILE, "out", invoice.source_records[0].record_id)
            .await
            .unwrap()
            .remove(0)
    };
    let result = list().await;
    assert!(!result.confirmed_at.is_empty() && result.archive_id.is_none());
    assert_eq!(
        result.tracking.unwrap().transfer(),
        api::TransferStatus::Sent
    );
    assert_eq!(result.provider_document_id, "812");
    let evidence = postman::evidence(
        &db,
        &api::GetDeliveryEvidenceRequest {
            profile_name: PROFILE.into(),
            delivery_id: id,
        },
    )
    .await
    .unwrap();
    assert_eq!(evidence.xml, checked.xml);
    assert_eq!(evidence.mapping.unwrap().name, "UBL");
    assert!(!evidence.evidence_json.is_empty());
    assert!(sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_row_locks WHERE owner_ref = $1 AND lock_level = 'sealed')",
    ).bind(delivery.submission_key).fetch_one(&pool).await.unwrap());

    let mut sender = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM doc_runs WHERE id = $1 FOR UPDATE")
        .bind(revision.document_id).execute(&mut *sender).await.unwrap();
    {
        let archiving = archive::archive_delivery(&db, PROFILE, id, None);
        tokio::pin!(archiving);
        assert!(tokio::time::timeout(std::time::Duration::from_millis(300), &mut archiving).await.is_err());
        sqlx::query("SELECT id FROM einvoicing_deliveries WHERE id = $1 FOR UPDATE NOWAIT")
            .bind(id).execute(&mut *sender).await.unwrap();
    }
    sender.rollback().await.unwrap();

    // Restart at the boundary between the two commits. Fail the second entry
    // twice and check that the first entry never escapes the transaction.
    let restarted = crate::db::DatabaseContext::uncached(pool.clone());
    sqlx::query(
        "ALTER TABLE legal_archive ADD CONSTRAINT unavailable CHECK (kind <> 'xml') NOT VALID",
    )
    .execute(&pool)
    .await
    .unwrap();
    for attempt in 1..=2 {
        assert!(worker::attempt(&restarted).await.unwrap());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM legal_archive")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        let (attempts, delay): (i32, i32) = sqlx::query_as(
            "SELECT attempts, EXTRACT(EPOCH FROM next_attempt_at - CURRENT_TIMESTAMP)::INTEGER FROM einvoicing_deliveries WHERE id = $1",
        ).bind(id).fetch_one(&pool).await.unwrap();
        assert_eq!(attempts, attempt);
        assert!(delay >= attempt * 30 - 5);
        assert!(!worker::attempt(&restarted).await.unwrap());
        due().await;
    }
    sqlx::query("ALTER TABLE legal_archive DROP CONSTRAINT unavailable")
        .execute(&pool)
        .await
        .unwrap();
    assert!(worker::attempt(&restarted).await.unwrap());
    let archive_id = list().await.archive_id.unwrap();
    let manual = archive::archive_delivery(&db, PROFILE, id, Some(writer.actor))
        .await
        .unwrap();
    assert!(manual.already_archived && manual.archive_id == archive_id);
    let entry = legal_archive::service::get_entry(&db, PROFILE, archive_id)
        .await
        .unwrap();
    assert_eq!(entry.content, checked.xml.as_bytes());
    assert_eq!(entry.content_sha256, delivery.document_sha256);
    let metadata: serde_json::Value = serde_json::from_str(&entry.metadata_json).unwrap();
    let output = legal_archive::service::get_entry(
        &db,
        PROFILE,
        metadata["output_archive_id"].as_i64().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(output.content, b"FA-17");
    assert_eq!(output.content_sha256, sha256_hex(b"FA-17"));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM legal_archive")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
    assert!(!worker::attempt(&restarted).await.unwrap());
    assert_eq!(count(), confirmed);
    let log = requests.lock().unwrap();
    assert!(log[sent..].iter().all(|request| request.method == "GET"));
    assert_eq!(
        log.iter()
            .filter(|request| request.path == "/sapi/invoices")
            .count(),
        1
    );
}

#[sqlx::test(migrations = false)]
async fn unconfirmed_requires_a_provider_id_and_matching_xml_and_a_bad_delivery_does_not_block_the_next(
    pool: sqlx::PgPool,
) {
    use super::{CHANNEL, FORMAT, MAPPING, build_preset, sending, storage};
    const XML: &str = include_str!("../../local_validation/validator_sample.xml");

    let (db, _) = setup(&pool, &["xml", "einvoicing"]).await;
    build_preset(&db).await;
    let (url, requests) = sapi_stub(Box::new(|request, _| {
        let body = match request.path.as_str() {
            "/sapi/account" => r#"{"peppol_id":"0245:2020123456","sandbox":true}"#,
            "/sapi/invoices/811/xml" => "<Invoice/>",
            "/sapi/invoices/812/xml" => XML,
            "/sapi/invoices/812" => r#"{"id":812,"status":"SENT","sandbox":true}"#,
            "/sapi/invoices/812/evidence" => r#"{"id":812,"sender_id":"0245:2020123456","receiver_id":"0245:2020654321","simulated":true}"#,
            _ => return (404, "{}".into()),
        };
        (200, body.to_owned())
    })).await;
    service::put_channel(
        &db,
        api::Channel {
            profile_name: PROFILE.into(),
            name: CHANNEL.into(),
            format: FORMAT.into(),
            mapping: MAPPING.into(),
            protocol: api::Protocol::Ipostar.into(),
            participant_id: "0245:2020123456".into(),
            credentials: [("api_key".into(), url.trim_end_matches('/').into())].into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut tx = db.begin().await.unwrap();
    let schema_id = service::require_enabled(&mut tx, PROFILE).await.unwrap();
    let channel = storage::load_channel(&mut tx, schema_id, CHANNEL)
        .await
        .unwrap();
    let hash = sha256_hex(XML.as_bytes());
    for (record_id, provider_document_id) in [(1, ""), (2, "811"), (3, "812")] {
        let id = storage::begin_delivery(
            &mut tx,
            storage::BeginDelivery {
                sent_by: None,
                channel: &channel,
                schema_id,
                table_id: channel.table_id,
                source_table_ids: &[channel.table_id],
                record_id,
                revision: &DocumentRevisionRequest {
                    profile_name: PROFILE.into(), document_id: record_id, expected_version_number: 1,
                },
                xml: XML,
                document_sha256: &hash,
                request_sha256: &hash,
                evidence: Default::default(),
            },
        )
        .await
        .unwrap()
        .unwrap()
        .id;
        storage::finish_delivery(
            &mut tx,
            storage::FinishDelivery {
                id,
                status: storage::DeliveryStatus::Unconfirmed,
                http_status: 409,
                response: "",
                provider_document_id,
            },
        )
        .await
        .unwrap();
        sending::locks::resolve(&mut tx, id).await.unwrap();
        let scheduled: bool = sqlx::query_scalar("SELECT next_attempt_at IS NOT NULL FROM einvoicing_deliveries WHERE id = $1")
            .bind(id).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(scheduled, !provider_document_id.is_empty());
    }
    sqlx::query("UPDATE einvoicing_deliveries SET next_attempt_at = CURRENT_TIMESTAMP")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(worker::attempt(&db).await.unwrap());
    assert!(worker::attempt(&db).await.unwrap());
    assert!(!worker::attempt(&db).await.unwrap());
    for record in 1..=3 {
        let row = service::list_deliveries(&db, PROFILE, CHANNEL, record)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(row.confirmed_at.is_empty(), record != 3);
        assert_eq!(
            row.status(),
            if record == 3 {
                api::DeliveryStatus::Accepted
            } else {
                api::DeliveryStatus::Unconfirmed
            }
        );
    }
    assert!(
        requests
            .lock()
            .unwrap()
            .iter()
            .all(|request| request.method == "GET")
    );
}
