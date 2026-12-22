use jiff::civil::{Date, date};
use jiff_sqlx::ToSqlx;

use super::*;
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::modules::einvoicing::storage::{self, BeginDelivery, Channel, FinishDelivery};
use crate::modules::einvoicing::tests::database::{CHANNEL, build_preset};
use crate::modules::einvoicing::{postman, service};
use crate::modules::xml::tests::database::{PROFILE, setup};

struct Fixture {
    db: DatabaseContext,
    actor: uuid::Uuid,
    schema: i64,
    channel: Channel,
    ipostar: Channel,
}

/// No key is stored for it, so nothing here can reach the provider.
const IPOSTAR: &str = "iPoštár";

fn summary(transfer: &str, mls: Option<&str>) -> Summary {
    let summary = serde_json::json!({
        "transfer": transfer, "mls": mls, "sandbox": true, "failure": null, "mls_reason": null, "mls_at": null,
        "provider_updated_at": null, "synced_at": "2027-03-01T10:00:00Z", "receipt_received": null,
        "evidence_sha256": null, "receipt_sha256": null,
    });
    Summary::read(&serde_json::to_vec(&summary).unwrap()).unwrap()
}

impl Fixture {
    async fn new(pool: &sqlx::PgPool) -> Self {
        let (db, writer) = setup(pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut connection = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
        service::put_channel(&db, api::Channel {
            profile_name: PROFILE.into(), name: IPOSTAR.into(), format: channel.format.clone(),
            mapping: channel.mapping.clone(), protocol: api::Protocol::Ipostar.into(),
            participant_id: "0245:1234567890".into(), ..Default::default()
        }).await.unwrap();
        let ipostar = storage::load_channel(&mut connection, schema, IPOSTAR).await.unwrap();
        drop(connection);
        Self { db, actor: writer.actor, schema, channel, ipostar }
    }

    async fn run(&self) -> i64 {
        sqlx::query_scalar("INSERT INTO doc_runs (schema_id) VALUES ($1) RETURNING id")
            .bind(self.schema).fetch_one(&*self.db).await.unwrap()
    }

    /// An issued edition whose only source is one record of `table`.
    async fn issue_from(
        &self, table: i64, record: i64, run: i64, revision: i32, xml: &str, due: Option<Date>,
    ) -> DocumentRevisionRequest {
        sqlx::query(
            "INSERT INTO doc_draft_cycles (schema_id, document_run_id, document_version, first_revision, last_revision,
                 issued_sources, invoice_xml, invoice_xml_sha256, invoice_due_date, finalized_at)
             VALUES ($1, $2, $3, $3, $3, $4, $5, $6, $7, clock_timestamp())",
        )
        .bind(self.schema).bind(run).bind(revision)
        .bind(serde_json::json!([{ "table_def_id": table, "record_id": record, "table_name": format!("table_{table}") }]))
        .bind(xml).bind(sha256_hex(xml.as_bytes())).bind(due.map(|due| due.to_sqlx()))
        .execute(&*self.db).await.unwrap();
        DocumentRevisionRequest { profile_name: PROFILE.into(), document_id: run, expected_version_number: revision }
    }

    async fn issue(&self, record: i64, xml: &str) -> DocumentRevisionRequest {
        self.issue_from(self.channel.table_id, record, self.run().await, 1, xml, Some(date(2027, 3, 6))).await
    }

    async fn deliver(
        &self, channel: &Channel, record: i64, revision: &DocumentRevisionRequest, xml: &str,
        status: DeliveryStatus, transfer: Option<(&str, Option<&str>)>,
    ) -> i64 {
        let mut connection = self.db.acquire().await.unwrap();
        let digest = sha256_hex(xml.as_bytes());
        let id = storage::begin_delivery(&mut connection, BeginDelivery {
            sent_by: Some(self.actor),
            channel, schema_id: self.schema, table_id: channel.table_id, source_table_ids: &[channel.table_id],
            record_id: record, revision: revision, xml, document_sha256: &digest, request_sha256: &digest,
            evidence: Default::default(),
        }).await.unwrap().expect("nothing else blocks the delivery").id;
        if status != DeliveryStatus::Pending {
            let provider_document_id = if channel.protocol == Protocol::Ipostar { format!("provider-{id}") } else { String::new() };
            storage::finish_delivery(&mut connection, FinishDelivery {
                id, status, http_status: 0, response: "", provider_document_id: &provider_document_id,
            }).await.unwrap();
        }
        if status == DeliveryStatus::Accepted && channel.protocol != Protocol::Ipostar {
            let mut tx = sqlx::Connection::begin(&mut *connection).await.unwrap();
            locks::resolve(&mut tx, id).await.unwrap();
            tx.commit().await.unwrap();
        }
        drop(connection);
        if let Some((transfer, mls)) = transfer {
            // A transfer can now seal its source even without a dispatch lock.
            let table = crate::catalog::shared::table_source::load(&*self.db, channel.table_id).await.unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {} (id) OVERRIDING SYSTEM VALUE VALUES ($1) ON CONFLICT DO NOTHING",
                table.physical_relation(),
            )))
            .bind(record).execute(&*self.db).await.unwrap();
            postman::record(&self.db, self.schema, id, summary(transfer, mls)).await.unwrap();
        }
        id
    }

    /// An accepted iPoštár upload whose transfer finally failed.
    async fn failed_upload(&self, record: i64) -> (DocumentRevisionRequest, i64) {
        let xml = format!("<Invoice>{record}</Invoice>");
        let revision = self.issue(record, &xml).await;
        let failed = Some(("FAILED", None));
        let id = self.deliver(&self.ipostar, record, &revision, &xml, DeliveryStatus::Accepted, failed).await;
        (revision, id)
    }

    async fn upload(&self, delivery: i64) -> postman::Tracked {
        postman::tracked(&self.db, PROFILE, delivery).await.unwrap()
    }

    /// What a refresh does with the provider's answer.
    async fn refresh(&self, upload: &postman::Tracked, transfer: &str, mls: Option<&str>) -> Result<(), tonic::Status> {
        let (tx, _) = upload.attach(&self.db, PROFILE, summary(transfer, mls).into()).await?;
        tx.commit().await.unwrap();
        Ok(())
    }

    /// Decides after the provider answered with this report.
    async fn settle(
        &self, delivery: &api::Delivery, resolution: api::DeliveryResolution, transfer: &str, mls: Option<&str>,
    ) -> Result<api::Delivery, tonic::Status> {
        let upload = self.upload(delivery.id).await;
        let report = summary(transfer, mls).into();
        service::settle_tracked(&self.db, &decision(delivery, resolution), self.actor, &upload, report).await
    }

    async fn uploads(&self, record: i64) -> Vec<api::Delivery> {
        service::list_deliveries(&self.db, PROFILE, IPOSTAR, record).await.unwrap()
    }

    async fn list(&self, revisions: &[DocumentRevisionRequest]) -> Vec<Sending> {
        let mut connection = self.db.acquire().await.unwrap();
        list(&mut connection, self.schema, &[self.channel.table_id], revisions).await.unwrap()
    }

    async fn of(&self, revision: &DocumentRevisionRequest) -> Sending {
        self.list(std::slice::from_ref(revision)).await.pop().expect("the issued invoice has a state")
    }

    async fn needing_action(&self, after: Option<&DocumentRevisionRequest>, limit: usize) -> (Vec<i64>, bool) {
        let mut connection = self.db.acquire().await.unwrap();
        let (rows, more) = needing_action(
            &mut connection, self.schema, &[self.channel.table_id], None, after, limit,
        ).await.unwrap();
        (rows.into_iter().map(|row| row.document_id).collect(), more)
    }
}

fn decision(delivery: &api::Delivery, resolution: api::DeliveryResolution) -> api::ReconcileDeliveryRequest {
    api::ReconcileDeliveryRequest {
        profile_name: PROFILE.into(), delivery_id: delivery.id, expected_status: delivery.status,
        document_sha256: delivery.document_sha256.clone(), resolution: resolution.into(),
        evidence: "The recipient's side refused the transfer, ticket 12".into(),
        provider_document_id: delivery.provider_document_id.clone(),
    }
}

#[sqlx::test(migrations = false)]
async fn every_delivery_result_has_one_state_and_the_same_action(pool: sqlx::PgPool) {
    let fixture = Fixture::new(&pool).await;
    let (own, ipostar) = (&fixture.channel, &fixture.ipostar);
    let accepted = DeliveryStatus::Accepted;
    // Expected: state, may be sent, needs a person.
    let cases = [
        (own, None, None, State::NotSent, true, true),
        (own, Some(DeliveryStatus::Pending), None, State::Sending, false, false),
        (own, Some(DeliveryStatus::Unconfirmed), None, State::Unconfirmed, false, true),
        (own, Some(DeliveryStatus::Rejected), None, State::Rejected, true, true),
        (own, Some(DeliveryStatus::Failed), None, State::Failed, true, true),
        (own, Some(accepted), None, State::Sent, false, false),
        (ipostar, Some(accepted), None, State::Unconfirmed, false, true),
        (ipostar, Some(accepted), Some(("QUEUED", None)), State::Sending, false, false),
        (ipostar, Some(accepted), Some(("SENDING", Some("REJECTED"))), State::Sending, false, false),
        (ipostar, Some(accepted), Some(("SENT", None)), State::Sent, false, false),
        (ipostar, Some(accepted), Some(("SENT", Some("ACCEPTED"))), State::Sent, false, false),
        (ipostar, Some(accepted), Some(("ISSUED", None)), State::IssuedWithoutTransfer, false, false),
        (ipostar, Some(accepted), Some(("FAILED", Some("ACCEPTED"))), State::Unconfirmed, false, true),
        (ipostar, Some(accepted), Some(("FAILED", None)), State::NotDelivered, false, true),
        (ipostar, Some(accepted), Some(("SENT", Some("REJECTED"))), State::NotDelivered, false, true),
    ];
    let mut expected = Vec::new();
    for (record, (channel, status, transfer, state, can_send, needs_action)) in (1..).zip(cases) {
        let xml = format!("<Invoice>{record}</Invoice>");
        let revision = fixture.issue(record, &xml).await;
        let delivery = match status {
            Some(status) => Some(fixture.deliver(channel, record, &revision, &xml, status, transfer).await),
            None => None,
        };
        let sending = fixture.of(&revision).await;
        let case = format!("{status:?} {transfer:?}");
        assert_eq!((sending.state, sending.can_send, sending.needs_action), (state, can_send, needs_action), "{case}");
        assert_eq!(sending.blocked, !can_send, "{case}");
        let shown = sending.to_proto(PROFILE, true);
        assert_eq!(shown.document_revision, Some(revision.clone()));
        assert_eq!(shown.due_date, if needs_action { "2027-03-06" } else { "" }, "{case}");
        assert_eq!(shown.delivery_id, delivery, "{case}");
        assert_eq!(shown.environment() == api::ProviderEnvironment::Sandbox, transfer.is_some(), "{case}");
        let hidden = sending.to_proto(PROFILE, false);
        assert_eq!(hidden.state(), state);
        assert!(hidden.delivery_id.is_none() && hidden.delivery_channel.is_empty());
        if needs_action {
            expected.push(revision.document_id);
        }
    }
    assert_eq!(fixture.needing_action(None, 50).await, (expected, false));
}

#[sqlx::test(migrations = false)]
async fn an_earlier_version_decides_unless_the_xml_is_identical(pool: sqlx::PgPool) {
    let fixture = Fixture::new(&pool).await;
    let table = fixture.channel.table_id;
    let edition = async |record, run, revision, xml| {
        fixture.issue_from(table, record, run, revision, xml, Some(date(2027, 3, 6))).await
    };

    let run = fixture.run().await;
    let first = edition(1, run, 1, "<A/>").await;
    let sent = fixture.deliver(&fixture.channel, 1, &first, "<A/>", DeliveryStatus::Accepted, None).await;
    let second = edition(1, run, 2, "<B/>").await;
    let later = fixture.of(&second).await;
    assert_eq!((later.state, later.can_send, later.needs_action), (State::EarlierSent, false, false));
    assert_eq!(later.delivery.unwrap().id, sent);
    let earlier = fixture.of(&first).await;
    assert_eq!((earlier.state, earlier.can_send), (State::Sent, false));
    // Identical bytes are the invoice that was sent, whatever the version.
    let third = edition(1, run, 3, "<A/>").await;
    assert_eq!(fixture.of(&third).await.state, State::Sent);
    // Another document of the same record is still the same invoice.
    let layout = edition(1, fixture.run().await, 1, "<C/>").await;
    assert_eq!(fixture.of(&layout).await.state, State::EarlierSent);

    // A failure that only the first version could retry may have been accepted.
    let run = fixture.run().await;
    let first = edition(2, run, 1, "<D/>").await;
    fixture.deliver(&fixture.channel, 2, &first, "<D/>", DeliveryStatus::Failed, None).await;
    assert_eq!(fixture.of(&first).await.state, State::Failed);
    let second = edition(2, run, 2, "<E/>").await;
    let later = fixture.of(&second).await;
    assert_eq!((later.state, later.can_send, later.needs_action), (State::EarlierUnconfirmed, false, true));
    let replaced = fixture.of(&first).await;
    assert_eq!((replaced.state, replaced.can_send, replaced.needs_action), (State::Unconfirmed, false, false));
    assert_eq!(fixture.needing_action(None, 50).await, (vec![run], false));
    let unresolved = run;

    // A replaced version that was never sent cannot be sent any more.
    let run = fixture.run().await;
    let first = edition(3, run, 1, "<F/>").await;
    let second = edition(3, run, 2, "<G/>").await;
    fixture.deliver(&fixture.channel, 3, &second, "<G/>", DeliveryStatus::Accepted, None).await;
    let replaced = fixture.of(&first).await;
    assert_eq!((replaced.state, replaced.can_send, replaced.needs_action), (State::NotSent, false, false));

    // A rejected earlier version leaves the next one free.
    let run = fixture.run().await;
    let first = edition(4, run, 1, "<H/>").await;
    fixture.deliver(&fixture.channel, 4, &first, "<H/>", DeliveryStatus::Rejected, None).await;
    let second = edition(4, run, 2, "<I/>").await;
    let free = fixture.of(&second).await;
    assert_eq!((free.state, free.can_send, free.needs_action), (State::NotSent, true, true));
    assert_eq!(fixture.needing_action(None, 50).await, (vec![unresolved, run], false));

    // The final failure of an earlier version has to be resolved first.
    let run = fixture.run().await;
    let first = edition(5, run, 1, "<J/>").await;
    fixture.deliver(&fixture.ipostar, 5, &first, "<J/>", DeliveryStatus::Accepted, Some(("FAILED", None))).await;
    let second = edition(5, run, 2, "<K/>").await;
    let waiting = fixture.of(&second).await;
    assert_eq!((waiting.state, waiting.can_send, waiting.needs_action), (State::NotDelivered, false, true));
}

#[sqlx::test(migrations = false)]
async fn an_unknown_outcome_stays_listed_with_its_deadline(pool: sqlx::PgPool) {
    let fixture = Fixture::new(&pool).await;
    let own = &fixture.channel;
    let check = async |revision: &DocumentRevisionRequest, state: State, listed: bool| {
        let shown = fixture.of(revision).await.to_proto(PROFILE, true);
        assert_eq!((shown.state(), shown.can_send), (state, false));
        assert_eq!(shown.due_date, if listed { "2027-03-06" } else { "" });
        let expected = if listed { vec![revision.document_id] } else { vec![] };
        assert_eq!(fixture.needing_action(None, 50).await, (expected, false));
    };

    // A send never lasts 15 minutes.
    let revision = fixture.issue(1, "<A/>").await;
    let id = fixture.deliver(own, 1, &revision, "<A/>", DeliveryStatus::Pending, None).await;
    check(&revision, State::Sending, false).await;
    sqlx::query("UPDATE einvoicing_deliveries SET created_at = clock_timestamp() - INTERVAL '16 minutes' WHERE id = $1")
        .bind(id).execute(&pool).await.unwrap();
    check(&revision, State::Unconfirmed, true).await;

    // The same submission can no longer be repeated.
    sqlx::query("UPDATE einvoicing_deliveries SET status = 'failed', retry_until = clock_timestamp() WHERE id = $1")
        .bind(id).execute(&pool).await.unwrap();
    check(&revision, State::Unconfirmed, true).await;

    // A later issue without XML does not settle the outcome.
    sqlx::query(
        "INSERT INTO doc_draft_cycles (schema_id, document_run_id, document_version, first_revision, last_revision,
             issued_sources, finalized_at)
         SELECT schema_id, document_run_id, 2, 2, 2, issued_sources, clock_timestamp()
         FROM doc_draft_cycles WHERE document_run_id = $1",
    )
    .bind(revision.document_id).execute(&pool).await.unwrap();
    check(&revision, State::Unconfirmed, true).await;
    sqlx::query("UPDATE einvoicing_deliveries SET status = 'accepted' WHERE id = $1").bind(id).execute(&pool).await.unwrap();
    check(&revision, State::Unconfirmed, true).await;
    let mut tx = pool.begin().await.unwrap();
    locks::resolve(&mut tx, id).await.unwrap();
    tx.commit().await.unwrap();
    check(&revision, State::Sent, false).await;
}

#[sqlx::test(migrations = false)]
async fn a_delivery_through_another_channel_counts(pool: sqlx::PgPool) {
    let fixture = Fixture::new(&pool).await;
    service::put_channel(&fixture.db, api::Channel {
        name: "Other".into(), protocol: api::Protocol::HttpPost.into(), credentials: Default::default(),
        ..fixture.channel.to_proto(PROFILE)
    }).await.unwrap();
    let mut connection = fixture.db.acquire().await.unwrap();
    let other = storage::load_channel(&mut connection, fixture.schema, "Other").await.unwrap();
    drop(connection);
    let revision = fixture.issue(1, "<A/>").await;
    let id = fixture.deliver(&other, 1, &revision, "<A/>", DeliveryStatus::Accepted, None).await;
    let shown = fixture.of(&revision).await.to_proto(PROFILE, true);
    assert_eq!((shown.state(), shown.can_send), (State::Sent, false));
    assert_eq!((shown.delivery_id, shown.delivery_channel.as_str()), (Some(id), "Other"));
}

#[sqlx::test(migrations = false)]
async fn a_draft_is_judged_as_the_next_version(pool: sqlx::PgPool) {
    let fixture = Fixture::new(&pool).await;
    let issued = fixture.issue(1, "<A/>").await;
    fixture.deliver(&fixture.channel, 1, &issued, "<A/>", DeliveryStatus::Accepted, None).await;
    let draft = DocumentRevisionRequest { expected_version_number: 2, ..issued };
    let mut connection = fixture.db.acquire().await.unwrap();
    for (xml, state) in [("<B/>", State::EarlierSent), ("<A/>", State::Sent)] {
        let sending = of(&mut connection, Edition {
            schema_id: fixture.schema, table_id: fixture.channel.table_id, record_id: 1,
            revision: &draft, xml_sha256: &sha256_hex(xml.as_bytes()), latest: true,
        }).await.unwrap();
        assert!(sending.blocked);
        assert_eq!(sending.state, state);
    }
}

#[sqlx::test(migrations = false)]
async fn pages_follow_the_deadline_and_skip_unreadable_invoices_first(pool: sqlx::PgPool) {
    let fixture = Fixture::new(&pool).await;
    let table = fixture.channel.table_id;
    let mut runs = Vec::new();
    let deadlines = [Some(date(2027, 3, 9)), None, Some(date(2027, 3, 1)), Some(date(2027, 3, 5)), Some(date(2027, 3, 1))];
    for (record, due) in (1..).zip(deadlines) {
        let run = fixture.run().await;
        // More unreadable invoices with earlier deadlines than fit on a page.
        fixture.issue_from(table + 1000, record, fixture.run().await, 1, "<Secret/>", Some(date(2027, 1, 1))).await;
        runs.push(fixture.issue_from(table, record, run, 1, &format!("<Invoice>{record}</Invoice>"), due).await);
    }
    let ids = |order: &[usize]| order.iter().map(|&index| runs[index].document_id).collect::<Vec<_>>();
    assert_eq!(fixture.needing_action(None, 2).await, (ids(&[2, 4]), true));
    // Sending one from the first page must not shift the second.
    fixture.deliver(&fixture.channel, 3, &runs[2], "<Invoice>3</Invoice>", DeliveryStatus::Accepted, None).await;
    assert_eq!(fixture.needing_action(Some(&runs[4]), 2).await, (ids(&[3, 0]), true));
    assert_eq!(fixture.needing_action(Some(&runs[0]), 2).await, (ids(&[1]), false));
    assert_eq!(fixture.needing_action(Some(&runs[1]), 2).await, (vec![], false));
    assert_eq!(fixture.needing_action(None, 4).await, (ids(&[4, 3, 0, 1]), false));

    let mut connection = fixture.db.acquire().await.unwrap();
    let mut tables = source_tables(&mut connection, fixture.schema, None).await.unwrap();
    tables.sort_unstable();
    assert_eq!(tables, [table, table + 1000]);
    assert!(list(&mut connection, fixture.schema, &[], &runs).await.unwrap().is_empty());
    let name = format!("table_{}", table + 1000);
    let (rows, more) = needing_action(
        &mut connection, fixture.schema, &tables, Some(&name), None, 3,
    ).await.unwrap();
    assert_eq!((rows.len(), more), (3, true));
    let missing = DocumentRevisionRequest { expected_version_number: 9, ..runs[0].clone() };
    let error = needing_action(&mut connection, fixture.schema, &tables, None, Some(&missing), 2).await.err().unwrap();
    assert_eq!(error.code(), tonic::Code::NotFound);
}

#[sqlx::test(migrations = false)]
async fn a_final_failure_can_be_resolved_and_then_sent_again(pool: sqlx::PgPool) {
    use api::DeliveryResolution::{Accepted, NotAccepted};
    let fixture = Fixture::new(&pool).await;
    let ipostar = &fixture.ipostar;

    // An open, successful or missing report never releases the invoice.
    for (record, transfer) in (1..).zip([None, Some(("SENDING", None)), Some(("SENT", None)), Some(("ISSUED", None))]) {
        let xml = format!("<Invoice>{record}</Invoice>");
        let revision = fixture.issue(record, &xml).await;
        fixture.deliver(ipostar, record, &revision, &xml, DeliveryStatus::Accepted, transfer).await;
        let delivery = fixture.uploads(record).await.remove(0);
        assert!(!delivery.can_reconcile, "{transfer:?}");
        let error = service::reconcile_delivery(&fixture.db, &decision(&delivery, NotAccepted), fixture.actor)
            .await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{transfer:?}");
    }

    for (record, (transfer, mls)) in (10..).zip([("FAILED", None), ("SENT", Some("REJECTED"))]) {
        let xml = format!("<Invoice>{record}</Invoice>");
        let revision = fixture.issue(record, &xml).await;
        let first = fixture.deliver(
            ipostar, record, &revision, &xml, DeliveryStatus::Accepted, Some((transfer, mls)),
        ).await;
        let delivery = fixture.uploads(record).await.remove(0);
        assert!(delivery.can_reconcile);
        assert!(delivery.confirmed_at.is_empty());
        assert!(!sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM table_row_locks WHERE owner_ref = $1 AND lock_level = 'sealed')",
        ).bind(&delivery.submission_key).fetch_one(&pool).await.unwrap());
        let error = service::reconcile_delivery(&fixture.db, &decision(&delivery, Accepted), fixture.actor)
            .await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        let settled = fixture.settle(&delivery, NotAccepted, transfer, mls).await.unwrap();
        assert_eq!(settled.status(), api::DeliveryStatus::Rejected);
        let reconciliation = settled.reconciliation.unwrap();
        assert_eq!(reconciliation.previous_status(), api::DeliveryStatus::Accepted);
        assert!(!reconciliation.contradicted && !settled.can_reconcile);
        let sending = fixture.of(&revision).await;
        assert_eq!((sending.state, sending.can_send, sending.needs_action), (State::Rejected, true, true));
        // Only a new manual send creates another delivery.
        assert_eq!(fixture.uploads(record).await.len(), 1);
        let second = fixture.deliver(ipostar, record, &revision, &xml, DeliveryStatus::Accepted, Some(("SENT", None))).await;
        assert_ne!(first, second);
        assert_eq!(fixture.of(&revision).await.state, State::Sent);
    }
}

#[sqlx::test(migrations = false)]
async fn a_release_needs_a_fresh_final_failure(pool: sqlx::PgPool) {
    use api::DeliveryResolution::NotAccepted;
    let fixture = Fixture::new(&pool).await;
    let (revision, id) = fixture.failed_upload(1).await;
    let delivery = fixture.uploads(1).await.remove(0);
    assert!(delivery.can_reconcile);

    // Without an answer from the provider nothing changes.
    service::reconcile_delivery(&fixture.db, &decision(&delivery, NotAccepted), fixture.actor).await.unwrap_err();
    assert_eq!(fixture.uploads(1).await, [delivery.clone()]);

    // An answer that cannot follow the stored one is not evidence.
    let error = fixture.settle(&delivery, NotAccepted, "QUEUED", None).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Aborted);
    assert_eq!(fixture.uploads(1).await, [delivery.clone()]);

    // A failure read before another report was stored may be out of date.
    let outdated = fixture.upload(id).await;

    // The recipient's side confirmed the invoice after the stored failure.
    let error = fixture.settle(&delivery, NotAccepted, "FAILED", Some("ACCEPTED")).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let kept = fixture.uploads(1).await.remove(0);
    assert_eq!((kept.status(), kept.can_reconcile), (api::DeliveryStatus::Accepted, false));
    assert_eq!(kept.tracking.unwrap().mls(), api::MlsStatus::Accepted);
    assert!(kept.reconciliation.is_none());
    let sending = fixture.of(&revision).await;
    assert_eq!((sending.state, sending.can_send, sending.needs_action), (State::Unconfirmed, false, true));

    let error = service::settle_tracked(
        &fixture.db, &decision(&delivery, NotAccepted), fixture.actor, &outdated, summary("FAILED", None).into(),
    ).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Aborted);
    assert_eq!(fixture.of(&revision).await.state, State::Unconfirmed);
}

#[sqlx::test(migrations = false)]
async fn a_late_report_against_a_release_is_kept_and_blocks_sending(pool: sqlx::PgPool) {
    use api::DeliveryResolution::{Accepted, NotAccepted};
    let fixture = Fixture::new(&pool).await;
    let table = fixture.channel.table_id;
    let (revision, id) = fixture.failed_upload(1).await;
    // The refresh starts first. The release stores its own newer report.
    let refresh = fixture.upload(id).await;
    let delivery = fixture.uploads(1).await.remove(0);
    let released = fixture.settle(&delivery, NotAccepted, "FAILED", Some("REJECTED")).await.unwrap();
    assert!(!released.can_reconcile);
    assert!(fixture.of(&revision).await.can_send);

    // A send that has not started yet waits for the refresh and sees it.
    let (stored, _) = refresh.attach(&fixture.db, PROFILE, summary("FAILED", Some("ACCEPTED")).into()).await.unwrap();
    let mut sender = fixture.db.begin().await.unwrap();
    let digest = sha256_hex(b"<Invoice>1</Invoice>");
    {
        let decide = async {
            storage::lock_deliveries(&mut sender, fixture.schema, table, 1).await.unwrap();
            of(&mut sender, Edition {
                schema_id: fixture.schema, table_id: table, record_id: 1,
                revision: &revision, xml_sha256: &digest, latest: true,
            }).await.unwrap()
        };
        tokio::pin!(decide);
        assert!(tokio::time::timeout(std::time::Duration::from_millis(300), &mut decide).await.is_err());
        stored.commit().await.unwrap();
        let sending = decide.await;
        assert!(sending.blocked && !sending.can_send);
    }
    sender.rollback().await.unwrap();
    let sending = fixture.of(&revision).await;
    assert_eq!((sending.state, sending.can_send, sending.needs_action), (State::Unconfirmed, false, true));
    assert_eq!(sending.delivery.unwrap().id, id);
    // The decision stays visible as contradicted and can only be taken back.
    let contradicted = fixture.uploads(1).await.remove(0);
    assert_eq!((contradicted.status(), contradicted.can_reconcile), (api::DeliveryStatus::Rejected, true));
    assert!(contradicted.reconciliation.as_ref().unwrap().contradicted);
    let error = service::reconcile_delivery(&fixture.db, &decision(&contradicted, NotAccepted), fixture.actor)
        .await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    let mut input = decision(&contradicted, Accepted);
    input.evidence = "The recipient has the invoice, ticket 13".into();
    let restored = service::settle_tracked(
        &fixture.db, &input, fixture.actor, &fixture.upload(id).await, summary("FAILED", Some("ACCEPTED")).into(),
    ).await.unwrap();
    assert_eq!(restored.status(), api::DeliveryStatus::Accepted);
    let reconciliation = restored.reconciliation.unwrap();
    assert!(!reconciliation.contradicted);
    // Both decisions stay on record.
    assert!(reconciliation.evidence.starts_with("The recipient has the invoice"));
    assert!(reconciliation.evidence.contains("ticket 12"));
    assert!(!fixture.of(&revision).await.can_send);
}

#[sqlx::test(migrations = false)]
async fn a_failure_the_provider_corrects_to_sent_blocks_another_send(pool: sqlx::PgPool) {
    use api::DeliveryResolution::NotAccepted;
    let fixture = Fixture::new(&pool).await;

    // Corrected before the release.
    let (revision, _) = fixture.failed_upload(1).await;
    let delivery = fixture.uploads(1).await.remove(0);
    let error = fixture.settle(&delivery, NotAccepted, "SENT", None).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let sending = fixture.of(&revision).await;
    assert_eq!((sending.state, sending.can_send), (State::Sent, false));

    // Corrected after it.
    use crate::tables_data::row_locks::{self, RowLockLevel, RowLockSpec};
    let (revision, id) = fixture.failed_upload(2).await;
    let delivery = fixture.uploads(2).await.remove(0);
    let table = fixture.channel.table_id;
    let source = crate::catalog::shared::table_source::load(&pool, table).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    row_locks::acquire_row_lock(&mut tx, &source, fixture.schema, table, 2, RowLockSpec {
        owner_module: crate::modules::einvoicing::ID.into(),
        owner_ref: delivery.submission_key.clone(),
        lock_level: RowLockLevel::Frozen,
        locked_columns: vec![],
        locked_by: Some(fixture.actor),
        reason: "dispatch".into(),
    }).await.unwrap();
    tx.commit().await.unwrap();
    fixture.settle(&delivery, NotAccepted, "FAILED", None).await.unwrap();
    assert!(fixture.of(&revision).await.can_send);
    let mut tx = pool.begin().await.unwrap();
    assert!(row_locks::list_row_locks(&mut tx, fixture.schema, table, 2).await.unwrap().is_empty());
    tx.rollback().await.unwrap();
    fixture.refresh(&fixture.upload(id).await, "SENT", None).await.unwrap();
    let late = fixture.uploads(2).await.remove(0);
    assert!(late.reconciliation.as_ref().unwrap().contradicted && late.can_reconcile);
    assert!(late.confirmed_at.is_empty() && late.archive_id.is_none());
    let mut tx = pool.begin().await.unwrap();
    assert!(row_locks::list_row_locks(&mut tx, fixture.schema, table, 2).await.unwrap().is_empty());
    tx.rollback().await.unwrap();
    let sending = fixture.of(&revision).await;
    assert_eq!((sending.state, sending.can_send, sending.needs_action), (State::Unconfirmed, false, true));
    let restored = fixture.settle(&late, api::DeliveryResolution::Accepted, "SENT", None).await.unwrap();
    assert!(!restored.confirmed_at.is_empty() && !restored.can_reconcile);
    assert_eq!(fixture.of(&revision).await.state, State::Sent);
}

#[sqlx::test(migrations = false)]
async fn a_late_report_after_a_new_send_is_shown_without_reopening_the_old_one(pool: sqlx::PgPool) {
    let fixture = Fixture::new(&pool).await;
    let (revision, id) = fixture.failed_upload(1).await;
    let delivery = fixture.uploads(1).await.remove(0);
    fixture.settle(&delivery, api::DeliveryResolution::NotAccepted, "FAILED", None).await.unwrap();
    let xml = "<Invoice>1</Invoice>";
    fixture.deliver(&fixture.ipostar, 1, &revision, xml, DeliveryStatus::Accepted, Some(("SENT", None))).await;
    fixture.refresh(&fixture.upload(id).await, "FAILED", Some("ACCEPTED")).await.unwrap();
    let old = fixture.uploads(1).await.into_iter().find(|delivery| delivery.id == id).unwrap();
    assert!(old.reconciliation.unwrap().contradicted && !old.can_reconcile);
    let sending = fixture.of(&revision).await;
    assert_eq!((sending.state, sending.can_send), (State::Sent, false));
}

#[sqlx::test(migrations = false)]
async fn a_month_without_a_final_report_needs_attention_and_never_resends(pool: sqlx::PgPool) {
    let fixture = Fixture::new(&pool).await;
    let revision = fixture.issue(1, "<A/>").await;
    let id = fixture.deliver(&fixture.ipostar, 1, &revision, "<A/>", DeliveryStatus::Accepted, Some(("QUEUED", None))).await;
    sqlx::query(
        "UPDATE einvoicing_deliveries SET created_at = CURRENT_TIMESTAMP - INTERVAL '31 days',
             next_attempt_at = CURRENT_TIMESTAMP WHERE id = $1",
    )
    .bind(id).execute(&pool).await.unwrap();
    assert!(!crate::modules::einvoicing::worker::attempt(&fixture.db).await.unwrap());
    let state = fixture.of(&revision).await;
    assert_eq!((state.state, state.needs_action, state.can_send), (State::Unconfirmed, true, false));

    // An operator may still refresh it. The profile has no archive module.
    fixture.refresh(&fixture.upload(id).await, "SENT", None).await.unwrap();
    assert_eq!(fixture.of(&revision).await.state, State::Sent);
    assert!(!crate::modules::einvoicing::worker::attempt(&fixture.db).await.unwrap());
    let delivery = fixture.uploads(1).await.remove(0);
    assert!(!delivery.confirmed_at.is_empty() && delivery.archive_id.is_none());
}

#[sqlx::test(migrations = false)]
async fn late_mls_rejection_needs_attention_without_releasing_the_invoice(pool: sqlx::PgPool) {
    let fixture = Fixture::new(&pool).await;
    let revision = fixture.issue(1, "<A/>").await;
    let id = fixture.deliver(&fixture.ipostar, 1, &revision, "<A/>", DeliveryStatus::Accepted, Some(("SENT", None))).await;
    let before = fixture.uploads(1).await.remove(0);
    fixture.refresh(&fixture.upload(id).await, "SENT", Some("REJECTED")).await.unwrap();
    let after = fixture.uploads(1).await.remove(0);
    assert_eq!(after.confirmed_at, before.confirmed_at);
    assert!(!after.can_reconcile);
    assert_eq!(after.tracking.unwrap().mls(), api::MlsStatus::Rejected);
    let sending = fixture.of(&revision).await;
    assert_eq!((sending.state, sending.can_send, sending.needs_action), (State::Sent, false, true));
    assert_eq!(fixture.needing_action(None, 10).await.0, [revision.document_id]);
}
