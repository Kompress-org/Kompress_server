use super::*;

impl Sandbox<'_> {
    async fn round_trip(&self) {
        let sent = self.build("SELF", self.participant, Case::Mixed).await;
        self.send(&sent, Outcome::Delivered).await;
        let number = format!("K-{}-SELF", self.run);
        let doc = self.inbox(&number).await;
        verify_receipt(
            self.db,
            doc.id,
            self.participant,
            &number,
            Some(&sent.check.xml),
        )
        .await;
        report_line!("XML byte comparison OK");
        compare::round_trip(self.db, &sent, doc.record_id.unwrap()).await;
    }

    async fn credit_note(&self) {
        let original = self.build("RETURN", "0245:9999999999", Case::Single).await;
        self.send(&original, Outcome::Delivered).await;
        let note = invoices::credit_note(self.db, &original, self.date).await;
        self.validate_document(&note).await;
        self.send(&note, Outcome::Delivered).await;
    }

    async fn outcome(&self, receiver: &str, expected: Outcome) {
        let sent = self.build(tax_id(receiver), receiver, Case::Single).await;
        self.send(&sent, expected).await;
    }

    async fn invalid(&self) {
        let sent = self.build("INVALID", self.participant, Case::Invalid).await;
        assert!(
            !sent.check.can_send
                && sent
                    .check
                    .issues
                    .iter()
                    .any(|i| i.severity() == api::Severity::Error && i.path == "cbc:BuyerReference")
        );
        let result = self.submit(&sent, false).await;
        assert!(result.delivery.is_none() && !result.check.unwrap().can_send);
        assert!(
            checked(
                "invalid history",
                service::list_deliveries(self.db, PROFILE, CHANNEL, sent.id).await
            )
            .is_empty()
        );
    }

    async fn duplicate(&self) {
        let sent = self.build("DUP", "0245:9999999999", Case::Single).await;
        let first = self.send(&sent, Outcome::Delivered).await;
        let blocked = self.submit(&sent, false).await;
        assert!(blocked.delivery.is_none() && blocked.check.unwrap().already_sent);
        let retry = self.submit(&sent, true).await;
        let check = retry.check.expect("Missing resend check");
        assert!(check.can_send, "Resend blocked{}", report::issues(&check));
        let again = retry.delivery.expect("Missing resend attempt");
        assert_eq!(again.http_status, 409);
        assert_eq!(again.status(), api::DeliveryStatus::Unconfirmed);
        assert!(again.response.contains("DUPLICATE_INVOICE_REF"));
        assert!(again.provider_document_id == first.provider_document_id);
        let history = checked(
            "duplicate history",
            service::list_deliveries(self.db, PROFILE, CHANNEL, sent.id).await,
        );
        assert_eq!(history.len(), 2);
        assert_eq!(
            history
                .iter()
                .filter(|d| d.status() == api::DeliveryStatus::Accepted)
                .count(),
            1
        );
    }

    async fn inject(&self, label: &str, fixture: &str) -> api::ReceivedDocument {
        let number = format!("K-{}-{label}", self.run);
        let xml = fixture
            .replace("{NUMBER}", &number)
            .replace("{DIC}", tax_id(self.participant));
        sleep(Duration::from_millis(334)).await;
        let response = checked(
            "sandbox injection",
            self.client
                .post(format!("{IPOSTAR_ENDPOINT}/sandbox/inbox"))
                .header("Content-Type", "application/xml")
                .body(xml.clone())
                .send()
                .await,
        );
        sleep(Duration::from_millis(334)).await;
        assert_eq!(response.status(), reqwest::StatusCode::CREATED);
        let doc = self.inbox(&number).await;
        assert!(doc.settled && doc.receiver_participant_id == self.participant);
        let stored = checked(
            "stored invoice",
            service::get_received(
                self.db,
                &api::GetReceivedDocumentRequest {
                    profile_name: PROFILE.into(),
                    channel: CHANNEL.into(),
                    id: doc.id,
                },
            )
            .await,
        );
        assert!(stored.xml == xml);
        doc
    }

    async fn count(&self, number: &str) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM inbox_invoices WHERE number = $1")
            .bind(number)
            .fetch_one(&mut *self.db.acquire().await.unwrap())
            .await
            .unwrap()
    }

    async fn foreign(&self) {
        let doc = self
            .inject("FOREIGN", include_str!("../fixtures/foreign.xml"))
            .await;
        assert!(doc.import_error.is_empty(), "Import failed: {}", doc.import_error);
        compare::supplier(self.db, doc.record_id.expect("Missing EUR invoice"), "EUR").await;
    }

    async fn usd(&self) {
        let doc = self.inject("USD", include_str!("../fixtures/usd.xml")).await;
        assert!(doc.import_error.is_empty(), "Import failed: {}", doc.import_error);
        compare::supplier(self.db, doc.record_id.expect("Missing USD invoice"), "USD").await;
    }

    async fn repeat(&self) {
        let doc = self
            .inject("REPEAT", include_str!("../fixtures/foreign.xml"))
            .await;
        assert!(doc.record_id.is_some(), "First import failed: {}", doc.import_error);
        // Without its saved position the inbox offers the same document again.
        checked(
            "inbox position",
            sqlx::query("UPDATE einvoicing_channels SET inbox_cursor = NULL WHERE name = $1")
                .bind(CHANNEL)
                .execute(&mut *self.db.acquire().await.unwrap())
                .await,
        );
        assert!(
            receive(self.db, self.actor, Some(&doc.document_id))
                .await
                .is_none()
        );
        assert_eq!(self.count(&doc.document_id).await, 1);
    }
}

pub(super) async fn run(s: Sandbox<'_>) -> bool {
    // A long-lived account can have many pages. Drain them before starting
    // the per-scenario timeouts, using the same durable cursor as the app.
    let baseline = AssertUnwindSafe(receive(s.db, s.actor, None))
        .catch_unwind()
        .await;
    let mut report = report::Report::default();
    let ready = baseline.is_ok();
    report.record("Initial inbox scan", baseline.map(|_| ()));
    if !ready {
        report_line!("Stopped. Nothing was sent, because no later receipt could pass.");
        return report.finish();
    }
    for case in invoices::CASES {
        report.scenario(&format!("Validate {case:?}"), s.validate(case)).await;
    }
    report.scenario("Mixed rates to own inbox", s.round_trip()).await;
    report.scenario("Deliver invoice and credit one chair", s.credit_note()).await;
    report.scenario(
        "Failed with reason",
        s.outcome("0245:9999999998", Outcome::Failed),
    )
    .await;
    report.scenario(
        "Rejected with reason",
        s.outcome("0245:9999999997", Outcome::Rejected),
    )
    .await;
    report.scenario("Invalid invoice blocked", s.invalid()).await;
    report.scenario("Duplicate number refused", s.duplicate()).await;
    report.scenario("Supplier totals preserved", s.foreign()).await;
    report.scenario("USD invoice stays in USD", s.usd()).await;
    report.scenario("Receive twice", s.repeat()).await;
    report.finish()
}
