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

    async fn exchange(&self, label: &str, case: Case) {
        let sent = self.build(label, self.participant, case).await;
        self.send(&sent, Outcome::Delivered).await;
        let number = format!("K-{}-{label}", self.run);
        let doc = self.inbox(&number).await;
        verify_receipt(self.db, doc.id, self.participant, &number, Some(&sent.check.xml)).await;
        compare::document(self.db, &sent, doc.record_id.unwrap(), case).await;
    }

    async fn credit_note(&self) {
        let original = self.build("RETURN", "0245:9999999999", Case::Single).await;
        self.send(&original, Outcome::Delivered).await;
        let note = invoices::credit_note(self.db, &original, self.date).await;
        self.validate_document(&note).await;
        self.send(&note, Outcome::Delivered).await;
    }

    async fn correction(&self) {
        let receiver = "0245:9999999999";
        let original = self.build("ORIGINAL", receiver, Case::Single).await;
        self.send(&original, Outcome::Delivered).await;
        // A sandbox receipt never seals the original or enables the production draft action.
        let corrected = self.build("CORRECTION", receiver, Case::Correction(original.id)).await;
        self.validate_document(&corrected).await;
        self.send(&corrected, Outcome::Delivered).await;
    }

    async fn outcome(&self, receiver: &str, expected: Outcome) {
        let sent = self.build(tax_id(receiver), receiver, Case::Single).await;
        self.send(&sent, expected).await;
    }

    async fn invalid(&self) {
        let sent = self.build("INVALID", self.participant, Case::Invalid).await;
        use common::proto::kompress::tables_data::RowFreezeState;
        assert!(sent.check.requires_provider_validation);
        if sent.check.official_validation.as_ref().is_some_and(|report| {
            report.issues.iter().any(|issue| issue.severity() == api::Severity::Error)
        }) {
            assert!(!sent.check.can_send);
            assert_eq!(sent.check.freeze_state(), RowFreezeState::Open);
        } else {
            assert!(sent.check.can_send, "{}", report::issues(&sent.check));
            assert_eq!(sent.check.freeze_state(), RowFreezeState::Frozen);
            // Exercise the sandbox validation endpoint without ever submitting the invalid invoice.
            let report = self.validation_report(&sent).await;
            assert!(!report.accepted, "Provider accepted an invoice without a buyer or order reference");
        }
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
        let first = self.submit(&sent).await.delivery.unwrap();
        assert_eq!(first.status(), api::DeliveryStatus::Submitted);
        let blocked = self.submit(&sent).await;
        assert!(blocked.delivery.is_none() && blocked.check.unwrap().already_sent);
        let history = checked(
            "duplicate history",
            service::list_deliveries(self.db, PROFILE, CHANNEL, sent.id).await,
        );
        assert_eq!(history, vec![first.clone()]);
        track(self.db, first.id, Outcome::Delivered).await;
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
        crate::modules::einvoicing::tests::database::matching_ids(
            self.db, "received_invoices", "Number", number,
        ).await.len() as i64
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
    for code in invoices::TYPES {
        report.scenario(&format!("Round trip {code}"), s.exchange(code, Case::Kind(code))).await;
    }
    for (label, case) in [
        ("FULL380", Case::Full("380")), ("FULL381", Case::Full("381")),
        ("SEPA", Case::Sepa), ("ADVANCE", Case::Advance),
    ] {
        report.scenario(label, s.exchange(label, case)).await;
    }
    for (category, reason) in [
        ("Z", ""), ("E", "VATEX-EU-132"), ("AE", "VATEX-EU-AE"),
        ("K", "VATEX-EU-IC"), ("G", "VATEX-EU-G"), ("O", "VATEX-EU-O"),
    ] {
        report.scenario(&format!("VAT {category}"), async {
            let sent = s.build(&format!("VAT-{category}"), s.participant, Case::Vat(category, reason)).await;
            assert!(sent.check.issues.is_empty(), "{}", report::issues(&sent.check));
            s.validate_document(&sent).await;
        }).await;
    }
    for case in invoices::CASES {
        report.scenario(&format!("Validate {case:?}"), s.validate(case)).await;
    }
    report.scenario("Mixed rates to own inbox", s.round_trip()).await;
    report.scenario("Deliver invoice and credit one chair", s.credit_note()).await;
    report.scenario("Correct the buyer address", s.correction()).await;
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
    report.scenario("Second send blocked while waiting", s.duplicate()).await;
    report.scenario("Supplier totals preserved", s.foreign()).await;
    report.scenario("USD invoice stays in USD", s.usd()).await;
    report.scenario("Receive twice", s.repeat()).await;
    report.finish()
}
