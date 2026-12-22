use super::*;
use common::proto::kompress::tables_data::{
    RecordDuplicateRequest, RecordDuplicateResponse, RowRestoreRequest, RowRestoreResponse,
    SaveRowVersionRequest,
};

impl Fixture {
    fn restore_request(&self, id: i64) -> RowRestoreRequest {
        RowRestoreRequest {
            profile_name: self.profile.clone(),
            table_name: "quotes".into(),
            id,
            version: 1,
            ..Default::default()
        }
    }

    async fn restore_preview(
        &self,
        request: &RowRestoreRequest,
    ) -> Result<RowRestoreResponse, tonic::Status> {
        self.service
            .preview_row_restore(authorized(self.actor, request.clone()))
            .await
            .map(tonic::Response::into_inner)
    }

    async fn restore(
        &self,
        mut request: RowRestoreRequest,
        preview: RowRestoreResponse,
    ) -> Result<RowRestoreResponse, tonic::Status> {
        request.preview_token = preview.preview_token;
        self.service
            .restore_row_version(authorized(self.actor, request))
            .await
            .map(tonic::Response::into_inner)
    }

    fn duplicate_request(&self, id: i64, revision: i64) -> RecordDuplicateRequest {
        RecordDuplicateRequest {
            profile_name: self.profile.clone(),
            table_name: "quotes".into(),
            id,
            expected_revision: revision,
            ..Default::default()
        }
    }

    async fn duplicate_preview(
        &self,
        request: &RecordDuplicateRequest,
    ) -> Result<RecordDuplicateResponse, tonic::Status> {
        self.service
            .preview_record_duplicate(authorized(self.actor, request.clone()))
            .await
            .map(tonic::Response::into_inner)
    }

    async fn duplicate(
        &self,
        mut request: RecordDuplicateRequest,
        preview: RecordDuplicateResponse,
    ) -> Result<i64, tonic::Status> {
        request.preview_token = preview.preview_token;
        Ok(self
            .service
            .duplicate_record(new_operation(self.actor, request))
            .await?
            .into_inner()
            .new_id)
    }

    async fn refresh(&self, id: i64, revision: i64) -> i64 {
        let request = self.review(id, revision, vec![], &["Sale"]);
        let preview = self.preview(&request).await.unwrap();
        self.apply(request, preview).await.unwrap()
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_changes_only_the_observation_and_never_reuses_a_proof() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let original = f.stored("quotes", id).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10001").await;
    f.refresh(id, revision).await;
    let second = f.stored("quotes", id).await;
    assert_eq!(original.0, second.0);
    assert_ne!(original.1, second.1);
    let request = f.restore_request(id);
    let preview = f.restore_preview(&request).await.unwrap();
    assert!(preview.changes.is_empty());
    assert_eq!(preview.conversions.len(), 1);
    let change = &preview.conversions[0];
    let (before, after) = (
        change.before.as_ref().unwrap(),
        change.after.as_ref().unwrap(),
    );
    assert_eq!(before.evidence_id, second.1.unwrap());
    assert_eq!(after.evidence_id, 0);
    assert!(after.evidence_created_at.is_empty());
    assert_ne!(
        after.official_observation_id,
        before.official_observation_id
    );
    assert_eq!(after.converted, before.converted);
    assert_eq!(f.conversion_count().await, 2);
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let restored = f.restore(request.clone(), preview.clone()).await.unwrap();
    assert_eq!(restored.row_revision, after.row_revision);
    let current = f.stored("quotes", id).await;
    assert_eq!(current.0, original.0);
    assert_ne!(current.1, original.1);
    assert_ne!(current.1, second.1);
    assert_eq!(f.conversion_count().await, 3);
    assert!(
        f.restore_preview(&request)
            .await
            .unwrap()
            .preview_token
            .is_empty()
    );
    assert_eq!(
        f.restore(request, preview).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restoring_a_rate_applies_the_historical_quote_to_a_later_amount() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")])
        .await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let revision = f.refresh(id, revision).await;
    let mut tax = converted_price("USD", "Sale");
    tax.name = "Tax".into();
    server::table_definition::add_table_columns(
        &f.pool,
        common::proto::kompress::table_definition::AddTableColumnsRequest {
            profile_name: f.profile.clone(),
            table_name: "quotes".into(),
            columns: vec![tax],
            ..Default::default()
        },
    ).await.unwrap();
    let edit = f.review(id, revision, vec![("Tax", money_cell("22.00", "USD"))], &[]);
    let preview = f.preview(&edit).await.unwrap();
    f.apply(edit, preview).await.unwrap();
    assert_eq!(f.stored_as("quotes", id, "Tax in EUR").await.0.as_deref(), Some("10"));
    let request = f.restore_request(id);
    let preview = f.restore_preview(&request).await.unwrap();
    assert_eq!(preview.conversions.len(), 2);
    f.restore(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
    assert_eq!(f.stored_as("quotes", id, "Tax in EUR").await.0.as_deref(), Some("20"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn scripted_automatic_mode_discards_only_a_carried_waiting_date() {
    use crate::common::{automatic_cell, manual_cell};
    use common::blueprint::ScriptEnforcement;
    use common::proto::kompress::table_script::PostTableScriptRequest;

    let f = Fixture::new().await;
    f.quotes().await;
    let mode = "Sale rate mode";
    let table_definition_id = sqlx::query_scalar(
        "SELECT t.id FROM active_table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = 'quotes'",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id, target_column: mode.into(), script: r#"(if #true "automatic" "manual")"#.into(),
        enforcement: ScriptEnforcement::Overridable.to_proto(),
        ..Default::default()
    }).await.unwrap();
    for (choice, echo) in [("ecb_for_date", false), ("ecb_for_date", true), ("manual", false), ("manual", true)] {
        let mut row = f.row("quotes", quote_row("110.00"));
        row.data.extend([(mode.into(), manual_cell(text(choice))), ("Sale rate date".into(), temporal_cell("2026-11-02").into())]);
        let (id, revision) = f.post_row(row).await.unwrap();
        let mut update = f.review(id, revision, vec![], &[]).update.unwrap();
        update.data.insert(mode.into(), automatic_cell());
        let mut invalid = update.clone();
        invalid.data.insert("Sale rate date".into(), temporal_cell("2026-11-03").into());
        assert!(f.service.put_table_data(authorized(f.actor, invalid)).await.is_err());
        if echo { update.data.insert("Sale rate date".into(), temporal_cell("2026-11-02").into()); }
        f.service.put_table_data(authorized(f.actor, update)).await.unwrap();
        assert_eq!(f.used_date(id).await, "");
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn scripted_rate_selectors_keep_manual_pins_until_a_reviewed_reset() {
    use crate::common::{automatic_cell, manual_cell};
    use common::blueprint::ScriptEnforcement;
    use common::proto::kompress::table_script::PostTableScriptRequest;

    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    let original = f.custom("2026-11-02", "USD", "1.10").await;
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "2.20").await;
    let table_definition_id = sqlx::query_scalar(
        "SELECT t.id FROM active_table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = 'quotes'",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    let mode = "Sale rate mode";
    server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id, target_column: mode.into(), script: r#"(if #true "ecb_for_date" "manual")"#.into(),
        enforcement: ScriptEnforcement::Overridable.to_proto(),
        ..Default::default()
    }).await.unwrap();
    let mut row = f.row("quotes", quote_row("110.00"));
    row.data.extend([(mode.into(), manual_cell(text("manual"))), ("Sale rate date".into(), temporal_cell("2026-11-02").into())]);
    let (id, revision) = f.post_row(row).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
    f.put("custom_rates", original, 1, vec![("foreign_units", crate::common::decimal_cell("4.40"))]).await.unwrap();
    let revision = f.refresh(id, revision).await;
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("25"));
    let reset = |revision| {
        let mut request = f.review(id, revision, vec![], &["Sale"]);
        request.update.as_mut().unwrap().data.insert(mode.into(), automatic_cell());
        request
    };
    let request = reset(revision);
    let error = f.service.put_table_data(authorized(f.actor, request.update.clone().unwrap())).await.unwrap_err();
    assert_eq!(message_key(&error), "server-conversion-final");
    let preview = f.preview(&request).await.unwrap();
    let change = &preview.conversions[0];
    assert_eq!(change.before.as_ref().unwrap().custom_rate_version, Some(2));
    let after = change.after.as_ref().unwrap();
    assert!(after.official_observation_id.is_some());
    let revision = f.apply(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("50"));
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "1.10").await;
    f.refresh(id, revision).await;
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("100"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_and_duplicate_keep_the_custom_generation_until_refresh() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    let rate = f.custom("2026-11-02", "USD", "1.10").await;
    let mut row = quote_row("110.00");
    row.extend([
        ("Sale rate mode", text("manual")),
        ("Sale rate date", temporal_cell("2026-11-02")),
    ]);
    let (id, revision) = f.post("quotes", row).await.unwrap();
    f.put(
        "custom_rates",
        rate,
        1,
        vec![(
            "foreign_units",
            CellValue {
                kind: Some(Kind::Decimal("2.20".into())),
            },
        )],
    )
    .await
    .unwrap();
    for (refresh_copied, version, expected) in [(false, 1, "100"), (true, 2, "50")] {
        let mut request = f.duplicate_request(id, revision);
        request.refresh_copied = refresh_copied;
        let preview = f.duplicate_preview(&request).await.unwrap();
        let change = &preview.rows[0].conversions[0];
        assert_eq!(change.before.as_ref().unwrap().custom_rate_version, Some(1));
        assert_eq!(
            change.after.as_ref().unwrap().custom_rate_version,
            Some(version)
        );
        let copy = f.duplicate(request, preview).await.unwrap();
        assert_eq!(f.stored("quotes", copy).await.0.as_deref(), Some(expected));
        assert_eq!(f.used_date(copy).await, "2026-11-02");
    }
    f.refresh(id, revision).await;
    let request = f.restore_request(id);
    let preview = f.restore_preview(&request).await.unwrap();
    let change = &preview.conversions[0];
    assert_eq!(change.before.as_ref().unwrap().custom_rate_version, Some(2));
    assert_eq!(change.after.as_ref().unwrap().custom_rate_version, Some(1));
    let restored = f.restore(request, preview).await.unwrap();
    let next = f.review(
        id,
        restored.row_revision,
        vec![("Price", money_cell("220.00", "USD"))],
        &[],
    );
    let preview = f.preview(&next).await.unwrap();
    let after = preview.conversions[0].after.as_ref().unwrap();
    assert_eq!(after.custom_rate_version, Some(1));
    assert_eq!(after.converted.as_ref().unwrap().amount, "200.00");
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "4.40").await;
    let mut copy = f.duplicate_request(id, restored.row_revision);
    copy.data
        .insert("Sale rate mode".into(), text("automatic").into());
    let preview = f.duplicate_preview(&copy).await.unwrap();
    let after = preview.rows[0].conversions[0].after.as_ref().unwrap();
    assert!(after.custom_rate_record_id.is_none());
    assert_eq!(after.rate_date.as_deref(), Some("2026-10-30"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_waiting_clears_the_receipt_without_accepting_the_now_available_quote() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let saved = f
        .service
        .save_row_version(authorized(
            f.actor,
            SaveRowVersionRequest {
                profile_name: f.profile.clone(),
                table_name: "quotes".into(),
                id,
                expected_revision: revision,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    f.put("quotes", id, saved.row_revision, vec![])
        .await
        .unwrap();
    let request = f.restore_request(id);
    let preview = f.restore_preview(&request).await.unwrap();
    let change = &preview.conversions[0];
    assert!(change.before.is_some() && change.after.is_none() && change.waiting);
    let restored = f.restore(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", id).await, (None, None));
    assert_eq!(f.used_date(id).await, "");
    let mut request = f.duplicate_request(id, restored.row_revision);
    let preview = f.duplicate_preview(&request).await.unwrap();
    assert!(preview.can_refresh_copied && preview.rows[0].conversions[0].waiting);
    let copy = f.duplicate(request.clone(), preview).await.unwrap();
    assert_eq!(f.stored("quotes", copy).await, (None, None));
    request.refresh_copied = true;
    let preview = f.duplicate_preview(&request).await.unwrap();
    let copy = f.duplicate(request, preview).await.unwrap();
    assert_eq!(f.stored("quotes", copy).await.0.as_deref(), Some("100"));
    assert_eq!(f.conversion_count().await, 2);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_reprices_changed_selection_and_rejects_stale_refresh_and_generated_inputs() {
    let f = Fixture::new().await;
    let mut price = converted_price("", "Sale");
    price.row_currency = Some(RowCurrencyDefinition {
        fill: CurrencyFill::Manual as i32,
        ..Default::default()
    });
    f.create("quotes", vec![quote_date(), rate("Sale", "", "EUR"), price]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let mut row = quote_row("110.00");
    row.push(("currency", text("USD")));
    let (id, revision) = f.post("quotes", row).await.unwrap();
    let mut request = f.duplicate_request(id, revision);
    assert_eq!(
        f.duplicate_preview(&request).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    f.grant_rates().await;
    for (name, value) in [
        ("Price in EUR", money_cell("1.00", "EUR")),
        ("Price in EUR conversion", link(1)),
        ("Sale", link(1)),
        ("Sale rate date", temporal_cell("2026-10-30")),
    ] {
        request.data = f.row("quotes", vec![(name, value)]).data;
        assert_eq!(
            f.duplicate_preview(&request).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "4.40").await;
    publish_ecb_rate(&f.pool, "2026-10-30", "CZK", "25").await;
    for (inputs, expected) in [
        (vec![("Price", money_cell("220.00", "USD"))], "200"),
        (vec![("Quote date", temporal_cell("2026-11-03"))], "25"),
        (
            vec![
                ("Sale rate mode", text("ecb_for_date")),
                ("Sale rate date", temporal_cell("2026-11-02")),
            ],
            "25",
        ),
        (
            vec![
                ("Price", money_cell("250.00", "CZK")),
                ("currency", text("CZK")),
            ],
            "10",
        ),
    ] {
        request.data = f.row("quotes", inputs).data;
        let preview = f.duplicate_preview(&request).await.unwrap();
        assert!(preview.can_refresh_copied);
        assert_eq!(
            preview.rows[0].conversions[0]
                .after
                .as_ref()
                .unwrap()
                .evidence_id,
            0
        );
        let copy = f.duplicate(request.clone(), preview).await.unwrap();
        assert_eq!(f.stored("quotes", copy).await.0.as_deref(), Some(expected));
    }
    request.data.clear();
    request.refresh_copied = true;
    let preview = f.duplicate_preview(&request).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20001").await;
    assert_eq!(
        f.duplicate(request, preview).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(f.conversion_count().await, 5);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restore_replays_the_selected_publication_date_through_a_renamed_selector() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.quotes().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "2.20").await;
    let mut row = quote_row("110.00");
    row.extend([
        ("Sale rate mode", text("ecb_for_date")),
        ("Sale rate date", temporal_cell("2026-11-02")),
    ]);
    let (id, revision) = f.post("quotes", row).await.unwrap();
    let edit = f.review(
        id,
        revision,
        vec![("Sale rate mode", text("automatic"))],
        &[],
    );
    let preview = f.preview(&edit).await.unwrap();
    f.apply(edit, preview).await.unwrap();
    assert_eq!(f.used_date(id).await, "2026-10-30");
    crate::common::set_single_column_alias(
        &f.pool,
        crate::common::SingleColumnAliasChange {
            profile_name: f.profile.clone(),
            table_name: "quotes".into(),
            old_column_name: "Sale rate mode".into(),
            new_column_name: "Selection".into(),
        },
    )
    .await
    .unwrap();
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "4.40").await;
    let request = f.restore_request(id);
    let preview = f.restore_preview(&request).await.unwrap();
    assert!(
        preview
            .changes
            .iter()
            .any(|change| change.column == "Selection" && change.after == Some(text("ecb_for_date")))
    );
    f.restore(request, preview).await.unwrap();
    assert_eq!(f.used_date(id).await, "2026-11-02");
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("50"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restoring_or_duplicating_lines_reviews_the_final_owned_total() {
    use super::inherited::{from_owner, line, owned};
    use super::scripts::{read, script, total};
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale"), total()])
        .await.unwrap();
    owned(&f, "items", from_owner("Sale", "USD", "Sale")).await.unwrap();
    script(&f, "quotes", r#"(steel_related_aggregate "sum" "items" "Price in EUR" "items")"#).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (id, _) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (item, _) = f.post("items", line(id, "55.00")).await.unwrap();
    let header = read(&f, "quotes", id).await;
    assert_eq!(header.data["Total"], "50.00");
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let revision = f.refresh(id, header.data["row_revision"].parse().unwrap()).await;
    let mut request = f.restore_request(id);
    request.version = header.row_version;
    request.include_owned = true;
    let restore = f.restore_preview(&request).await.unwrap();
    assert!(restore.changes.iter().any(|change| change.column == "Total"
        && change.before == Some(money_cell("25.00", "EUR"))
        && change.after == Some(money_cell("50.00", "EUR"))));
    let duplicate = f.duplicate_request(id, revision);
    let review = f.duplicate_preview(&duplicate).await.unwrap();
    assert!(!review.rows[0].changes.iter().any(|change| change.column == "Total"));
    assert_eq!(f.stored("quotes", id).await.0.as_deref(), Some("50"));
    assert_eq!(f.stored("items", item).await.0.as_deref(), Some("25"));
    assert_eq!(read(&f, "quotes", id).await.data["Total"], "25.00");
    assert_eq!(f.conversion_count().await, 4);

    let copy = f.duplicate(duplicate, review).await.unwrap();
    assert_eq!(read(&f, "quotes", copy).await.data["Total"], "25.00");
    let restored = f.restore(request, restore).await.unwrap();
    let original = read(&f, "quotes", id).await;
    assert_eq!(original.data["row_revision"], restored.row_revision.to_string());
    assert_eq!(original.data["Total"], "50.00");
    assert_eq!(f.stored("items", item).await.0.as_deref(), Some("50"));
    assert_eq!(read(&f, "quotes", copy).await.data["Total"], "25.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_posts_the_completed_invoice_once_and_records_its_final_revision_for_retries() {
    use super::inherited::{from_owner, line, owned};
    use super::scripts::{read, script, total};
    use common::proto::kompress::table_definition::{LedgerPostingDefinition, LedgerPostingDirection};
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("accounts", vec![
        column("Name", "text"),
        ColumnDefinition { name: "Balance".into(), quantity_ledger: true, ..total() },
    ]).await.unwrap();
    let (account, _) = f.post("accounts", vec![("Name", text("Income"))]).await.unwrap();
    let mut invoice_total = total();
    invoice_total.ledger_postings.push(LedgerPostingDefinition {
        link_column: "Account".into(), target_column: "Balance".into(),
        date_column: String::new(), direction: LedgerPostingDirection::Add.into(),
    });
    f.create("quotes", vec![
        quote_date(), rate("Sale", "USD", "EUR"), column("Account", "link(accounts)"), invoice_total,
    ]).await.unwrap();
    owned(&f, "items", from_owner("Sale", "USD", "Sale")).await.unwrap();
    script(&f, "quotes", r#"(steel_related_aggregate "sum" "items" "Price in EUR" "items")"#).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (id, _) = f.post("quotes", vec![
        ("Quote date", temporal_cell("2026-11-02")), ("Account", link(account)),
    ]).await.unwrap();
    for amount in ["55.00", "11.00"] {
        f.post("items", line(id, amount)).await.unwrap();
    }
    let source = read(&f, "quotes", id).await;
    assert_eq!(source.data["Total"], "60.00");
    let mut duplicate = f.duplicate_request(id, source.data["row_revision"].parse().unwrap());
    duplicate.refresh_copied = true;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    let preview = f.duplicate_preview(&duplicate).await.unwrap();
    let root = &preview.rows[0];
    assert!(root.changes.iter().any(|change| change.column == "Total"
        && change.before == Some(money_cell("60.00", "EUR"))
        && change.after == Some(money_cell("30.00", "EUR"))));
    assert_eq!(root.movements.len(), 1);
    assert_eq!(root.movements[0].target_id, Some(account));
    assert_eq!(root.movements[0].value, Some(money_cell("30.00", "EUR")));
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "60.00");

    duplicate.preview_token = preview.preview_token;
    let request = new_operation(f.actor, duplicate.clone());
    let key = request.metadata().get("idempotency-key").unwrap().to_str().unwrap().parse::<Uuid>().unwrap();
    let mut retry = authorized(f.actor, duplicate);
    *retry.metadata_mut() = request.metadata().clone();
    let copy = f.service.duplicate_record(request).await.unwrap().into_inner().new_id;
    assert_eq!(f.service.duplicate_record(retry).await.unwrap().into_inner().new_id, copy);
    let saved = read(&f, "quotes", copy).await;
    assert_eq!(saved.data["Total"], "30.00");
    let (revision, count): (i64, i64) = sqlx::query_as(
        "SELECT result.row_revision,
                (SELECT COUNT(*) FROM quantity_ledger movement
                 JOIN table_definitions t ON t.id = movement.source_table_definition_id
                 JOIN schemas s ON s.id = t.schema_id AND s.id = movement.schema_id
                 WHERE s.name = result.profile_name AND t.table_name = result.table_name
                   AND movement.source_row_id = result.inserted_id)
         FROM table_data_post_idempotency result WHERE result.actor_id = $1 AND result.idempotency_key = $2",
    ).bind(f.actor).bind(key).fetch_one(&f.pool).await.unwrap();
    assert_eq!(revision.to_string(), saved.data["row_revision"]);
    assert_eq!(count, 1);
    assert_eq!(read(&f, "accounts", account).await.data["Balance"], "90.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn owner_restore_requires_its_items_and_a_duplicate_follows_its_new_owner() {
    use super::inherited::{from_owner, line, owned};
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR"), converted_price("USD", "Sale")])
        .await
        .unwrap();
    owned(&f, "items", from_owner("Sale", "USD", "Sale"))
        .await
        .unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", quote_row("110.00")).await.unwrap();
    let (item, _) = f.post("items", line(id, "55.00")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    f.refresh(id, revision).await;
    let mut request = f.restore_request(id);
    assert_eq!(
        message_key(&f.restore_preview(&request).await.unwrap_err()),
        "server-conversion-restore-children"
    );
    assert_eq!(f.stored("items", item).await.0.as_deref(), Some("25"));
    request.include_owned = true;
    let preview = f.restore_preview(&request).await.unwrap();
    let header = preview.conversions[0].after.as_ref().unwrap();
    let detail = preview.items[0].conversions[0].after.as_ref().unwrap();
    assert_eq!(
        header.official_observation_id,
        detail.official_observation_id
    );
    assert_eq!(detail.converted.as_ref().unwrap().amount, "50.00");
    let restored = f.restore(request, preview).await.unwrap();
    assert_eq!(f.stored("items", item).await.0.as_deref(), Some("50"));
    let mut duplicate = f.duplicate_request(id, restored.row_revision);
    duplicate.refresh_copied = true;
    let review = f.duplicate_preview(&duplicate).await.unwrap();
    let child = review
        .rows
        .iter()
        .find(|row| row.table_name == "items")
        .unwrap();
    assert_eq!(
        child.conversions[0]
            .after
            .as_ref()
            .unwrap()
            .converted
            .as_ref()
            .unwrap()
            .amount,
        "25.00"
    );
    let copy = f.duplicate(duplicate, review).await.unwrap();
    let names = load_display_to_physical_map(&f.pool, &f.profile, "items").await;
    let copied_item = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM "{}"."items" WHERE "{}" = $1 AND NOT deleted"#,
        f.profile, names["Invoice"],
    )))
    .bind(copy)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_ne!(copied_item, item);
    assert_eq!(
        f.stored("items", copied_item).await.0.as_deref(),
        Some("25")
    );
    assert_eq!(f.stored("items", item).await.0.as_deref(), Some("50"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn restoring_and_duplicating_a_header_preserves_the_quote_without_a_money_proof() {
    let f = Fixture::new().await;
    f.grant_rates().await;
    f.create("quotes", vec![quote_date(), rate("Sale", "USD", "EUR")]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (id, revision) = f.post("quotes", vec![("Quote date", temporal_cell("2026-11-02"))]).await.unwrap();
    let original = f.acceptance("quotes", id, "Sale").await.unwrap();
    let evidence = f.service.get_table_data(authorized(f.actor, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "rate_evidence".into(), id: original,
    })).await.unwrap().into_inner();
    assert_eq!(evidence.data["rate_date"], "2026-10-30");

    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2.20").await;
    f.refresh(id, revision).await;
    let replacement = f.acceptance("quotes", id, "Sale").await.unwrap();
    assert_ne!(original, replacement);
    let request = f.restore_request(id);
    let preview = f.restore_preview(&request).await.unwrap();
    assert_eq!(preview.conversions.len(), 1);
    let change = &preview.conversions[0];
    assert_eq!(change.rate_column, "Sale");
    assert!(change.amount_column.is_empty() && change.before.is_none() && change.after.is_none());
    let latest = change.before_rate.clone().unwrap();
    let historical = change.after_rate.clone().unwrap();
    assert_ne!(latest.official_observation_id, historical.official_observation_id);
    let restored = f.restore(request, preview).await.unwrap();
    assert_eq!(f.acceptance("quotes", id, "Sale").await, Some(original));

    for (refresh, quote) in [(false, &historical), (true, &latest)] {
        let mut copy = f.duplicate_request(id, restored.row_revision);
        copy.refresh_copied = refresh;
        let preview = f.duplicate_preview(&copy).await.unwrap();
        assert!(preview.can_refresh_copied);
        let change = &preview.rows[0].conversions[0];
        assert_eq!(change.before_rate.as_ref(), Some(&historical));
        assert_eq!(change.after_rate.as_ref(), Some(quote));
        let new_id = f.duplicate(copy, preview).await.unwrap();
        let accepted = f.acceptance("quotes", new_id, "Sale").await.unwrap();
        assert_eq!(accepted == original, !refresh);
    }
    assert_eq!(f.acceptance("quotes", id, "Sale").await, Some(original));
    assert_eq!(f.conversion_count().await, 0);
}
