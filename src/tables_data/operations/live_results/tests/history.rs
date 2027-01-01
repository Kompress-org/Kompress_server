use super::*;
use crate::auth::rbac;
use crate::tables_data::operations::{owner_move, put_table_data::put_table_data_attempt, record_versions};
use common::proto::kompress::tables_data::{
    GetRecordVersionRequest, OwnerMoveReview,
};

impl Fixture {
    pub(super) async fn history(&self, table: &str, id: i64) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM record_versions WHERE table_id = $1 AND row_id = $2")
            .bind(self.ids(table).await.1).bind(id).fetch_one(self.pool.pool()).await.unwrap()
    }

    async fn save(&self, actor: Uuid, table: &str, id: i64) -> i64 {
        use common::proto::kompress::tables_data::{CreateRecordVersionRequest, SetRecordVersionPolicyRequest};
        record_versions::set_policy(&self.pool, SetRecordVersionPolicyRequest {
            profile_name: PROFILE.into(), table_name: table.into(), manual: true, ..Default::default()
        }).await.unwrap();
        record_versions::manual(&self.pool, actor, "accountant", CreateRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: table.into(), id,
            name: "Reviewed".into(), operation_id: Uuid::new_v4().to_string(),
            version_review_token: get_table_data(&self.pool, GetTableDataRequest {
                profile_name: PROFILE.into(), table_name: table.into(), id,
            }).await.unwrap().version_review_token,
            expected_revision: self.revision(table, id).await,
        }).await.unwrap().version_id
    }

    async fn saved_int(&self, table: &str, id: i64, version: i64, column: &str) -> i64 {
        let graph = record_versions::open(&self.pool, "accountant", self.ids(table).await.1,
            GetRecordVersionRequest { profile_name: PROFILE.into(), table_name: table.into(), id, version_id: version },
        ).await.unwrap();
        let field = graph.members[0].fields.iter().find(|f| f.name == column).unwrap();
        let Some(Kind::Integer(value)) = field.value.as_ref().unwrap().kind else { panic!() };
        value
    }

    async fn order(&self, sum: bool) -> [i64; 3] {
        self.define("product", vec![column("price", "int")]).await;
        self.define(
            "orders",
            vec![column("name", "text"), column("total", "int")],
        )
        .await;
        self.define(
            "line",
            vec![
                column("orders", "link(orders)"),
                column("product", "link(product)"),
                linked_value("price", "product", "price"),
                column("quantity", "int"),
                column("amount", "int"),
            ],
        )
        .await;
        self.own("line", "orders").await;
        self.formula(
            "line",
            "amount",
            r#"(decimal-mul (steel_get_column "price") (steel_get_column "quantity"))"#,
        )
        .await;
        if sum {
            self.formula(
                "orders",
                "total",
                r#"(steel_related_aggregate "sum" "line" "amount" "line")"#,
            )
            .await;
        }
        let product = self.insert("product", vec![("price", int(10))]).await;
        let order = self.insert("orders", vec![("name", text("A"))]).await;
        let line = self
            .insert(
                "line",
                vec![
                    ("orders", link(order)),
                    ("product", link(product)),
                    ("quantity", int(2)),
                ],
            )
            .await;
        // Both rows are referenced independently of user history.
        self.define(
            "pins",
            vec![
                copied("orders", "link(orders)"),
                copied("line", "link(line)"),
            ],
        )
        .await;
        self.insert("pins", vec![("orders", link(order)), ("line", link(line))])
            .await;
        [product, order, line]
    }

    async fn price_change(&self, [product, order, line]: [i64; 3]) {
        let owner = self.history("orders", order).await;
        let child = self.history("line", line).await;
        assert_eq!(self.read("line", line, "amount").await, "20");
        self.update("product", product, vec![("price", int(12))])
            .await;
        assert_eq!(self.read("line", line, "price").await, "12");
        assert_eq!(self.read("line", line, "amount").await, "24");
        assert_eq!(self.history("line", line).await, child);
        assert_eq!(self.history("orders", order).await, owner);
    }
}

#[sqlx::test(migrations = false)]
async fn price_and_amount_follow_without_changing_business_history(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.price_change(f.order(false).await).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn saving_the_owner_captures_the_settled_line_once(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let rows @ [_, order, line] = f.order(true).await;
    f.price_change(rows).await;
    assert_eq!(f.read("orders", order, "total").await, "24");
    let version = f.save(editor(&f).await, "orders", order).await;
    assert_eq!(f.saved_int("orders", order, version, "total").await, 24);
    let graph = record_versions::open(&f.pool, "accountant", f.ids("orders").await.1,
        GetRecordVersionRequest { profile_name: PROFILE.into(), table_name: "orders".into(), id: order, version_id: version },
    ).await.unwrap();
    let mut lines = graph.members.iter().filter(|m| !m.baseline && m.table_name == "line" && m.row_id == line);
    let child = lines.next().unwrap();
    assert!(lines.next().is_none());
    for (column, expected) in [("price", 12), ("amount", 24)] {
        let field = child.fields.iter().find(|field| field.name == column).unwrap();
        assert_eq!(field.value.as_ref().unwrap().kind, Some(Kind::Integer(expected)));
    }
    assert_eq!(f.history("line", line).await, 0);
}

#[sqlx::test(migrations = false)]
async fn quantity_edit_does_not_save_history_for_referenced_lines_or_owners(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let rows @ [_, order, line] = f.order(true).await;
    f.price_change(rows).await;
    f.update("line", line, vec![("quantity", int(3))]).await;
    for (table, id) in [("line", line), ("orders", order)] {
        let history = f.history(table, id).await;
        assert_eq!(history, 0);
    }
    assert_eq!(f.read("line", line, "amount").await, "36");
    assert_eq!(f.read("orders", order, "total").await, "36");
}

pub(super) async fn editor(f: &Fixture) -> Uuid {
    let actor = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ('editor', 'accountant', 'SK') RETURNING id",
    ).fetch_one(f.pool.pool()).await.unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read'), ('accountant', $1, 'update')",
    ).bind(rbac::profile_object(PROFILE)).execute(f.pool.pool()).await.unwrap();
    if rbac::init_rbac(&f.pool).await.is_err() {
        rbac::reload(&f.pool).await.unwrap();
    }
    actor
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn payment_refusal_uses_only_readable_invoice_display_columns(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    for (table, columns, display) in [
        ("firms", vec![column("Name", "text")], vec!["Name"]),
        ("buyers", vec![column("Firm", "link(firms)")], vec!["Firm"]),
        (
            "invoices",
            vec![column("Buyer", "link(buyers)"), column("Number", "text"), column("Direction", "text")],
            vec!["Number", "Buyer", "Direction"],
        ),
    ] {
        post_table_definition(&f.pool, PostTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            columns,
            row_display_columns: display.into_iter().map(str::to_owned).collect(),
            ..Default::default()
        }).await.unwrap();
    }
    f.define("payments", vec![column("Invoice", "link(invoices)")]).await;
    let firm = f.insert("firms", vec![("Name", text("Acme"))]).await;
    let buyer = f.insert("buyers", vec![("Firm", link(firm))]).await;
    let invoice = f.insert("invoices", vec![
        ("Buyer", link(buyer)), ("Number", text("1508")), ("Direction", text("outgoing")),
    ]).await;
    let payment = f.insert("payments", vec![("Invoice", link(invoice))]).await;
    let selected = get_table_data(&f.pool, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "payments".into(), id: payment,
    }).await.unwrap();
    let label = selected.resolved_links["Invoice"].effective.as_ref().unwrap().row_display_values.join(" ");
    assert_eq!(label, "1508 Acme outgoing");
    let actor = editor(&f).await;
    let refusal = async || {
        delete_table_data(&f.pool, DeleteTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "invoices".into(),
            record_id: invoice,
            expected_revision: f.revision("invoices", invoice).await,
        }, &f.indexer, Some(actor)).await.unwrap_err()
    };
    let error = refusal().await;
    assert!(error.message().contains(label.as_str()), "{error}");
    assert!(error.message().contains("payments") && error.message().contains(&payment.to_string()));

    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND action = 'read'")
        .execute(&f.pool).await.unwrap();
    for table in ["invoices", "payments", "buyers"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')")
            .bind(rbac::table_object(PROFILE, table)).execute(&f.pool).await.unwrap();
        rbac::reload(&f.pool).await.unwrap();
        let error = refusal().await;
        if table == "invoices" {
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-row-has-lookup-references");
            assert!(!error.message().contains("payments"));
        } else {
            assert!(error.message().contains("1508 outgoing"), "{error}");
        }
        assert!(!error.message().contains("Acme"));
    }
}

async fn review(f: &Fixture, actor: Uuid, id: i64, order: i64) {
    let link = CellWrite {
        operation: Some(Operation::AcceptLink(AcceptLink {
            id: order, reviewed_revision: f.revision("orders", order).await,
        })),
    };
    let request = PutTableDataRequest {
        profile_name: PROFILE.into(),
        table_name: "receipt".into(),
        id,
        expected_revision: f.revision("receipt", id).await,
        data: [("orders".into(), link)].into(),
    };
    let mut review = OwnerMoveReview::default();
    for apply in [false, true] {
        let (_, preview) = owner_move::run_locked(
            owner_move::begin_review(&f.pool).await.unwrap(),
            &f.pool,
            &f.indexer,
            request.clone(),
            actor,
            "UTC",
            None,
            None,
            review.clone(),
            apply,
        )
        .await
        .unwrap();
        review.preview_token = preview.preview_token;
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn copied_total_stays_on_its_edge_until_review(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let rows @ [product, order, _] = f.order(true).await;
    let mut total = linked_value("copied", "orders", "total");
    total.linked_value.as_mut().unwrap().mode = LinkMode::Copied.into();
    f.define(
        "receipt",
        vec![
            copied("orders", "link(orders)"),
            total,
            column("fee", "int"),
            column("due", "int"),
        ],
    )
    .await;
    f.formula(
        "receipt",
        "due",
        r#"(decimal-add (steel_get_column "orders" "total") (steel_get_column "fee"))"#,
    )
    .await;
    let id = f
        .insert("receipt", vec![("orders", link(order)), ("fee", int(1))])
        .await;
    f.price_change(rows).await;
    f.update("receipt", id, vec![("fee", int(2))]).await;
    let row = get_table_data(
        &f.pool,
        GetTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "receipt".into(),
            id,
        },
    )
    .await
    .unwrap();
    assert_eq!(row.data["copied"], "20");
    assert_eq!(row.data["due"], "22");
    assert_eq!(
        row.resolved_links["orders"].effective.as_ref().unwrap().data["total"],
        "20"
    );
    let actor = editor(&f).await;
    let saved = f.save(actor, "receipt", id).await;
    record_versions::set_policy(&f.pool, common::proto::kompress::tables_data::SetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "receipt".into(), expected_revision: 1, manual: true,
        script: r#"(when (changed? "due") (create-version "Due changed"))"#.into(),
        ..Default::default()
    }).await.unwrap();
    review(&f, actor, id, order).await;
    assert_eq!(f.history("receipt", id).await, 1);
    assert_eq!(f.read("receipt", id, "copied").await, "24");
    assert_eq!(f.read("receipt", id, "due").await, "26");
    f.update("product", product, vec![("price", int(15))]).await;
    f.update("receipt", id, vec![("fee", int(3))]).await;
    assert_eq!(f.read("receipt", id, "copied").await, "24");
    assert_eq!(f.read("receipt", id, "due").await, "27");
    assert_eq!(f.saved_int("receipt", id, saved, "copied").await, 20);
    assert_eq!(f.saved_int("receipt", id, saved, "due").await, 22);
    assert_eq!(f.history("receipt", id).await, 2);
    review(&f, actor, id, order).await;
    assert_eq!(f.history("receipt", id).await, 2);
    assert_eq!(f.read("receipt", id, "copied").await, "30");
    assert_eq!(f.read("receipt", id, "due").await, "33");
}

#[sqlx::test(migrations = false)]
async fn a_first_formula_cannot_fill_a_field_that_was_empty_when_copied(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("product", vec![column("price", "int")]).await;
    f.define(
        "offer",
        vec![column("product", "link(product)"), column("price", "int")],
    )
    .await;
    let mut price = linked_value("price", "offer", "price");
    price.linked_value.as_mut().unwrap().mode = LinkMode::Copied.into();
    f.define(
        "receipt",
        vec![
            copied("offer", "link(offer)"),
            price,
            column("fee", "int"),
            column("due", "int"),
        ],
    )
    .await;
    f.formula(
        "receipt",
        "due",
        r#"(decimal-add (steel_get_column "offer" "price") (steel_get_column "fee"))"#,
    )
    .await;
    let product = f.insert("product", vec![("price", int(10))]).await;
    let offer = f.insert("offer", vec![("product", link(product))]).await;
    let receipt = f
        .insert("receipt", vec![("offer", link(offer)), ("fee", int(1))])
        .await;
    f.formula("offer", "price", r#"(steel_get_column "product" "price")"#)
        .await;
    assert_eq!(f.read("offer", offer, "price").await, "10");
    f.update("product", product, vec![("price", int(12))]).await;
    assert_eq!(f.read("offer", offer, "price").await, "12");
    f.update("receipt", receipt, vec![("fee", int(2))]).await;
    assert_eq!(f.read("receipt", receipt, "price").await, "");
    assert_eq!(f.read("receipt", receipt, "due").await, "");
}

#[sqlx::test(migrations = false)]
async fn followed_outputs_include_chains_but_stop_at_copied_links(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.invoices().await;
    f.define(
        "receipt",
        vec![copied("invoice", "link(invoice)"), money("due")],
    )
    .await;
    f.formula("receipt", "due", r#"(steel_get_column "invoice" "total")"#)
        .await;
    for (table, columns) in [
        ("line", vec!["amount"]),
        ("vat_row", vec!["base", "vat"]),
        ("invoice", vec!["base", "vat", "total"]),
        ("receipt", vec![]),
    ] {
        let mut expected = std::collections::BTreeSet::new();
        for column in columns {
            expected.insert(f.physical(table, column).await);
        }
        let table_id = f.ids(table).await.1;
        let mut conn = f.pool.pool().acquire().await.unwrap();
        let followed =
            crate::table_script::derived::followed_script_outputs(&mut conn, table_id, &[])
                .await
                .unwrap();
        assert_eq!(followed, expected, "{table}");
    }
}

#[sqlx::test(migrations = false)]
async fn linked_basis_date_refreshes_the_record_rate_without_review(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.january().await;
    f.set_up("rate_sources", vec![
        ("foreign_currency", text("USD")), ("source_id", text("ecb")), ("is_default", cell(Kind::Boolean(true))),
    ]).await;
    sqlx::query(
        "UPDATE exchange_rate_coverage SET status = 'complete', completed_at = CURRENT_TIMESTAMP,
             verified_from_date = DATE '2026-01-09', verified_through_date = DATE '2026-01-09'
         WHERE source_id = 'ecb' AND accounting_currency = 'EUR' AND foreign_currency = 'USD'",
    ).execute(f.pool.pool()).await.unwrap();
    sqlx::query(
        "WITH batch AS (
             INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint, status,
                 completed_at, verified_through_date, source_payload_hash, observation_count, inserted_observation_count)
             VALUES ('ecb', DATE '2026-01-09', DATE '2026-01-09', 'test', 'succeeded',
                 CURRENT_TIMESTAMP, DATE '2026-01-09', repeat('a', 64), 1, 1) RETURNING id
         )
         INSERT INTO official_rates (source_id, rate_date, accounting_currency, accounting_units,
             foreign_currency, foreign_units, source_record_key, source_payload_hash, observation_hash, import_batch_id)
         SELECT 'ecb', DATE '2026-01-09', 'EUR', 1, 'USD', 4, '2026-01-09:USD', repeat('a', 64), repeat('b', 64), id
         FROM batch",
    ).execute(f.pool.pool()).await.unwrap();
    f.define("invoice", vec![column("issued", "date")]).await;
    f.define("quote", vec![
        column("invoice", "link(invoice)"),
        ColumnDefinition { required: true, ..linked_value("basis", "invoice", "issued") },
        column("denomination", "currency"),
        exchange_rate("basis"),
    ]).await;
    let invoice = f.insert("invoice", vec![("issued", cell(Kind::Temporal("2026-01-09".into())))]).await;
    let quote = f.insert("quote", vec![("invoice", link(invoice)), ("denomination", text("USD"))]).await;
    // The ninth has no previous publication. The tenth can use the rate from the ninth.
    assert_eq!(f.read("quote", quote, "rate").await, "");
    let edit = PutTableDataRequest {
        profile_name: PROFILE.into(), table_name: "invoice".into(), id: invoice,
        expected_revision: f.revision("invoice", invoice).await,
        data: [("issued".into(), super::posting::date())].into(),
    };
    put_table_data_attempt(
        &f.pool, edit, &f.indexer, "UTC", None, None, Some(Uuid::nil()), None,
    ).await.unwrap();
    assert_eq!(f.read("quote", quote, "rate").await, "4");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn named_versions_retry_once_and_reopen_without_live_reads(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::CreateRecordVersionRequest;
    let f = Fixture::new(pool).await;
    let [product, order, _] = f.order(true).await;
    let actor = editor(&f).await;
    let table = f.ids("orders").await.1;
    let mut request = CreateRecordVersionRequest {
        version_review_token: String::new(),
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
        expected_revision: f.revision("orders", order).await,
        operation_id: Uuid::new_v4().to_string(), name: "Offer".into(),
    };
    assert!(record_versions::manual(&f.pool, actor, "accountant", request.clone()).await.is_err());
    record_versions::set_policy(&f.pool, common::proto::kompress::tables_data::SetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(),
        manual: true, ..Default::default()
    }).await.unwrap();
    request.version_review_token = get_table_data(&f.pool, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
    }).await.unwrap().version_review_token;
    let first = record_versions::manual(&f.pool, actor, "accountant", request.clone()).await.unwrap();
    assert_eq!((first.number, first.actor.as_str()), (1, "editor"));
    assert_eq!(request.expected_revision, f.revision("orders", order).await);
    assert_eq!(f.history("orders", order).await, 1);
    f.update("product", product, vec![("price", int(13))]).await;
    let retry = record_versions::manual(&f.pool, actor, "accountant", request.clone()).await.unwrap();
    assert_eq!(first, retry);
    let read = GetRecordVersionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order, version_id: first.version_id,
    };
    let graph = record_versions::open(&f.pool, "accountant", table, read.clone()).await.unwrap();
    let amount = graph.members[0].fields.iter().find(|field| field.name == "total").unwrap();
    assert_eq!(amount.value.as_ref().unwrap().kind, Some(Kind::Integer(20)));
    assert_eq!(f.read("orders", order, "total").await, "26");
    assert!(!graph.members[0].calculations[0].contributor_indices.is_empty());
    let conflict = CreateRecordVersionRequest { name: "Other".into(), ..request.clone() };
    assert!(record_versions::manual(&f.pool, actor, "accountant", conflict).await.is_err());
    let stale = CreateRecordVersionRequest {
        operation_id: Uuid::new_v4().to_string(), expected_revision: i64::MAX, ..request.clone()
    };
    assert!(record_versions::manual(&f.pool, actor, "accountant", stale).await.is_err());
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND action = 'read'")
        .execute(&f.pool).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')")
        .bind(rbac::table_object(PROFILE, "orders")).execute(&f.pool).await.unwrap();
    rbac::reload(&f.pool).await.unwrap();
    let listed = record_versions::list(&f.pool, "accountant", table, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
    }).await.unwrap();
    assert!(listed.versions.is_empty());
    let replay = record_versions::manual(&f.pool, actor, "accountant", request).await.unwrap_err();
    assert_eq!(replay.code(), Code::PermissionDenied);
    let error = record_versions::open(&f.pool, "accountant", table, read).await.unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn version_events_capture_only_settled_transitions_and_rollback_with_the_write(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::{GetRecordVersionPolicyRequest, SetRecordVersionPolicyRequest};
    let f = Fixture::new(pool).await;
    f.define("requests", vec![column("status", "text"), column("note", "text")]).await;
    let id = f.insert("requests", vec![("status", text("draft"))]).await;
    let table = f.ids("requests").await.1;
    editor(&f).await;
    let read = GetTableDataRequest { profile_name: PROFILE.into(), table_name: "requests".into(), id };
    let initial = record_versions::list(&f.pool, "accountant", table, read.clone()).await.unwrap();
    assert!(!initial.manual && initial.buttons.is_empty() && initial.versions.is_empty());
    let hook = SetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "requests".into(), expected_revision: 0,
        buttons: vec!["Quotation".into()], manual: false,
        script: r#"(when (changed-to? "status" "ok") (create-version "Approved"))"#.into(),
    };
    let configured = record_versions::set_policy(&f.pool, hook.clone()).await.unwrap();
    assert_eq!(configured.revision, 1);
    assert_eq!(record_versions::policy(&f.pool, GetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "requests".into(),
    }).await.unwrap(), configured);
    // Zero sets a policy only where there is none yet.
    assert!(record_versions::set_policy(&f.pool, hook).await.is_err());
    let db = f.pool.pool();
    let source = table_source::load(db, table).await.unwrap();
    let column: String = sqlx::query_scalar(
        "SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = 'status'",
    ).bind(table).fetch_one(db).await.unwrap();
    let sql = format!("UPDATE {} SET {} = $1 WHERE id = $2",
        source.physical_relation(), crate::catalog::shared::table_source::quote(&column));
    for (states, expected) in [(["ok", "draft"], 0), (["pending", "ok"], 1)] {
        let mut tx = write_transaction::begin(db).await.unwrap();
        for status in states {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).bind(status).bind(id)
                .execute(&mut *tx).await.unwrap();
        }
        write_transaction::commit_rows(tx, None, PROFILE).await.unwrap();
        let list = record_versions::list(db, "accountant", table, read.clone()).await.unwrap();
        assert_eq!(list.buttons, ["Quotation"]);
        assert_eq!(list.versions.len(), expected);
    }
    f.update("requests", id, vec![("note", text("unrelated"))]).await;
    f.update("requests", id, vec![("status", text("draft"))]).await;
    let mut tx = write_transaction::begin(db).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).bind("ok").bind(id).execute(&mut *tx).await.unwrap();
    record_versions::finish(&mut tx, None, PROFILE).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(f.read("requests", id, "status").await, "draft");
    // Fail the INSERT at commit time, after the status write and settlement.
    sqlx::query("ALTER TABLE record_versions ADD CONSTRAINT refuse_new_versions CHECK (false) NOT VALID")
        .execute(db).await.unwrap();
    let revision = f.revision("requests", id).await;
    assert!(f.try_update("requests", id, vec![("status", text("ok"))]).await.is_err());
    assert_eq!(f.revision("requests", id).await, revision);
    assert_eq!(f.read("requests", id, "status").await, "draft");
    assert_eq!(f.history("requests", id).await, 1);
    record_versions::set_policy(db, SetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "requests".into(), expected_revision: configured.revision,
        ..Default::default()
    }).await.unwrap();
    f.update("requests", id, vec![("status", text("ok"))]).await;
    let list = record_versions::list(db, "accountant", table, read).await.unwrap();
    assert!(list.buttons.is_empty());
    assert_eq!(list.versions.len(), 1);
    assert_eq!(list.versions[0].name, "Approved");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn version_event_on_a_steel_total_keeps_the_final_line_and_formula(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::SetRecordVersionPolicyRequest;
    let f = Fixture::new(pool).await;
    let [product, order, line] = f.order(true).await;
    editor(&f).await;
    let table = f.ids("orders").await.1;
    record_versions::set_policy(&f.pool, SetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), expected_revision: 0,
        buttons: Vec::new(), manual: false,
        script: r#"(when (changed-to? "total" 24) (create-version "Quoted price"))"#.into(),
    }).await.unwrap();

    // A product edit changes the line, which in turn recalculates the order.
    f.update("product", product, vec![("price", int(12))]).await;
    f.update("product", product, vec![("price", int(17))]).await;
    let versions = record_versions::list(&f.pool, "accountant", table, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
    }).await.unwrap();
    assert_eq!(versions.versions.len(), 1);
    assert_eq!(versions.versions[0].name, "Quoted price");
    let graph = record_versions::open(&f.pool, "accountant", table, GetRecordVersionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order, version_id: versions.versions[0].version_id,
    }).await.unwrap();
    let total = &graph.members[0];
    let formula = total.calculations.iter().find(|calc| calc.column == "total").unwrap();
    let contributor = formula.contributor_indices.iter().map(|&id| &graph.members[id as usize])
        .find(|member| member.table_name == "line" && member.row_id == line).unwrap();
    let amount = contributor.fields.iter().find(|field| field.name == "amount").unwrap();
    assert_eq!(amount.value.as_ref().unwrap().kind, Some(Kind::Integer(24)));
    assert_eq!(f.read("orders", order, "total").await, "34");
}

#[sqlx::test(migrations = false)]
async fn version_events_read_typed_booleans_and_money_and_reject_virtual_inputs(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::SetRecordVersionPolicyRequest;
    let f = Fixture::new(pool).await;
    f.define("product", vec![money("price")]).await;
    f.define("quote", vec![
        column("product", "link(product)"), linked_value("live", "product", "price"),
        money("amount"), column("approved", "boolean"),
    ]).await;
    let hook = |source: &str| SetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "quote".into(), script: source.into(),
        ..Default::default()
    };
    for invalid in [
        r#"(when (changed? "live") (create-version "Projected"))"#,
        r#"(when (changed-to? "approved" "false") (create-version "Text"))"#,
        r#"(when (changed-to? "amount" 15) (create-version "Number"))"#,
        r#"(when (changed-to? "amount" (money-new "USD" 15)) (create-version "Wrong currency"))"#,
        r#"(when (decimal-gt (steel_get_column "amount") 15) (create-version "Wrong unit"))"#,
    ] {
        let error = record_versions::set_policy(&f.pool, hook(invalid)).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{invalid}");
    }
    let script = r#"
        (when (and (changed-to? "amount" (money-new "EUR" 15)) (steel_get_column "approved"))
          (create-version "Approved"))
        (when (and (changed-to? "approved" #true)
                   (money-gt (steel_get_column "amount") (money-new "EUR" 10)))
          (create-version "Approved"))
        (when (changed-to? "approved" #false) (create-version "Withdrawn"))"#;
    let product = f.insert("product", vec![("price", eur("10.00"))]).await;
    let quote = f.insert("quote", vec![
        ("product", link(product)), ("amount", eur("10.00")), ("approved", cell(Kind::Boolean(false))),
    ]).await;
    record_versions::set_policy(&f.pool, hook(script)).await.unwrap();
    f.update("quote", quote, vec![("amount", eur("15.00"))]).await;
    assert_eq!(f.history("quote", quote).await, 0);
    f.update("quote", quote, vec![("approved", cell(Kind::Boolean(true)))]).await;
    f.update("quote", quote, vec![("approved", cell(Kind::Boolean(false)))]).await;
    f.update("quote", quote, vec![("amount", eur("14.00"))]).await;
    f.update("quote", quote, vec![
        ("approved", cell(Kind::Boolean(true))), ("amount", eur("15.00")),
    ]).await;
    let names = sqlx::query_scalar::<_, String>(
        "SELECT name FROM record_versions WHERE table_id = $1 AND row_id = $2 ORDER BY number",
    ).bind(f.ids("quote").await.1).bind(quote).fetch_all(f.pool.pool()).await.unwrap();
    assert_eq!(names, ["Approved", "Withdrawn", "Approved"]);
}

#[sqlx::test(migrations = false)]
async fn global_version_events_only_use_the_initiating_workspace(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::SetRecordVersionPolicyRequest;
    let f = Fixture::new(pool).await;
    for profile in [PROFILE, "another_year", "global"] {
        post_table_definition(&f.pool, PostTableDefinitionRequest {
            profile_name: profile.into(), global: profile == "global",
            table_name: if profile == "global" { "shared_orders" } else { "local_orders" }.into(),
            columns: vec![column("status", "text")], ..Default::default()
        }).await.unwrap();
    }
    for profile in [PROFILE, "another_year"] {
        record_versions::set_policy(&f.pool, SetRecordVersionPolicyRequest {
            profile_name: profile.into(), table_name: "shared_orders".into(),
            script: format!(r#"(when (changed-to? "status" "ok") (create-version "{profile}"))"#),
            ..Default::default()
        }).await.unwrap();
    }
    let id = f.insert("shared_orders", vec![("status", text("ok"))]).await;
    let records = sqlx::query_as::<_, (String, String)>(
        "SELECT s.name, v.name FROM record_versions v JOIN schemas s ON s.id = v.schema_id WHERE v.row_id = $1",
    ).bind(id).fetch_all(f.pool.pool()).await.unwrap();
    assert_eq!(records, [(PROFILE.to_owned(), PROFILE.to_owned())]);
}

#[sqlx::test(migrations = false)]
async fn imports_and_formula_recalculation_do_not_fire_version_events(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::SetRecordVersionPolicyRequest;
    let f = Fixture::new(pool).await;
    f.define("quote", vec![column("base", "int"), column("amount", "int")]).await;
    record_versions::set_policy(&f.pool, SetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "quote".into(),
        script: r#"(when (changed? "base") (create-version "Imported"))
                   (when (changed? "amount") (create-version "Recalculated"))"#.into(),
        ..Default::default()
    }).await.unwrap();
    f.import(vec![("quote", vec![import_row([("base", int(10))])])]).await.unwrap();
    f.formula("quote", "amount", r#"(decimal-mul (steel_get_column "base") 2)"#).await;
    assert_eq!(f.read("quote", 1, "amount").await, "20");
    assert_eq!(f.history("quote", 1).await, 0);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn stale_nested_lookup_is_rejected_and_retries_do_not_replace_the_event_baseline(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::{CreateRecordVersionRequest, SetRecordVersionPolicyRequest};
    let f = Fixture::new(pool).await;
    f.define("products", vec![money("price")]).await;
    f.define("offers", vec![column("product", "link(products)")]).await;
    f.define("orders", vec![
        column("status", "text"),
        column("live", "link(offers)"),
        copied("accepted", "link(offers)"),
    ]).await;
    let product = f.insert("products", vec![("price", eur("10.00"))]).await;
    let offer = f.insert("offers", vec![("product", link(product))]).await;
    let order = f.insert("orders", vec![("live", link(offer)), ("accepted", link(offer))]).await;
    let unrelated = f.insert("orders", vec![("live", link(offer))]).await;
    let actor = editor(&f).await;
    let table = f.ids("orders").await.1;
    record_versions::set_policy(&f.pool, SetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), manual: true,
        script: r#"(when (changed-to? "status" "k") (create-version "Order confirmed"))"#.into(),
        ..Default::default()
    }).await.unwrap();
    let read = |id| get_table_data(&f.pool, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id,
    });
    let mut request = CreateRecordVersionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
        expected_revision: f.revision("orders", order).await,
        operation_id: Uuid::new_v4().to_string(), name: "Quote".into(),
        version_review_token: read(order).await.unwrap().version_review_token,
    };
    let other = read(unrelated).await.unwrap().resolved_links["live"].accepted.clone();
    let original = read(order).await.unwrap().resolved_links["live"].accepted.clone();
    f.update("products", product, vec![("price", eur("15.00"))]).await;
    assert_eq!(request.expected_revision, f.revision("orders", order).await);
    let save = |input| record_versions::manual(&f.pool, actor, "accountant", input);
    assert_eq!(save(request.clone()).await.unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(f.history("orders", order).await, 0);
    assert_eq!(read(order).await.unwrap().resolved_links["live"].accepted, original);
    request.version_review_token = read(order).await.unwrap().version_review_token;
    let first = save(request.clone()).await.unwrap();
    let price = async |expected: &str| {
        let row = read(order).await.unwrap();
        let product = &row.resolved_links["live"].accepted.as_ref().unwrap().links["product"];
        assert_eq!(product.data["price"], expected);
        let frozen = &row.resolved_links["accepted"].effective.as_ref().unwrap().links["product"];
        assert_eq!(frozen.data["price"], "10.00");
        assert_eq!(read(unrelated).await.unwrap().resolved_links["live"].accepted, other);
    };
    price("15.00").await;
    f.update("products", product, vec![("price", eur("20.00"))]).await;
    assert_eq!(save(request.clone()).await.unwrap(), first);
    price("15.00").await;
    f.update("orders", order, vec![("status", text("k"))]).await;
    price("20.00").await;
    f.update("products", product, vec![("price", eur("25.00"))]).await;
    assert_eq!(save(request).await.unwrap(), first);
    price("20.00").await;
    assert_eq!(f.history("orders", order).await, 2);
    assert_eq!(f.history("orders", unrelated).await, 0);
    assert_eq!(f.history("offers", offer).await, 0);
    let listed = record_versions::list(&f.pool, "accountant", table, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
    }).await.unwrap();
    assert_eq!(listed.versions[0].name, "Order confirmed");
    for (version_id, amount) in [(first.version_id, "15.00"), (listed.versions[0].version_id, "20.00")] {
        let graph = record_versions::open(&f.pool, "accountant", table, GetRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: "orders".into(), id: order, version_id,
        }).await.unwrap();
        for (link, expected) in [("live", amount), ("accepted", "10.00")] {
            let mut index = 0;
            for column in [link, "product"] {
                index = graph.members[index].relations.iter()
                    .find(|edge| edge.column == column && !edge.incoming && !edge.baseline)
                    .unwrap().member_index as usize;
            }
            let value = graph.members[index].fields.iter().find(|field| field.name == "price").unwrap();
            assert_eq!(value.value.as_ref().unwrap().kind, Some(Kind::Money(Money {
                currency: "EUR".into(), amount: expected.into(),
            })));
        }
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn shared_customer_history_reuses_content_and_opens_from_each_order(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::{CreateRecordVersionRequest, SetRecordVersionPolicyRequest};
    let f = Fixture::new(pool).await;
    f.define("customers", vec![column("name", "text")]).await;
    f.define("orders", vec![column("buyer", "link(customers)"), copied("recipient", "link(customers)")]).await;
    let john = f.insert("customers", vec![("name", text("John"))]).await;
    let insert = || f.insert("orders", vec![("buyer", link(john)), ("recipient", link(john))]);
    let first = insert().await;
    let second = insert().await;
    let actor = editor(&f).await;
    let table = f.ids("customers").await.1;
    record_versions::set_policy(&f.pool, SetRecordVersionPolicyRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), manual: true, ..Default::default()
    }).await.unwrap();
    let save = async |id| {
        let reviewed = get_table_data(&f.pool, GetTableDataRequest {
            profile_name: PROFILE.into(), table_name: "orders".into(), id,
        }).await.unwrap();
        record_versions::manual(&f.pool, actor, "accountant", CreateRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: "orders".into(), id,
            name: "Ready".into(), operation_id: Uuid::new_v4().to_string(),
            expected_revision: reviewed.data["row_revision"].parse().unwrap(),
            version_review_token: reviewed.version_review_token,
        }).await.unwrap()
    };
    let counts = || sqlx::query_as::<_, (i64, i64, i64)>(
        "SELECT (SELECT count(*) FROM record_states WHERE table_definition_id = $1 AND row_id = $2),
                (SELECT count(*) FROM record_states), (SELECT count(*) FROM record_version_evidence)",
    ).bind(table).bind(john).fetch_one(f.pool.pool());
    let a = save(first).await;
    let b = save(second).await;
    assert_ne!(a.version_id, b.version_id);
    assert_eq!((a.number, b.number), (1, 1));
    let before = counts().await.unwrap();
    assert_eq!(before.0, 1);
    let c = save(first).await;
    assert_eq!(counts().await.unwrap(), before);
    let lookup = || record_versions::list(&f.pool, "accountant", table, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "customers".into(), id: john,
    });
    assert_eq!(lookup().await.unwrap().versions, [c, b, a.clone()]);
    f.update("customers", john, vec![("name", text("Johnny"))]).await;
    assert_eq!(counts().await.unwrap(), before);
    let (a2, b2) = tokio::join!(save(first), save(second));
    assert_ne!(a2.version_id, b2.version_id);
    assert_eq!(counts().await.unwrap().0, 2);
    assert_eq!(lookup().await.unwrap().versions.len(), 5);
    assert_eq!(f.history("customers", john).await, 0);
    for (version, order, expected) in [(a, first, "John"), (a2, first, "Johnny"), (b2, second, "Johnny")] {
        let graph = record_versions::open(&f.pool, "accountant", table, GetRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: "customers".into(), id: john, version_id: version.version_id,
        }).await.unwrap();
        assert_eq!(graph.members[0].row_id, order);
        assert!(graph.members.iter().all(|member| member.table_name != "orders" || member.row_id == order));
        let member = &graph.members[graph.member_index as usize];
        assert_eq!((member.table_id, member.row_id, member.baseline), (table, john, false));
        let name = member.fields.iter().find(|field| field.name == "name").unwrap();
        assert_eq!(name.value.as_ref().unwrap().kind, Some(Kind::Text(expected.into())));
    }
}
