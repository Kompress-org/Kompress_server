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
        use common::proto::kompress::tables_data::{CreateRecordVersionRequest, VersionHook};
        let mut hook = record_versions::configure(&self.pool, VersionHook {
            profile_name: PROFILE.into(), table_name: table.into(), ..Default::default()
        }, false).await.unwrap();
        if !hook.manual {
            hook.manual = true;
            record_versions::configure(&self.pool, hook, true).await.unwrap();
        }
        record_versions::manual(&self.pool, actor, "accountant", CreateRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: table.into(), id,
            name: "Reviewed".into(), operation_id: Uuid::new_v4().to_string(),
            version_review_token: get_table_data(&self.pool, GetTableDataRequest {
                profile_name: PROFILE.into(), table_name: table.into(), id,
            }).await.unwrap().version_review_token,
            expected_revision: self.revision(table, id).await,
        }).await.unwrap().snapshot_id
    }

    async fn saved_int(&self, table: &str, id: i64, version: i64, column: &str) -> i64 {
        let graph = record_versions::open(&self.pool, "accountant", self.ids(table).await.1,
            GetRecordVersionRequest { profile_name: PROFILE.into(), table_name: table.into(), id, snapshot_id: version },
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
        GetRecordVersionRequest { profile_name: PROFILE.into(), table_name: "orders".into(), id: order, snapshot_id: version },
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
    let label = selected.resolved_links["Invoice"].saved.as_ref().unwrap().row_display_values.join(" ");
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
    let link = cell(Kind::Link(LinkValue {
        id: order,
        version: Some(f.revision("orders", order).await),
    }));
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
        row.resolved_links["orders"].saved.as_ref().unwrap().data["total"],
        "20"
    );
    let actor = editor(&f).await;
    let saved = f.save(actor, "receipt", id).await;
    record_versions::configure(&f.pool, common::proto::kompress::tables_data::VersionHook {
        profile_name: PROFILE.into(), table_name: "receipt".into(), revision: 1, manual: true,
        script: r#"(when (changed? "due") (create-version "Due changed"))"#.into(),
        ..Default::default()
    }, true).await.unwrap();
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
    record_versions::configure(&f.pool, common::proto::kompress::tables_data::VersionHook {
        profile_name: PROFILE.into(), table_name: "orders".into(),
        manual: true, ..Default::default()
    }, true).await.unwrap();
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
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order, snapshot_id: first.snapshot_id,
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
    let table_version_id = graph.members[0].table_version_id;
    let context = GetRecordVersionRequest { id: 0, ..read.clone() };
    let page = record_versions::page(&f.pool, "accountant", table, common::proto::kompress::tables_data::GetVersionRowsRequest {
        version: Some(context.clone()), table_version_id, ..Default::default()
    }).await.unwrap_err();
    assert_eq!(page.code(), Code::PermissionDenied);
    let row = record_versions::row(&f.pool, "accountant", table, common::proto::kompress::tables_data::GetVersionRowRequest {
        version: Some(context), table_version_id, row_id: order, relation_path: vec![0],
    }).await.unwrap_err();
    assert_eq!(row.code(), Code::PermissionDenied);
    let error = record_versions::open(&f.pool, "accountant", table, read).await.unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn version_events_capture_only_settled_transitions_and_rollback_with_the_write(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::VersionHook;
    let f = Fixture::new(pool).await;
    f.define("requests", vec![column("status", "text"), column("note", "text")]).await;
    let id = f.insert("requests", vec![("status", text("draft"))]).await;
    let table = f.ids("requests").await.1;
    editor(&f).await;
    let read = GetTableDataRequest { profile_name: PROFILE.into(), table_name: "requests".into(), id };
    let initial = record_versions::list(&f.pool, "accountant", table, read.clone()).await.unwrap();
    assert!(!initial.manual && initial.buttons.is_empty() && initial.versions.is_empty());
    let hook = VersionHook {
        profile_name: PROFILE.into(), table_name: "requests".into(), revision: 0,
        buttons: vec!["Quotation".into()], manual: false,
        script: r#"(when (changed-to? "status" "ok") (create-version "Approved"))"#.into(),
    };
    let mut configured = record_versions::configure(&f.pool, hook.clone(), true).await.unwrap();
    assert!(record_versions::configure(&f.pool, hook, true).await.is_err());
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
    configured.script.clear();
    configured.buttons.clear();
    record_versions::configure(db, configured, true).await.unwrap();
    f.update("requests", id, vec![("status", text("ok"))]).await;
    let list = record_versions::list(db, "accountant", table, read).await.unwrap();
    assert!(list.buttons.is_empty());
    assert_eq!(list.versions.len(), 1);
    assert_eq!(list.versions[0].name, "Approved");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn version_event_on_a_steel_total_keeps_the_final_line_and_formula(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::VersionHook;
    let f = Fixture::new(pool).await;
    let [product, order, line] = f.order(true).await;
    editor(&f).await;
    let table = f.ids("orders").await.1;
    record_versions::configure(&f.pool, VersionHook {
        profile_name: PROFILE.into(), table_name: "orders".into(), revision: 0,
        buttons: Vec::new(), manual: false,
        script: r#"(when (changed-to? "total" 24) (create-version "Quoted price"))"#.into(),
    }, true).await.unwrap();

    // A product edit changes the line, which in turn recalculates the order.
    f.update("product", product, vec![("price", int(12))]).await;
    f.update("product", product, vec![("price", int(17))]).await;
    let versions = record_versions::list(&f.pool, "accountant", table, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
    }).await.unwrap();
    assert_eq!(versions.versions.len(), 1);
    assert_eq!(versions.versions[0].name, "Quoted price");
    let graph = record_versions::open(&f.pool, "accountant", table, GetRecordVersionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order, snapshot_id: versions.versions[0].snapshot_id,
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
    use common::proto::kompress::tables_data::VersionHook;
    let f = Fixture::new(pool).await;
    f.define("product", vec![money("price")]).await;
    f.define("quote", vec![
        column("product", "link(product)"), linked_value("live", "product", "price"),
        money("amount"), column("approved", "boolean"),
    ]).await;
    let hook = |source: &str| VersionHook {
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
        let error = record_versions::configure(&f.pool, hook(invalid), true).await.unwrap_err();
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
    record_versions::configure(&f.pool, hook(script), true).await.unwrap();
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
    use common::proto::kompress::tables_data::VersionHook;
    let f = Fixture::new(pool).await;
    for profile in [PROFILE, "another_year", "global"] {
        post_table_definition(&f.pool, PostTableDefinitionRequest {
            profile_name: profile.into(), global: profile == "global",
            table_name: if profile == "global" { "shared_orders" } else { "local_orders" }.into(),
            columns: vec![column("status", "text")], ..Default::default()
        }).await.unwrap();
    }
    for profile in [PROFILE, "another_year"] {
        record_versions::configure(&f.pool, VersionHook {
            profile_name: profile.into(), table_name: "shared_orders".into(),
            script: format!(r#"(when (changed-to? "status" "ok") (create-version "{profile}"))"#),
            ..Default::default()
        }, true).await.unwrap();
    }
    let id = f.insert("shared_orders", vec![("status", text("ok"))]).await;
    let records = sqlx::query_as::<_, (String, String)>(
        "SELECT s.name, v.name FROM record_versions v JOIN schemas s ON s.id = v.schema_id WHERE v.row_id = $1",
    ).bind(id).fetch_all(f.pool.pool()).await.unwrap();
    assert_eq!(records, [(PROFILE.to_owned(), PROFILE.to_owned())]);
}

#[sqlx::test(migrations = false)]
async fn imports_and_formula_recalculation_do_not_fire_version_events(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::VersionHook;
    let f = Fixture::new(pool).await;
    f.define("quote", vec![column("base", "int"), column("amount", "int")]).await;
    record_versions::configure(&f.pool, VersionHook {
        profile_name: PROFILE.into(), table_name: "quote".into(),
        script: r#"(when (changed? "base") (create-version "Imported"))
                   (when (changed? "amount") (create-version "Recalculated"))"#.into(),
        ..Default::default()
    }, true).await.unwrap();
    f.import(vec![("quote", vec![import_row([("base", int(10))])])]).await.unwrap();
    f.formula("quote", "amount", r#"(decimal-mul (steel_get_column "base") 2)"#).await;
    assert_eq!(f.read("quote", 1, "amount").await, "20");
    assert_eq!(f.history("quote", 1).await, 0);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn stale_nested_lookup_is_rejected_and_retries_do_not_replace_the_event_baseline(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::{CreateRecordVersionRequest, VersionHook};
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
    record_versions::configure(&f.pool, VersionHook {
        profile_name: PROFILE.into(), table_name: "orders".into(), manual: true,
        script: r#"(when (changed-to? "status" "k") (create-version "Order confirmed"))"#.into(),
        ..Default::default()
    }, true).await.unwrap();
    let read = |id| get_table_data(&f.pool, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id,
    });
    let mut request = CreateRecordVersionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
        expected_revision: f.revision("orders", order).await,
        operation_id: Uuid::new_v4().to_string(), name: "Quote".into(),
        version_review_token: read(order).await.unwrap().version_review_token,
    };
    let other = read(unrelated).await.unwrap().resolved_links["live"].baseline.clone();
    let original = read(order).await.unwrap().resolved_links["live"].baseline.clone();
    f.update("products", product, vec![("price", eur("15.00"))]).await;
    assert_eq!(request.expected_revision, f.revision("orders", order).await);
    let save = |input| record_versions::manual(&f.pool, actor, "accountant", input);
    assert_eq!(save(request.clone()).await.unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(f.history("orders", order).await, 0);
    assert_eq!(read(order).await.unwrap().resolved_links["live"].baseline, original);
    request.version_review_token = read(order).await.unwrap().version_review_token;
    let first = save(request.clone()).await.unwrap();
    let price = async |expected: &str| {
        let row = read(order).await.unwrap();
        let product = &row.resolved_links["live"].baseline.as_ref().unwrap().links["product"];
        assert_eq!(product.data["price"], expected);
        let frozen = &row.resolved_links["accepted"].saved.as_ref().unwrap().links["product"];
        assert_eq!(frozen.data["price"], "10.00");
        assert_eq!(read(unrelated).await.unwrap().resolved_links["live"].baseline, other);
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
    for (snapshot_id, amount) in [(first.snapshot_id, "15.00"), (listed.versions[0].snapshot_id, "20.00")] {
        let graph = record_versions::open(&f.pool, "accountant", table, GetRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: "orders".into(), id: order, snapshot_id,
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
    use common::proto::kompress::tables_data::{CreateRecordVersionRequest, VersionHook};
    let f = Fixture::new(pool).await;
    f.define("customers", vec![column("name", "text")]).await;
    f.define("orders", vec![column("buyer", "link(customers)"), copied("recipient", "link(customers)")]).await;
    let john = f.insert("customers", vec![("name", text("John"))]).await;
    let insert = || f.insert("orders", vec![("buyer", link(john)), ("recipient", link(john))]);
    let first = insert().await;
    let second = insert().await;
    let actor = editor(&f).await;
    let table = f.ids("customers").await.1;
    record_versions::configure(&f.pool, VersionHook {
        profile_name: PROFILE.into(), table_name: "orders".into(), manual: true, ..Default::default()
    }, true).await.unwrap();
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
    assert_ne!(a.snapshot_id, b.snapshot_id);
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
    assert_ne!(a2.snapshot_id, b2.snapshot_id);
    assert_eq!(counts().await.unwrap().0, 2);
    assert_eq!(lookup().await.unwrap().versions.len(), 5);
    assert_eq!(f.history("customers", john).await, 0);
    for (version, order, expected) in [(a, first, "John"), (a2, first, "Johnny"), (b2, second, "Johnny")] {
        let graph = record_versions::open(&f.pool, "accountant", table, GetRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: "customers".into(), id: john, snapshot_id: version.snapshot_id,
        }).await.unwrap();
        assert_eq!(graph.members[0].row_id, order);
        assert_eq!(graph.tables.iter().find(|t| t.table_name == "orders").unwrap().row_count, 2);
        let member = &graph.members[graph.member_index as usize];
        assert_eq!((member.table_id, member.row_id, member.baseline), (table, john, false));
        let name = member.fields.iter().find(|field| field.name == "name").unwrap();
        assert_eq!(name.value.as_ref().unwrap().kind, Some(Kind::Text(expected.into())));
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn complete_table_versions_rebind_all_orders_and_retain_unreferenced_customers(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::{GetVersionRowRequest, GetVersionRowsRequest, VersionMember};
    let f = Fixture::new(pool).await;
    f.define("customers", vec![column("name", "text"), column("city", "text")]).await;
    f.define("products", vec![column("name", "text")]).await;
    f.define("discounts", vec![column("rate", "int")]).await;
    f.define("orders", vec![
        column("number", "int"), column("buyer", "link(customers)"),
        column("product", "link(products)"), column("discount", "link(discounts)"),
    ]).await;
    let customer = async |name: &str| f.insert("customers", vec![("name", text(name)), ("city", text("Prague"))]).await;
    let john = customer("John").await;
    let peter = customer("Peter").await;
    let anna = customer("Anna").await;
    let product = f.insert("products", vec![("name", text("Chair"))]).await;
    let order = async |number, buyer| f.insert("orders", vec![
        ("number", int(number)), ("buyer", link(buyer)), ("product", link(product)),
    ]).await;
    let first = order(101, john).await;
    let second = order(102, peter).await;
    let actor = editor(&f).await;
    let orders = f.ids("orders").await.1;
    let request = |snapshot_id| GetRecordVersionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: first, snapshot_id,
    };
    let snapshot = async |id| {
        let snapshot_id = f.save(actor, "orders", id).await;
        let graph = record_versions::open(&f.pool, "accountant", orders, request(snapshot_id)).await.unwrap();
        (snapshot_id, graph.tables.into_iter().map(|t| (t.table_name.clone(), t)).collect::<std::collections::BTreeMap<_, _>>())
    };
    let page = async |id, version, start| record_versions::page(&f.pool, "accountant", orders, GetVersionRowsRequest {
        version: Some(request(id)), table_version_id: version, start_row_id: start, limit: 2,
    }).await;
    let open = async |id, version, row_id| record_versions::row(&f.pool, "accountant", orders, GetVersionRowRequest {
        version: Some(request(id)), table_version_id: version, row_id, relation_path: Vec::new(),
    }).await;
    let field = |member: &VersionMember, name: &str| {
        member.fields.iter().find(|field| field.name == name).unwrap().value.as_ref().unwrap().kind.clone()
    };
    let state = async |version, id| sqlx::query_scalar::<_, i64>(
        "SELECT state_id FROM record_version_members WHERE table_version_id = $1 AND row_id = $2",
    ).bind(version).bind(id).fetch_one(f.pool.pool()).await.unwrap();
    let (a, v1) = snapshot(first).await;
    assert_eq!(v1["orders"].row_count, 2);
    assert_eq!(v1["discounts"].row_count, 0);
    assert!(page(a, v1["discounts"].table_version_id, None).await.unwrap().rows.is_empty());
    assert_eq!(v1["customers"].row_count, 3);
    let discounts = f.ids("discounts").await.1;
    let context = GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "discounts".into(), id: 0,
    };
    let history = record_versions::list(&f.pool, "accountant", discounts, context).await.unwrap();
    assert_eq!(history.versions[0].snapshot_id, a);
    let from_empty = record_versions::open(&f.pool, "accountant", discounts, GetRecordVersionRequest {
        table_name: "discounts".into(), id: 0, ..request(a)
    }).await.unwrap();
    assert_eq!(from_empty.members[0].table_id, orders);
    assert_eq!(from_empty.members[0].row_id, first);
    f.update("customers", peter, vec![("city", text("Brno"))]).await;
    f.delete("customers", anna).await;
    let mark = customer("Mark").await;
    assert_eq!(f.history("orders", first).await, 1);
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM record_table_versions")
        .fetch_one(f.pool.pool()).await.unwrap(), v1.len() as i64);
    let (b, v2) = snapshot(first).await;
    let old = v1["customers"].table_version_id;
    let new = v2["customers"].table_version_id;
    assert_ne!(old, new);
    assert_eq!(v1["orders"], v2["orders"]);
    assert_eq!(v1["products"], v2["products"]);
    assert_eq!(v1["discounts"], v2["discounts"]);
    assert_eq!(state(old, john).await, state(new, john).await);
    assert_eq!(state(v1["orders"].table_version_id, first).await, state(v2["orders"].table_version_id, first).await);
    assert_ne!(state(old, peter).await, state(new, peter).await);
    assert!(page(a, new, None).await.is_err());
    assert!(open(b, new, anna).await.is_err());
    for (id, tables, city, last, name) in [(a, &v1, "Prague", anna, "Anna"), (b, &v2, "Brno", mark, "Mark")] {
        let buyers = tables["customers"].table_version_id;
        let rows = page(id, buyers, None).await.unwrap();
        assert_eq!(rows.rows.iter().map(|r| r.row_id).collect::<Vec<_>>(), [john, peter]);
        assert_eq!(field(&rows.rows[1], "city"), Some(Kind::Text(city.into())));
        assert_eq!(rows.next_row_id, Some(last));
        let end = page(id, buyers, rows.next_row_id).await.unwrap();
        assert_eq!(end.rows.len(), 1);
        assert_eq!(end.next_row_id, None);
        let unlinked = open(id, buyers, last).await.unwrap();
        assert_eq!(field(&unlinked.members[0], "name"), Some(Kind::Text(name.into())));
        for (row, buyer) in [(first, john), (second, peter)] {
            let graph = open(id, tables["orders"].table_version_id, row).await.unwrap();
            let (ordinal, edge) = graph.members[0].relations.iter().enumerate()
                .find(|(_, e)| !e.baseline && !e.incoming && e.column == "buyer").unwrap();
            assert_eq!((edge.table_version_id, edge.row_id), (buyers, buyer));
            let target = &graph.members[edge.member_index as usize];
            assert_eq!((target.table_version_id, target.row_id), (buyers, buyer));
            let replay = record_versions::row(&f.pool, "accountant", orders, GetVersionRowRequest {
                version: Some(request(id)), table_version_id: tables["orders"].table_version_id,
                row_id: row, relation_path: vec![ordinal as u32],
            }).await.unwrap();
            let buyer_row = &replay.members[0];
            assert_eq!((buyer_row.table_version_id, buyer_row.row_id), (buyers, buyer));
            let expected = if buyer == peter { city } else { "Prague" };
            assert_eq!(field(buyer_row, "city"), Some(Kind::Text(expected.into())));
            assert!(buyer_row.relations.iter().any(|e| e.incoming && !e.baseline
                && e.table_version_id == tables["orders"].table_version_id && e.row_id == row));
        }
    }
    let (c, v3) = snapshot(second).await;
    assert_ne!(b, c);
    assert_eq!(v2, v3);
    f.update("customers", peter, vec![("city", text("Ostrava"))]).await;
    assert_ne!(snapshot(first).await.1, v2);
    f.update("customers", peter, vec![("city", text("Brno"))]).await;
    assert_eq!(snapshot(first).await.1, v2);
    f.delete("customers", mark).await;
    let (after_delete, remaining) = snapshot(first).await;
    assert_eq!(remaining["customers"].row_count, 2);
    assert_ne!(remaining["customers"].table_version_id, new);
    for table in ["orders", "products", "discounts"] {
        assert_eq!(remaining[table], v2[table]);
    }
    assert!(open(after_delete, remaining["customers"].table_version_id, mark).await.is_err());
    assert!(open(b, new, mark).await.is_ok());
    f.delete("orders", first).await;
    f.delete("orders", second).await;
    let history = record_versions::list(&f.pool, "accountant", orders, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: 0,
    }).await.unwrap();
    assert!(history.versions.iter().any(|entry| entry.snapshot_id == a));
    let reopened = record_versions::open(&f.pool, "accountant", orders, GetRecordVersionRequest {
        id: 0, ..request(a)
    }).await.unwrap();
    assert_eq!(reopened.members[0].row_id, first);
    assert_eq!(field(&reopened.members[0], "number"), Some(Kind::Integer(101)));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn copied_price_reuses_orders_and_stays_out_of_product_versions(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::{GetVersionRowRequest, GetVersionRowsRequest, VersionMember};
    let f = Fixture::new(pool).await;
    f.define("products", vec![column("price", "int")]).await;
    let mut price = linked_value("price", "product", "price");
    price.linked_value.as_mut().unwrap().mode = LinkMode::Copied.into();
    f.define("orders", vec![copied("product", "link(products)"), price]).await;
    let product = f.insert("products", vec![("price", int(10))]).await;
    let order = f.insert("orders", vec![("product", link(product))]).await;
    let actor = editor(&f).await;
    let (scope, orders) = f.ids("orders").await;
    let products = f.ids("products").await.1;
    let first = f.save(actor, "orders", order).await;
    f.update("products", product, vec![("price", int(15))]).await;
    let second = f.save(actor, "orders", order).await;
    let price = |row: &VersionMember| {
        row.fields.iter().find(|f| f.name == "price").unwrap().value.as_ref().unwrap().kind.clone()
    };
    let mut versions = Vec::new();
    for (snapshot_id, current) in [(first, 10), (second, 15)] {
        let version = GetRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: "orders".into(), id: order, snapshot_id,
        };
        let graph = record_versions::open(&f.pool, "accountant", orders, version.clone()).await.unwrap();
        let order_row = &graph.members[0];
        let product_version = graph.tables.iter().find(|t| t.table_id == products).unwrap();
        versions.push((order_row.table_version_id, product_version.table_version_id));
        assert_eq!(price(order_row), Some(Kind::Integer(10)));
        let (ordinal, edge) = order_row.relations.iter().enumerate()
            .find(|(_, e)| !e.incoming && !e.baseline && e.column == "product").unwrap();
        assert_eq!((edge.table_version_id, edge.row_id), (product_version.table_version_id, product));
        let copy = record_versions::row(&f.pool, "accountant", orders, GetVersionRowRequest {
            version: Some(version.clone()), table_version_id: order_row.table_version_id,
            row_id: order, relation_path: vec![ordinal as u32],
        }).await.unwrap();
        let accepted = &copy.members[0];
        assert!(accepted.baseline);
        assert_eq!(accepted.fields, graph.members[edge.member_index as usize].fields);
        assert_eq!(price(accepted), Some(Kind::Integer(10)));
        let page = record_versions::page(&f.pool, "accountant", orders, GetVersionRowsRequest {
            version: Some(version), table_version_id: product_version.table_version_id, ..Default::default()
        }).await.unwrap();
        assert_eq!(product_version.row_count, 1);
        assert_eq!(page.rows.len(), 1);
        assert!(!page.rows[0].baseline);
        assert_eq!(price(&page.rows[0]), Some(Kind::Integer(current)));
        assert_eq!(sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM record_version_members WHERE table_version_id = $1",
        ).bind(product_version.table_version_id).fetch_one(f.pool.pool()).await.unwrap(), 1);
    }
    assert_eq!(versions[0].0, versions[1].0);
    assert_ne!(versions[0].1, versions[1].1);
    assert_eq!(sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM record_version_copies WHERE schema_id = $1 AND table_id = $2 AND row_id = $3",
    ).bind(scope).bind(products).bind(product).fetch_one(f.pool.pool()).await.unwrap(), 1);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn held_lookup_keeps_its_accepted_price_until_release(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("products", vec![column("price", "int")]).await;
    f.define("orders", vec![column("product", "link(products)"), linked_value("price", "product", "price")]).await;
    let product = f.insert("products", vec![("price", int(10))]).await;
    let order = f.insert("orders", vec![("product", link(product))]).await;
    let actor = editor(&f).await;
    let orders = f.ids("orders").await.1;
    f.lock("orders", order, RowLockLevel::Frozen, vec![]).await;
    let first = f.save(actor, "orders", order).await;
    f.update("products", product, vec![("price", int(15))]).await;
    let second = f.save(actor, "orders", order).await;
    f.unlock("orders", order).await;
    let released = f.save(actor, "orders", order).await;
    let mut versions = Vec::new();
    for (snapshot_id, held, price) in [(first, true, 10), (second, true, 10), (released, false, 15)] {
        let graph = record_versions::open(&f.pool, "accountant", orders, GetRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: "orders".into(), id: order, snapshot_id,
        }).await.unwrap();
        let root = &graph.members[0];
        versions.push(root.table_version_id);
        let edge = root.relations.iter().find(|e| !e.incoming && !e.baseline && e.column == "product").unwrap();
        let source = &graph.members[edge.member_index as usize];
        assert_eq!(source.baseline, held);
        for row in [root, source] {
            let value = row.fields.iter().find(|field| field.name == "price").unwrap();
            assert_eq!(value.value.as_ref().unwrap().kind, Some(Kind::Integer(price)));
        }
    }
    assert_eq!(versions[0], versions[1]);
    assert_ne!(versions[1], versions[2]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn order_versions_include_saved_titles_and_lookup_values_but_not_unshown_cities(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::{GetVersionRowRequest, GetVersionRowsRequest, VersionMember};
    let f = Fixture::new(pool).await;
    post_table_definition(&f.pool, PostTableDefinitionRequest {
        profile_name: PROFILE.into(), table_name: "customers".into(),
        columns: vec![column("name", "text"), column("city", "text")],
        row_display_columns: vec!["name".into()], ..Default::default()
    }).await.unwrap();
    f.define("products", vec![column("price", "int")]).await;
    post_table_definition(&f.pool, PostTableDefinitionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(),
        columns: vec![column("buyer", "link(customers)"), column("product", "link(products)"),
            linked_value("price", "product", "price")],
        row_display_columns: vec!["buyer".into()], ..Default::default()
    }).await.unwrap();
    let buyer = f.insert("customers", vec![("name", text("Peter")), ("city", text("Berlin"))]).await;
    let product = f.insert("products", vec![("price", int(10))]).await;
    let order = f.insert("orders", vec![("buyer", link(buyer)), ("product", link(product))]).await;
    let actor = editor(&f).await;
    let orders = f.ids("orders").await.1;
    let initial = f.save(actor, "orders", order).await;
    f.update("customers", buyer, vec![("city", text("Vienna"))]).await;
    let moved = f.save(actor, "orders", order).await;
    f.update("customers", buyer, vec![("name", text("Petr"))]).await;
    let renamed = f.save(actor, "orders", order).await;
    f.update("products", product, vec![("price", int(15))]).await;
    let repriced = f.save(actor, "orders", order).await;

    let mut versions = Vec::new();
    for (snapshot_id, name, city, price) in [
        (initial, "Peter", "Berlin", 10), (moved, "Peter", "Vienna", 10),
        (renamed, "Petr", "Vienna", 10), (repriced, "Petr", "Vienna", 15),
    ] {
        let version = GetRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: "orders".into(), id: order, snapshot_id,
        };
        let graph = record_versions::open(&f.pool, "accountant", orders, version.clone()).await.unwrap();
        let table_version_id = graph.members[0].table_version_id;
        versions.push(table_version_id);
        let page = record_versions::page(&f.pool, "accountant", orders, GetVersionRowsRequest {
            version: Some(version.clone()), table_version_id, ..Default::default()
        }).await.unwrap();
        let row = record_versions::row(&f.pool, "accountant", orders, GetVersionRowRequest {
            version: Some(version), table_version_id, row_id: order, ..Default::default()
        }).await.unwrap();
        let field = |member: &VersionMember, name: &str| {
            member.fields.iter().find(|f| f.name == name).unwrap().value.as_ref().unwrap().kind.clone()
        };
        for saved in [&page.rows[0], &row.members[0], &graph.members[0]] {
            assert_eq!(saved.label, [name]);
            assert_eq!(field(saved, "price"), Some(Kind::Integer(price)));
        }
        let link = graph.members[0].relations.iter().find(|e| !e.baseline && e.column == "buyer").unwrap();
        assert_eq!(field(&graph.members[link.member_index as usize], "city"), Some(Kind::Text(city.into())));
    }
    assert_eq!(versions[0], versions[1]);
    assert_ne!(versions[1], versions[2]);
    assert_ne!(versions[2], versions[3]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn stored_formula_total_versions_the_order_after_a_price_change(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [product, order, _] = f.order(true).await;
    let actor = editor(&f).await;
    let orders = f.ids("orders").await.1;
    let first = f.save(actor, "orders", order).await;
    f.update("product", product, vec![("price", int(12))]).await;
    let second = f.save(actor, "orders", order).await;
    let version = async |snapshot_id| {
        let graph = record_versions::open(&f.pool, "accountant", orders, GetRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: "orders".into(), id: order, snapshot_id,
        }).await.unwrap();
        graph.members[0].table_version_id
    };
    assert_ne!(version(first).await, version(second).await);
    assert_eq!(f.saved_int("orders", order, first, "total").await, 20);
    assert_eq!(f.saved_int("orders", order, second, "total").await, 24);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn full_table_versions_page_beyond_the_document_graph_limit(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::GetVersionRowsRequest;
    let f = Fixture::new(pool).await;
    f.define("items", vec![column("amount", "int")]).await;
    let root = f.insert("items", vec![("amount", int(0))]).await;
    for start in (1..=5000).step_by(500) {
        f.import(vec![("items", (start..start + 500).map(|id| import_row([("amount", int(id))])).collect())]).await.unwrap();
    }
    let actor = editor(&f).await;
    let table = f.ids("items").await.1;
    let version = GetRecordVersionRequest {
        profile_name: PROFILE.into(), table_name: "items".into(), id: root,
        snapshot_id: f.save(actor, "items", root).await,
    };
    let view = record_versions::open(&f.pool, "accountant", table, version.clone()).await.unwrap();
    assert_eq!(view.members.len(), 1);
    let items = view.tables.iter().find(|t| t.table_id == table).unwrap();
    assert_eq!(items.row_count, 5001);
    let mut start = None;
    let mut ids = std::collections::BTreeSet::new();
    loop {
        let page = record_versions::page(&f.pool, "accountant", table, GetVersionRowsRequest {
            version: Some(version.clone()), table_version_id: items.table_version_id, start_row_id: start, limit: 200,
        }).await.unwrap();
        assert!(page.rows.len() <= 200);
        for row in page.rows { assert!(ids.insert(row.row_id)); }
        start = page.next_row_id;
        if start.is_none() { break }
    }
    assert_eq!(ids.len(), 5001);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn deferred_reference_follows_the_accepted_path_after_source_deletion(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::GetVersionRowRequest;
    let f = Fixture::new(pool).await;
    f.define("buyers", vec![column("city", "text")]).await;
    f.define("orders", vec![copied("buyer", "link(buyers)")]).await;
    let buyer = f.insert("buyers", vec![("city", text("Prague"))]).await;
    let order = f.insert("orders", vec![("buyer", link(buyer))]).await;
    f.update("buyers", buyer, vec![("city", text("Brno"))]).await;
    f.delete("buyers", buyer).await;
    let actor = editor(&f).await;
    let table = f.ids("orders").await.1;
    let version = GetRecordVersionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
        snapshot_id: f.save(actor, "orders", order).await,
    };
    let view = record_versions::open(&f.pool, "accountant", table, version.clone()).await.unwrap();
    let source = view.members[0].table_version_id;
    let target = view.tables.iter().find(|t| t.table_name == "buyers").unwrap();
    assert_eq!(target.row_count, 0);
    assert!(record_versions::row(&f.pool, "accountant", table, GetVersionRowRequest {
        version: Some(version.clone()), table_version_id: target.table_version_id, row_id: buyer,
        ..Default::default()
    }).await.is_err());
    let read = async |relation_path| record_versions::row(&f.pool, "accountant", table, GetVersionRowRequest {
        version: Some(version.clone()), table_version_id: source, row_id: order, relation_path,
    }).await;
    let reached = read(vec![0]).await.unwrap();
    let copy = &reached.members[0];
    assert!(copy.baseline);
    assert_eq!((copy.table_version_id, copy.row_id), (target.table_version_id, buyer));
    let city = copy.fields.iter().find(|field| field.name == "city").unwrap();
    assert_eq!(city.value.as_ref().unwrap().kind, Some(Kind::Text("Prague".into())));
    assert!(read(vec![0, 0]).await.is_err());
    assert!(read(vec![u32::MAX]).await.is_err());
    assert_eq!(read(vec![0; 65]).await.unwrap_err().code(), Code::ResourceExhausted);
    post_table_definition(&f.pool, PostTableDefinitionRequest {
        profile_name: "another_year".into(), table_name: "orders".into(),
        columns: vec![column("number", "int")], ..Default::default()
    }).await.unwrap();
    assert!(record_versions::row(&f.pool, "accountant", table, GetVersionRowRequest {
        version: Some(GetRecordVersionRequest { profile_name: "another_year".into(), ..version.clone() }),
        table_version_id: source, row_id: order, relation_path: vec![0],
    }).await.is_err());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn switching_trigger_tables_reuses_versions_and_rebinds_scoped_evidence(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::{RecordVersionGraph, VersionMember};
    let f = Fixture::new(pool).await;
    f.define("vat", vec![
        column("rate", "int"),
        ColumnDefinition { quantity_ledger: true, ..column("posted", "int") },
    ]).await;
    f.define("customers", vec![column("city", "text"), column("total", "int")]).await;
    f.define("orders", vec![
        column("buyer", "link(customers)"), column("tax", "link(vat)"), column("memo", "text"),
        ColumnDefinition {
            ledger_postings: vec![LedgerPostingDefinition {
                link_column: "tax".into(), target_column: "posted".into(),
                direction: LedgerPostingDirection::Add.into(), ..Default::default()
            }],
            ..column("amount", "int")
        },
    ]).await;
    f.define("shipments", vec![column("order", "link(orders)")]).await;
    f.define("contacts", vec![column("buyer", "link(customers)")]).await;
    f.formula("customers", "total", r#"(steel_related_aggregate "sum" "orders" "amount" "orders")"#).await;
    let vat = f.insert("vat", vec![("rate", int(20))]).await;
    let customer = f.insert("customers", vec![("city", text("Prague"))]).await;
    let order = async |amount| f.insert("orders", vec![
        ("buyer", link(customer)), ("tax", link(vat)), ("amount", int(amount)), ("memo", text("draft")),
    ]).await;
    let first = order(10).await;
    let second = order(20).await;
    let shipment = f.insert("shipments", vec![("order", link(first))]).await;
    let contact = f.insert("contacts", vec![("buyer", link(customer))]).await;
    let actor = editor(&f).await;
    let reopen = async |snapshot_id, table: &str, id| {
        record_versions::open(&f.pool, "accountant", f.ids(table).await.1, GetRecordVersionRequest {
            profile_name: PROFILE.into(), table_name: table.into(), id, snapshot_id,
        }).await.unwrap()
    };
    let version = |graph: &RecordVersionGraph, table: &str| {
        graph.tables.iter().find(|t| t.table_name == table).unwrap().table_version_id
    };
    fn active<'a>(graph: &'a RecordVersionGraph, table: &str, id: i64) -> &'a VersionMember {
        graph.members.iter().find(|m| !m.baseline && m.table_name == table && m.row_id == id).unwrap()
    }
    let ids = |graph: &RecordVersionGraph| ["orders", "customers", "vat"].map(|name| version(graph, name));
    let verify = |graph: &RecordVersionGraph, postings: bool| {
        let buyer = active(graph, "customers", customer);
        let mut inputs = buyer.calculations[0].contributor_indices.iter().map(|&index| {
            let item = &graph.members[index as usize];
            assert_eq!(item.table_version_id, version(graph, "orders"));
            item.row_id
        }).collect::<Vec<_>>();
        inputs.sort();
        assert_eq!(inputs, [first, second]);
        for id in [first, second] {
            let item = active(graph, "orders", id);
            assert_eq!(item.postings.len(), if postings { 1 } else { 0 });
            let edges = |column: &str| item.relations.iter().find(|e| !e.incoming && !e.baseline && e.column == column);
            assert_eq!(edges("buyer").unwrap().table_version_id, buyer.table_version_id);
            assert_eq!(edges("tax").unwrap().table_version_id, version(graph, "vat"));
            assert_eq!(edges("posted").is_some(), postings);
            if postings {
                assert_eq!(edges("posted").unwrap().table_version_id, version(graph, "vat"));
                assert_eq!(item.postings[0].target_id, Some(vat));
            }
        }
    };

    let a = f.save(actor, "orders", first).await;
    let b = f.save(actor, "customers", customer).await;
    let c = f.save(actor, "orders", second).await;
    let d = f.save(actor, "shipments", shipment).await;
    let e = f.save(actor, "contacts", contact).await;
    let ledger = f.save(actor, "vat", vat).await;
    assert_eq!(std::collections::BTreeSet::from([a, b, c, d, e, ledger]).len(), 6);
    let first_graph = reopen(a, "orders", first).await;
    let original = ids(&first_graph);
    for (snapshot, postings) in [(a, true), (b, true), (c, true), (d, false)] {
        let graph = reopen(snapshot, "orders", first).await;
        assert_eq!(ids(&graph), original);
        verify(&graph, postings);
    }
    let ledger_graph = reopen(ledger, "vat", vat).await;
    assert_eq!(ids(&ledger_graph), original);
    verify(&ledger_graph, true);
    let stream = &active(&ledger_graph, "vat", vat).movements;
    assert_eq!(stream.len(), 2);
    let heads = &active(&first_graph, "vat", vat).movements;
    assert_eq!(heads.len(), 1);
    assert_eq!(heads[0].entry_id, stream[1].entry_id);
    assert!(heads[0].added.is_none() && stream[1].added.is_some());

    let narrow = reopen(e, "contacts", contact).await;
    assert_eq!(version(&narrow, "customers"), original[1]);
    assert!(narrow.tables.iter().all(|t| t.table_name != "orders"));
    assert!(active(&narrow, "customers", customer).calculations[0].contributor_indices.is_empty());

    // A changed contributor needs its own binding even if the total stays the same.
    f.update("orders", first, vec![("memo", text("checked"))]).await;
    let changed = f.save(actor, "shipments", shipment).await;
    let from_reference = reopen(changed, "orders", first).await;
    let changed_ids = ids(&from_reference);
    assert_ne!(changed_ids[0], original[0]);
    assert_eq!(changed_ids[1], original[1]);
    verify(&from_reference, false);
    let rich = f.save(actor, "customers", customer).await;
    let from_customer = reopen(rich, "customers", customer).await;
    assert_eq!(ids(&from_customer), changed_ids);
    verify(&from_customer, true);
    verify(&reopen(changed, "orders", first).await, false);
    let old = reopen(a, "orders", first).await;
    assert_eq!(ids(&old), original);
    verify(&old, true);

    // In the opposite order, the first trigger has no Orders table at all.
    f.update("customers", customer, vec![("city", text("Brno"))]).await;
    let sparse = f.save(actor, "contacts", contact).await;
    let from_contact = reopen(sparse, "contacts", contact).await;
    let next = f.save(actor, "customers", customer).await;
    let next_graph = reopen(next, "customers", customer).await;
    assert_eq!(version(&from_contact, "customers"), version(&next_graph, "customers"));
    assert_ne!(version(&next_graph, "customers"), original[1]);
    assert_eq!(version(&next_graph, "orders"), changed_ids[0]);
    verify(&next_graph, true);
    assert!(active(&reopen(sparse, "contacts", contact).await, "customers", customer)
        .calculations[0].contributor_indices.is_empty());

    f.update("customers", customer, vec![("city", text("Prague"))]).await;
    let reverted = f.save(actor, "orders", first).await;
    let reused = reopen(reverted, "orders", first).await;
    assert_eq!(ids(&reused), changed_ids);
    assert_eq!(active(&reused, "customers", customer).row_revision, f.revision("customers", customer).await);
    let old_revision = active(&first_graph, "customers", customer).row_revision;
    assert_ne!(active(&reused, "customers", customer).row_revision, old_revision);
    assert_eq!(active(&reopen(a, "orders", first).await, "customers", customer).row_revision, old_revision);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn copies_accepted_before_and_after_a_revert_keep_their_own_revisions(pool: sqlx::PgPool) {
    use common::proto::kompress::tables_data::GetVersionRowRequest;
    let f = Fixture::new(pool).await;
    f.define("buyers", vec![column("city", "text")]).await;
    f.define("orders", vec![copied("buyer", "link(buyers)")]).await;
    let buyer = f.insert("buyers", vec![("city", text("Prague"))]).await;
    let actor = editor(&f).await;
    let table = f.ids("orders").await.1;
    let accept = async || f.insert("orders", vec![("buyer", link(buyer))]).await;
    let first = accept().await;
    let before = f.revision("buyers", buyer).await;
    let initial = f.save(actor, "orders", first).await;
    f.update("buyers", buyer, vec![("city", text("Brno"))]).await;
    f.update("buyers", buyer, vec![("city", text("Prague"))]).await;
    let second = accept().await;
    let after = f.revision("buyers", buyer).await;
    assert_ne!(before, after);
    let next = f.save(actor, "orders", second).await;
    let request = |snapshot_id| GetRecordVersionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: first, snapshot_id,
    };
    let original = record_versions::open(&f.pool, "accountant", table, request(initial)).await.unwrap();
    let buyer_version = original.tables.iter().find(|t| t.table_name == "buyers").unwrap().table_version_id;
    let current = record_versions::open(&f.pool, "accountant", table, request(next)).await.unwrap();
    assert_ne!(original.members[0].table_version_id, current.members[0].table_version_id);
    assert_eq!(sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM record_version_members WHERE table_version_id = $1",
    ).bind(buyer_version).fetch_one(f.pool.pool()).await.unwrap(), 1);
    assert!(record_versions::row(&f.pool, "accountant", table, GetVersionRowRequest {
        version: Some(request(initial)), table_version_id: current.members[0].table_version_id,
        row_id: second, relation_path: vec![0],
    }).await.is_err());
    for (row_id, revision) in [(first, before), (second, after)] {
        let graph = record_versions::row(&f.pool, "accountant", table, GetVersionRowRequest {
            version: Some(request(next)), table_version_id: current.members[0].table_version_id,
            row_id, ..Default::default()
        }).await.unwrap();
        let edge = graph.members[0].relations.iter().find(|e| !e.incoming && !e.baseline && e.column == "buyer").unwrap();
        let accepted = &graph.members[edge.member_index as usize];
        assert!(accepted.baseline);
        assert_eq!((accepted.table_version_id, accepted.row_id), (buyer_version, buyer));
        assert_eq!(accepted.row_revision, revision);
    }
}
