use super::*;
use crate::{auth::rbac, tables_data::grpc::TablesDataService};
use common::proto::kompress::tables_data::{
    self as wire, ProtectionOutcome as Outcome, protected_change_request::Change,
    protected_change_response::Result as Written, tables_data_server::TablesData,
};
use tonic::Request;

fn request<T>(actor: Uuid, input: T) -> Request<T> {
    let mut r = Request::new(input);
    r.extensions_mut().insert(crate::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    r
}

async fn user(f: &Fixture) -> (TablesDataService, Uuid) {
    let actor = history::editor(f).await;
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant',$1,'insert'),('accountant',$1,'delete')")
        .bind(rbac::profile_object(PROFILE)).execute(&f.pool).await.unwrap();
    rbac::reload(&f.pool).await.unwrap();
    (
        TablesDataService {
            db_pool: f.pool.clone(),
            indexer_tx: f.indexer.clone(),
        },
        actor,
    )
}

async fn review(
    f: &Fixture,
    api: &TablesDataService,
    actor: Uuid,
    table: &str,
    id: i64,
    columns: &[&str],
) -> wire::RecordProtection {
    review_request(f, api, actor, table, id, columns, false).await.unwrap()
}

async fn review_request(
    f: &Fixture,
    api: &TablesDataService,
    actor: Uuid,
    table: &str,
    id: i64,
    columns: &[&str],
    new_line: bool,
) -> Result<wire::RecordProtection, Status> {
    api.review_record_protection(request(
        actor,
        wire::RecordProtectionRequest {
            new_line,
            record: Some(wire::ProtectedRecord {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                id,
            }),
            expected_revision: f.revision(table, id).await,
            columns: columns.iter().map(|s| s.to_string()).collect(),
        },
    ))
    .await
    .map(tonic::Response::into_inner)
}

async fn edit(
    f: &Fixture,
    table: &str,
    id: i64,
    data: Vec<(&str, CellWrite)>,
    review: wire::RecordProtection,
) -> wire::ProtectedChangeRequest {
    wire::ProtectedChangeRequest {
        confirmation: review.confirmation,
        change: Some(Change::Update(wire::PutTableDataConfirmedRequest {
            update: Some(PutTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                id,
                expected_revision: f.revision(table, id).await,
                data: data
                    .into_iter()
                    .map(|(key, value)| (key.into(), value))
                    .collect(),
            }),
            owner_move: None,
        })),
    }
}

async fn lock(
    f: &Fixture,
    table: &str,
    row: i64,
    module: &str,
    reference: &str,
    column: Option<&str>,
) {
    let (schema, id) = f.ids(table).await;
    let source = table_source::load(&f.pool, id).await.unwrap();
    let mut tx = write_transaction::begin(&f.pool).await.unwrap();
    let locked_columns = if let Some(name) = column {
        vec![f.physical(table, name).await]
    } else {
        Vec::new()
    };
    row_locks::acquire_row_lock(
        &mut tx,
        &source,
        schema,
        id,
        row,
        RowLockSpec {
            owner_module: module.into(),
            owner_ref: reference.into(),
            lock_level: if column.is_some() {
                RowLockLevel::Columns
            } else {
                RowLockLevel::Frozen
            },
            locked_columns,
            locked_by: None,
            reason: String::new(),
        },
    )
    .await
    .unwrap();
    write_transaction::commit(tx, None).await.unwrap();
}

async fn holds(f: &Fixture) -> serde_json::Value {
    sqlx::query_scalar("SELECT jsonb_build_array(
        (SELECT jsonb_agg(l ORDER BY id) FROM table_row_locks l),
        (SELECT jsonb_agg(s ORDER BY table_definition_id,row_id) FROM table_row_lookup_suspensions s))")
        .fetch_one(&f.pool).await.unwrap()
}

fn stale(status: Status) {
    assert_eq!(
        status
            .metadata()
            .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .unwrap(),
        common::grpc_error::PROTECTION_STALE_REASON
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn confirmed_line_recalculates_order_preserving_holds_and_auditing_money(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    holds::define_sale(&f, "order").await;
    let [product, order, line] = holds::insert_sale(
        &f,
        r#"(money-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#,
    )
    .await;
    let (api, actor) = user(&f).await;
    f.update("deal", order, vec![("approval", text("confirmed"))])
        .await;
    let buyer = f.insert("customer", vec![("name", text("Boris"))]).await;
    let mixed = f.try_update("deal", order, vec![
        ("approval", text("cancelled")), ("customer", link(buyer)),
    ]).await.unwrap_err();
    assert_eq!(mixed.message(), crate::i18n::text("server-bfa7fe33634d"));
    assert!(common::grpc_error::protected_record(&mixed).is_none());
    let frozen = holds(&f).await;
    f.update("product", product, vec![("price", eur("13"))])
        .await;
    let plain = f
        .try_update("deal_line", line, vec![("quantity", int(3))])
        .await
        .unwrap_err();
    assert_eq!(
        common::grpc_error::protected_record(&plain).unwrap().id,
        line
    );
    let r = review(&f, &api, actor, "deal_line", line, &["quantity"]).await;
    assert_eq!(r.outcome(), Outcome::EditOnce);
    assert_eq!(r.reasons[0].cause(), wire::ProtectionCause::SalesDocument);
    let save = edit(
        &f,
        "deal_line",
        line,
        vec![("quantity", int(3)), ("amount", eur("30"))],
        r,
    )
    .await;
    let mut wrong = save.clone();
    wrong.confirmation.as_mut().unwrap().code = "0000".into();
    stale(
        api.apply_protected_change(request(actor, wrong))
            .await
            .unwrap_err(),
    );
    api.apply_protected_change(request(actor, save.clone()))
        .await
        .unwrap();
    assert_eq!(f.read("deal", order, "total").await, "30.00");
    assert_eq!(f.read("deal_line", line, "price").await, "10.00");
    assert_eq!(holds(&f).await, frozen);
    stale(
        api.apply_protected_change(request(actor, save))
            .await
            .unwrap_err(),
    );
    let events:Vec<(Uuid,i64,serde_json::Value)>=sqlx::query_as(
        "SELECT actor_id,row_revision,details FROM row_audit_events WHERE table_definition_id = $1 AND row_id = $2 AND event_kind = 'protected_change'"
    ).bind(f.ids("deal_line").await.1).bind(line).fetch_all(&f.pool).await.unwrap();
    assert_eq!(events.len(), 1);
    let listed = api.list_row_audit_events(request(actor, wire::ListRowAuditEventsRequest {
        profile_name: PROFILE.into(), table_name: "deal_line".into(), id: line, limit: 0,
    })).await.unwrap().into_inner();
    assert!(listed.events.iter().any(|e| e.event_kind() == wire::RowAuditEventKind::ProtectedChange && e.actor_name == "editor"));
    let (who, rev, details) = &events[0];
    assert_eq!(*who, actor);
    assert_eq!(*rev, f.revision("deal_line", line).await);
    assert_eq!(
        details["reasons"][0]["cause"],
        "PROTECTION_CAUSE_SALES_DOCUMENT"
    );
    let amount = details["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["column"] == "amount")
        .unwrap();
    assert_eq!(amount["before"]["kind"]["Money"]["amount"], "20.00");
    assert_eq!(amount["after"]["kind"]["Money"]["amount"], "30.00");
    assert_eq!(amount["after"]["kind"]["Money"]["currency"], "EUR");

    let owner = review_request(&f, &api, actor, "deal", order, &[], true).await.unwrap();
    let add = wire::ProtectedChangeRequest {
        confirmation: owner.confirmation,
        change: Some(Change::Insert(wire::PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "deal_line".into(),
            data: [
                ("deal".into(), link(order)),
                ("product".into(), link(product)),
                ("quantity".into(), int(1)),
                ("amount".into(), eur("13")),
            ]
            .into(),
        })),
    };
    let Some(Written::Inserted(added)) = api
        .apply_protected_change(request(actor, add))
        .await
        .unwrap()
        .into_inner()
        .result
    else {
        panic!()
    };
    f.update("product", product, vec![("price", eur("16"))])
        .await;
    assert_eq!(
        f.read("deal_line", added.inserted_id, "price").await,
        "13.00"
    );
    assert_eq!(f.read("deal_line", line, "price").await, "10.00");
    assert_eq!(f.read("deal", order, "total").await, "43.00");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn retarget_reviews_and_recaptures_only_the_selected_lookup(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("product", vec![column("price", "int")]).await;
    f.define(
        "pair",
        vec![
            column("first", "link(product)"),
            column("second", "link(product)"),
            linked_value("price1", "first", "price"),
            linked_value("price2", "second", "price"),
        ],
    )
    .await;
    let (api, actor) = user(&f).await;
    let old = f.insert("product", vec![("price", int(11))]).await;
    let new = f.insert("product", vec![("price", int(22))]).await;
    let row = f
        .insert("pair", vec![("first", link(old)), ("second", link(old))])
        .await;
    lock(&f, "pair", row, "manual", "freeze", None).await;
    f.update("product", old, vec![("price", int(99))]).await;
    let r = review(&f, &api, actor, "pair", row, &["first"]).await;
    let mut save = edit(&f, "pair", row, vec![("first", link(new))], r).await;
    assert_review(
        &api.apply_protected_change(request(actor, save.clone()))
            .await
            .unwrap_err(),
    );
    let preview = api
        .preview_protected_change(request(actor, save.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(f.read("pair", row, "price1").await, "11");
    let Some(Change::Update(update)) = &mut save.change else {
        panic!()
    };
    update.owner_move = Some(OwnerMoveReview {
        preview_token: preview.preview_token,
        ..Default::default()
    });
    api.apply_protected_change(request(actor, save))
        .await
        .unwrap();
    f.update("product", new, vec![("price", int(44))]).await;
    assert_eq!(f.read("pair", row, "price1").await, "22");
    assert_eq!(f.read("pair", row, "price2").await, "11");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn protected_line_membership_changes_once_and_rejects_imports_and_connections(
    pool: sqlx::PgPool,
) {
    let f = Fixture::new(pool).await;
    f.priced_lines().await;
    f.own("line", "invoice").await;
    let (api, actor) = user(&f).await;
    let root = f.invoice("N").await;
    lock(&f, "invoice", root, "manual", "freeze", None).await;
    let data = [("invoice", link(root)), ("amount", eur("3"))];
    assert!(
        f.import(vec![("line", vec![import_row(data.clone())])])
            .await
            .is_err()
    );
    let mut batch = f.batch().await;
    let mapped = crate::catalog::shared::row_data::PhysicalRow::from_storage(
        [(
            f.physical("line", "invoice").await,
            crate::catalog::shared::cell::Cell::Link {
                id: root,
                version: None,
            },
        )]
        .into(),
    );
    let mut insert = holds::row("line", vec![]);
    insert.row = IncomingRow::Connected(crate::tables_data::operations::row_batch::MappedRow {
        data: mapped,
        sources: &[],
    });
    assert!(batch.insert(insert).await.is_err());
    drop(batch);
    let review_root = review_request(&f, &api, actor, "invoice", root, &[], true).await.unwrap();
    let save = wire::ProtectedChangeRequest {
        confirmation: review_root.confirmation,
        change: Some(Change::Insert(wire::PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "line".into(),
            data: data.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
        })),
    };
    let Some(Written::Inserted(line)) = api
        .apply_protected_change(request(actor, save.clone()))
        .await
        .unwrap()
        .into_inner()
        .result
    else {
        panic!()
    };
    stale(
        api.apply_protected_change(request(actor, save))
            .await
            .unwrap_err(),
    );
    assert_eq!(f.read("invoice", root, "total").await, "3.00");
    let id = line.inserted_id;
    let r = review(&f, &api, actor, "line", id, &[]).await;
    let delete = wire::ProtectedChangeRequest {
        confirmation: r.confirmation,
        change: Some(Change::Delete(DeleteTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "line".into(),
            record_id: id,
            expected_revision: f.revision("line", id).await,
        })),
    };
    api.apply_protected_change(request(actor, delete))
        .await
        .unwrap();
    assert_ne!(f.read("invoice", root, "total").await, "3.00");
    let count:i64=sqlx::query_scalar("SELECT count(*) FROM row_audit_events WHERE event_kind = 'protected_change' AND row_id = $1 AND details->'changes' <> '[]'::jsonb")
        .bind(id).fetch_one(&f.pool).await.unwrap();
    assert_eq!(count, 2);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn bank_match_closed_period_and_missing_update_stop_a_confirmation(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define(
        "payment",
        vec![column("amount", "int"), column("note", "text")],
    )
    .await;
    let row = f.insert("payment", vec![("amount", int(1))]).await;
    let (api, actor) = user(&f).await;
    lock(&f, "payment", row, "manual", "freeze", None).await;
    let initial = review(&f, &api, actor, "payment", row, &["amount"]).await;
    let old = edit(&f, "payment", row, vec![("amount", int(5))], initial).await;
    lock(
        &f,
        "payment",
        row,
        "bank_reconciliation",
        "match:11",
        Some("amount"),
    )
    .await;
    stale(
        api.apply_protected_change(request(actor, old))
            .await
            .unwrap_err(),
    );
    let r = review(&f, &api, actor, "payment", row, &["amount"]).await;
    assert_eq!(r.outcome(), Outcome::ResolveFirst);
    assert!(r.confirmation.is_none());
    let note = review(&f, &api, actor, "payment", row, &["note"]).await;
    let amount = edit(&f, "payment", row, vec![("amount", int(9))], note.clone()).await;
    assert!(
        api.apply_protected_change(request(actor, amount))
            .await
            .is_err()
    );
    let save = edit(&f, "payment", row, vec![("note", text("new"))], note).await;
    lock(&f, "payment", row, "accounting", "period:8", None).await;
    stale(
        api.apply_protected_change(request(actor, save.clone()))
            .await
            .unwrap_err(),
    );
    let closed = review(&f, &api, actor, "payment", row, &["note"]).await;
    assert_eq!(closed.outcome(), Outcome::ResolveFirst);
    assert_eq!(closed.reasons[0].period_id, Some(8));
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND action = 'update'")
        .execute(&f.pool)
        .await
        .unwrap();
    rbac::reload(&f.pool).await.unwrap();
    assert_eq!(
        api.apply_protected_change(request(actor, save))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(f.read("payment", row, "amount").await, "1");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn pass_never_opens_an_unrelated_ledger_or_waives_its_limit(pool: sqlx::PgPool) {
    use crate::table_definition::{
        lifecycle_policy::TableLifecyclePolicy, set_table_lifecycle_policy,
    };
    let f = Fixture::new(pool).await;
    f.stock(vec![column("unit", "text")]).await;
    let (api, actor) = user(&f).await;
    let revision = sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
        .bind(f.ids("product").await.1)
        .fetch_one(&f.pool)
        .await
        .unwrap();
    set_table_lifecycle_policy(
        &f.pool,
        PROFILE,
        "product",
        TableLifecyclePolicy {
            nonnegative_ledger_columns: ["stock".to_string()].into(),
            ..Default::default()
        },
        revision,
    )
    .await
    .unwrap();
    let product = f.insert("product", vec![("unit", text("piece"))]).await;
    let row = f
        .insert(
            "movement",
            vec![("product", link(product)), ("quantity", int(5))],
        )
        .await;
    lock(&f, "movement", row, "manual", "freeze", None).await;
    let r = review(&f, &api, actor, "movement", row, &["quantity"]).await;
    let save = edit(&f, "movement", row, vec![("quantity", int(-1))], r.clone()).await;
    let error = api
        .apply_protected_change(request(actor, save))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(f.read("product", product, "stock").await, "5");
    lock(&f, "product", product, "manual", "freeze", None).await;
    let save = edit(&f, "movement", row, vec![("quantity", int(7))], r).await;
    let error = api
        .apply_protected_change(request(actor, save))
        .await
        .unwrap_err();
    assert_eq!(
        common::grpc_error::protected_record(&error)
            .unwrap()
            .table_name,
        "product"
    );
    assert_eq!(f.read("product", product, "stock").await, "5");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn only_a_confirmed_save_recomputes_a_locked_formula(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("product", vec![column("price", "int")]).await;
    f.define(
        "offer",
        vec![
            column("product", "link(product)"),
            column("quantity", "int"),
            column("sum", "int"),
        ],
    )
    .await;
    f.formula(
        "offer",
        "sum",
        r#"(decimal-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#,
    )
    .await;
    let (api, actor) = user(&f).await;
    let product = f.insert("product", vec![("price", int(5))]).await;
    let row = f
        .insert(
            "offer",
            vec![("product", link(product)), ("quantity", int(2))],
        )
        .await;
    lock(&f, "offer", row, "sales", "document_state", Some("sum")).await;
    f.update("product", product, vec![("price", int(8))]).await;
    assert_eq!(f.read("offer", row, "sum").await, "10");
    let unconfirmed = f
        .try_update("offer", row, vec![("quantity", int(3))])
        .await
        .unwrap_err();
    assert_eq!(
        common::grpc_error::protected_record(&unconfirmed)
            .unwrap()
            .id,
        row
    );
    assert_eq!(f.read("offer", row, "sum").await, "10");
    let r = review(&f, &api, actor, "offer", row, &["sum"]).await;
    let save = edit(
        &f,
        "offer",
        row,
        vec![("quantity", int(3)), ("sum", int(24))],
        r,
    )
    .await;
    api.apply_protected_change(request(actor, save))
        .await
        .unwrap();
    assert_eq!(f.read("offer", row, "sum").await, "24");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn nested_insert_reviews_the_direct_owner_and_refuses_moves_and_root_deletes(
    pool: sqlx::PgPool,
) {
    let f = Fixture::new(pool).await;
    f.invoices().await;
    f.own("vat_row", "invoice").await;
    f.own("line", "vat_row").await;
    let (api, actor) = user(&f).await;
    let root = f.invoice("A").await;
    let vat = f.vat_row(root, 20).await;
    let other = f.vat_row(f.invoice("B").await, 20).await;
    let product = f.insert("product", vec![("price", eur("5"))]).await;
    lock(&f, "invoice", root, "manual", "freeze", None).await;
    let data = vec![
        ("vat_row", link(vat)),
        ("product", link(product)),
        ("quantity", int(2)),
    ];
    let mut batch = f.batch().await;
    let refused = batch
        .insert(holds::row("line", data.clone()))
        .await
        .unwrap_err();
    drop(batch);
    let target = common::grpc_error::protected_record(&refused).unwrap();
    assert_eq!((target.table_name.as_str(), target.id), ("vat_row", vat));
    let reviewed = review_request(&f, &api, actor, "vat_row", vat, &[], true).await.unwrap();
    let insert = wire::ProtectedChangeRequest {
        confirmation: reviewed.confirmation,
        change: Some(Change::Insert(wire::PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "line".into(),
            data: data
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect(),
        })),
    };
    api.preview_protected_change(request(actor, insert.clone()))
        .await
        .unwrap();
    let Some(Written::Inserted(line)) = api
        .apply_protected_change(request(actor, insert))
        .await
        .unwrap()
        .into_inner()
        .result
    else {
        panic!()
    };
    assert_eq!(f.read("invoice", root, "total").await, "12.00");
    let r = review(&f, &api, actor, "line", line.inserted_id, &["vat_row"]).await;
    let moved = edit(
        &f,
        "line",
        line.inserted_id,
        vec![("vat_row", link(other))],
        r,
    )
    .await;
    assert!(
        api.preview_protected_change(request(actor, moved))
            .await
            .is_err()
    );
    let r = review(&f, &api, actor, "invoice", root, &[]).await;
    let delete = wire::ProtectedChangeRequest {
        confirmation: r.confirmation,
        change: Some(Change::Delete(DeleteTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "invoice".into(),
            record_id: root,
            expected_revision: f.revision("invoice", root).await,
        })),
    };
    assert!(
        api.apply_protected_change(request(actor, delete))
            .await
            .is_err()
    );
    assert_eq!(f.read("invoice", root, "total").await, "12.00");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn header_column_lock_does_not_cover_existing_or_new_lines(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.priced_lines().await;
    f.own("line", "invoice").await;
    let (api, actor) = user(&f).await;
    let root = f.invoice("A").await;
    let line = f.insert("line", vec![("invoice", link(root)), ("amount", eur("1"))]).await;
    lock(&f, "invoice", root, "bank_reconciliation", "match:11", Some("number")).await;
    let status = api.get_record_status(request(actor, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "line".into(), id: line,
    })).await.unwrap().into_inner();
    assert!(status.protections.is_empty());
    let edit = review(&f, &api, actor, "line", line, &["amount"]).await;
    let add = review_request(&f, &api, actor, "invoice", root, &[], true).await.unwrap();
    for answer in [edit, add] {
        assert_eq!(answer.outcome(), Outcome::Open);
        assert!(answer.reasons.is_empty());
        assert!(answer.confirmation.is_none());
    }
    let invalid = review_request(&f, &api, actor, "invoice", root, &["number"], true).await.unwrap_err();
    assert_eq!(invalid.code(), Code::InvalidArgument);
    lock(&f, "invoice", root, "manual", "freeze", None).await;
    let add = review_request(&f, &api, actor, "invoice", root, &[], true).await.unwrap();
    assert_eq!(add.outcome(), Outcome::EditOnce);
    assert_eq!(add.reasons.len(), 1);
    api.apply_protected_change(request(actor, wire::ProtectedChangeRequest {
        confirmation: add.confirmation,
        change: Some(Change::Insert(wire::PostTableDataRequest {
            profile_name: PROFILE.into(), table_name: "line".into(),
            data: [("invoice".into(), link(root)), ("amount".into(), eur("2"))].into(),
        })),
    })).await.unwrap();
    assert_eq!(f.read("invoice", root, "total").await, "3.00");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn priced_protected_insert_and_update_require_both_decisions(pool: sqlx::PgPool) {
    use crate::modules::pricing::grpc::PricingService;
    use common::proto::kompress::{
        pricing::{self, PricingChoiceKind, pricing_server::Pricing},
        table_definition::{ModuleScope, SetModuleConfigurationRequest, module_scope},
    };

    let f = Fixture::new(pool).await;
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)").bind(PROFILE).execute(&f.pool).await.unwrap();
    crate::capabilities::runtime::configuration::set_configuration(&f.pool, SetModuleConfigurationRequest {
        scope: Some(ModuleScope { target: Some(module_scope::Target::ProfileName(PROFILE.into())) }),
        enabled_modules: vec!["pricing".into()],
        ..Default::default()
    }).await.unwrap();
    f.define("items", vec![column("name", "text")]).await;
    f.define("entries", vec![
        column("list", "link(price_lists)"), column("item", "link(items)"),
        column("quantity", "numeric"), money("price"),
    ]).await;
    f.define("invoice", vec![column("number", "text")]).await;
    f.define("line", vec![
        column("invoice", "link(invoice)"), column("item", "link(items)"),
        column("quantity", "numeric"), column("day", "date"), money("price"),
    ]).await;
    f.own("line", "invoice").await;
    let policy = f.set_up("price_rules", vec![
        ("name", text("Quoted")), ("selection_strategy", text("customer_then_quantity")),
        ("missing_price", text("allow_manual")), ("manual_price", text("allowed")),
        ("require_manual_reason", cell(Kind::Boolean(true))), ("rounding", text("none")),
    ]).await;
    let source = f.set_up("sources", vec![
        ("name", text("Catalog")), ("entry_table_id", int(f.ids("entries").await.1)),
        ("list_column_id", int(f.column_id("entries", "list").await)),
        ("item_column_id", int(f.column_id("entries", "item").await)),
        ("quantity_column_id", int(f.column_id("entries", "quantity").await)),
        ("price_column_id", int(f.column_id("entries", "price").await)),
    ]).await;
    let binding_id = f.set_up("price_links", vec![
        ("name", text("Unit price")), ("source_id", link(source)), ("policy_id", link(policy)),
        ("sale_table_id", int(f.ids("line").await.1)),
        ("item_column_id", int(f.column_id("line", "item").await)),
        ("quantity_column_id", int(f.column_id("line", "quantity").await)),
        ("date_column_id", int(f.column_id("line", "day").await)),
        ("price_column_id", int(f.column_id("line", "price").await)),
        ("enabled", cell(Kind::Boolean(true))),
    ]).await;
    let (api, actor) = user(&f).await;
    let prices = PricingService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let item = f.insert("items", vec![("name", text("File"))]).await;
    let invoice = f.invoice("F-PRICE").await;
    lock(&f, "invoice", invoice, "manual", "freeze", None).await;
    let review_owner = review_request(&f, &api, actor, "invoice", invoice, &[], true).await.unwrap();
    let quantity = |value: &str| cell(Kind::Decimal(value.into()));
    let priced = |change, kind: PricingChoiceKind, reason: &str| pricing::PricedProtectedChangeRequest {
        change: Some(change),
        choices: vec![pricing::PricingChoice {
            binding_id, kind: kind.into(), reason: reason.into(), ..Default::default()
        }],
    };
    let add = priced(wire::ProtectedChangeRequest {
        confirmation: review_owner.confirmation,
        change: Some(Change::Insert(wire::PostTableDataRequest {
            profile_name: PROFILE.into(), table_name: "line".into(),
            data: [
                ("invoice".into(), link(invoice)), ("item".into(), link(item)),
                ("day".into(), cell(Kind::Temporal("2026-11-02".into()))),
                ("quantity".into(), quantity("2")), ("price".into(), eur("7")),
            ].into(),
        })),
    }, PricingChoiceKind::Manual, "By agreement");
    let mut invalid = add.clone();
    invalid.choices[0].reason.clear();
    let error = prices.apply_priced_protected_change(request(actor, invalid)).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    prices.preview_priced_protected_change(request(actor, add.clone())).await.unwrap();
    let Some(Written::Inserted(inserted)) = prices.apply_priced_protected_change(request(actor, add))
        .await.unwrap().into_inner().result else { panic!() };
    let line = inserted.inserted_id;
    let r = review(&f, &api, actor, "line", line, &["quantity"]).await;
    let update = edit(&f, "line", line, vec![("quantity", quantity("3"))], r.clone()).await;
    let mut save = priced(update, PricingChoiceKind::Keep, "Same agreement");
    let mut wrong = save.clone();
    wrong.change.as_mut().unwrap().confirmation.as_mut().unwrap().code = "0000".into();
    stale(prices.apply_priced_protected_change(request(actor, wrong)).await.unwrap_err());
    let preview = prices.preview_priced_protected_change(request(actor, save.clone())).await.unwrap().into_inner();
    assert_eq!(f.read("line", line, "quantity").await, "2");
    let Some(Change::Update(update)) = &mut save.change.as_mut().unwrap().change else { panic!() };
    update.owner_move = Some(OwnerMoveReview { preview_token: preview.preview_token, ..Default::default() });
    let mut changed = save.clone();
    changed.choices[0].reason = "Different agreement".into();
    assert!(prices.apply_priced_protected_change(request(actor, changed)).await.is_err());
    prices.apply_priced_protected_change(request(actor, save)).await.unwrap();
    assert_eq!(f.read("line", line, "quantity").await, "3");
    assert_eq!(f.read("line", line, "price").await, "7.00");
    let history = prices.get_pricing_history(request(actor, pricing::GetPricingHistoryRequest {
        profile_name: PROFILE.into(), table_name: "line".into(), record_id: line, ..Default::default()
    })).await.unwrap().into_inner();
    assert_eq!(history.decisions.len(), 2);
    assert_eq!(history.decisions[0].origin(), pricing::PriceOrigin::Retained);
    assert_eq!(history.decisions[0].reason, "Same agreement");
    assert_eq!(history.decisions[1].origin(), pricing::PriceOrigin::Manual);
    assert_eq!(history.decisions[1].reason, "By agreement");
    let delete = priced(wire::ProtectedChangeRequest {
        confirmation: r.confirmation,
        change: Some(Change::Delete(DeleteTableDataRequest {
            profile_name: PROFILE.into(), table_name: "line".into(), record_id: line,
            expected_revision: f.revision("line", line).await,
        })),
    }, PricingChoiceKind::Keep, "Delete");
    assert_eq!(prices.apply_priced_protected_change(request(actor, delete.clone())).await.unwrap_err().code(), Code::InvalidArgument);
    assert_eq!(prices.preview_priced_protected_change(request(actor, delete)).await.unwrap_err().code(), Code::InvalidArgument);
}
