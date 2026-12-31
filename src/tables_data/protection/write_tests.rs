use super::*;
use crate::{auth::rbac, tables_data::grpc::TablesDataService};
use common::proto::kompress::tables_data::{
    self as wire, ProtectionOutcome as Outcome, tables_data_server::TablesData,
};
use tonic::Request;

fn request<T>(actor: Uuid, input: T) -> Request<T> {
    let mut r = Request::new(input);
    r.metadata_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    r.metadata_mut().insert("operation-created-at", jiff::Timestamp::now().to_string().parse().unwrap());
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

fn record(table: &str, id: i64) -> wire::ProtectedRecord {
    wire::ProtectedRecord { profile_name: PROFILE.into(), table_name: table.into(), id }
}

async fn review(f: &Fixture, api: &TablesDataService, actor: Uuid, table: &str, id: i64) -> wire::RecordProtection {
    api.review_record_protection(request(actor, wire::RecordProtectionRequest {
        record: Some(record(table, id)), expected_revision: f.revision(table, id).await,
    })).await.unwrap().into_inner()
}

async fn unlock_request(f: &Fixture, api: &TablesDataService, actor: Uuid, table: &str, id: i64) -> wire::UnlockRecordRequest {
    wire::UnlockRecordRequest {
        record: Some(record(table, id)), expected_revision: f.revision(table, id).await,
        confirmation: review(f, api, actor, table, id).await.confirmation,
    }
}

async fn unlock(f: &Fixture, api: &TablesDataService, actor: Uuid, table: &str, id: i64) -> wire::RecordStatus {
    let input = unlock_request(f, api, actor, table, id).await;
    api.unlock_record(request(actor, input)).await.unwrap().into_inner()
}

async fn status(api: &TablesDataService, actor: Uuid, table: &str, id: i64) -> wire::RecordStatus {
    api.get_record_status(request(actor, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: table.into(), id,
    })).await.unwrap().into_inner()
}

/// Locking twice is as good as once.
async fn relock(api: &TablesDataService, actor: Uuid, table: &str, id: i64) -> wire::RecordStatus {
    let input = wire::RelockRecordRequest { unlock_id: status(api, actor, table, id).await.unlock.unwrap().id };
    for _ in 0..2 {
        api.relock_record(request(actor, input.clone())).await.unwrap();
    }
    status(api, actor, table, id).await
}

async fn unlocks(f: &Fixture) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM record_unlocks").fetch_one(&f.pool).await.unwrap()
}

async fn edit(f: &Fixture, table: &str, id: i64, data: Vec<(&str, CellWrite)>) -> PutTableDataRequest {
    PutTableDataRequest {
        profile_name: PROFILE.into(), table_name: table.into(), id,
        expected_revision: f.revision(table, id).await,
        data: data.into_iter().map(|(key, value)| (key.into(), value)).collect(),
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

/// The desktop turns `until` into local time.
fn assert_busy(status: &Status) {
    assert_eq!(status.metadata().get("kompress-message-key").unwrap(), "server-protection-busy");
    let args = status.metadata().get_bin("kompress-message-args-bin").unwrap().to_bytes().unwrap();
    let args: std::collections::BTreeMap<String, String> = serde_json::from_slice(&args).unwrap();
    assert_eq!(args["name"], "editor");
    assert!(args["until"].parse::<jiff::Timestamp>().unwrap() > jiff::Timestamp::now());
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
async fn unlocking_a_line_opens_the_locked_tree_until_relocked(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.priced_lines().await;
    f.own("line", "invoice").await;
    let (api, actor) = user(&f).await;
    let root = f.invoice("A").await;
    let line = f.insert("line", vec![("invoice", link(root)), ("amount", eur("1"))]).await;
    let revisions = async || (f.revision("invoice", root).await, f.revision("line", line).await);
    let unlocked = revisions().await;
    lock(&f, "invoice", root, "manual", "freeze", None).await;
    let old = unlock_request(&f, &api, actor, "invoice", root).await;
    lock(&f, "line", line, "manual", "freeze", None).await;
    stale(api.unlock_record(request(actor, old)).await.unwrap_err());
    let frozen = holds(&f).await;
    let input = unlock_request(&f, &api, actor, "line", line).await;
    let mut wrong = input.clone();
    wrong.confirmation.as_mut().unwrap().code = "0000".into();
    stale(api.unlock_record(request(actor, wrong)).await.unwrap_err());
    let open = api.unlock_record(request(actor, input.clone())).await.unwrap().into_inner();
    assert!(open.protections.is_empty());
    assert_eq!(open.freeze_state(), wire::RowFreezeState::Open);
    let status = open.unlock.unwrap();
    assert!(status.by_you && status.locks_at.is_some());
    assert_eq!(status.record, Some(record("invoice", root)));
    assert_eq!(revisions().await, unlocked);
    stale(api.unlock_record(request(actor, input)).await.unwrap_err());
    let save = edit(&f, "line", line, vec![("amount", eur("3"))]).await;
    api.put_table_data(request(actor, save)).await.unwrap();
    assert_eq!(f.read("invoice", root, "total").await, "3.00");
    let changed = revisions().await;
    let closed = relock(&api, actor, "line", line).await;
    assert!(closed.unlock.is_none());
    assert_eq!(closed.protections.len(), 2);
    assert_eq!(revisions().await, changed);
    assert_eq!(holds(&f).await[0], frozen[0]);
    let save = edit(&f, "line", line, vec![("amount", eur("5"))]).await;
    assert!(api.put_table_data(request(actor, save)).await.is_err());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn closing_a_period_during_an_unlock_takes_effect_immediately(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.priced_lines().await;
    let (api, actor) = user(&f).await;
    let root = f.invoice("A").await;
    lock(&f, "invoice", root, "manual", "freeze", None).await;
    unlock(&f, &api, actor, "invoice", root).await;
    lock(&f, "invoice", root, "accounting", "period:8", None).await;
    let save = edit(&f, "invoice", root, vec![("number", text("B"))]).await;
    assert!(api.put_table_data(request(actor, save)).await.is_err());
    sqlx::query("UPDATE record_unlocks SET locks_at = CURRENT_TIMESTAMP").execute(&f.pool).await.unwrap();
    crate::tables_data::protection::expire(&f.pool).await.unwrap();
    let closed = review(&f, &api, actor, "invoice", root).await;
    assert!(closed.confirmation.is_none());
    assert_eq!(closed.reasons[0].outcome(), Outcome::ResolveFirst);
    assert_eq!(closed.reasons[0].period_id, Some(8));
    let actors: Vec<Option<Uuid>> = sqlx::query_scalar(
        "SELECT actor_id FROM row_audit_events WHERE event_kind = 'record_relocked'"
    ).fetch_all(&f.pool).await.unwrap();
    assert_eq!(actors, [None]);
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
    unlock(&f, &api, actor, "pair", row).await;
    let save = edit(&f, "pair", row, vec![("first", link(new))]).await;
    assert_review(
        &api.put_table_data(request(actor, save.clone()))
            .await
            .unwrap_err(),
    );
    let preview = api
        .preview_owner_move(request(actor, wire::PutTableDataConfirmedRequest {
            update: Some(save.clone()), owner_move: Some(OwnerMoveReview::default()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(f.read("pair", row, "price1").await, "11");
    api.put_table_data_confirmed(request(actor, wire::PutTableDataConfirmedRequest {
        update: Some(save), owner_move: Some(OwnerMoveReview {
            preview_token: preview.preview_token, ..Default::default()
        }),
    })).await.unwrap();
    relock(&api, actor, "pair", row).await;
    f.update("product", new, vec![("price", int(44))]).await;
    assert_eq!(f.read("pair", row, "price1").await, "22");
    assert_eq!(f.read("pair", row, "price2").await, "11");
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
    let r = review(&f, &api, actor, "deal_line", line).await;
    assert_eq!(r.reasons[0].cause(), wire::ProtectionCause::SalesDocument);
    unlock(&f, &api, actor, "deal_line", line).await;
    let save = edit(&f, "deal_line", line, vec![("quantity", int(3)), ("amount", eur("30"))]).await;
    api.put_table_data(request(actor, save)).await.unwrap();
    assert_eq!(f.read("deal", order, "total").await, "30.00");
    assert_eq!(f.read("deal_line", line, "price").await, "10.00");
    let events:Vec<(Uuid,i64,serde_json::Value)>=sqlx::query_as(
        "SELECT actor_id,row_revision,details FROM row_audit_events WHERE table_definition_id = $1 AND row_id = $2 AND event_kind = 'unlocked_change'"
    ).bind(f.ids("deal_line").await.1).bind(line).fetch_all(&f.pool).await.unwrap();
    assert_eq!(events.len(), 1);
    let listed = api.list_row_audit_events(request(actor, wire::ListRowAuditEventsRequest {
        profile_name: PROFILE.into(), table_name: "deal_line".into(), id: line, limit: 0,
    })).await.unwrap().into_inner();
    assert!(listed.events.iter().any(|e| e.event_kind() == wire::RowAuditEventKind::UnlockedChange && e.actor_name == "editor"));
    let (who, rev, details) = &events[0];
    assert_eq!(*who, actor);
    assert_eq!(*rev, f.revision("deal_line", line).await);
    let reasons: serde_json::Value = sqlx::query_scalar(
        "SELECT details FROM row_audit_events WHERE event_kind = 'record_unlocked'"
    ).fetch_one(&f.pool).await.unwrap();
    assert_eq!(reasons["reasons"][0]["cause"], "PROTECTION_CAUSE_SALES_DOCUMENT");
    let amount = details["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["column"] == "amount")
        .unwrap();
    assert_eq!(amount["before"]["kind"]["Money"]["amount"], "20.00");
    assert_eq!(amount["after"]["kind"]["Money"]["amount"], "30.00");
    assert_eq!(amount["after"]["kind"]["Money"]["currency"], "EUR");

    let add = wire::PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "deal_line".into(),
            data: [
                ("deal".into(), link(order)),
                ("product".into(), link(product)),
                ("quantity".into(), int(1)),
                ("amount".into(), eur("13")),
            ]
            .into(),
    };
    let added = api.post_table_data(request(actor, add)).await.unwrap().into_inner();
    relock(&api, actor, "deal", order).await;
    let closed = holds(&f).await;
    for key in ["owner_ref", "lock_level", "locked_columns", "unlock_id"] {
        assert_eq!(closed[0][0][key], frozen[0][0][key]);
    }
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
async fn locked_order_refuses_import_and_connection_then_accepts_insert_and_delete(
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
    unlock(&f, &api, actor, "invoice", root).await;
    let save = wire::PostTableDataRequest {
        profile_name: PROFILE.into(), table_name: "line".into(),
        data: data.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
    };
    let line = api.post_table_data(request(actor, save)).await.unwrap().into_inner();
    assert_eq!(f.read("invoice", root, "total").await, "3.00");
    let id = line.inserted_id;
    let delete = DeleteTableDataRequest {
        profile_name: PROFILE.into(), table_name: "line".into(), record_id: id,
        expected_revision: f.revision("line", id).await,
    };
    api.delete_table_data(request(actor, delete)).await.unwrap();
    assert_ne!(f.read("invoice", root, "total").await, "3.00");
    let count:i64=sqlx::query_scalar("SELECT count(*) FROM row_audit_events WHERE event_kind = 'unlocked_change' AND row_id = $1 AND details->'changes' <> '[]'::jsonb")
        .bind(id).fetch_one(&f.pool).await.unwrap();
    assert_eq!(count, 2);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn unlock_never_opens_an_unrelated_ledger_or_waives_its_limit(pool: sqlx::PgPool) {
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
    unlock(&f, &api, actor, "movement", row).await;
    let save = edit(&f, "movement", row, vec![("quantity", int(-1))]).await;
    let error = api
        .put_table_data(request(actor, save))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(f.read("product", product, "stock").await, "5");
    lock(&f, "product", product, "manual", "freeze", None).await;
    let save = edit(&f, "movement", row, vec![("quantity", int(7))]).await;
    let error = api
        .put_table_data(request(actor, save))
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
async fn a_locked_formula_recomputes_on_the_next_save_after_unlock(pool: sqlx::PgPool) {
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
    lock(&f, "offer", row, "documents", "1:1", Some("sum")).await;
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
    unlock(&f, &api, actor, "offer", row).await;
    let save = edit(
        &f,
        "offer",
        row,
        vec![("quantity", int(3)), ("sum", int(24))],
    )
    .await;
    api.put_table_data(request(actor, save))
        .await
        .unwrap();
    assert_eq!(f.read("offer", row, "sum").await, "24");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn nested_insert_reviews_the_direct_owner_and_still_requires_move_review(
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
    unlock(&f, &api, actor, "vat_row", vat).await;
    let insert = wire::PostTableDataRequest {
        profile_name: PROFILE.into(), table_name: "line".into(),
        data: data.into_iter().map(|(name, value)| (name.to_owned(), value)).collect(),
    };
    let line = api.post_table_data(request(actor, insert)).await.unwrap().into_inner();
    assert_eq!(f.read("invoice", root, "total").await, "12.00");
    let moved = edit(&f, "line", line.inserted_id, vec![("vat_row", link(other))]).await;
    assert_review(&api.put_table_data(request(actor, moved)).await.unwrap_err());
    let delete = DeleteTableDataRequest {
        profile_name: PROFILE.into(), table_name: "invoice".into(), record_id: root,
        expected_revision: f.revision("invoice", root).await,
    };
    assert!(api.delete_table_data(request(actor, delete)).await.is_err());
    assert_eq!(f.read("invoice", root, "total").await, "12.00");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn ordinary_priced_saves_keep_the_decision_history_during_an_unlock(pool: sqlx::PgPool) {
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
    unlock(&f, &api, actor, "invoice", invoice).await;
    let quantity = |value: &str| cell(Kind::Decimal(value.into()));
    let choices = |kind: PricingChoiceKind, reason: &str| vec![pricing::PricingChoice {
        binding_id, kind: kind.into(), reason: reason.into(), ..Default::default()
    }];
    let add = pricing::PostPricedRecordRequest {
        choices: choices(PricingChoiceKind::Manual, "By agreement"),
        row: Some(wire::PostTableDataRequest {
            profile_name: PROFILE.into(), table_name: "line".into(),
            data: [
                ("invoice".into(), link(invoice)), ("item".into(), link(item)),
                ("day".into(), cell(Kind::Temporal("2026-11-02".into()))),
                ("quantity".into(), quantity("2")), ("price".into(), eur("7")),
            ].into(),
        }),
    };
    let mut invalid = add.clone();
    invalid.choices[0].reason.clear();
    let error = prices.post_priced_record(request(actor, invalid)).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    let line = prices.post_priced_record(request(actor, add)).await.unwrap().into_inner().inserted_id;
    let update = edit(&f, "line", line, vec![("quantity", quantity("3"))]).await;
    let mut save = pricing::PutPricedRecordRequest {
        row: Some(update), choices: choices(PricingChoiceKind::Keep, "Same agreement"),
        owner_move: Some(OwnerMoveReview::default()),
    };
    let preview = prices.preview_priced_owner_move(request(actor, save.clone())).await.unwrap().into_inner();
    assert_eq!(f.read("line", line, "quantity").await, "2");
    save.owner_move = Some(OwnerMoveReview { preview_token: preview.preview_token, ..Default::default() });
    let mut changed = save.clone();
    changed.choices[0].reason = "Different agreement".into();
    assert!(prices.put_priced_record(request(actor, changed)).await.is_err());
    prices.put_priced_record(request(actor, save)).await.unwrap();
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
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn only_the_unlocker_can_change_add_or_delete_but_an_editor_can_relock(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.priced_lines().await;
    f.own("line", "invoice").await;
    let (api, actor) = user(&f).await;
    let other = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('other', 'accountant', 'SK') RETURNING id")
        .fetch_one(&f.pool).await.unwrap();
    let order = f.invoice("A").await;
    let line = f.insert("line", vec![("invoice", link(order)), ("amount", eur("1"))]).await;
    lock(&f, "invoice", order, "manual", "freeze", None).await;
    unlock(&f, &api, actor, "invoice", order).await;
    let status = status(&api, other, "line", line).await.unlock.unwrap();
    assert!(!status.by_you);
    assert_eq!(status.unlocked_by, "editor");
    let put = edit(&f, "line", line, vec![("amount", eur("3"))]).await;
    let add = wire::PostTableDataRequest {
        profile_name: PROFILE.into(), table_name: "line".into(),
        data: [("invoice".into(), link(order)), ("amount".into(), eur("2"))].into(),
    };
    let delete = DeleteTableDataRequest {
        profile_name: PROFILE.into(), table_name: "line".into(), record_id: line,
        expected_revision: f.revision("line", line).await,
    };
    for refusal in [
        api.put_table_data(request(other, put)).await.unwrap_err(),
        api.post_table_data(request(other, add)).await.unwrap_err(),
        api.delete_table_data(request(other, delete)).await.unwrap_err(),
    ] {
        assert_busy(&refusal);
    }
    relock(&api, other, "line", line).await;
    assert_eq!(f.read("invoice", order, "total").await, "1.00");
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM row_audit_events WHERE event_kind = 'unlocked_change'")
        .fetch_one(&f.pool).await.unwrap(), 0);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn bank_columns_stay_locked_and_unlock_requires_update_permission(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("payment", vec![column("amount", "int"), column("note", "text")]).await;
    let row = f.insert("payment", vec![("amount", int(1))]).await;
    let (api, actor) = user(&f).await;
    lock(&f, "payment", row, "manual", "freeze", None).await;
    let old = unlock_request(&f, &api, actor, "payment", row).await;
    lock(&f, "payment", row, "bank_reconciliation", "match:11", Some("amount")).await;
    stale(api.unlock_record(request(actor, old)).await.unwrap_err());
    let open = unlock(&f, &api, actor, "payment", row).await;
    assert_eq!(open.protections.len(), 1);
    assert_eq!(open.protections[0].columns, ["amount"]);
    assert!(!open.protections[0].covers_lines);
    let change = edit(&f, "payment", row, vec![("amount", int(9))]).await;
    assert!(api.put_table_data(request(actor, change)).await.is_err());
    let note = edit(&f, "payment", row, vec![("note", text("new"))]).await;
    api.put_table_data(request(actor, note.clone())).await.unwrap();
    let stale_save = api.put_table_data(request(actor, note)).await.unwrap_err();
    assert_eq!(stale_save.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
        common::grpc_error::ROW_STALE_REASON);
    relock(&api, actor, "payment", row).await;
    let input = unlock_request(&f, &api, actor, "payment", row).await;
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND action = 'update'")
        .execute(&f.pool).await.unwrap();
    rbac::reload(&f.pool).await.unwrap();
    assert_eq!(api.unlock_record(request(actor, input)).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(f.read("payment", row, "amount").await, "1");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_column_lock_rejects_reuse_of_the_code_after_relock(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("offer", vec![column("number", "text")]).await;
    let id = f.insert("offer", vec![("number", text("A"))]).await;
    let (api, actor) = user(&f).await;
    lock(&f, "offer", id, "documents", "1:1", Some("number")).await;
    let input = unlock_request(&f, &api, actor, "offer", id).await;
    api.unlock_record(request(actor, input.clone())).await.unwrap();
    relock(&api, actor, "offer", id).await;
    stale(api.unlock_record(request(actor, input)).await.unwrap_err());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_in_flight_save_finishes_before_relock_and_a_late_save_gets_the_record(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.priced_lines().await;
    let (api, actor) = user(&f).await;
    let order = f.invoice("A").await;
    lock(&f, "invoice", order, "manual", "freeze", None).await;
    unlock(&f, &api, actor, "invoice", order).await;
    let unlock_id = status(&api, actor, "invoice", order).await.unlock.unwrap().id;
    let mut batch = f.batch().await;
    batch.update(edit(&f, "invoice", order, vec![("number", text("B"))]).await, actor, "UTC", None)
        .await.unwrap();
    let relock = api.relock_record(request(actor, wire::RelockRecordRequest { unlock_id }));
    tokio::pin!(relock);
    assert!(tokio::time::timeout(std::time::Duration::from_millis(50), &mut relock).await.is_err());
    batch.commit().await.unwrap();
    relock.await.unwrap();
    assert_eq!(status(&api, actor, "invoice", order).await.freeze_state(), wire::RowFreezeState::Frozen);
    assert_eq!(f.read("invoice", order, "number").await, "B");
    let late = edit(&f, "invoice", order, vec![("number", text("C"))]).await;
    let refusal = api.put_table_data(request(actor, late)).await.unwrap_err();
    assert_eq!(common::grpc_error::protected_record(&refusal), Some(record("invoice", order)));
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM row_audit_events WHERE event_kind = 'unlocked_change'")
        .fetch_one(&f.pool).await.unwrap();
    assert_eq!(count, 1);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn lifting_the_manual_lock_permanently_reconnects_held_children(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("product", vec![column("price", "int")]).await;
    f.define("orders", vec![column("name", "text")]).await;
    f.define("line", vec![column("orders", "link(orders)"), column("product", "link(product)"),
        linked_value("price", "product", "price")]).await;
    f.own("line", "orders").await;
    let product = f.insert("product", vec![("price", int(10))]).await;
    let order = f.insert("orders", vec![("name", text("A"))]).await;
    let line = f.insert("line", vec![("orders", link(order)), ("product", link(product))]).await;
    let (api, actor) = user(&f).await;
    lock(&f, "orders", order, "manual", "freeze", None).await;
    unlock(&f, &api, actor, "orders", order).await;
    let before = f.read("line", line, "price").await;
    f.update("product", product, vec![("price", int(77))]).await;
    assert_eq!(f.read("line", line, "price").await, before);
    let mut action = wire::RowLifecycleActionRequest {
        profile_name: PROFILE.into(), table_name: "orders".into(), id: order,
        expected_revision: f.revision("orders", order).await, ..Default::default()
    };
    action.preview_token = api.preview_unfreeze_row(request(actor, action.clone())).await.unwrap().into_inner().preview_token;
    api.unfreeze_row(request(actor, action)).await.unwrap();
    assert_eq!(f.read("line", line, "price").await, "77");
    // The unlock ended with its last lock.
    assert_eq!(unlocks(&f).await, 0);
    assert!(status(&api, actor, "orders", order).await.unlock.is_none());
}

/// Orders with a delivery day, and lines that show it next to the price of their product.
async fn orders(f: &Fixture) -> [i64; 3] {
    f.define("product", vec![column("price", "int")]).await;
    f.define("orders", vec![column("name", "text"), column("day", "date")]).await;
    f.define("line", vec![
        column("orders", "link(orders)"), column("product", "link(product)"), column("quantity", "int"),
        linked_value("day", "orders", "day"), linked_value("price", "product", "price"),
    ]).await;
    f.own("line", "orders").await;
    let product = f.insert("product", vec![("price", int(10))]).await;
    let order = f.insert("orders", vec![("name", text("A")), ("day", cell(Kind::Temporal("2026-12-10".into())))]).await;
    let line = f.insert("line", vec![("orders", link(order)), ("product", link(product)), ("quantity", int(1))]).await;
    [product, order, line]
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_line_that_stays_closed_does_not_block_its_order(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [product, order, line] = orders(&f).await;
    let add = || f.insert("line", vec![("orders", link(order)), ("product", link(product)), ("quantity", int(1))]);
    let (posted, retired) = (add().await, add().await);
    let (api, actor) = user(&f).await;
    lock(&f, "line", posted, "accounting", "period:8", None).await;
    row_lifecycle::retire_row(
        &f.pool, PROFILE, "line", retired, f.revision("line", retired).await, Some(actor), "", &f.indexer,
    ).await.unwrap();
    lock(&f, "orders", order, "manual", "freeze", None).await;
    assert!(review(&f, &api, actor, "orders", order).await.confirmation.is_some());
    unlock(&f, &api, actor, "orders", order).await;
    for (id, open) in [(line, true), (posted, false), (retired, false)] {
        let save = edit(&f, "line", id, vec![("quantity", int(2))]).await;
        assert_eq!(api.put_table_data(request(actor, save)).await.is_ok(), open);
    }
    // The record itself has to be open.
    assert!(review(&f, &api, actor, "line", posted).await.confirmation.is_none());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_corrected_header_reaches_its_lines_and_their_prices_stay(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [product, order, line] = orders(&f).await;
    f.define("report", vec![column("line", "link(line)"), column("shown", "text")]).await;
    f.formula("report", "shown", r#"(steel_get_column "line" "day")"#).await;
    let report = f.insert("report", vec![("line", link(line))]).await;
    let (api, actor) = user(&f).await;
    lock(&f, "orders", order, "manual", "freeze", None).await;
    f.update("product", product, vec![("price", int(77))]).await;
    unlock(&f, &api, actor, "orders", order).await;
    let day = async |value: &str| {
        let save = edit(&f, "orders", order, vec![("day", cell(Kind::Temporal(value.into())))]).await;
        api.put_table_data(request(actor, save)).await.unwrap();
        assert_eq!(f.read("line", line, "day").await, value);
        assert_eq!(f.read("report", report, "shown").await, value);
        assert_eq!(f.read("line", line, "price").await, "10");
    };
    day("2026-12-20").await;
    relock(&api, actor, "orders", order).await;
    assert_eq!(f.read("line", line, "day").await, "2026-12-20");
    assert_eq!(f.read("line", line, "price").await, "10");
    unlock(&f, &api, actor, "orders", order).await;
    day("2026-12-24").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn only_the_database_state_ends_an_unlock(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [_, order, _] = orders(&f).await;
    let (api, actor) = user(&f).await;
    lock(&f, "orders", order, "manual", "freeze", None).await;
    unlock(&f, &api, actor, "orders", order).await;
    sqlx::query("UPDATE record_unlocks SET locks_at = CURRENT_TIMESTAMP").execute(&f.pool).await.unwrap();
    // The time is over, but nothing has locked the record yet.
    let save = edit(&f, "orders", order, vec![("name", text("B"))]).await;
    api.put_table_data(request(actor, save)).await.unwrap();
    let wait = crate::tables_data::protection::expire(&f.pool).await.unwrap();
    assert!(wait > std::time::Duration::from_secs(29 * 60));
    let save = edit(&f, "orders", order, vec![("name", text("C"))]).await;
    let refusal = api.put_table_data(request(actor, save)).await.unwrap_err();
    assert_eq!(common::grpc_error::protected_record(&refusal), Some(record("orders", order)));
    unlock(&f, &api, actor, "orders", order).await;
    let wait = crate::tables_data::protection::expire(&f.pool).await.unwrap();
    assert!(wait <= std::time::Duration::from_secs(30 * 60));
    assert_eq!(unlocks(&f).await, 1);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_sent_document_is_locked_in_columns_added_later(pool: sqlx::PgPool) {
    use common::proto::kompress::table_definition::AddTableColumnsRequest;
    let f = Fixture::new(pool).await;
    holds::define_sale(&f, "quote").await;
    let [_, deal, _] = holds::insert_sale(
        &f, r#"(money-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#,
    ).await;
    f.update("deal", deal, vec![("approval", text("sent"))]).await;
    crate::table_definition::add_table_columns(&f.pool, AddTableColumnsRequest {
        profile_name: PROFILE.into(), table_name: "deal".into(), columns: vec![column("note", "text")],
        ..Default::default()
    }).await.unwrap();
    let refusal = f.try_update("deal", deal, vec![("note", text("late"))]).await.unwrap_err();
    assert_eq!(refusal.message(), crate::i18n::text("server-bfa7fe33634d"));
    assert_eq!(common::grpc_error::protected_record(&refusal), Some(record("deal", deal)));
    let (api, actor) = user(&f).await;
    unlock(&f, &api, actor, "deal", deal).await;
    let save = edit(&f, "deal", deal, vec![("note", text("late"))]).await;
    api.put_table_data(request(actor, save)).await.unwrap();
    // The save kept the document unlocked and took the new column into its lock.
    assert!(relock(&api, actor, "deal", deal).await.protections[0].columns.contains(&"note".to_owned()));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_formula_that_picks_another_record_holds_the_values_of_that_one(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("tier", vec![column("percent", "int")]).await;
    let small = f.insert("tier", vec![("percent", int(5))]).await;
    let large = f.insert("tier", vec![("percent", int(20))]).await;
    f.define("orders", vec![
        column("name", "text"), money("total"), column("tier", "link(tier)"),
        linked_value("percent", "tier", "percent"),
    ]).await;
    f.define("line", vec![column("orders", "link(orders)"), money("amount")]).await;
    f.own("line", "orders").await;
    f.formula("orders", "total", r#"(steel_related_aggregate "sum" "line" "amount" "line")"#).await;
    f.formula("orders", "tier", &format!(
        r#"(if (has-var? "total") (if (money-eq (steel_get_column "total") (money-new "EUR" 100)) {large} {small}) {small})"#,
    )).await;
    let order = f.insert("orders", vec![("name", text("A"))]).await;
    let line = f.insert("line", vec![("orders", link(order)), ("amount", eur("1"))]).await;
    let (api, actor) = user(&f).await;
    lock(&f, "orders", order, "manual", "freeze", None).await;
    f.update("tier", small, vec![("percent", int(6))]).await;
    unlock(&f, &api, actor, "orders", order).await;
    assert_eq!(f.read("orders", order, "percent").await, "5");
    let save = edit(&f, "line", line, vec![("amount", eur("100"))]).await;
    api.put_table_data(request(actor, save)).await.unwrap();
    assert_eq!(f.read("orders", order, "tier").await, large.to_string());
    assert_eq!(f.read("orders", order, "percent").await, "20");
    f.update("tier", large, vec![("percent", int(30))]).await;
    assert_eq!(f.read("orders", order, "percent").await, "20");
    relock(&api, actor, "orders", order).await;
    assert_eq!(f.read("orders", order, "percent").await, "20");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_line_somebody_opened_explains_why_its_order_cannot_be_unlocked(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [_, order, line] = orders(&f).await;
    let (api, actor) = user(&f).await;
    let other: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('other', 'accountant', 'SK') RETURNING id")
        .fetch_one(&f.pool).await.unwrap();
    lock(&f, "line", line, "manual", "freeze", None).await;
    unlock(&f, &api, actor, "line", line).await;
    lock(&f, "orders", order, "manual", "freeze", None).await;
    let refusal = api.review_record_protection(request(other, wire::RecordProtectionRequest {
        record: Some(record("orders", order)), expected_revision: f.revision("orders", order).await,
    })).await.unwrap_err();
    assert_busy(&refusal);
    // Whoever opened the line can open the whole order, and then has it once.
    let open = unlock(&f, &api, actor, "orders", order).await.unlock.unwrap();
    assert_eq!(unlocks(&f).await, 1);
    assert_eq!(status(&api, actor, "line", line).await.unlock.unwrap().id, open.id);
    relock(&api, actor, "orders", order).await;
    unlock(&f, &api, other, "orders", order).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_unlock_ends_with_its_record_and_locking_it_again_is_no_error(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [_, order, line] = orders(&f).await;
    let (api, actor) = user(&f).await;
    lock(&f, "orders", order, "manual", "freeze", None).await;
    let open = unlock(&f, &api, actor, "orders", order).await.unlock.unwrap();
    for (table, id) in [("line", line), ("orders", order)] {
        assert_eq!(unlocks(&f).await, 1);
        let delete = DeleteTableDataRequest {
            profile_name: PROFILE.into(), table_name: table.into(), record_id: id,
            expected_revision: f.revision(table, id).await,
        };
        api.delete_table_data(request(actor, delete)).await.unwrap();
    }
    assert_eq!(unlocks(&f).await, 0);
    api.relock_record(request(actor, wire::RelockRecordRequest { unlock_id: open.id })).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn locking_by_hand_ends_the_unlock_at_once(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [_, order, line] = orders(&f).await;
    let (api, actor) = user(&f).await;
    // May change the lines, but not the order somebody else has unlocked.
    let clerk: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('clerk', 'guest', 'SK') RETURNING id")
        .fetch_one(&f.pool).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('guest', $1, 'update')")
        .bind(rbac::table_object(PROFILE, "line")).execute(&f.pool).await.unwrap();
    rbac::reload(&f.pool).await.unwrap();
    lock(&f, "orders", order, "manual", "freeze", None).await;
    let by_hand = async |person: Uuid, table: &str, id: i64| {
        api.freeze_row(request(person, wire::RowLifecycleActionRequest {
            profile_name: PROFILE.into(), table_name: table.into(), id,
            expected_revision: f.revision(table, id).await, reason: "Checked".into(), ..Default::default()
        })).await.map(|answer| answer.into_inner().freeze_state())
    };
    for (table, id) in [("orders", order), ("line", line)] {
        unlock(&f, &api, actor, "orders", order).await;
        assert_eq!(by_hand(clerk, "line", line).await.unwrap_err().code(), Code::PermissionDenied);
        assert_eq!(unlocks(&f).await, 1);
        assert_eq!(by_hand(actor, table, id).await.unwrap(), wire::RowFreezeState::Frozen);
        assert_eq!(unlocks(&f).await, 0);
        assert!(status(&api, actor, "orders", order).await.unlock.is_none());
        let save = edit(&f, "orders", order, vec![("name", text("B"))]).await;
        let refusal = api.put_table_data(request(actor, save)).await.unwrap_err();
        assert_eq!(common::grpc_error::protected_record(&refusal), Some(record("orders", order)));
    }
    let relocked: Vec<Option<Uuid>> = sqlx::query_scalar("SELECT actor_id FROM row_audit_events WHERE event_kind = 'record_relocked'")
        .fetch_all(&f.pool).await.unwrap();
    assert_eq!(relocked, [Some(actor), Some(actor)]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_issued_record_refuses_with_the_sentence_it_stored(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [_, order, line] = orders(&f).await;
    let (_, orders) = f.ids("orders").await;
    let (_, actor) = user(&f).await;
    let mut tx = write_transaction::begin(&f.pool).await.unwrap();
    row_lifecycle::seal_after_posting(&mut tx, orders, order, "connect_tables", "sealed:1:2:3".into(), actor).await.unwrap();
    write_transaction::commit(tx, None).await.unwrap();
    let closed = crate::i18n::text("server-record-closed");
    let refusal = f.try_update("orders", order, vec![("name", text("B"))]).await.unwrap_err();
    assert_eq!(refusal.message(), closed);
    let refusal = f.try_update("line", line, vec![("quantity", int(2))]).await.unwrap_err();
    assert_eq!(refusal.message(), crate::i18n::text_args("server-owner-sealed", &[
        ("table", "orders".into()), ("row", order.to_string()), ("detail", closed),
    ]));
    assert_eq!(common::grpc_error::protected_record(&refusal), Some(record("line", line)));
}
