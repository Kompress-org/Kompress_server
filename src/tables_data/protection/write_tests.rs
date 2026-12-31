use super::*;
use crate::{auth::rbac, tables_data::grpc::TablesDataService};
use common::proto::kompress::tables_data::{
    self as wire, ProtectionOutcome as Outcome, tables_data_server::TablesData,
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
    lock(&f, "line", line, "manual", "freeze", None).await;
    lock(&f, "invoice", root, "manual", "freeze", None).await;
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
    stale(api.unlock_record(request(actor, input)).await.unwrap_err());
    let save = edit(&f, "line", line, vec![("amount", eur("3"))]).await;
    api.put_table_data(request(actor, save)).await.unwrap();
    assert_eq!(f.read("invoice", root, "total").await, "3.00");
    for _ in 0..2 {
        let closed = api.relock_record(request(actor, record("line", line))).await.unwrap().into_inner();
        assert!(closed.unlock.is_none());
        assert_eq!(closed.protections.len(), 2);
    }
    assert_eq!(holds(&f).await, frozen);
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
    api.relock_record(request(actor, record("pair", row))).await.unwrap();
    f.update("product", new, vec![("price", int(44))]).await;
    assert_eq!(f.read("pair", row, "price1").await, "22");
    assert_eq!(f.read("pair", row, "price2").await, "11");
}

