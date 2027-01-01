//! Searches over a table with linked values: hits are checked against the
//! stored rows alone, and only what sorts by or follows a linked value reads
//! it.
#![cfg(feature = "tantivy")]

use crate::common::{setup_isolated_db, superadmin_request};
use common::proto::kompress::common::{CellValue, CellWrite, LinkValue, cell_value::Kind};
use common::proto::kompress::search::{
    ChildConstraint, SearchOrder, SearchOrderDirection, SearchRequest, searcher_server::Searcher,
};
use common::proto::kompress::table_definition::{
    ColumnDefinition, LinkMode, LinkedValueDefinition, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::PostTableDataRequest;
use server::db::DatabaseContext;
use server::search::fulltext::grpc::AuthorizedSearchService;
use server::search::synchronize_search_index;
use server::table_definition::post_table_definition;
use server::tables_data::post_table_data;
use sqlx::postgres::PgListener;
use tokio::sync::mpsc;

const INVOICES: &str = "2026-Invoices";

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        ..Default::default()
    }
}

fn linked(name: &str, link: &str, source: &str, mode: LinkMode, overridable: bool) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.into(),
            source_column: source.into(),
            mode: mode as i32,
            overridable,
        }),
        ..Default::default()
    }
}

fn cell(kind: Kind) -> CellValue {
    CellValue { kind: Some(kind) }
}

fn text(value: &str) -> CellWrite {
    cell(Kind::Text(value.into())).into()
}

fn link(id: i64) -> CellWrite {
    cell(Kind::Link(LinkValue { id, revision: None })).into()
}

async fn table(pool: &DatabaseContext, profile: &str, name: &str, columns: Vec<ColumnDefinition>) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.into(),
            table_name: name.into(),
            row_display_columns: vec![columns[0].name.clone()],
            columns,
            ..Default::default()
        },
    )
    .await
    .expect("test table should be created");
}

async fn insert(pool: &DatabaseContext, profile: &str, table: &str, data: Vec<(&str, CellWrite)>) -> i64 {
    let (sender, _receiver) = mpsc::channel(100);
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            data: data
                .into_iter()
                .map(|(name, value)| (name.into(), value))
                .collect(),
        },
        &sender,
    )
    .await
    .expect("row should be inserted")
    .inserted_id
}

async fn found(service: &AuthorizedSearchService, request: SearchRequest) -> Vec<(String, i64)> {
    service
        .search(superadmin_request(request))
        .await
        .expect("search should succeed")
        .into_inner()
        .hits
        .into_iter()
        .map(|hit| (hit.table_name, hit.id))
        .collect()
}

#[tokio::test]
#[parallel(db)]
async fn indexing_a_lookup_and_acknowledging_jobs_do_not_wait_on_a_save() {
    use server::search::{SearchIndexOperation, enqueue_search_index_job};

    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile = crate::common::unique_profile_name();
    table(&pool, &profile, "firms", vec![column("name", "text")]).await;
    let mut firm = column("firm", "link(firms)");
    firm.link_mode = LinkMode::Lookup as i32;
    table(&pool, &profile, "orders", vec![firm]).await;
    let firm_id = insert(&pool, &profile, "firms", vec![("name", text("november"))]).await;
    let order = insert(&pool, &profile, "orders", vec![("firm", link(firm_id))]).await;

    // Both committed jobs are still visible. The save holds the order's job while
    // the worker discovers the lookup and tries to acknowledge the old order job.
    let mut save = pool.begin().await.unwrap();
    enqueue_search_index_job(&mut save, &profile, "orders", order, SearchIndexOperation::Upsert)
        .await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), synchronize_search_index(&pool))
        .await.expect("indexing waited on the open save").unwrap();
    let pending = sqlx::query_scalar::<_, i64>(
        "SELECT generation FROM search_index_outbox WHERE profile_name = $1 AND table_name = 'orders'",
    ).bind(&profile).fetch_all(&mut *save).await.unwrap();
    assert_eq!(pending, [1]);
    save.commit().await.unwrap();
    synchronize_search_index(&pool).await.unwrap();
    let remaining = sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM search_index_outbox WHERE profile_name = $1",
    ).bind(&profile).fetch_one(pool.pool()).await.unwrap();
    assert_eq!(remaining, 0);
    let service = AuthorizedSearchService::new(pool.pool().clone());
    let hits = found(&service, SearchRequest {
        profile_name: profile, table_name: Some("orders".into()), free_query: "november".into(),
        ..Default::default()
    }).await;
    assert_eq!(hits, [("orders".into(), order)]);
}

#[tokio::test]
#[parallel(db)]
async fn hidden_tables_consume_neither_page_slots_nor_offsets() {
    use server::auth::{middleware::AuthenticatedUser, rbac};

    let pool = setup_isolated_db().await;
    let _ = rbac::init_rbac(&pool).await;
    let profile = crate::common::unique_profile_name();
    for name in ["firms", "suppliers"] {
        table(&pool, &profile, name, vec![column("name", "text")]).await;
        for _ in 0..2 {
            insert(&pool, &profile, name, vec![("name", text("november"))]).await;
        }
    }
    synchronize_search_index(&pool).await.unwrap();
    let service = AuthorizedSearchService::new(pool.pool().clone());
    let query = SearchRequest {
        profile_name: profile.clone(),
        free_query: "november".into(),
        ..Default::default()
    };
    let all = found(&service, query.clone()).await;
    assert_eq!(all.len(), 4);
    let visible = if all[0].0 == "firms" { "suppliers" } else { "firms" };
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('search_reader', 'data', FALSE)")
        .execute(pool.pool()).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('search_reader', $1, $2)")
        .bind(rbac::table_object(&profile, visible)).bind(rbac::action::READ)
        .execute(pool.pool()).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let mut ids = Vec::new();
    for offset in 0..=2 {
        let mut request = superadmin_request(SearchRequest {
            limit: Some(1), offset: Some(offset), ..query.clone()
        });
        request.extensions_mut().insert(AuthenticatedUser {
            id: uuid::Uuid::nil(), role: "search_reader".into(),
        });
        let hits = service.search(request).await.unwrap().into_inner().hits;
        assert_eq!(hits.len(), usize::from(offset < 2));
        for hit in hits {
            assert_eq!(hit.table_name, visible);
            ids.push(hit.id);
        }
    }
    assert_ne!(ids[0], ids[1]);
}

#[tokio::test]
#[parallel(db)]
async fn full_text_tracks_lock_release_and_batch_seal_revisions() {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile = crate::common::unique_profile_name();
    table(&pool, &profile, "bills", vec![column("name", "text")]).await;
    let id = insert(&pool, &profile, "bills", vec![("name", text("november"))]).await;
    let revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT row_revision FROM "{profile}".bills WHERE id = $1"#,
    ))).bind(id).fetch_one(pool.pool()).await.unwrap();
    let request = SearchRequest {
        profile_name: profile.clone(),
        table_name: Some("bills".into()),
        free_query: "november".into(),
        ..Default::default()
    };
    let assert_visible = || async {
        synchronize_search_index(&pool).await.unwrap();
        let service = AuthorizedSearchService::new(pool.pool().clone());
        assert_eq!(found(&service, request.clone()).await, [("bills".into(), id)]);
    };
    assert_visible().await;
    let locked = server::tables_data::lock_record_manually(&pool, &profile, "bills", id, revision, None, "review")
        .await.unwrap();
    assert_visible().await;
    server::tables_data::unlock_record_manually(&pool, &profile, "bills", id, locked.row_revision, None, "done")
        .await.unwrap();
    assert_visible().await;
    crate::common::seal_test_rows(&pool, &profile, "bills", &[id]).await;
    assert_visible().await;
}

#[tokio::test]
#[parallel(db)]
async fn searches_read_linked_values_only_where_they_sort_or_follow_one() {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile = format!("search_linked_{}", jiff::Timestamp::now().as_nanosecond());
    let mut customer = column("customer", "link(customers)");
    customer.link_mode = LinkMode::Copied as i32;
    table(&pool, &profile, "customers", vec![column("name", "text"), column("city", "text")]).await;
    table(
        &pool,
        &profile,
        INVOICES,
        vec![
            column("number", "text"),
            customer,
            linked("city", "customer", "city", LinkMode::Copied, true),
        ],
    )
    .await;
    table(
        &pool,
        &profile,
        "lines",
        vec![
            column("item", "text"),
            column("invoice", &format!("link({INVOICES})")),
            linked("payer", "invoice", "customer", LinkMode::Lookup, false),
        ],
    )
    .await;

    let brno = insert(&pool, &profile, "customers", vec![("name", text("Alfa")), ("city", text("Brno"))]).await;
    let adamov = insert(&pool, &profile, "customers", vec![("name", text("Beta")), ("city", text("Adamov"))]).await;
    let mut invoices = Vec::new();
    for (number, owner, city) in [
        ("faktura 3", brno, CellWrite::automatic()),
        ("faktura 1", adamov, CellWrite::automatic()),
        // Kept by hand, so it sorts by this and not by the customer's city.
        ("faktura 2", adamov, CellWrite::manual(cell(Kind::Text("Zlin".into())))),
    ] {
        let data = vec![("number", text(number)), ("customer", link(owner)), ("city", city)];
        invoices.push(insert(&pool, &profile, INVOICES, data).await);
    }
    insert(&pool, &profile, "lines", vec![("item", text("skrutka")), ("invoice", link(invoices[1]))]).await;
    synchronize_search_index(&pool).await.expect("rows should be indexed");

    let service = AuthorizedSearchService::new(pool.pool().clone());
    let request = |free_query: &str, order: Option<&str>| SearchRequest {
        profile_name: profile.clone(),
        table_name: Some(INVOICES.into()),
        free_query: free_query.into(),
        limit: Some(10),
        order: order.map(|column| SearchOrder {
            column: column.into(),
            direction: SearchOrderDirection::Asc as i32,
        }),
        ..Default::default()
    };
    let [third, first, second] = [invoices[0], invoices[1], invoices[2]];
    let ids = |rows: Vec<(String, i64)>| rows.into_iter().map(|row| row.1).collect::<Vec<_>>();
    for free_query in ["faktura", ""] {
        assert_eq!(ids(found(&service, request(free_query, Some("number"))).await), [first, second, third]);
        assert_eq!(ids(found(&service, request(free_query, Some("city"))).await), [first, third, second]);
    }
    assert_eq!(found(&service, request("faktura", None)).await.len(), 3);
    let count = service
        .count(superadmin_request(SearchRequest {
            limit: None,
            ..request("faktura", None)
        }))
        .await
        .expect("count should succeed")
        .into_inner()
        .count;
    assert_eq!(count, 3);

    // The line reaches the customer only through its invoice.
    let customers = found(
        &service,
        SearchRequest {
            profile_name: profile.clone(),
            table_name: Some("customers".into()),
            children: vec![ChildConstraint {
                child_table: "lines".into(),
                link_column: "payer".into(),
                query: "skrutka".into(),
            }],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(customers, [("customers".to_string(), adamov)]);
}

#[tokio::test]
#[parallel(db)]
async fn a_table_deleted_since_it_was_indexed_does_not_fail_the_profile_search() {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile = format!("search_deleted_{}", jiff::Timestamp::now().as_nanosecond());
    for name in ["kept", "dropped"] {
        table(&pool, &profile, name, vec![column("note", "text")]).await;
        insert(&pool, &profile, name, vec![("note", text("poznamka"))]).await;
    }
    synchronize_search_index(&pool).await.expect("rows should be indexed");
    sqlx::query("UPDATE table_definitions SET deleted = TRUE WHERE table_name = 'dropped'")
        .execute(&pool)
        .await
        .expect("table should be marked deleted");

    let service = AuthorizedSearchService::new(pool.pool().clone());
    let rows = found(
        &service,
        SearchRequest {
            profile_name: profile.clone(),
            free_query: "poznamka".into(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(rows.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(), ["kept"]);
}

#[tokio::test]
#[parallel(db)]
async fn child_counts_follow_the_stored_rows_before_the_index_does() {
    use common::proto::kompress::search::{BatchCountRequest, ColumnConstraint, MatchMode, batch_count_result::Outcome};

    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile = crate::common::unique_profile_name();
    table(&pool, &profile, "orders", vec![column("title", "text")]).await;
    table(&pool, &profile, "lines", vec![column("item", "text"), column("order", "link(orders)")]).await;
    let order = insert(&pool, &profile, "orders", vec![("title", text("A"))]).await;
    let other = insert(&pool, &profile, "orders", vec![("title", text("B"))]).await;
    synchronize_search_index(&pool).await.unwrap();
    let service = AuthorizedSearchService::new(pool.pool().clone());
    let assert_counts = async |expected: [u64; 2]| {
        let requests = [order, other].map(|id| SearchRequest {
            profile_name: profile.clone(),
            table_name: Some("lines".into()),
            must: vec![ColumnConstraint {
                column: "order".into(), query: id.to_string(), mode: MatchMode::Exact as i32,
            }],
            ..Default::default()
        });
        let results = service.batch_count(superadmin_request(BatchCountRequest { requests: requests.into() }))
            .await.unwrap().into_inner().results;
        let counts = results.into_iter().map(|result| result.outcome.unwrap()).collect::<Vec<_>>();
        assert_eq!(counts, expected.map(Outcome::Count));
    };

    assert_counts([0, 0]).await;
    let line = insert(&pool, &profile, "lines", vec![("item", text("skrutka")), ("order", link(order))]).await;
    assert_counts([1, 0]).await;

    // An edited line stays counted while the index still holds its earlier revision.
    synchronize_search_index(&pool).await.unwrap();
    let revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"UPDATE "{profile}".lines SET "1" = 'matica' WHERE id = $1 RETURNING row_revision"#,
    ))).bind(line).fetch_one(pool.pool()).await.unwrap();
    assert_counts([1, 0]).await;

    let (sender, _receiver) = mpsc::channel(100);
    server::tables_data::retire_record(&pool, &profile, "lines", line, revision, None, "done", &sender)
        .await.unwrap();
    assert_counts([0, 0]).await;
}

async fn index_listener(pool: &DatabaseContext) -> PgListener {
    let mut listener = PgListener::connect_with(pool.pool()).await.unwrap();
    listener.listen("kompress_search_index").await.unwrap();
    listener
}

async fn next_notice(listener: &mut PgListener) -> String {
    tokio::time::timeout(std::time::Duration::from_secs(10), listener.recv())
        .await.expect("the index should announce the batch").unwrap().payload().to_string()
}

#[tokio::test]
#[parallel(db)]
async fn a_search_sent_on_the_index_notice_sees_the_new_edited_and_retired_row() {
    use server::search::{SearcherService, indexer_task};
    use std::sync::{Arc, atomic::AtomicBool};

    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let profile = crate::common::unique_profile_name();
    table(&pool, &profile, "bills", vec![column("name", "text")]).await;
    let old = insert(&pool, &profile, "bills", vec![("name", text("november"))]).await;
    synchronize_search_index(&pool).await.unwrap();

    let ready = Arc::new(AtomicBool::new(true));
    let searcher = Arc::new(SearcherService::new(pool.pool().clone()));
    let service = AuthorizedSearchService::with_readiness(pool.clone(), ready.clone(), searcher.clone());
    let bills = async || {
        let mut ids = found(&service, SearchRequest {
            profile_name: profile.clone(), table_name: Some("bills".into()), free_query: "november".into(),
            ..Default::default()
        }).await.into_iter().map(|(_, id)| id).collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    };
    // This opens the reader that searches keep using while the worker commits.
    assert_eq!(bills().await, [old]);
    let mut listener = index_listener(&pool).await;
    let (sender, receiver) = mpsc::channel(8);
    let worker = tokio::spawn(indexer_task(pool.pool().clone(), receiver, ready, searcher));

    let new = insert(&pool, &profile, "bills", vec![("name", text("november"))]).await;
    next_notice(&mut listener).await;
    assert_eq!(bills().await, [old, new]);

    let revision = async |id: i64| sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT row_revision FROM "{profile}".bills WHERE id = $1"#,
    ))).bind(id).fetch_one(pool.pool()).await.unwrap();
    server::tables_data::lock_record_manually(&pool, &profile, "bills", old, revision(old).await, None, "review")
        .await.unwrap();
    next_notice(&mut listener).await;
    assert_eq!(bills().await, [old, new]);

    server::tables_data::retire_record(&pool, &profile, "bills", new, revision(new).await, None, "done", &sender)
        .await.unwrap();
    next_notice(&mut listener).await;
    assert_eq!(bills().await, [old]);

    drop(sender);
    worker.await.unwrap();
}

#[tokio::test]
#[parallel(db)]
async fn an_indexed_batch_sends_one_notice_for_each_profile_that_holds_the_table() {
    let pool = setup_isolated_db().await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let [owner, other] = [crate::common::unique_profile_name(), crate::common::unique_profile_name()];
    for profile in [&owner, &other] {
        table(&pool, profile, "bills", vec![column("name", "text")]).await;
    }
    post_table_definition(&pool, PostTableDefinitionRequest {
        global: true,
        table_name: "codes".into(),
        columns: vec![column("code", "text")],
        ..Default::default()
    }).await.unwrap();
    synchronize_search_index(&pool).await.unwrap();

    let mut listener = index_listener(&pool).await;
    for _ in 0..3 {
        insert(&pool, &owner, "bills", vec![("name", text("november"))]).await;
        insert(&pool, &owner, "codes", vec![("code", text("november"))]).await;
    }
    synchronize_search_index(&pool).await.unwrap();
    // A final notice fences the stream without a timing-dependent "no message" check.
    sqlx::query("NOTIFY kompress_search_index, 'done'").execute(pool.pool()).await.unwrap();
    let mut notices = Vec::new();
    loop {
        match next_notice(&mut listener).await {
            payload if payload == "done" => break,
            payload => notices.push(payload),
        }
    }
    let mut expected = sqlx::query_scalar::<_, String>(
        "SELECT concat_ws(':', profile.id, indexed.id) FROM schemas profile
         JOIN active_table_definitions indexed ON indexed.schema_id = profile.id OR indexed.is_global
         WHERE (profile.name = $1 AND indexed.table_name IN ('bills', 'codes'))
            OR (profile.name = $2 AND indexed.table_name = 'codes')",
    ).bind(&owner).bind(&other).fetch_all(pool.pool()).await.unwrap();
    notices.sort();
    expected.sort();
    assert_eq!(notices, expected);
}
