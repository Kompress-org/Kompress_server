use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::table_definition::{
    BooleanLedgerOperator, ColumnDefinition, LedgerPostingDefinition, LedgerPostingDirection,
    MoneyRounding, PostTableDefinitionRequest, SetColumnLedgerPostingsRequest,
};
use common::proto::kompress::table_script::PostTableScriptRequest;
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, GetTableDataRequest, PostTableDataRequest, PostTableDataResponse,
    PutTableDataRequest,
};
use crate::catalog::shared::cell::Cell;
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::table_definition::{post_table_definition, set_column_ledger_postings};
use crate::tables_data::{delete_table_data, get_table_data, post_table_data, put_table_data};
use tokio::sync::mpsc;
use tonic::Code;

const PROFILE: &str = "ledger_posting";

fn indexer_channel() -> mpsc::Sender<IndexCommand> {
    let (tx, mut rx) = mpsc::channel(100);
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    tx
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

fn posting(name: &str, field_type: &str, target: &str, date: &str) -> ColumnDefinition {
    ColumnDefinition {
        ledger_postings: vec![LedgerPostingDefinition {
            link_column: "goods".to_string(),
            target_column: target.to_string(),
            date_column: date.to_string(),
            direction: LedgerPostingDirection::Add.into(),
        }],
        ..column(name, field_type)
    }
}

fn link(id: i64) -> Value {
    Value {
        kind: Some(Kind::Link(common::proto::kompress::common::LinkValue { id, version: None })),
    }
}

fn integer(value: i64) -> Value {
    Value {
        kind: Some(Kind::Integer(value)),
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn boolean(value: bool) -> Value {
    Value {
        kind: Some(Kind::Boolean(value)),
    }
}

fn day(value: &str) -> Value {
    Value {
        kind: Some(Kind::Temporal(value.to_string())),
    }
}

async fn define(
    pool: &DatabaseContext,
    table: &str,
    columns: Vec<ColumnDefinition>,
) -> Result<(), tonic::Status> {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: PROFILE.to_string(),
            table_name: table.to_string(),
            columns,
            ..Default::default()
        },
    )
    .await
    .map(|_| ())
}

/// Goods holding one ledger of each kind.
async fn define_goods(pool: &DatabaseContext) {
    define(
        pool,
        "goods",
        vec![
            column("name", "text"),
            ColumnDefinition {
                quantity_ledger: true,
                ..column("stock", "int")
            },
            ColumnDefinition {
                boolean_ledger: BooleanLedgerOperator::Any.into(),
                ..column("flagged", "boolean")
            },
            column("state", "enum_ledger(expected, received, shipped)"),
        ],
    )
    .await
    .unwrap();
}

/// Goods and moves posting into their ledgers.
async fn define_goods_and_moves(pool: &DatabaseContext) {
    define_goods(pool).await;
    define(
        pool,
        "moves",
        vec![
            column("goods", "link(goods)"),
            posting("quantity", "int", "stock", ""),
            posting("flag", "boolean", "flagged", ""),
            ColumnDefinition {
                required: true,
                ..column("moved_on", "date")
            },
            posting("stage", "text", "state", "moved_on"),
        ],
    )
    .await
    .unwrap();
}

async fn goods(pool: &DatabaseContext, indexer_tx: &mpsc::Sender<IndexCommand>) -> i64 {
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "goods".to_string(),
            data: common::cell_input::value_writes([("name".to_string(), text("Chair"))]),
        },
        indexer_tx,
    )
    .await
    .unwrap()
    .inserted_id
}

async fn read(pool: &DatabaseContext, goods_id: i64, column: &str) -> String {
    get_table_data(
        pool,
        GetTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "goods".to_string(),
            id: goods_id,
        },
    )
    .await
    .unwrap()
    .data[column]
    .clone()
}

async fn post_move(
    pool: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    data: Vec<(&str, Value)>,
) -> Result<PostTableDataResponse, tonic::Status> {
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "moves".to_string(),
            data: data
                .into_iter()
                .map(|(name, value)| (name.to_string(), value.into()))
                .collect(),
        },
        indexer_tx,
    )
    .await
}

async fn put_move(
    pool: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    id: i64,
    revision: i64,
    data: Vec<(&str, Value)>,
) -> i64 {
    put_table_data(
        pool,
        PutTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "moves".to_string(),
            id,
            data: data
                .into_iter()
                .map(|(name, value)| (name.to_string(), value.into()))
                .collect(),
            expected_revision: revision,
        },
        indexer_tx,
    )
    .await
    .unwrap()
    .row_revision
}

async fn delete_move(
    pool: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    id: i64,
    revision: i64,
) {
    delete_table_data(
        pool,
        DeleteTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "moves".to_string(),
            record_id: id,
            expected_revision: revision,
        },
        indexer_tx,
        None,
    )
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
async fn a_final_state_stays_and_the_push_that_set_it_cannot_be_taken_back(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();
    define(
        &pool,
        "goods",
        vec![column("name", "text"), column("state", "enum_ledger(e, k, fs!)")],
    )
    .await
    .unwrap();
    define(
        &pool,
        "moves",
        vec![
            column("goods", "link(goods)"),
            ColumnDefinition {
                required: true,
                ..column("moved_on", "date")
            },
            posting("stage", "text", "state", "moved_on"),
        ],
    )
    .await
    .unwrap();
    let line = goods(&pool, &indexer_tx).await;
    let other = goods(&pool, &indexer_tx).await;
    let push = |goods, stage, date| vec![("goods", link(goods)), ("stage", text(stage)), ("moved_on", day(date))];
    let put = |id, revision, data: Vec<(&'static str, Value)>| PutTableDataRequest {
        profile_name: PROFILE.to_string(),
        table_name: "moves".to_string(),
        id,
        data: data.into_iter().map(|(name, value)| (name.to_string(), value.into())).collect(),
        expected_revision: revision,
    };

    let draft = post_move(&pool, &indexer_tx, push(line, "k", "2026-12-10")).await.unwrap();
    assert_eq!(read(&pool, line, "state").await, "k");
    let sent = post_move(&pool, &indexer_tx, push(line, "fs", "2026-12-05")).await.unwrap();
    assert_eq!(read(&pool, line, "state").await, "fs", "a final state wins over a later date");
    let later = post_move(&pool, &indexer_tx, push(line, "k", "2026-12-20")).await.unwrap();
    assert_eq!(read(&pool, line, "state").await, "fs", "a later push is stored and changes nothing");

    for (what, change) in [
        ("another state", ("stage", text("k"))),
        ("no state", ("stage", text(""))),
        ("another row", ("goods", link(other))),
    ] {
        let refused = put_table_data(&pool, put(sent.inserted_id, sent.row_revision, vec![change]), &indexer_tx)
            .await
            .expect_err(what);
        assert_eq!(refused.code(), Code::FailedPrecondition, "{what}: {refused}");
    }
    let delete = |id, revision| DeleteTableDataRequest {
        profile_name: PROFILE.to_string(),
        table_name: "moves".to_string(),
        record_id: id,
        expected_revision: revision,
    };
    let refused = delete_table_data(&pool, delete(sent.inserted_id, sent.row_revision), &indexer_tx, None)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");

    let (column_id, row_version) = sqlx::query_as::<_, (i64, i64)>(
        "SELECT column_definition.id, definition.row_revision
         FROM table_definition_columns column_definition
         JOIN active_table_definitions definition ON definition.id = column_definition.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = 'moves'
           AND column_definition.display_name = 'stage'",
    )
    .bind(PROFILE)
    .fetch_one(pool.pool())
    .await
    .unwrap();
    let refused = set_column_ledger_postings(&pool, SetColumnLedgerPostingsRequest {
        profile_name: PROFILE.to_string(),
        table_name: "moves".to_string(),
        column_id,
        ledger_postings: Vec::new(),
        expected_row_version: row_version,
    })
    .await
    .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");

    put_move(&pool, &indexer_tx, sent.inserted_id, sent.row_revision, vec![("moved_on", day("2026-12-06"))]).await;
    delete_move(&pool, &indexer_tx, later.inserted_id, later.row_revision).await;
    delete_move(&pool, &indexer_tx, draft.inserted_id, draft.row_revision).await;
    assert_eq!(read(&pool, line, "state").await, "fs");
    assert_eq!(read(&pool, other, "state").await, "e");
}

async fn moves_without_postings(
    pool: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> (i64, SetColumnLedgerPostingsRequest) {
    define_goods(pool).await;
    define(
        pool,
        "moves",
        vec![column("goods", "link(goods)"), column("quantity", "int")],
    )
    .await
    .unwrap();
    let chair = goods(pool, indexer_tx).await;
    for quantity in [5, 2] {
        post_move(pool, indexer_tx, vec![("goods", link(chair)), ("quantity", integer(quantity))])
            .await
            .unwrap();
    }

    let (column_id, row_version) = sqlx::query_as::<_, (i64, i64)>(
        "SELECT column_definition.id, definition.row_revision
         FROM table_definition_columns column_definition
         JOIN active_table_definitions definition ON definition.id = column_definition.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = 'moves'
           AND column_definition.display_name = 'quantity'",
    )
    .bind(PROFILE)
    .fetch_one(pool.pool())
    .await
    .unwrap();

    let request = SetColumnLedgerPostingsRequest {
        profile_name: PROFILE.to_string(),
        table_name: "moves".to_string(),
        column_id,
        ledger_postings: posting("quantity", "int", "stock", "").ledger_postings,
        expected_row_version: row_version,
    };
    (chair, request)
}

#[sqlx::test(migrations = false)]
async fn setting_column_postings_reposts_only_active_rows(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();
    let (chair, request) = moves_without_postings(&pool, &indexer_tx).await;
    let deleted = post_move(&pool, &indexer_tx, vec![("goods", link(chair)), ("quantity", integer(100))])
        .await
        .unwrap();
    delete_move(&pool, &indexer_tx, deleted.inserted_id, deleted.row_revision).await;

    assert_eq!(read(&pool, chair, "stock").await, "0");
    let previous_version = request.expected_row_version;
    let response = set_column_ledger_postings(&pool, request).await.unwrap();
    assert_eq!(response.row_version, previous_version + 1);
    assert_eq!(response.reposted_rows, 2);
    assert_eq!(read(&pool, chair, "stock").await, "7");
}

#[sqlx::test(migrations = false)]
async fn clearing_column_postings_reverses_existing_contributions(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();
    let (chair, mut request) = moves_without_postings(&pool, &indexer_tx).await;
    let original_stock = read(&pool, chair, "stock").await;

    let added = set_column_ledger_postings(&pool, request.clone()).await.unwrap();
    assert_eq!(read(&pool, chair, "stock").await, "7");
    request.ledger_postings.clear();
    request.expected_row_version = added.row_version;
    let cleared = set_column_ledger_postings(&pool, request).await.unwrap();
    assert_eq!(cleared.row_version, added.row_version + 1);
    assert_eq!(cleared.reposted_rows, 2);
    assert_eq!(read(&pool, chair, "stock").await, original_stock);

    post_move(&pool, &indexer_tx, vec![("goods", link(chair)), ("quantity", integer(3))])
        .await
        .unwrap();
    assert_eq!(read(&pool, chair, "stock").await, original_stock);
}

#[sqlx::test(migrations = false)]
async fn stale_column_postings_request_leaves_postings_and_balance_intact(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();
    let (chair, mut request) = moves_without_postings(&pool, &indexer_tx).await;

    let added = set_column_ledger_postings(&pool, request.clone()).await.unwrap();
    request.ledger_postings.clear();
    let stale = set_column_ledger_postings(&pool, request.clone()).await.unwrap_err();
    assert_eq!(stale.code(), Code::FailedPrecondition);
    assert_eq!(read(&pool, chair, "stock").await, "7");

    post_move(&pool, &indexer_tx, vec![("goods", link(chair)), ("quantity", integer(3))])
        .await
        .unwrap();
    assert_eq!(read(&pool, chair, "stock").await, "10");
    request.expected_row_version = added.row_version;
    set_column_ledger_postings(&pool, request).await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn quantity_posting_adds_subtracts_replaces_and_reverses(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();
    define_goods_and_moves(&pool).await;
    let chair = goods(&pool, &indexer_tx).await;
    let link = || link(chair);
    let day = || day("2026-11-05");

    let received = post_move(
        &pool,
        &indexer_tx,
        vec![("goods", link()), ("quantity", integer(5)), ("moved_on", day())],
    )
    .await
    .unwrap();
    assert_eq!(read(&pool, chair, "stock").await, "5");
    let sold = post_move(
        &pool,
        &indexer_tx,
        vec![("goods", link()), ("quantity", integer(-2)), ("moved_on", day())],
    )
    .await
    .unwrap();
    assert_eq!(read(&pool, chair, "stock").await, "3", "a negative amount subtracts");

    let revision = put_move(
        &pool,
        &indexer_tx,
        received.inserted_id,
        received.row_revision,
        vec![("quantity", integer(5))],
    )
    .await;
    assert_eq!(read(&pool, chair, "stock").await, "3", "an unchanged amount changes nothing");
    put_move(
        &pool,
        &indexer_tx,
        received.inserted_id,
        revision,
        vec![("quantity", integer(7))],
    )
    .await;
    assert_eq!(read(&pool, chair, "stock").await, "5", "a changed amount replaces the old one");

    delete_move(&pool, &indexer_tx, sold.inserted_id, sold.row_revision).await;
    assert_eq!(read(&pool, chair, "stock").await, "7", "deleting a row reverses its posting");

    post_move(
        &pool,
        &indexer_tx,
        vec![("goods", link()), ("quantity", integer(0)), ("moved_on", day())],
    )
    .await
    .unwrap();
    post_move(
        &pool,
        &indexer_tx,
        vec![("quantity", integer(4)), ("moved_on", day())],
    )
    .await
    .unwrap();
    assert_eq!(
        read(&pool, chair, "stock").await,
        "7",
        "a zero amount or an empty link posts nothing"
    );
}

#[sqlx::test(migrations = false)]
async fn one_column_posts_into_several_ledgers(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();
    let ledger = |name: &str| ColumnDefinition {
        quantity_ledger: true,
        ..column(name, "int")
    };
    define(
        &pool,
        "goods",
        vec![column("name", "text"), ledger("stock"), ledger("moved")],
    )
    .await
    .unwrap();
    let into = |target: &str| LedgerPostingDefinition {
        link_column: "goods".to_string(),
        target_column: target.to_string(),
        date_column: String::new(),
        direction: LedgerPostingDirection::Add.into(),
    };
    let quantity = |targets: Vec<LedgerPostingDefinition>| ColumnDefinition {
        ledger_postings: targets,
        ..column("quantity", "int")
    };

    let twice = define(
        &pool,
        "moves",
        vec![column("goods", "link(goods)"), quantity(vec![into("stock"), into("stock")])],
    )
    .await
    .unwrap_err();
    assert_eq!(twice.code(), Code::InvalidArgument, "the same ledger is posted into once");

    define(
        &pool,
        "moves",
        vec![column("goods", "link(goods)"), quantity(vec![into("stock"), into("moved")])],
    )
    .await
    .unwrap();
    let chair = goods(&pool, &indexer_tx).await;
    let first = post_move(&pool, &indexer_tx, vec![("goods", link(chair)), ("quantity", integer(5))])
        .await
        .unwrap();
    let second = post_move(&pool, &indexer_tx, vec![("goods", link(chair)), ("quantity", integer(2))])
        .await
        .unwrap();
    assert_eq!(read(&pool, chair, "stock").await, "7");
    assert_eq!(read(&pool, chair, "moved").await, "7", "every ledger gets the value");

    put_move(&pool, &indexer_tx, first.inserted_id, first.row_revision, vec![("quantity", integer(3))]).await;
    assert_eq!(read(&pool, chair, "stock").await, "5");
    assert_eq!(read(&pool, chair, "moved").await, "5", "a change replaces it in every ledger");

    delete_move(&pool, &indexer_tx, second.inserted_id, second.row_revision).await;
    assert_eq!(read(&pool, chair, "stock").await, "3");
    assert_eq!(read(&pool, chair, "moved").await, "3", "deleting reverses it in every ledger");
}

#[sqlx::test(migrations = false)]
async fn boolean_and_enum_postings_follow_the_row(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();
    define_goods_and_moves(&pool).await;
    let chair = goods(&pool, &indexer_tx).await;
    let link = || link(chair);

    let first = post_move(
        &pool,
        &indexer_tx,
        vec![
            ("goods", link()),
            ("flag", boolean(true)),
            ("stage", text("received")),
            ("moved_on", day("2026-11-05")),
        ],
    )
    .await
    .unwrap();
    assert_eq!(read(&pool, chair, "flagged").await, "true");
    assert_eq!(read(&pool, chair, "state").await, "received");

    let second = post_move(
        &pool,
        &indexer_tx,
        vec![
            ("goods", link()),
            ("stage", text("shipped")),
            ("moved_on", day("2026-11-06")),
        ],
    )
    .await
    .unwrap();
    assert_eq!(read(&pool, chair, "state").await, "shipped");

    put_move(
        &pool,
        &indexer_tx,
        first.inserted_id,
        first.row_revision,
        vec![("flag", boolean(false))],
    )
    .await;
    assert_eq!(read(&pool, chair, "flagged").await, "false");

    delete_move(&pool, &indexer_tx, second.inserted_id, second.row_revision).await;
    assert_eq!(
        read(&pool, chair, "state").await,
        "received",
        "deleting a push falls back to the previous one"
    );

    let unknown = post_move(
        &pool,
        &indexer_tx,
        vec![
            ("goods", link()),
            ("stage", text("lost")),
            ("moved_on", day("2026-11-07")),
        ],
    )
    .await
    .unwrap_err();
    assert_eq!(unknown.code(), Code::InvalidArgument);
}

#[sqlx::test(migrations = false)]
async fn postings_are_checked_when_declared(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let pool = DatabaseContext::uncached(pool);
    define(
        &pool,
        "goods",
        vec![
            ColumnDefinition {
                quantity_ledger: true,
                ..column("stock", "int")
            },
            column("state", "enum_ledger(expected, received)"),
            column("name", "text"),
        ],
    )
    .await
    .unwrap();

    let link = || column("goods", "link(goods)");
    let date = |required| ColumnDefinition {
        required,
        ..column("moved_on", "date")
    };
    let cases = [
        ("decimal into an integer ledger", vec![link(), posting("quantity", "numeric", "stock", "")]),
        ("into a column that is no ledger", vec![link(), posting("quantity", "int", "name", "")]),
        ("into a missing column", vec![link(), posting("quantity", "int", "missing", "")]),
        ("through a missing link", vec![posting("quantity", "int", "stock", "")]),
        (
            "only money can post to the same row",
            vec![
                ColumnDefinition {
                    ledger_postings: vec![LedgerPostingDefinition { target_column: "stock".into(), ..Default::default() }],
                    ..column("quantity", "int")
                },
                ColumnDefinition { quantity_ledger: true, ..column("stock", "int") },
            ],
        ),
        ("a date for a quantity", vec![link(), date(true), posting("quantity", "int", "stock", "moved_on")]),
        ("an enum push without a date", vec![link(), posting("stage", "text", "state", "")]),
        ("an optional date", vec![link(), date(false), posting("stage", "text", "state", "moved_on")]),
        ("a date into a quantity", vec![link(), posting("moved_on", "date", "stock", "")]),
        (
            "subtract on an enum ledger",
            vec![
                link(),
                date(true),
                ColumnDefinition {
                    ledger_postings: vec![LedgerPostingDefinition {
                        link_column: "goods".to_string(),
                        target_column: "state".to_string(),
                        date_column: "moved_on".to_string(),
                        direction: LedgerPostingDirection::Subtract.into(),
                    }],
                    ..column("stage", "text")
                },
            ],
        ),
        (
            "unknown posting direction",
            vec![
                link(),
                ColumnDefinition {
                    ledger_postings: vec![LedgerPostingDefinition {
                        link_column: "goods".to_string(),
                        target_column: "stock".to_string(),
                        date_column: String::new(),
                        direction: 99,
                    }],
                    ..column("quantity", "int")
                },
            ],
        ),
    ];
    for (case, columns) in cases {
        let error = define(&pool, "moves", columns).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{case}: {error:?}");
    }
}

#[sqlx::test(migrations = false)]
async fn money_posting_on_its_own_row_tracks_edits_and_reverses_on_delete(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    let indexer = indexer_channel();
    let total = ColumnDefinition {
        currency: "EUR".into(),
        ledger_postings: vec![LedgerPostingDefinition { target_column: "due".into(), ..Default::default() }],
        ..column("total", "money")
    };
    let due = ColumnDefinition { currency: "EUR".into(), quantity_ledger: true, ..column("due", "money") };
    let wrong = ColumnDefinition { currency: "USD".into(), ..due.clone() };
    assert_eq!(define(&db, "moves", vec![total.clone(), wrong]).await.unwrap_err().code(), Code::InvalidArgument);
    define(&db, "moves", vec![total, due]).await.unwrap();
    let amount = |value: &str| Cell::Money(common::iso_money::money_from_strings("EUR", value).unwrap()).to_proto();
    let first = post_move(&db, &indexer, vec![("total", amount("123.00"))]).await.unwrap();
    let second = post_move(&db, &indexer, vec![("total", amount("42.00"))]).await.unwrap();
    let balance = async |id| {
        get_table_data(&db, GetTableDataRequest {
            profile_name: PROFILE.into(), table_name: "moves".into(), id,
        }).await.unwrap().data["due"].clone()
    };
    let id = first.inserted_id;
    assert_eq!(balance(id).await, "123.00");
    let revision = put_move(&db, &indexer, id, first.row_revision, vec![("total", amount("103.00"))]).await;
    assert_eq!(balance(id).await, "103.00");
    let (table_id, physical): (i64, String) = sqlx::query_as(
        "SELECT t.id, c.physical_name FROM active_table_definitions t
         JOIN schemas s ON s.id = t.schema_id
         JOIN table_definition_columns c ON c.table_definition_id = t.id
         WHERE s.name = $1 AND t.table_name = 'moves' AND c.display_name = 'due'",
    ).bind(PROFILE).fetch_one(db.pool()).await.unwrap();
    let postings = super::posting::details(db.pool(), &[table_id]).await.unwrap();
    let posting = &postings[&(table_id, "total".to_owned())][0];
    assert!(posting.link_column.is_empty());
    assert_eq!(posting.target_column, "due");
    delete_move(&db, &indexer, id, revision).await;
    let ledger = super::numeric::column_ledger_name(table_id, id, &physical);
    let entry = super::numeric::get_current_money(db.pool(), PROFILE, &ledger).await.unwrap();
    assert!(entry.balance.is_zero());
    assert!(entry.corrects_entry_id.is_some());
    assert_eq!(balance(second.inserted_id).await, "42.00");
}

#[sqlx::test(migrations = false)]
async fn shared_money_postings_use_the_owning_schema_across_years(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let db = DatabaseContext::uncached(pool);
    let indexer = indexer_channel();
    let shared = async |name: &str, columns: Vec<ColumnDefinition>| {
        post_table_definition(&db, PostTableDefinitionRequest {
            global: true, table_name: name.into(), columns, ..Default::default()
        }).await
    };
    shared("goods", vec![
        column("name", "text"),
        ColumnDefinition {
            currency: "EUR".into(),
            ledger_postings: vec![LedgerPostingDefinition { target_column: "balance".into(), ..Default::default() }],
            ..column("total", "money")
        },
        ColumnDefinition { currency: "EUR".into(), quantity_ledger: true, ..column("balance", "money") },
    ]).await.unwrap();
    let moves = || vec![
        column("goods", "link(goods)"),
        ColumnDefinition {
            currency: "EUR".into(),
            ledger_postings: vec![LedgerPostingDefinition {
                link_column: "goods".into(), target_column: "balance".into(),
                direction: LedgerPostingDirection::Subtract.into(), ..Default::default()
            }],
            ..column("amount", "money")
        },
    ];
    shared("moves", moves()).await.unwrap();
    for year in [PROFILE, "second_year"] {
        post_table_definition(&db, PostTableDefinitionRequest {
            profile_name: year.into(), table_name: "orders".into(), columns: vec![column("number", "text")],
            ..Default::default()
        }).await.unwrap();
    }
    let wrong = define(&db, "local_moves", moves()).await.unwrap_err();
    assert_eq!(wrong.metadata().get("kompress-message-key").unwrap(), "server-ledger-cross-scope");
    let amount = |value: &str| Cell::Money(common::iso_money::money_from_strings("EUR", value).unwrap()).to_proto();
    let id = post_table_data(&db, PostTableDataRequest {
        profile_name: PROFILE.into(), table_name: "goods".into(),
        data: common::cell_input::value_writes([("total".into(), amount("100.00"))]),
    }, &indexer).await.unwrap().inserted_id;
    assert_eq!(read(&db, id, "balance").await, "100.00");
    let first = post_move(&db, &indexer, vec![("goods", link(id)), ("amount", amount("12.34"))]).await.unwrap();
    assert_eq!(read(&db, id, "balance").await, "87.66");
    let revision = put_move(&db, &indexer, first.inserted_id, first.row_revision, vec![("amount", amount("10.50"))]).await;
    let second_year = async || {
        get_table_data(&db, GetTableDataRequest {
            profile_name: "second_year".into(), table_name: "goods".into(), id,
        }).await.unwrap().data["balance"].clone()
    };
    assert_eq!(second_year().await, "89.50");
    let current = get_table_data(&db, GetTableDataRequest {
        profile_name: "second_year".into(), table_name: "goods".into(), id,
    }).await.unwrap();
    put_table_data(&db, PutTableDataRequest {
        profile_name: "second_year".into(), table_name: "goods".into(), id,
        expected_revision: current.data["row_revision"].parse().unwrap(),
        data: common::cell_input::value_writes([("total".into(), amount("110.00"))]),
    }, &indexer).await.unwrap();
    assert_eq!(read(&db, id, "balance").await, "99.50");
    delete_move(&db, &indexer, first.inserted_id, revision).await;
    assert_eq!(second_year().await, "110.00");
}

#[sqlx::test(migrations = false)]
async fn subtract_posting_flips_sign_and_recomputes_target_derived_columns(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    let raw_pool = pool.clone();
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();

    define(
        &pool,
        "card",
        vec![
            column("code", "text"),
            ColumnDefinition {
                currency: "EUR".to_string(),
                ..column("unit_cost", "money")
            },
            ColumnDefinition {
                quantity_ledger: true,
                ..column("qty", "numeric")
            },
            ColumnDefinition {
                currency: "EUR".to_string(),
                quantity_ledger: true,
                ..column("value", "money")
            },
        ],
    )
    .await
    .unwrap();
    let card_table_id: i64 = sqlx::query_scalar(
        "SELECT td.id FROM active_table_definitions td JOIN schemas s ON s.id = td.schema_id
         WHERE s.name = $1 AND td.table_name = 'card'",
    )
    .bind(PROFILE)
    .fetch_one(&raw_pool)
    .await
    .unwrap();
    crate::table_script::post_table_script(
        &raw_pool,
        PostTableScriptRequest {
            table_definition_id: card_table_id,
            target_column: "unit_cost".to_string(),
            description: "value / qty".to_string(),
            script: r#"(if (decimal-eq (steel_get_column "qty") 0) (money-new "EUR" 0) (money-div (steel_get_column "value") (steel_get_column "qty")))"#.to_string(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap();

    let card_link = || column("card", "link(card)");
    let posting_to = |target: &str, direction: LedgerPostingDirection| LedgerPostingDefinition {
        link_column: "card".to_string(),
        target_column: target.to_string(),
        date_column: String::new(),
        direction: direction.into(),
    };
    define(
        &pool,
        "prijem",
        vec![
            card_link(),
            ColumnDefinition {
                ledger_postings: vec![posting_to("qty", LedgerPostingDirection::Add)],
                ..column("qty", "numeric")
            },
            ColumnDefinition {
                currency: "EUR".to_string(),
                rounding: MoneyRounding::HalfUp.into(),
                ledger_postings: vec![posting_to("value", LedgerPostingDirection::Add)],
                ..column("total", "money")
            },
        ],
    )
    .await
    .unwrap();
    define(
        &pool,
        "vydaj",
        vec![
            card_link(),
            ColumnDefinition {
                ledger_postings: vec![posting_to("qty", LedgerPostingDirection::Subtract)],
                ..column("qty", "numeric")
            },
            ColumnDefinition {
                currency: "EUR".to_string(),
                rounding: MoneyRounding::HalfUp.into(),
                ledger_postings: vec![posting_to("value", LedgerPostingDirection::Subtract)],
                ..column("total", "money")
            },
        ],
    )
    .await
    .unwrap();

    let decimal = |value: &str| Value {
        kind: Some(Kind::Decimal(value.to_string())),
    };
    let eur = |amount: &str| Value {
        kind: Some(Kind::Money(common::proto::kompress::common::Money {
            amount: amount.to_string(),
            currency: "EUR".to_string(),
        })),
    };
    let card_id = post_table_data(
        &raw_pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "card".to_string(),
            data: common::cell_input::value_writes([
                ("code".to_string(), text("K1")),
                ("unit_cost".to_string(), Cell::Empty.to_proto()),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap()
    .inserted_id;
    let read_card = |column: &str| {
        let pool = pool.clone();
        let column = column.to_string();
        async move {
            get_table_data(
                &pool,
                GetTableDataRequest {
                    profile_name: PROFILE.to_string(),
                    table_name: "card".to_string(),
                    id: card_id,
                },
            )
            .await
            .unwrap()
            .data
            .get(&column)
            .cloned()
            .unwrap_or_default()
        }
    };
    let post_in = |table: &str, qty: &str, total: &str| {
        let raw_pool = raw_pool.clone();
        let indexer_tx = indexer_tx.clone();
        let table = table.to_string();
        let qty = qty.to_string();
        let total = total.to_string();
        async move {
            post_table_data(
                &raw_pool,
                PostTableDataRequest {
                    profile_name: PROFILE.to_string(),
                    table_name: table,
                    data: common::cell_input::value_writes([
                        ("card".to_string(), link(card_id)),
                        ("qty".to_string(), decimal(&qty)),
                        ("total".to_string(), eur(&total)),
                    ]),
                },
                &indexer_tx,
            )
            .await
            .unwrap()
        }
    };

    // Prijem +10 @ 2.00 = 20.00 -> qty=10, value=20.00, unit_cost=2.00
    post_in("prijem", "10", "20.00").await;
    assert_eq!(read_card("qty").await, "10");
    assert_eq!(read_card("value").await, "20.00");
    assert_eq!(read_card("unit_cost").await, "2.00");

    // Prijem +10 @ 4.00 = 40.00 -> qty=20, value=60.00, unit_cost=3.00
    post_in("prijem", "10", "40.00").await;
    assert_eq!(read_card("qty").await, "20");
    assert_eq!(read_card("value").await, "60.00");
    assert_eq!(read_card("unit_cost").await, "3.00");

    // Vydaj +15 @ 3.00 = 45.00 (subtract) -> qty=5, value=15.00, unit_cost=3.00
    let issue = post_in("vydaj", "15", "45.00").await;
    assert_eq!(read_card("qty").await, "5");
    assert_eq!(read_card("value").await, "15.00");
    assert_eq!(read_card("unit_cost").await, "3.00");

    // Vydaj -5 / -15.00 (sign flipped -> adds +5 / +15.00) -> qty=10, value=30.00, unit_cost=3.00
    let negative_issue = post_in("vydaj", "-5", "-15.00").await;
    assert_eq!(read_card("qty").await, "10");
    assert_eq!(read_card("value").await, "30.00");
    assert_eq!(read_card("unit_cost").await, "3.00");

    // Deleting the negative issue restores qty=5, value=15.00; issuing the remaining 5 hits 0 safely.
    delete_table_data(
        &raw_pool,
        DeleteTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "vydaj".to_string(),
            record_id: negative_issue.inserted_id,
            expected_revision: negative_issue.row_revision,
        },
        &indexer_tx,
        None,
    )
    .await
    .unwrap();
    let clear = post_in("vydaj", "5", "15.00").await;
    assert_eq!(read_card("qty").await, "0");
    assert_eq!(read_card("value").await, "0.00");
    assert_eq!(read_card("unit_cost").await, "0.00");

    // Deleting both issues restores qty=20, value=60.00, unit_cost=3.00.
    for row in [clear, issue] {
        delete_table_data(
            &raw_pool,
            DeleteTableDataRequest {
                profile_name: PROFILE.to_string(),
                table_name: "vydaj".to_string(),
                record_id: row.inserted_id,
                expected_revision: row.row_revision,
            },
            &indexer_tx,
            None,
        )
        .await
        .unwrap();
    }
    assert_eq!(read_card("qty").await, "20");
    assert_eq!(read_card("value").await, "60.00");
    assert_eq!(read_card("unit_cost").await, "3.00");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn ledger_postings_and_repost_work_through_projected_link_column(pool: sqlx::PgPool) {
    use crate::auth::{jwt::Claims, rbac};
    use crate::tables_data::grpc::TablesDataService;
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};
    use common::proto::kompress::tables_data::{
        OwnerMoveReview, PutTableDataConfirmedRequest, tables_data_server::TablesData,
    };

    crate::db::migrate(&pool).await.unwrap();
    let raw_pool = pool.clone();
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();

    define_goods(&pool).await;
    define(&pool, "cards", vec![column("goods", "link(goods)")]).await.unwrap();
    define(
        &pool,
        "receipts",
        vec![
            ColumnDefinition {
                link_mode: LinkMode::Copied.into(),
                ..column("card", "link(cards)")
            },
            ColumnDefinition {
                name: "goods".to_string(),
                linked_value: Some(LinkedValueDefinition {
                    link_column: "card".to_string(),
                    source_column: "goods".to_string(),
                    mode: LinkMode::Copied.into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            column("quantity", "int"),
        ],
    )
    .await
    .unwrap();

    let chair = goods(&pool, &indexer_tx).await;
    let table = post_table_data(
        &raw_pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "goods".to_string(),
            data: common::cell_input::value_writes([("name".to_string(), text("Table"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap()
    .inserted_id;

    let make_card = |goods_id: i64| {
        let raw_pool = raw_pool.clone();
        let indexer_tx = indexer_tx.clone();
        async move {
            post_table_data(
                &raw_pool,
                PostTableDataRequest {
                    profile_name: PROFILE.to_string(),
                    table_name: "cards".to_string(),
                    data: common::cell_input::value_writes([("goods".to_string(), link(goods_id))]),
                },
                &indexer_tx,
            )
            .await
            .unwrap()
            .inserted_id
        }
    };
    let chair_card = make_card(chair).await;
    let table_card = make_card(table).await;

    let post_receipt = |card_id: i64, qty: i64| {
        let raw_pool = raw_pool.clone();
        let indexer_tx = indexer_tx.clone();
        async move {
            post_table_data(
                &raw_pool,
                PostTableDataRequest {
                    profile_name: PROFILE.to_string(),
                    table_name: "receipts".to_string(),
                    data: common::cell_input::value_writes([
                        ("card".to_string(), link(card_id)),
                        ("quantity".to_string(), integer(qty)),
                    ]),
                },
                &indexer_tx,
            )
            .await
            .unwrap()
        }
    };

    let first = post_receipt(chair_card, 4).await;
    let second = post_receipt(table_card, 6).await;
    assert_eq!(read(&pool, chair, "stock").await, "0");
    assert_eq!(read(&pool, table, "stock").await, "0");

    let (column_id, row_version): (i64, i64) = sqlx::query_as(
        "SELECT c.id, td.row_revision
         FROM table_definition_columns c
         JOIN active_table_definitions td ON td.id = c.table_definition_id
         JOIN schemas s ON s.id = td.schema_id
         WHERE s.name = $1 AND td.table_name = 'receipts' AND c.display_name = 'quantity'",
    )
    .bind(PROFILE)
    .fetch_one(&raw_pool)
    .await
    .unwrap();

    // Attaching postings on a populated table must resolve the virtual projected link `goods`.
    let added = set_column_ledger_postings(
        &pool,
        SetColumnLedgerPostingsRequest {
            profile_name: PROFILE.to_string(),
            table_name: "receipts".to_string(),
            column_id,
            expected_row_version: row_version,
            ledger_postings: vec![LedgerPostingDefinition {
                link_column: "goods".to_string(),
                target_column: "stock".to_string(),
                date_column: String::new(),
                direction: LedgerPostingDirection::Add.into(),
            }],
        },
    )
    .await
    .unwrap();
    assert_eq!(added.reposted_rows, 2);
    assert_eq!(read(&pool, chair, "stock").await, "4");
    assert_eq!(read(&pool, table, "stock").await, "6");

    // Updating quantity without resending `card` keeps posting via the projected link.
    let updated = put_table_data(
        &raw_pool,
        PutTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "receipts".to_string(),
            id: first.inserted_id,
            data: common::cell_input::value_writes([("quantity".to_string(), integer(9))]),
            expected_revision: first.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(read(&pool, chair, "stock").await, "9");
    assert_eq!(read(&pool, table, "stock").await, "6");

    // Replacing the copied card changes the projected posting target and requires review.
    let relink = PutTableDataRequest {
        profile_name: PROFILE.to_string(),
        table_name: "receipts".to_string(),
        id: first.inserted_id,
        data: common::cell_input::value_writes([("card".to_string(), link(table_card))]),
        expected_revision: updated.row_revision,
    };
    let receipt = GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "receipts".into(), id: first.inserted_id,
    };
    let before = get_table_data(&pool, receipt.clone()).await.unwrap().data;
    let refused = put_table_data(&raw_pool, relink.clone(), &indexer_tx).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(refused.metadata().get("kompress-message-key").unwrap(), "server-review-required");
    assert_eq!(get_table_data(&pool, receipt.clone()).await.unwrap().data, before);
    assert_eq!(read(&pool, chair, "stock").await, "9");
    assert_eq!(read(&pool, table, "stock").await, "6");

    let actor = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ('receipt_editor', 'accountant', 'SK') RETURNING id",
    ).fetch_one(&raw_pool).await.unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read'), ('accountant', $2, 'update')",
    ).bind(rbac::profile_object(PROFILE)).bind(rbac::table_object(PROFILE, "receipts"))
        .execute(&raw_pool).await.unwrap();
    if rbac::init_rbac(&raw_pool).await.is_err() {
        rbac::reload(&raw_pool).await.unwrap();
    }
    let service = TablesDataService { db_pool: pool.clone(), indexer_tx: indexer_tx.clone() };
    let request = |preview_token| {
        let mut request = tonic::Request::new(PutTableDataConfirmedRequest {
            update: Some(relink.clone()),
            owner_move: Some(OwnerMoveReview { preview_token, ..Default::default() }),
            ..Default::default()
        });
        request.extensions_mut().insert(Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
        request
    };
    let preview = service.preview_owner_move(request(String::new())).await.unwrap().into_inner();
    assert_eq!(preview.records.len(), 2);
    for (id, old, new) in [(chair, 9, 0), (table, 6, 15)] {
        let target = preview.records.iter().find(|row| row.table_name == "goods" && row.id == id).unwrap();
        assert!(target.changes.iter().any(|change| change.column == "stock"
            && change.before == Some(integer(old)) && change.after == Some(integer(new))));
    }
    assert_eq!(get_table_data(&pool, receipt).await.unwrap().data, before);
    assert_eq!(read(&pool, chair, "stock").await, "9");
    assert_eq!(read(&pool, table, "stock").await, "6");
    service.put_table_data_confirmed(request(preview.preview_token)).await.unwrap();
    assert_eq!(read(&pool, chair, "stock").await, "0");
    assert_eq!(read(&pool, table, "stock").await, "15");

    // Deleting a receipt reverses its contribution cleanly.
    delete_table_data(
        &raw_pool,
        DeleteTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "receipts".to_string(),
            record_id: second.inserted_id,
            expected_revision: second.row_revision,
        },
        &indexer_tx,
        None,
    )
    .await
    .unwrap();
    assert_eq!(read(&pool, table, "stock").await, "9");

    // Clearing postings reposts and zeroes remaining contributions.
    let cleared = set_column_ledger_postings(
        &pool,
        SetColumnLedgerPostingsRequest {
            profile_name: PROFILE.to_string(),
            table_name: "receipts".to_string(),
            column_id,
            expected_row_version: added.row_version,
            ledger_postings: Vec::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(cleared.reposted_rows, 1);
    assert_eq!(read(&pool, table, "stock").await, "0");
}
