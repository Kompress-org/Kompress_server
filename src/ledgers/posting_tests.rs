use common::proto::komp_ac::common::CellValue as Value;
use common::proto::komp_ac::common::cell_value::Kind;
use common::proto::komp_ac::table_definition::{
    BooleanLedgerOperator, ColumnDefinition, LedgerPostingDefinition, PostTableDefinitionRequest,
};
use common::proto::komp_ac::tables_data::{
    DeleteTableDataRequest, GetTableDataRequest, PostTableDataRequest, PostTableDataResponse,
    PutTableDataRequest,
};
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::table_definition::post_table_definition;
use crate::tables_data::{delete_table_data, get_table_data, post_table_data, put_table_data};
use std::collections::HashMap;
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
        }],
        ..column(name, field_type)
    }
}

fn link(id: i64) -> Value {
    Value {
        kind: Some(Kind::Link(common::proto::komp_ac::common::LinkValue { id, version: None })),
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

/// Goods holding one ledger of each kind, and moves posting into them.
async fn define_goods_and_moves(pool: &DatabaseContext) {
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
            data: HashMap::from([("name".to_string(), text("Chair"))]),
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
                .map(|(name, value)| (name.to_string(), value))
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
                .map(|(name, value)| (name.to_string(), value))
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
        ("a date for a quantity", vec![link(), date(true), posting("quantity", "int", "stock", "moved_on")]),
        ("an enum push without a date", vec![link(), posting("stage", "text", "state", "")]),
        ("an optional date", vec![link(), date(false), posting("stage", "text", "state", "moved_on")]),
        ("a date into a quantity", vec![link(), posting("moved_on", "date", "stock", "")]),
    ];
    for (case, columns) in cases {
        let error = define(&pool, "moves", columns).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{case}: {error:?}");
    }
}
