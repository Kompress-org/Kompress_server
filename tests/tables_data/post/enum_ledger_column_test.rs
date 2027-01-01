use common::cell_input::value_writes;
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::table_script::PostTableScriptRequest;
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, GetTableDataRequest, PostTableDataRequest, PostTableDataResponse,
    PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::table_script::post_table_script;
use server::tables_data::{delete_table_data, get_table_data, post_table_data, put_table_data};
use tokio::sync::mpsc;
use tonic::Code;

const PROFILE: &str = "enum_ledger";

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

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn day(value: &str) -> Value {
    Value {
        kind: Some(Kind::Temporal(value.to_string())),
    }
}

async fn define(pool: &DatabaseContext, table: &str, columns: Vec<ColumnDefinition>) {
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
    .unwrap();
}

async fn table_id(pool: &DatabaseContext, table: &str) -> i64 {
    sqlx::query_scalar(
        r#"SELECT td.id
           FROM table_definitions td
           JOIN schemas s ON s.id = td.schema_id
           WHERE s.name = $1 AND td.table_name = $2"#,
    )
    .bind(PROFILE)
    .bind(table)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn state(pool: &DatabaseContext, goods_id: i64) -> String {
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
    .data["state"]
    .clone()
}

async fn post_move(
    pool: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    goods_id: i64,
    stage: &str,
    moved_on: &str,
) -> Result<PostTableDataResponse, tonic::Status> {
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "moves".to_string(),
            data: value_writes([
                ("goods".to_string(), crate::common::link_cell(goods_id)),
                ("stage".to_string(), text(stage)),
                ("moved_on".to_string(), day(moved_on)),
                ("pushed".to_string(), text(stage)),
            ]),
        },
        indexer_tx,
    )
    .await
}

#[sqlx::test]
async fn enum_ledger_holds_the_latest_dated_push(pool: sqlx::PgPool) {
    let pool = crate::common::start_like_server(pool).await;
    let indexer_tx = indexer_channel();

    define(
        &pool,
        "goods",
        vec![
            column("name", "text"),
            column("state", "enum_ledger(expected, received, shipped, returned)"),
        ],
    )
    .await;
    define(
        &pool,
        "moves",
        vec![
            column("goods", "link(goods)"),
            column("stage", "text"),
            column("moved_on", "date"),
            column("pushed", "text"),
        ],
    )
    .await;
    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id(&pool, "moves").await,
            target_column: "pushed".to_string(),
            script: r#"(enum-push "goods" "state" (steel_get_column "stage") (steel_get_column "moved_on"))"#
                .to_string(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap();

    let goods = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "goods".to_string(),
            data: value_writes([("name".to_string(), text("Chair"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap()
    .inserted_id;
    assert_eq!(state(&pool, goods).await, "expected");

    let typed = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "goods".to_string(),
            data: value_writes([("state".to_string(), text("shipped"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap_err();
    assert_eq!(typed.code(), Code::InvalidArgument);

    post_move(&pool, &indexer_tx, goods, "shipped", "2026-11-05").await.unwrap();
    assert_eq!(state(&pool, goods).await, "shipped");
    let returned = post_move(&pool, &indexer_tx, goods, "returned", "2026-11-06").await.unwrap();
    assert_eq!(state(&pool, goods).await, "returned");
    let received = post_move(&pool, &indexer_tx, goods, "received", "2026-11-07").await.unwrap();
    assert_eq!(state(&pool, goods).await, "received", "a later date beats a later option");

    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "moves".to_string(),
            record_id: received.inserted_id,
            expected_revision: received.record_revision,
        },
        &indexer_tx,
        None,
    )
    .await
    .unwrap();
    assert_eq!(state(&pool, goods).await, "returned", "deleting a push falls back");

    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "moves".to_string(),
            id: returned.inserted_id,
            data: value_writes([
                ("stage".to_string(), text("received")),
                ("moved_on".to_string(), day("2026-11-05")),
                ("pushed".to_string(), text("received")),
            ]),
            expected_revision: returned.record_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(
        state(&pool, goods).await,
        "shipped",
        "on the same date the option declared later wins"
    );

    let unknown = post_move(&pool, &indexer_tx, goods, "lost", "2026-11-08")
        .await
        .unwrap_err();
    assert_eq!(unknown.code(), Code::InvalidArgument);
    let undated = post_move(&pool, &indexer_tx, goods, "shipped", "")
        .await
        .unwrap_err();
    assert_eq!(undated.code(), Code::InvalidArgument);
    assert_eq!(state(&pool, goods).await, "shipped");
}

#[sqlx::test]
async fn enum_ledger_needs_two_different_options(pool: sqlx::PgPool) {
    let pool = crate::common::start_like_server(pool).await;
    for spelling in ["enum_ledger(only)", "enum_ledger(a, a)", "enum_ledger"] {
        let error = post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                profile_name: PROFILE.to_string(),
                table_name: "goods".to_string(),
                columns: vec![column("state", spelling)],
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{spelling}");
    }
}
