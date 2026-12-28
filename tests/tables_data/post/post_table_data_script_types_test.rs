use server::db::DatabaseContext;

use common::proto::kompress::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::kompress::table_script::PostTableScriptRequest;
use common::proto::kompress::tables_data::PostTableDataRequest;
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::table_script::post_table_script;
use server::tables_data::post_table_data;
use tokio::sync::mpsc;

async fn create_text_script_table(pool: &DatabaseContext) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: "text_script_profile".to_string(),
            table_name: "documents".to_string(),
            columns: vec![
                ColumnDefinition {
                    link_conditions: Vec::new(),
                    link_mode: 0,
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    child_reference: None,
                    accounting: None,
                    exchange_rate: None,
                    required: false,
                    unique: false,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    rounding: 0,
                    name: "source".to_string(),
                    field_type: "TEXT".to_string(),
                    currency: String::new(),
                },
                ColumnDefinition {
                    link_conditions: Vec::new(),
                    link_mode: 0,
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    child_reference: None,
                    accounting: None,
                    exchange_rate: None,
                    required: false,
                    unique: false,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    rounding: 0,
                    name: "computed".to_string(),
                    field_type: "TEXT".to_string(),
                    currency: String::new(),
                },
            ],
            unique_groups: Vec::new(),
            indexes: Vec::new(),
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("the text-script table must be created");

    let table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"SELECT definition.id
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = 'text_script_profile'
             AND definition.table_name = 'documents'"#,
    )
    .fetch_one(pool)
    .await
    .expect("the text-script table definition must exist");

    post_table_script(
        pool,
        PostTableScriptRequest {
            table_definition_id,
            target_column: "computed".to_string(),
            script: r#"(steel_get_column "source")"#.to_string(),
            description: "Copy source text".to_string(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect("TEXT must remain a supported script target");
}

async fn create_money_script_table(pool: &DatabaseContext) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: "money_script_profile".to_string(),
            table_name: "invoices".to_string(),
            columns: vec![ColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: 0,
                linked_value: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: MoneyRounding::HalfUp.into(),
                name: "computed".to_string(),
                field_type: "money".to_string(),
                currency: "EUR".to_string(),
            }],
            unique_groups: Vec::new(),
            indexes: Vec::new(),
            row_display_columns: Vec::new(),
        },
    )
    .await
    .expect("the money-script table must be created");

    let table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"SELECT definition.id
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = 'money_script_profile'
             AND definition.table_name = 'invoices'"#,
    )
    .fetch_one(pool)
    .await
    .expect("the money-script table definition must exist");

    post_table_script(
        pool,
        PostTableScriptRequest {
            table_definition_id,
            target_column: "computed".to_string(),
            script: r#"(money-new "EUR" (decimal "12.349"))"#.to_string(),
            description: "Computed rounded invoice amount".to_string(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect("money must remain a supported script target");
}

fn post_request(computed: &str) -> PostTableDataRequest {
    PostTableDataRequest {
        profile_name: "text_script_profile".to_string(),
        table_name: "documents".to_string(),
        data: common::cell_input::value_writes([
            (
                "source".to_string(),
                Value {
                    kind: Some(Kind::Text("invoice ready".to_string())),
                },
            ),
            (
                "computed".to_string(),
                Value {
                    kind: Some(Kind::Text(computed.to_string())),
                },
            ),
        ]),
    }
}

fn money_post_request(computed: &str) -> PostTableDataRequest {
    PostTableDataRequest {
        profile_name: "money_script_profile".to_string(),
        table_name: "invoices".to_string(),
        data: common::cell_input::value_writes([(
            "computed".to_string(),
            crate::common::money_cell(computed, "EUR"),
        )]),
    }
}

fn indexer_channel() -> mpsc::Sender<IndexCommand> {
    let (sender, mut receiver) = mpsc::channel(8);
    tokio::spawn(async move { while receiver.recv().await.is_some() {} });
    sender
}

#[sqlx::test]
async fn post_compares_text_script_values_as_text(pool: sqlx::PgPool) {
    let pool = crate::common::start_like_server(pool).await;
    create_text_script_table(&pool).await;
    let indexer = indexer_channel();

    let inserted = post_table_data(&pool, post_request("invoice ready"), &indexer)
        .await
        .expect("matching text computed values must be insertable");
    assert!(inserted.success);

    let mismatch = post_table_data(&pool, post_request("different text"), &indexer)
        .await
        .expect_err("different text computed values must still be rejected");
    assert_eq!(mismatch.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        mismatch
            .metadata()
            .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .and_then(|value| value.to_str().ok()),
        Some(common::grpc_error::COMPUTED_VALUE_MISMATCH_REASON)
    );
    let stored_rows =
        sqlx::query_scalar::<_, i64>(r#"SELECT COUNT(*) FROM "text_script_profile"."documents""#)
            .fetch_one(&pool)
            .await
            .expect("stored text-script rows must be countable");
    assert_eq!(stored_rows, 1, "the mismatched value must not be persisted");
}

#[sqlx::test]
async fn post_compares_money_script_values_after_currency_rounding(pool: sqlx::PgPool) {
    let pool = crate::common::start_like_server(pool).await;
    create_money_script_table(&pool).await;
    let indexer = indexer_channel();

    let inserted = post_table_data(&pool, money_post_request("12.345"), &indexer)
        .await
        .expect("amounts that round to the same stored money must match");
    assert!(inserted.success);

    let mismatch = post_table_data(&pool, money_post_request("12.344"), &indexer)
        .await
        .expect_err("amounts that round to different stored money must not match");
    assert_eq!(mismatch.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        mismatch
            .metadata()
            .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .and_then(|value| value.to_str().ok()),
        Some(common::grpc_error::COMPUTED_VALUE_MISMATCH_REASON)
    );
}
