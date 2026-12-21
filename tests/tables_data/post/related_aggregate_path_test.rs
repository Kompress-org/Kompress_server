//! A related aggregate travels a stored path of links to reach the rows it
//! sums. The path is stored in real column names, because it is read straight
//! into SQL and because aliases change; the alias only ever appears where the
//! outside world is doing the talking.
//!
//! These tests give the link an alias that is nothing like its table and
//! nothing like its real column name, so an alias standing in for either would
//! fail rather than pass by coincidence.

use common::cell_input::value_writes;
use common::proto::kompress::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::kompress::table_script::PostTableScriptRequest;
use common::proto::kompress::tables_data::{
    GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::table_script::post_table_script;
use server::tables_data::get_table_data;
use server::tables_data::post_table_data;
use server::tables_data::put_table_data_confirmed_for_timezone;
use std::collections::HashMap;
use tokio::sync::mpsc;

const PROFILE: &str = "aggregate_path_naming";

fn number_value(value: i64) -> Value {
    Value {
        kind: Some(Kind::Integer(value)),
    }
}

/// A sum over no rows is empty rather than zero, which is what a fresh invoice
/// has to be written with. The total is text so that empty is a legal value for
/// it; what is under test is the path the aggregate travels, not the type.
fn text_value(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn text_column(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        link_mode: 0,
        linked_value: None,
        row_currency: None,
        conversion: None,
        exchange_rate: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        accounting: None,
        required: false,
        unique: false,
        quantity_ledger: false,
        boolean_ledger: 0,
        name: name.to_string(),
        field_type: "text".to_string(),
        rounding: MoneyRounding::None.into(),
        currency: String::new(),
    }
}

fn indexer_channel() -> mpsc::Sender<IndexCommand> {
    let (tx, mut rx) = mpsc::channel(100);
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    tx
}

fn int_column(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        link_mode: 0,
        linked_value: None,
        row_currency: None,
        conversion: None,
        exchange_rate: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        accounting: None,
        required: false,
        unique: false,
        quantity_ledger: false,
        boolean_ledger: 0,
        name: name.to_string(),
        field_type: "int".to_string(),
        rounding: MoneyRounding::None.into(),
        currency: String::new(),
    }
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

async fn invoice_total(pool: &DatabaseContext, row_id: i64) -> String {
    get_table_data(
        pool,
        GetTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "invoice".to_string(),
            id: row_id,
        },
    )
    .await
    .unwrap()
    .data
    .get("total")
    .unwrap()
    .clone()
}

/// Builds an invoice table and a line table linked to it under the alias
/// `patri_k`, and puts a summing script on the invoice.
async fn invoice_and_lines(pool: &DatabaseContext) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: PROFILE.to_string(),
            table_name: "invoice".to_string(),
            columns: vec![text_column("total")],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: PROFILE.to_string(),
            table_name: "line".to_string(),
            columns: vec![
                ColumnDefinition {
                    link_mode: 0,
                    linked_value: None,
                    row_currency: None,
                    conversion: None,
                    exchange_rate: None,
                    ledger_postings: Vec::new(),
                    child_reference: None,
                    accounting: None,
                    required: false,
                    unique: false,
                    name: "patri_k".into(),
                    field_type: "link(invoice)".into(),
                    rounding: 0,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    currency: String::new(),
                },
                int_column("amount"),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    post_table_script(
        pool,
        PostTableScriptRequest {
            table_definition_id: table_id(pool, "invoice").await,
            target_column: "total".to_string(),
            script: r#"(steel_related_aggregate "sum" "line" "amount" "line")"#.to_string(),
            description: "Sum of the lines that belong to this invoice".to_string(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap();
}

/// Adds a line pointing at `invoice`, naming the link by whatever alias it
/// currently carries -- data always speaks in aliases.
async fn add_line_named(
    pool: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    link_alias: &str,
    invoice: i64,
    amount: i64,
) {
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "line".to_string(),
            data: value_writes([
                (link_alias.to_string(), crate::common::link_cell(invoice)),
                ("amount".to_string(), number_value(amount)),
            ]),
        },
        indexer_tx,
    )
    .await
    .unwrap();
}

async fn add_line(
    pool: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    invoice: i64,
    amount: i64,
) {
    add_line_named(pool, indexer_tx, "patri_k", invoice, amount).await;
}

#[sqlx::test]
async fn aggregate_updates_use_pending_links_and_current_row_values(pool: sqlx::PgPool) {
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();
    invoice_and_lines(&pool).await;
    let mut invoices = Vec::new();
    for amount in [10, 32] {
        let invoice = post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: PROFILE.to_string(),
                table_name: "invoice".to_string(),
                data: value_writes([("total".to_string(), text_value(""))]),
            },
            &indexer_tx,
        )
        .await
        .unwrap();
        add_line(&pool, &indexer_tx, invoice.inserted_id, amount).await;
        invoices.push(invoice.inserted_id);
    }
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            accounting_currency: String::new(),
            profile_name: PROFILE.to_string(),
            table_name: "report".to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "selected_invoice".into(),
                    field_type: "link(invoice)".into(),
                    ..Default::default()
                },
                int_column("amount"),
                text_column("total"),
                text_column("own_total"),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for (target, script) in [
        (
            "total",
            r#"(steel_related_aggregate "sum" "line" "amount" "invoice")"#,
        ),
        (
            "own_total",
            r#"(steel_related_aggregate "sum" "report" "amount" "report")"#,
        ),
    ] {
        post_table_script(
            &pool,
            PostTableScriptRequest {
                table_definition_id: table_id(&pool, "report").await,
                target_column: target.to_string(),
                script: script.to_string(),
                description: String::new(),
                enforcement: Default::default(),
                display_equation: String::new(),
            },
        )
        .await
        .unwrap();
    }
    let report = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "report".to_string(),
            data: value_writes([
                (
                    "selected_invoice".to_string(),
                    crate::common::link_cell(invoices[0]),
                ),
                ("amount".to_string(), number_value(5)),
                ("total".to_string(), text_value("10")),
                ("own_total".to_string(), text_value("5")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    for (old, new) in [
        ("selected_invoice", "customer.invoice"),
        ("amount", "SUM🙂"),
        ("own_total", "own_sum"),
    ] {
        crate::common::set_single_column_alias(
            &pool,
            crate::common::SingleColumnAliasChange {
                profile_name: PROFILE.to_string(),
                table_name: "report".to_string(),
                old_column_name: old.to_string(),
                new_column_name: new.to_string(),
            },
        )
        .await
        .unwrap();
    }
    let mut revision = report.row_revision;
    let hydrated = server::table_script::hydrate_script_dependencies(
        &pool,
        common::proto::kompress::table_script::HydrateScriptDependenciesRequest {
            profile_name: PROFILE.to_string(),
            table_name: "report".to_string(),
            row_id: report.inserted_id,
            row_data: HashMap::from([
                ("customer.invoice".to_string(), crate::common::link_cell(invoices[1])),
                ("sum".to_string(), number_value(7)),
                ("total".to_string(), text_value("10")),
                ("own_sum".to_string(), text_value("5")),
            ]),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        hydrated
            .aggregates
            .iter()
            .find(|value| value.target_table == "line")
            .unwrap()
            .value,
        Some(server::catalog::shared::cell::Cell::Decimal("32".parse().unwrap()).to_proto())
    );
    assert_eq!(
        hydrated
            .aggregates
            .iter()
            .find(|value| value.target_table == "report")
            .unwrap()
            .value,
        Some(server::catalog::shared::cell::Cell::Decimal("7".parse().unwrap()).to_proto())
    );
    for (data, expected_total, expected_own_total, succeeds) in [
        (
            HashMap::from([
                (
                    "customer.invoice".to_string(),
                    crate::common::link_cell(invoices[1]),
                ),
                ("total".to_string(), text_value("10")),
            ]),
            "10",
            "5",
            false,
        ),
        (
            HashMap::from([
                (
                    "customer.invoice".to_string(),
                    crate::common::link_cell(invoices[1]),
                ),
                ("total".to_string(), text_value("32")),
            ]),
            "32",
            "5",
            true,
        ),
        (
            HashMap::from([
                ("sum".to_string(), number_value(7)),
                ("own_sum".to_string(), text_value("5")),
            ]),
            "32",
            "5",
            false,
        ),
        (
            HashMap::from([
                ("sum".to_string(), number_value(7)),
                ("own_sum".to_string(), text_value("7")),
            ]),
            "32",
            "7",
            true,
        ),
        (
            HashMap::from([
                (
                    "customer.invoice".to_string(),
                    Value {
                        kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})),
                    },
                ),
                ("total".to_string(), text_value("")),
            ]),
            "",
            "7",
            true,
        ),
    ] {
        let result = put_table_data_confirmed_for_timezone(
            &pool,
            PutTableDataRequest {
                profile_name: PROFILE.to_string(),
                table_name: "report".to_string(),
                id: report.inserted_id,
                data: value_writes(data),
                expected_revision: revision,
            },
            &indexer_tx,
            "UTC",
            None,
            vec![PROFILE.to_string()],
        )
        .await;
        if succeeds {
            revision = result
                .expect("pending aggregate must validate")
                .row_revision;
        } else {
            assert!(result.unwrap_err().message().contains("Script calculated"));
        }
        let stored = get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: PROFILE.to_string(),
                table_name: "report".to_string(),
                id: report.inserted_id,
            },
        )
        .await
        .unwrap();
        assert_eq!(stored.data.get("total").unwrap(), expected_total);
        assert_eq!(stored.data.get("own_sum").unwrap(), expected_own_total);
    }
}

#[sqlx::test]
async fn an_aggregate_sums_the_rows_reached_through_its_stored_path(pool: sqlx::PgPool) {
    let pool = DatabaseContext::uncached(pool);
    let indexer_tx = indexer_channel();
    invoice_and_lines(&pool).await;

    let invoice = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "invoice".to_string(),
            data: value_writes([("total".to_string(), text_value(""))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    add_line(&pool, &indexer_tx, invoice.inserted_id, 10).await;
    add_line(&pool, &indexer_tx, invoice.inserted_id, 32).await;

    // The owner's script runs when the owner is written, so the invoice is
    // touched once the lines exist.
    put_table_data_confirmed_for_timezone(
        &pool,
        PutTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "invoice".to_string(),
            id: invoice.inserted_id,
            data: value_writes([("total".to_string(), text_value("42"))]),
            expected_revision: invoice.row_revision,
        },
        &indexer_tx,
        "UTC",
        None,
        vec![PROFILE.to_string()],
    )
    .await
    .unwrap();

    assert_eq!(
        invoice_total(&pool, invoice.inserted_id).await,
        "42",
        "the aggregate has to reach the lines through the link's real column"
    );
}

#[sqlx::test]
async fn renaming_the_travelled_link_leaves_the_aggregate_working(pool: sqlx::PgPool) {
    let pool = DatabaseContext::uncached(pool);
    use crate::common::{SingleColumnAliasChange, set_single_column_alias};

    let indexer_tx = indexer_channel();
    invoice_and_lines(&pool).await;

    set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: PROFILE.to_string(),
            table_name: "line".to_string(),
            old_column_name: "patri_k".to_string(),
            new_column_name: "faktura".to_string(),
        },
    )
    .await
    .expect("renaming a link alias is a metadata change");

    let invoice = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "invoice".to_string(),
            data: value_writes([("total".to_string(), text_value(""))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    add_line_named(&pool, &indexer_tx, "faktura", invoice.inserted_id, 42).await;

    put_table_data_confirmed_for_timezone(
        &pool,
        PutTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "invoice".to_string(),
            id: invoice.inserted_id,
            data: value_writes([("total".to_string(), text_value("42"))]),
            expected_revision: invoice.row_revision,
        },
        &indexer_tx,
        "UTC",
        None,
        vec![PROFILE.to_string()],
    )
    .await
    .unwrap();

    assert_eq!(
        invoice_total(&pool, invoice.inserted_id).await,
        "42",
        "the stored path names the real column, so a new alias changes nothing"
    );
}

/// The point of the alias: an admin renames a column on a table full of data,
/// and every script that reads it carries on without being touched.
#[sqlx::test]
async fn a_column_is_renamed_while_the_table_holds_data(pool: sqlx::PgPool) {
    let pool = DatabaseContext::uncached(pool);
    use crate::common::{SingleColumnAliasChange, set_single_column_alias};

    let indexer_tx = indexer_channel();
    invoice_and_lines(&pool).await;

    let invoice = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "invoice".to_string(),
            data: value_writes([("total".to_string(), text_value(""))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    add_line(&pool, &indexer_tx, invoice.inserted_id, 10).await;
    add_line(&pool, &indexer_tx, invoice.inserted_id, 32).await;

    // Both of the names the script uses: the column it sums, and the link it
    // travels to reach it.
    for (table, old, new) in [("line", "amount", "suma"), ("line", "patri_k", "faktura")] {
        set_single_column_alias(
            &pool,
            SingleColumnAliasChange {
                profile_name: PROFILE.to_string(),
                table_name: table.to_string(),
                old_column_name: old.to_string(),
                new_column_name: new.to_string(),
            },
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "renaming '{}' should not be refused over held data: {}",
                old, error
            )
        });
    }

    put_table_data_confirmed_for_timezone(
        &pool,
        PutTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: "invoice".to_string(),
            id: invoice.inserted_id,
            data: value_writes([("total".to_string(), text_value("42"))]),
            expected_revision: invoice.row_revision,
        },
        &indexer_tx,
        "UTC",
        None,
        vec![PROFILE.to_string()],
    )
    .await
    .expect("the script still reads the same columns");

    assert_eq!(
        invoice_total(&pool, invoice.inserted_id).await,
        "42",
        "renaming an alias must not disturb what a script computes"
    );
}
