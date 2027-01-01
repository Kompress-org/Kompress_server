
use common::cell_input::value_writes;
use common::proto::kompress::accounting::{CloseJournalRequest, GetJournalRequest};
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::common::{CellValue as Value, LinkValue};
use common::proto::kompress::table_definition::{
    AccountingDefinition, ColumnDefinition, LinkMode, LinkedValueDefinition,
    PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::{PostTableDataRequest, PutTableDataRequest};
use server::db::DatabaseContext;
use server::modules::accounting::{close_journal, get_journal};
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::tables_data::{post_table_data, put_table_data};
use tonic::Code;
use uuid::Uuid;

use crate::common::{
    create_account_fixture, provision_accounting, setup_isolated_db, test_profile_name,
};

async fn setup_profile() -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile).await;
    crate::common::configure_accounting_dates_fixture(&pool, &profile, "2026-01-01", "2027-12-31")
        .await;
    for account in ["501", "321"] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: profile.clone(),
                account: account.into(),
                denomination_currency: "EUR".into(),
            },
        )
        .await
        .expect("account fixture");
    }
    (pool, profile)
}

fn col(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        ..Default::default()
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.into())),
    }
}

fn date(value: &str) -> Value {
    Value {
        kind: Some(Kind::Temporal(value.into())),
    }
}

fn link(id: i64) -> Value {
    Value {
        kind: Some(Kind::Link(LinkValue { id, revision: None })),
    }
}

fn eur(amount: &str) -> Value {
    server::catalog::shared::cell::Cell::Money(
        common::iso_money::money_from_decimal(
            common::decimal::parse_decimal_exact(amount).unwrap(),
            "EUR",
        )
        .unwrap(),
    )
    .to_proto()
}

async fn create_head_table(pool: &DatabaseContext, profile: &str) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.into(),
            table_name: "Doklady".into(),
            columns: vec![
                ColumnDefinition {
                    unique: true,
                    required: true,
                    ..col("C.dokladu", "text")
                },
                ColumnDefinition {
                    required: true,
                    ..col("Datum", "date")
                },
                col("Poznamka", "text"),
            ],
            row_display_columns: vec!["C.dokladu".into()],
            ..Default::default()
        },
    )
    .await
    .expect("create Doklady head table");
}

async fn create_body_table(pool: &DatabaseContext, profile: &str, mode: LinkMode) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.into(),
            table_name: "Uctovnictvo".into(),
            columns: vec![
                ColumnDefinition {
                    link_mode: mode as i32,
                    required: true,
                    ..col("C.dokladu", "link(Doklady)")
                },
                ColumnDefinition {
                    name: "Datum".into(),
                    linked_value: Some(LinkedValueDefinition {
                        link_column: "C.dokladu".into(),
                        source_column: "Datum".into(),
                        mode: mode as i32,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "accounting".into(),
                    field_type: "accounting".into(),
                    accounting: Some(AccountingDefinition {
                        name_column: "C.dokladu".into(),
                        tax_point_date_column: "Datum".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .expect("create Uctovnictvo body table");
}

#[tokio::test]
async fn lookup_head_link_syncs_open_journal_and_blocks_closed_header_edits() {
    let (pool, profile) = setup_profile().await;
    create_head_table(&pool, &profile).await;
    create_body_table(&pool, &profile, LinkMode::Lookup).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);

    let head = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Doklady".into(),
            data: value_writes([
                ("C.dokladu".into(), text("1001")),
                ("Datum".into(), date("2026-03-15")),
                ("Poznamka".into(), text("initial")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("insert head");

    let debit_row = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Uctovnictvo".into(),
            data: value_writes([
                ("C.dokladu".into(), link(head.inserted_id)),
                ("account".into(), text("501")),
                ("debit".into(), eur("100.00")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("insert debit line");
    let journal_id = debit_row
        .module_records
        .first()
        .expect("posted journal reference")
        .record_id;

    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Uctovnictvo".into(),
            data: value_writes([
                ("C.dokladu".into(), link(head.inserted_id)),
                ("account".into(), text("321")),
                ("credit".into(), eur("100.00")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("insert credit line");

    // Rename C.dokladu and change Datum on Doklady while open -> syncs journal.
    let updated_head = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Doklady".into(),
            id: head.inserted_id,
            expected_revision: head.row_revision,
            data: value_writes([
                ("C.dokladu".into(), text("1001-A")),
                ("Datum".into(), date("2026-03-20")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("edit open head");

    let journal = get_journal(
        &pool,
        GetJournalRequest {
            profile_name: profile.clone(),
            journal_id,
            include_deleted: false,
        },
    )
    .await
    .expect("get journal");
    assert_eq!(journal.journal_name, "1001-A");
    let active_dates = journal
        .lines
        .iter()
        .filter(|line| {
            !line.deleted
                && line
                    .amount
                    .as_ref()
                    .is_some_and(|money| !money.amount.starts_with('-'))
        })
        .map(|line| line.posting_date.as_str())
        .collect::<Vec<_>>();
    assert_eq!(active_dates, vec!["2026-03-15", "2026-03-15", "2026-03-20", "2026-03-20"]);

    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('linked-head-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile.clone(),
            journal_id,
        },
        accountant_id,
    )
    .await
    .expect("close journal");

    // Editing a non-accounting header column still works after close.
    let after_note = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Doklady".into(),
            id: head.inserted_id,
            expected_revision: updated_head.row_revision,
            data: value_writes([("Poznamka".into(), text("after close"))]),
        },
        &indexer_tx,
    )
    .await
    .expect("non-accounting head edit succeeds after close");

    // Editing Datum or C.dokladu on a closed journal must fail.
    let date_err = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Doklady".into(),
            id: head.inserted_id,
            expected_revision: after_note.row_revision,
            data: value_writes([("Datum".into(), date("2026-03-25"))]),
        },
        &indexer_tx,
    )
    .await
    .expect_err("closed journal must block Datum edit");
    assert_eq!(date_err.code(), Code::FailedPrecondition);

    let name_err = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Doklady".into(),
            id: head.inserted_id,
            expected_revision: after_note.row_revision,
            data: value_writes([("C.dokladu".into(), text("1001-B"))]),
        },
        &indexer_tx,
    )
    .await
    .expect_err("closed journal must block C.dokladu edit");
    assert_eq!(name_err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn copied_head_link_posts_from_saved_snapshot() {
    let (pool, profile) = setup_profile().await;
    create_head_table(&pool, &profile).await;
    create_body_table(&pool, &profile, LinkMode::Copied).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);

    let head = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Doklady".into(),
            data: value_writes([
                ("C.dokladu".into(), text("2001")),
                ("Datum".into(), date("2026-04-10")),
                ("Poznamka".into(), text("copied head")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("insert copied head");

    let posted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "Uctovnictvo".into(),
            data: value_writes([
                ("C.dokladu".into(), link(head.inserted_id)),
                ("account".into(), text("501")),
                ("debit".into(), eur("50.00")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("insert copied body line");
    let journal_id = posted
        .module_records
        .first()
        .expect("posted journal reference")
        .record_id;

    let journal = get_journal(
        &pool,
        GetJournalRequest {
            profile_name: profile.clone(),
            journal_id,
            include_deleted: false,
        },
    )
    .await
    .expect("get copied journal");
    assert_eq!(journal.journal_name, "2001");
    assert_eq!(journal.lines[0].posting_date, "2026-04-10");
}
