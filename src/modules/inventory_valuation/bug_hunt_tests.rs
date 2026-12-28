use std::collections::HashMap;

use common::proto::kompress::common::{CellValue as Value, LinkValue, cell_value::Kind};
use common::proto::kompress::{
    inventory_valuation as wire, table_definition as td, tables_data as data,
};
use rust_decimal::Decimal;
use sqlx::PgPool;
use uuid::Uuid;

use super::configuration_tests::save;
use crate::capabilities::contracts::OperationContext;
use crate::ledgers::numeric::{QuantityChange, QuantityEntry, QuantityKind};

const PROFILE: &str = "inventory_first";

fn cell(kind: Kind) -> Value {
    Value { kind: Some(kind) }
}

fn text(value: &str) -> Value {
    cell(Kind::Text(value.into()))
}

fn link(id: i64) -> Value {
    cell(Kind::Link(LinkValue { id, version: None }))
}

fn euros(value: &str) -> Value {
    crate::catalog::shared::cell::Cell::parse(
        value,
        &common::field_type::FieldType::Money,
        Some("EUR"),
        "accepted_cost",
    )
    .expect("setup: the accepted cost must be a valid amount")
    .to_proto()
}

fn column(name: &str, kind: &str) -> td::ColumnDefinition {
    td::ColumnDefinition {
        name: name.into(),
        field_type: kind.into(),
        ..Default::default()
    }
}

async fn table(pool: &PgPool, name: &str, columns: Vec<td::ColumnDefinition>) -> i64 {
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    crate::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: name.into(),
            columns,
            ..Default::default()
        },
    )
    .await
    .unwrap_or_else(|status| panic!("setup: table {name} must be created: {status:?}"));
    sqlx::query_scalar("SELECT definition.id FROM active_table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = $1 AND definition.table_name = $2")
        .bind(PROFILE).bind(name).fetch_one(pool).await
        .unwrap_or_else(|error| panic!("setup: table {name} must be found: {error}"))
}

async fn column_id(pool: &PgPool, table: i64, name: &str) -> Value {
    let id = sqlx::query_scalar("SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2")
        .bind(table).bind(name).fetch_one(pool).await
        .unwrap_or_else(|error| panic!("setup: column {name} must be found: {error}"));
    cell(Kind::Integer(id))
}

async fn insert(pool: &PgPool, actor: Uuid, table: &str, fields: HashMap<String, Value>) -> i64 {
    save(
        pool,
        actor,
        data::PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            data: common::cell_input::value_writes(fields),
        },
    )
    .await
    .unwrap_or_else(|status| panic!("setup: a row must be saved into {table}: {status:?}"))
    .inserted_id
}

/// One receipt of 10 kg for 50 EUR whose posted flag is on the document
/// header, valued by an inventory binding of effect "receipt".
struct Receipt {
    pool: PgPool,
    actor: OperationContext<'static>,
    ledger: String,
    stock: String,
    header: i64,
}

impl Receipt {
    async fn draft(pool: PgPool) -> Self {
        let (actor, setup) = super::api_tests::setup(&pool).await;
        let item: i64 = setup.item.as_ref().unwrap().row_id.parse().unwrap();
        let ledger = setup.ledger_name.clone();
        let stock = super::api::create_pool(&pool, &actor, setup)
            .await
            .expect("setup: the stock pool must be created");
        let headers = table(
            &pool,
            "receipts_headers",
            vec![
                column("business_date", "DATE"),
                column("posted", "BOOLEAN"),
                column("note", "TEXT"),
            ],
        )
        .await;
        let mut cost = column("accepted_cost", "MONEY");
        cost.currency = "EUR".into();
        let lines = table(
            &pool,
            "receipts",
            vec![
                column("document", "LINK(receipts_headers)"),
                column("item", "LINK(items)"),
                column("quantity", "NUMERIC"),
                cost,
                column("note", "TEXT"),
            ],
        )
        .await;
        let mut binding = HashMap::from([
            ("name".into(), text("receipts")),
            ("source_table_id".into(), cell(Kind::Integer(lines))),
            ("header_table_id".into(), cell(Kind::Integer(headers))),
            ("effect".into(), text("receipt")),
            ("posting_trigger".into(), text("boolean_transition")),
            ("amount_semantics".into(), text("line_total")),
            ("ownership".into(), text("profile_owned")),
            ("base_unit".into(), text("kg")),
            ("input_unit".into(), text("kg")),
            ("unit_numerator".into(), cell(Kind::Decimal("1".into()))),
            ("unit_denominator".into(), cell(Kind::Decimal("1".into()))),
            ("enabled".into(), cell(Kind::Boolean(true))),
        ]);
        for (role, table, name) in [
            ("header_link_column_id", lines, "document"),
            ("item_column_id", lines, "item"),
            ("quantity_column_id", lines, "quantity"),
            ("amount_column_id", lines, "accepted_cost"),
            ("date_column_id", headers, "business_date"),
            ("posting_column_id", headers, "posted"),
        ] {
            binding.insert(role.into(), column_id(&pool, table, name).await);
        }
        insert(&pool, actor.actor_id, "stock_inputs", binding).await;
        let header = insert(
            &pool,
            actor.actor_id,
            "receipts_headers",
            HashMap::from([
                (
                    "business_date".into(),
                    cell(Kind::Temporal("2026-01-02".into())),
                ),
                ("posted".into(), cell(Kind::Boolean(false))),
                ("note".into(), text("draft")),
            ]),
        )
        .await;
        insert(
            &pool,
            actor.actor_id,
            "receipts",
            HashMap::from([
                ("document".into(), link(header)),
                ("item".into(), link(item)),
                ("quantity".into(), cell(Kind::Decimal("10".into()))),
                ("accepted_cost".into(), euros("50")),
                ("note".into(), text("line")),
            ]),
        )
        .await;
        Self {
            pool,
            actor,
            ledger,
            stock: stock.id,
            header,
        }
    }

    /// Changes only the posted flag of the header and moves the 10 kg in the
    /// ERP stock with it. The receipt line itself is never touched.
    async fn set_posted(&self, posted: bool) {
        let revision: i64 = sqlx::query_scalar(
            "SELECT row_revision FROM inventory_first.receipts_headers WHERE id = $1",
        )
        .bind(self.header)
        .fetch_one(&self.pool)
        .await
        .expect("setup: the receipt header must be readable");
        let (sender, _receiver) = tokio::sync::mpsc::channel(8);
        crate::tables_data::operations::put_table_data::put_table_data_confirmed_for_actor_timezone(
            &self.pool,
            data::PutTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: "receipts_headers".into(),
                id: self.header,
                data: common::cell_input::value_writes([(
                    "posted".into(),
                    cell(Kind::Boolean(posted)),
                )]),
                expected_revision: revision,
            },
            self.actor.actor_id,
            &sender,
            "UTC",
            None,
            vec![PROFILE.into()],
        )
        .await
        .unwrap_or_else(|status| panic!("setup: posted = {posted} must be saved: {status:?}"));
        let quantity = Decimal::from(10);
        crate::ledgers::numeric::post_quantity_entry(
            &self.pool,
            QuantityEntry {
                source: None,
                corrects_entry_id: None,
                profile_name: PROFILE.into(),
                name: self.ledger.clone(),
                kind: QuantityKind::Decimal,
                unit: "kg".into(),
                change: if posted {
                    QuantityChange::Add(quantity)
                } else {
                    QuantityChange::Subtract(quantity)
                },
            },
        )
        .await
        .unwrap_or_else(|status| {
            panic!("setup: the ERP stock must follow the receipt: {status:?}")
        });
    }

    async fn refresh(&self) -> wire::Workspace {
        super::api::refresh(&self.pool, &self.actor)
            .await
            .expect("setup: the refresh request itself must be answered")
    }

    async fn refresh_during_setup(&self, step: &str) {
        let workspace = self.refresh().await;
        assert_eq!(
            workspace.refresh_state,
            wire::RefreshState::Current as i32,
            "setup: the refresh after {step} must succeed: {:?}",
            workspace.warnings
        );
    }

    /// The valued quantities that are not zero.
    async fn valued(&self) -> Vec<Decimal> {
        super::api::position(
            &self.pool,
            &self.actor,
            wire::PositionRequest {
                profile_name: PROFILE.into(),
                pool_id: self.stock.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("setup: the stock position must be readable")
        .physical
        .iter()
        .map(|part| {
            part.quantity
                .parse::<Decimal>()
                .expect("setup: a quantity must be a number")
        })
        .filter(|quantity| !quantity.is_zero())
        .collect()
    }

    /// The refresh keeps only a general warning, so the reason it failed is
    /// read by reading the documents once more and rolling that back.
    async fn refusal(&self) -> Option<String> {
        let mut tx = crate::tables_data::write_transaction::begin(&self.pool)
            .await
            .expect("setup: a transaction must start");
        let schema = super::operations::scope(&mut tx, PROFILE)
            .await
            .expect("setup: inventory must be enabled for the profile");
        let refusal = super::documents::refresh_sources(&mut tx, &self.actor, schema)
            .await
            .err()
            .map(|failure| failure.status.message().to_owned());
        tx.rollback()
            .await
            .expect("setup: the transaction must roll back");
        refusal
    }

    async fn assert_valued_once(&self, situation: &str) {
        let workspace = self.refresh().await;
        let valued = self.valued().await;
        let refusal = self.refusal().await;
        assert!(
            workspace.refresh_state == wire::RefreshState::Current as i32
                && valued == [Decimal::from(10)],
            "{situation}: the refresh must be current ({}) with 10 kg valued, but its state is {} \
             with quantities {valued:?}; warnings: {:?}; documents refused because: {refusal:?}",
            wire::RefreshState::Current as i32,
            workspace.refresh_state,
            workspace.warnings,
        );
    }
}

/// Fails while the bug exists: the movement of the reposted receipt gets the
/// same external identity as the one voided by the refresh in between.
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn reposting_a_document_header_after_a_refresh_restores_the_movement(pool: PgPool) {
    let receipt = Receipt::draft(pool).await;
    receipt.set_posted(true).await;
    receipt.refresh_during_setup("posting the receipt").await;
    assert_eq!(
        receipt.valued().await,
        [Decimal::from(10)],
        "setup: the posted receipt must be valued"
    );
    receipt.set_posted(false).await;
    receipt.refresh_during_setup("unposting the receipt").await;
    assert_eq!(
        receipt.valued().await,
        [] as [Decimal; 0],
        "setup: the unposted receipt must not be valued"
    );

    receipt.set_posted(true).await;
    receipt
        .assert_valued_once("after posting the receipt again")
        .await;
}

/// Control, passes also with the bug: without a refresh while the receipt is
/// unposted nothing is voided, so posting it again changes nothing.
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn reposting_a_document_header_without_a_refresh_keeps_the_movement(pool: PgPool) {
    let receipt = Receipt::draft(pool).await;
    receipt.set_posted(true).await;
    receipt.refresh_during_setup("posting the receipt").await;
    receipt.set_posted(false).await;
    receipt.set_posted(true).await;
    receipt
        .assert_valued_once("after posting the receipt again without a refresh in between")
        .await;
}
