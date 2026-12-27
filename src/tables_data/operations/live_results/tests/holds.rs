//! Results held back by a lock, a Sales document or a transaction that is not
//! committed yet, and how they catch up.

use std::time::Duration;

use common::proto::kompress::table_definition::{
    ModuleScope, SetModuleConfigurationRequest, module_scope,
};
use common::proto::kompress::tables_data::PostTableDataRequest;

use super::*;
use crate::catalog::shared::link_paths::LinkDisplayCache;
use crate::table_definition::lifecycle_policy::TableLifecyclePolicy;
use crate::table_definition::set_table_lifecycle_policy;
use crate::tables_data::operations::post_table_data::insert_row_in_transaction;

pub(super) fn row<'a>(table: &str, data: Vec<(&str, CellWrite)>) -> TransactionalInsert<'a> {
    TransactionalInsert {
        profile_name: PROFILE.into(),
        table_name: table.into(),
        row: IncomingRow::Public(
            data.into_iter().map(|(name, value)| (name.to_owned(), value)).collect(),
        ),
        actor: Uuid::nil(),
        user_timezone: "UTC".into(),
        phone_country: None,
    }
}

impl Fixture {
    pub(super) async fn draft(&self, table: &str, id: i64, column: &str, actor: Uuid, token: &str)
        -> common::proto::kompress::tables_data::OwnerMovePreview
    {
        let request = PutTableDataRequest {
            profile_name: PROFILE.into(), table_name: table.into(), id,
            data: [(column.to_owned(), text("draft"))].into(),
            expected_revision: self.revision(table, id).await,
        };
        owner_move::run(&self.pool, &self.indexer, request, actor, "UTC", None, false, &[], None,
            OwnerMoveReview { preview_token: token.into(), ..Default::default() }, !token.is_empty(),
        ).await.unwrap().1
    }

    /// Module setup rows accept no unknown user, so none is named.
    pub(super) async fn set_up(&self, table: &str, data: Vec<(&str, CellWrite)>) -> i64 {
        crate::tables_data::post_table_data(
            &self.pool,
            PostTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                data: data.into_iter().map(|(name, value)| (name.to_owned(), value)).collect(),
            },
            &self.indexer,
        )
        .await
        .unwrap()
        .inserted_id
    }

    /// Makes `table` part of the row its `link` points to.
    pub(super) async fn own(&self, table: &str, link: &str) {
        let revision = sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
            .bind(self.ids(table).await.1)
            .fetch_one(self.pool.pool())
            .await
            .unwrap();
        let policy =
            TableLifecyclePolicy { owner_link_column: Some(link.into()), ..Default::default() };
        set_table_lifecycle_policy(&self.pool, PROFILE, table, policy, revision).await.unwrap();
    }

    /// Products with these columns and a stock that movements post into.
    async fn stock(&self, mut columns: Vec<ColumnDefinition>) {
        columns.push(ColumnDefinition { quantity_ledger: true, ..column("stock", "int") });
        self.define("product", columns).await;
        self.define(
            "movement",
            vec![
                column("product", "link(product)"),
                ColumnDefinition {
                    ledger_postings: vec![LedgerPostingDefinition {
                        link_column: "product".into(),
                        target_column: "stock".into(),
                        direction: LedgerPostingDirection::Add.into(),
                        ..Default::default()
                    }],
                    ..column("quantity", "int")
                },
            ],
        )
        .await;
    }

    pub(super) async fn column_id(&self, table: &str, name: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2",
        )
        .bind(self.ids(table).await.1)
        .bind(name)
        .fetch_one(self.pool.pool())
        .await
        .unwrap()
    }

    /// A line of Anna's sale that was locked while the sale moved to Boris,
    /// then unlocked.
    async fn moved_while_locked(&self) -> [i64; 3] {
        self.define("customer", vec![column("name", "text"), column("bought", "int")]).await;
        self.define("sale", vec![column("customer", "link(customer)")]).await;
        self.define(
            "sale_line",
            vec![
                column("sale", "link(sale)"),
                linked_value("buyer", "sale", "customer"),
                column("amount", "int"),
            ],
        )
        .await;
        self.formula(
            "customer",
            "bought",
            r#"(steel_related_aggregate "sum" "sale_line" "amount" "sale_line")"#,
        )
        .await;
        let anna = self.insert("customer", vec![("name", text("Anna"))]).await;
        let boris = self.insert("customer", vec![("name", text("Boris"))]).await;
        let sale = self.insert("sale", vec![("customer", link(anna))]).await;
        let line = self.insert("sale_line", vec![("sale", link(sale)), ("amount", int(7))]).await;
        self.lock("sale_line", line, RowLockLevel::Frozen, Vec::new()).await;
        self.update("sale", sale, vec![("customer", link(boris))]).await;
        assert_eq!(self.bought([anna, boris]).await, ["7", ""]);
        self.unlock("sale_line", line).await;
        [anna, boris, line]
    }

    async fn bought(&self, customers: [i64; 2]) -> [String; 2] {
        [
            self.read("customer", customers[0], "bought").await,
            self.read("customer", customers[1], "bought").await,
        ]
    }
}

#[sqlx::test(migrations = false)]
async fn an_unlocked_line_leaves_the_old_sum(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [anna, boris, _] = f.moved_while_locked().await;
    assert_eq!(f.bought([anna, boris]).await, ["", "7"]);
}

#[sqlx::test(migrations = false)]
async fn a_deleted_line_leaves_the_new_sum_after_unlock(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [anna, boris, line] = f.moved_while_locked().await;
    f.delete("sale_line", line).await;
    assert_eq!(f.bought([anna, boris]).await, ["", ""]);
}

#[sqlx::test(migrations = false)]
async fn a_sum_catches_up_once_its_row_is_unlocked(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("bill", vec![column("name", "text"), column("total", "int")]).await;
    f.define("entry", vec![column("bill", "link(bill)"), column("amount", "int")]).await;
    f.formula("bill", "total", r#"(steel_related_aggregate "sum" "entry" "amount" "entry")"#).await;
    let bill = f.insert("bill", vec![("name", text("A"))]).await;
    let entry = f.insert("entry", vec![("bill", link(bill)), ("amount", int(5))]).await;
    f.lock("bill", bill, RowLockLevel::Frozen, Vec::new()).await;
    f.update("entry", entry, vec![("amount", int(9))]).await;
    assert_eq!(f.read("bill", bill, "total").await, "5");

    f.unlock("bill", bill).await;
    assert_eq!(f.read("bill", bill, "total").await, "9");
}

/// Freezing an invoice holds the rows it owns, and unlocking it lets go of
/// all of them.
#[sqlx::test(migrations = false)]
async fn owned_rows_catch_up_with_their_owner(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("bill", vec![column("name", "text")]).await;
    f.define("part", vec![column("bill", "link(bill)"), column("total", "int")]).await;
    f.own("part", "bill").await;
    f.define("entry", vec![column("part", "link(part)"), column("amount", "int")]).await;
    f.formula("part", "total", r#"(steel_related_aggregate "sum" "entry" "amount" "entry")"#).await;
    let bill = f.insert("bill", vec![("name", text("A"))]).await;
    let part = f.insert("part", vec![("bill", link(bill))]).await;
    let entry = f.insert("entry", vec![("part", link(part)), ("amount", int(5))]).await;
    f.lock("bill", bill, RowLockLevel::Frozen, Vec::new()).await;
    f.update("entry", entry, vec![("amount", int(9))]).await;
    assert_eq!(f.read("part", part, "total").await, "5");

    f.unlock("bill", bill).await;
    assert_eq!(f.read("part", part, "total").await, "9");
}

/// An offer whose price is locked, next to a stock that is not.
async fn offer_with_locked_price(f: &Fixture) -> [i64; 2] {
    f.define("product", vec![column("price", "int"), column("stock", "int")]).await;
    f.define(
        "offer",
        vec![
            column("product", "link(product)"),
            column("price", "int"),
            column("stock", "int"),
            column("note", "text"),
        ],
    )
    .await;
    f.formula("offer", "price", r#"(steel_get_column "product" "price")"#).await;
    f.formula("offer", "stock", r#"(steel_get_column "product" "stock")"#).await;
    let pen = f.insert("product", vec![("price", int(3)), ("stock", int(10))]).await;
    let offer = f.insert("offer", vec![("product", link(pen))]).await;
    let price = f.physical("offer", "price").await;
    f.lock("offer", offer, RowLockLevel::Columns, vec![price]).await;
    [pen, offer]
}

#[sqlx::test(migrations = false)]
async fn a_locked_column_does_not_hold_the_others(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [pen, offer] = offer_with_locked_price(&f).await;
    f.update("product", pen, vec![("stock", int(8))]).await;
    assert_eq!(f.read("offer", offer, "stock").await, "8");

    f.update("product", pen, vec![("price", int(5))]).await;
    assert_eq!(f.read("offer", offer, "price").await, "3");
    // The locked price is now behind. The stock has nothing to do with it.
    f.update("product", pen, vec![("stock", int(6))]).await;
    assert_eq!(f.read("offer", offer, "stock").await, "6");
    // Nor does it stop a person from editing the rest of the offer.
    f.update("offer", offer, vec![("note", text("Call first"))]).await;
    assert_eq!(f.read("offer", offer, "price").await, "3");
    // Another product would change the locked price.
    let cup = f.insert("product", vec![("price", int(1)), ("stock", int(1))]).await;
    let refused = f.try_update("offer", offer, vec![("product", link(cup))]).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
}

#[sqlx::test(migrations = false)]
async fn a_column_catches_up_once_it_is_unlocked(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [pen, offer] = offer_with_locked_price(&f).await;
    f.update("product", pen, vec![("price", int(5))]).await;
    f.unlock("offer", offer).await;
    assert_eq!(f.read("offer", offer, "price").await, "5");
}

#[sqlx::test(migrations = false)]
async fn a_posting_passes_a_locked_result_it_does_not_change(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("supplier", vec![column("price", "int")]).await;
    f.stock(vec![column("supplier", "link(supplier)"), column("cost", "int")]).await;
    f.formula("product", "cost", r#"(steel_get_column "supplier" "price")"#).await;
    let supplier = f.insert("supplier", vec![("price", int(3))]).await;
    let pen = f.insert("product", vec![("supplier", link(supplier))]).await;
    let cost = f.physical("product", "cost").await;
    f.lock("product", pen, RowLockLevel::Columns, vec![cost]).await;
    f.update("supplier", supplier, vec![("price", int(5))]).await;

    f.insert("movement", vec![("product", link(pen)), ("quantity", int(4))]).await;
    assert_eq!(f.read("product", pen, "stock").await, "4");
    assert_eq!(f.read("product", pen, "cost").await, "3");
}

/// Sales with one draft document over two pieces of a product for 10 EUR.
/// Returns the product, the document and its line.
async fn sale(f: &Fixture, workflow: &str) -> [i64; 3] {
    define_sale(f, workflow).await;
    insert_sale(f, r#"(money-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#).await
}

pub(super) async fn define_sale(f: &Fixture, workflow: &str) {
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
        .bind(PROFILE)
        .execute(f.pool.pool())
        .await
        .unwrap();
    crate::capabilities::runtime::configuration::set_configuration(
        &f.pool,
        SetModuleConfigurationRequest {
            scope: Some(ModuleScope {
                target: Some(module_scope::Target::ProfileName(PROFILE.into())),
            }),
            enabled_modules: vec!["sales".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    // Confirming a document records who locked it.
    sqlx::query("INSERT INTO users (id, username, phone_country) VALUES ($1, 'tester', 'SK')")
        .bind(Uuid::nil())
        .execute(f.pool.pool())
        .await
        .unwrap();
    f.define("customer", vec![column("name", "text")]).await;
    f.define("product", vec![money("price")]).await;
    f.define(
        "deal",
        vec![
            column("approval", "text"),
            column("product", "link(product)"),
            linked_value("price", "product", "price"),
            ColumnDefinition { required: true, ..column("customer", "link(customer)") },
            money("total"),
        ],
    )
    .await;
    f.define(
        "deal_line",
        vec![
            column("deal", "link(deal)"),
            column("product", "link(product)"),
            linked_value("price", "product", "price"),
            column("quantity", "int"),
            money("amount"),
        ],
    )
    .await;
    f.formula(
        "deal",
        "total",
        r#"(steel_related_aggregate "sum" "deal_line" "amount" "deal_line")"#,
    )
    .await;
    let rules = f
        .set_up(
            "sales_rules",
            vec![
                ("Name", text("Orders")),
                ("Document table", int(f.ids("deal").await.1)),
                ("Workflow", text(workflow)),
                ("State column", int(f.column_id("deal", "approval").await)),
                ("Customer column", int(f.column_id("deal", "customer").await)),
                ("Total column", int(f.column_id("deal", "total").await)),
            ],
        )
        .await;
    f.set_up(
        "sales_line_rules",
        vec![
            ("Sales workflow", link(rules)),
            ("Document link", int(f.column_id("deal_line", "deal").await)),
        ],
    )
    .await;
}

pub(super) async fn insert_sale(f: &Fixture, amount: &str) -> [i64; 3] {
    f.formula("deal_line", "amount", amount).await;
    let anna = f.insert("customer", vec![("name", text("Anna"))]).await;
    let chair = f.insert("product", vec![("price", eur("10"))]).await;
    let deal = f.insert("deal", vec![("customer", link(anna)), ("product", link(chair))]).await;
    let line = f
        .insert(
            "deal_line",
            vec![("deal", link(deal)), ("product", link(chair)), ("quantity", int(2))],
        )
        .await;
    assert_eq!(f.read("deal", deal, "total").await, "20.00");
    [chair, deal, line]
}

#[sqlx::test(migrations = false)]
async fn a_price_can_change_after_an_order_is_confirmed(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [chair, deal, line] = sale(&f, "order").await;
    // A draft follows the price.
    f.update("product", chair, vec![("price", eur("11"))]).await;
    assert_eq!(f.read("deal", deal, "total").await, "22.00");

    f.update("deal", deal, vec![("approval", text("confirmed"))]).await;
    f.update("product", chair, vec![("price", eur("12"))]).await;
    assert_eq!(f.read("deal_line", line, "amount").await, "22.00");
    assert_eq!(f.read("deal", deal, "total").await, "22.00");
}

#[sqlx::test(migrations = false)]
async fn returning_to_draft_reviews_header_and_unowned_line_prices(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [chair, deal, line] = sale(&f, "quote").await;
    f.update("product", chair, vec![("price", eur("100"))]).await;
    f.update("deal", deal, vec![("approval", text("sent"))]).await;
    f.update("product", chair, vec![("price", eur("120"))]).await;
    let actor = history::editor(&f).await;
    assert_review(&f.try_update("deal", deal, vec![("approval", text("draft"))]).await.unwrap_err());
    let preview = f.draft("deal", deal, "approval", actor, "").await;
    assert_eq!(f.read("deal", deal, "approval").await, "sent");
    assert_eq!(f.read("deal", deal, "price").await, "100.00");
    assert_eq!(f.read("deal_line", line, "price").await, "100.00");
    assert_eq!(f.read("deal_line", line, "amount").await, "200.00");
    assert_eq!(f.read("deal", deal, "total").await, "200.00");

    let child = preview.records.iter().find(|r| r.table_name == "deal_line" && r.id == line).unwrap();
    for (changes, column, before, after) in [
        (&preview.changes, "price", "100.00", "120.00"),
        (&child.changes, "price", "100.00", "120.00"),
        (&child.changes, "amount", "200.00", "240.00"),
        (&preview.changes, "total", "200.00", "240.00"),
    ] {
        let change = changes.iter().find(|c| c.column == column).unwrap();
        for (value, amount) in [(&change.before, before), (&change.after, after)] {
            assert_eq!(value.as_ref().unwrap().kind, Some(Kind::Money(Money {
                amount: amount.into(), currency: "EUR".into(),
            })));
        }
    }
    f.draft("deal", deal, "approval", actor, &preview.preview_token).await;
    assert_eq!(f.read("deal", deal, "price").await, "120.00");
    assert_eq!(f.read("deal_line", line, "price").await, "120.00");
    assert_eq!(f.read("deal_line", line, "amount").await, "240.00");
    assert_eq!(f.read("deal", deal, "total").await, "240.00");
}

#[sqlx::test(migrations = false)]
async fn unchanged_lookups_resume_after_manual_and_sales_unlock(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [chair, deal, _] = sale(&f, "quote").await;
    let lock = row_lifecycle::freeze_row(&f.pool, PROFILE, "deal", deal, f.revision("deal", deal).await, None, "").await.unwrap();
    row_lifecycle::unfreeze_row(&f.pool, PROFILE, "deal", deal, lock.row_revision, None, "").await.unwrap();
    f.update("product", chair, vec![("price", eur("11"))]).await;
    assert_eq!(f.read("deal", deal, "price").await, "11.00");
    f.update("deal", deal, vec![("approval", text("sent"))]).await;
    f.update("deal", deal, vec![("approval", text("draft"))]).await;
    f.update("product", chair, vec![("price", eur("12"))]).await;
    assert_eq!(f.read("deal", deal, "price").await, "12.00");
}

#[sqlx::test(migrations = false)]
async fn releasing_a_temporary_freeze_resumes_links_beside_a_column_lock(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [_, deal, _] = sale(&f, "quote").await;
    let customer = f.physical("deal", "customer").await;
    f.lock("deal", deal, RowLockLevel::Columns, vec![customer]).await;
    let lock = row_lifecycle::freeze_row(&f.pool, PROFILE, "deal", deal, f.revision("deal", deal).await, None, "").await.unwrap();
    row_lifecycle::unfreeze_row(&f.pool, PROFILE, "deal", deal, lock.row_revision, None, "").await.unwrap();
    let other = f.insert("product", vec![("price", eur("15"))]).await;
    f.update("deal", deal, vec![("product", link(other))]).await;
    assert_eq!(f.read("deal", deal, "price").await, "15.00");
}

#[sqlx::test(migrations = false)]
async fn another_lock_keeps_the_line_suspended(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [chair, deal, line] = sale(&f, "quote").await;
    f.own("deal_line", "deal").await;
    f.update("product", chair, vec![("price", eur("100"))]).await;
    f.update("deal", deal, vec![("approval", text("sent"))]).await;
    f.lock("deal_line", line, RowLockLevel::Frozen, vec![]).await;
    f.update("product", chair, vec![("price", eur("120"))]).await;
    let actor = history::editor(&f).await;
    let preview = f.draft("deal", deal, "approval", actor, "").await;
    assert!(!preview.records.iter().any(|row| row.table_name == "deal_line"));
    f.draft("deal", deal, "approval", actor, &preview.preview_token).await;
    assert_eq!(f.read("deal_line", line, "price").await, "100.00");
    f.unlock("deal_line", line).await;
    assert_eq!(f.read("deal_line", line, "price").await, "120.00");
}

#[sqlx::test(migrations = false)]
async fn removing_sales_rules_locks_only_changed_documents(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [chair, deal, line] = sale(&f, "quote").await;
    f.update("product", chair, vec![("price", eur("100"))]).await;
    let other = f.insert("product", vec![("price", eur("15"))]).await;
    let customer = f.insert("customer", vec![("name", text("Boris"))]).await;
    let unchanged = f.insert("deal", vec![("customer", link(customer)), ("product", link(other))]).await;
    f.insert("deal_line", vec![("deal", link(unchanged)), ("product", link(other)), ("quantity", int(2))]).await;
    for id in [deal, unchanged] {
        f.update("deal", id, vec![("approval", text("sent"))]).await;
    }
    f.update("product", chair, vec![("price", eur("120"))]).await;
    let rule = sqlx::query_scalar("SELECT id FROM sales_rules WHERE table_id = $1")
        .bind(f.ids("deal").await.1).fetch_one(f.pool.pool()).await.unwrap();
    let line_rule = sqlx::query_scalar("SELECT id FROM sales_line_rules WHERE binding_id = $1")
        .bind(rule).fetch_one(f.pool.pool()).await.unwrap();
    f.delete("sales_line_rules", line_rule).await;
    f.delete("sales_rules", rule).await;
    let locks: Vec<(i64, String)> = sqlx::query_as(
        "SELECT row_id, owner_module FROM table_row_locks WHERE table_definition_id = $1",
    ).bind(f.ids("deal").await.1).fetch_all(f.pool.pool()).await.unwrap();
    assert_eq!(locks, [(deal, "manual".to_string())]);
    assert_eq!(f.read("deal_line", line, "price").await, "100.00");
    f.update("product", other, vec![("price", eur("17"))]).await;
    assert_eq!(f.read("deal", unchanged, "price").await, "17.00");
    let actor = history::editor(&f).await;
    let revision = f.revision("deal", deal).await;
    let unlock = |apply, token| row_lifecycle::unlock(&f.pool, PROFILE, "deal", deal, revision, Some(actor), "", None, token, apply);
    let (_, preview) = unlock(false, "").await.unwrap();
    unlock(true, &preview.preview_token).await.unwrap();
    assert_eq!(f.read("deal_line", line, "price").await, "120.00");
}

/// The lines read the state, so the total of the order is known only after the
/// order is stored. Its rules must still compare with the state it had before.
#[sqlx::test(migrations = false)]
async fn a_confirmed_order_cannot_return_to_draft_when_its_lines_read_the_state(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    define_sale(&f, "order").await;
    let [_, deal, _] = insert_sale(
        &f,
        r#"(money-mul (steel_get_column "product" "price")
            (if (equal? (steel_get_column "deal" "approval") "cancelled") "0" (steel_get_column "quantity")))"#,
    )
    .await;
    f.update("deal", deal, vec![("approval", text("confirmed"))]).await;
    let error = f.try_update("deal", deal, vec![("approval", text("draft"))]).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert_eq!(f.read("deal", deal, "approval").await, "confirmed");
}

/// Three lookups away, and not only for a sum.
#[sqlx::test(migrations = false)]
async fn every_aggregate_follows_a_lookup_of_a_lookup(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("supplier", vec![column("price", "int")]).await;
    f.define(
        "product",
        vec![column("supplier", "link(supplier)"), linked_value("price", "supplier", "price")],
    )
    .await;
    f.define(
        "item",
        vec![column("product", "link(product)"), linked_value("price", "product", "price")],
    )
    .await;
    f.define(
        "basket",
        vec![
            column("name", "text"),
            column("total", "int"),
            column("lowest", "int"),
            column("highest", "int"),
        ],
    )
    .await;
    f.define(
        "place",
        vec![
            column("basket", "link(basket)"),
            column("item", "link(item)"),
            linked_value("price", "item", "price"),
        ],
    )
    .await;
    for (target, operation) in [("total", "sum"), ("lowest", "min"), ("highest", "max")] {
        let script = format!(r#"(steel_related_aggregate "{operation}" "place" "price" "place")"#);
        f.formula("basket", target, &script).await;
    }
    let cheap = f.insert("supplier", vec![("price", int(3))]).await;
    let dear = f.insert("supplier", vec![("price", int(10))]).await;
    let basket = f.insert("basket", vec![("name", text("B"))]).await;
    for supplier in [cheap, dear] {
        let product = f.insert("product", vec![("supplier", link(supplier))]).await;
        let item = f.insert("item", vec![("product", link(product))]).await;
        f.insert("place", vec![("basket", link(basket)), ("item", link(item))]).await;
    }
    f.update("supplier", cheap, vec![("price", int(4))]).await;
    let mut seen = Vec::new();
    for name in ["total", "lowest", "highest"] {
        seen.push(f.read("basket", basket, name).await);
    }
    assert_eq!(seen, ["14", "4", "10"]);
}

/// The posting is saved but not committed when the row that reads its balance
/// is added. Neither can see the other, so one has to be saved again.
#[sqlx::test(migrations = false)]
async fn a_row_added_during_a_posting_is_not_missed(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.stock(vec![column("price", "int"), column("worth", "int")]).await;
    f.formula(
        "product",
        "worth",
        r#"(decimal-mul (steel_get_column "price") (steel_get_column "stock"))"#,
    )
    .await;
    f.define(
        "aisle",
        vec![column("product", "link(product)"), linked_value("worth", "product", "worth")],
    )
    .await;
    f.define("shelf", vec![column("aisle", "link(aisle)"), column("worth", "int")]).await;
    f.formula("shelf", "worth", r#"(steel_get_column "aisle" "worth")"#).await;

    let pen = f.insert("product", vec![("price", int(3))]).await;
    let aisle = f.insert("aisle", vec![("product", link(pen))]).await;
    f.insert("movement", vec![("product", link(pen)), ("quantity", int(1))]).await;

    let movement = || vec![("product", link(pen)), ("quantity", int(5))];
    let mut posting = f.pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *posting)
        .await
        .unwrap();
    insert_row_in_transaction(
        f.pool.pool(),
        &mut posting,
        row("movement", movement()),
        &f.indexer,
        &mut LinkDisplayCache::default(),
    )
    .await
    .unwrap();
    let added = f.insert("shelf", vec![("aisle", link(aisle))]);
    let shelf = tokio::time::timeout(Duration::from_secs(10), added).await.unwrap();
    let conflict = posting.commit().await.unwrap_err();
    assert_eq!(conflict.as_database_error().unwrap().code().as_deref(), Some("40001"));
    f.insert("movement", movement()).await;
    assert_eq!(f.read("shelf", shelf, "worth").await, "18");
}
