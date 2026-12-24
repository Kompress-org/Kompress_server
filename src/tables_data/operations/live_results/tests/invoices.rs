use super::*;
use crate::modules::accounting;
use common::proto::kompress::accounting::{
    AccountingPeriodType, CloseAccountingPeriodRequest, CloseJournalRequest,
    ConfigureAccountingPeriodRequest,
};
use common::proto::kompress::table_definition::{
    AccountingDefinition, CreateCustomExchangeRatesTableRequest,
    ModuleScope, SetModuleConfigurationRequest, module_scope,
};

#[derive(Clone, Copy, PartialEq)]
enum Hold {
    Frozen,
    Owner,
    Period,
    Sale,
}

impl Fixture {
    pub(super) async fn enable(&self, modules: &[&str]) {
        let mut tx = self.pool.begin().await.unwrap();
        let schema = sqlx::query_scalar(
            "INSERT INTO schemas (name, accounting_currency) VALUES ($1, 'EUR') RETURNING id",
        )
        .bind(PROFILE)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        crate::ledgers::numeric::provision_quantity_ledger_system_table(&mut tx, schema, PROFILE)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        crate::capabilities::runtime::configuration::set_configuration(
            &self.pool,
            SetModuleConfigurationRequest {
                scope: Some(ModuleScope {
                    target: Some(module_scope::Target::ProfileName(PROFILE.into())),
                }),
                enabled_modules: modules.iter().map(|name| name.to_string()).collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        sqlx::query("INSERT INTO users (id, username, phone_country) VALUES ($1, 'tester', 'SK')")
            .bind(Uuid::nil())
            .execute(self.pool.pool())
            .await
            .unwrap();
    }

    pub(super) async fn january(&self) -> i64 {
        crate::app::install_exchange_rate_sources().unwrap();
        self.enable(&["accounting", "exchange_rates"]).await;
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: "chart_of_accounts".into(),
                accounting_currency: "EUR".into(),
                rate_source_id: "ecb".into(),
                columns: vec![
                    column("account", "account"),
                    column("class", "account_statement_class"),
                ],
                row_display_columns: vec!["account".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        crate::table_definition::create_custom_exchange_rates_table(
            &self.pool,
            CreateCustomExchangeRatesTableRequest {
                profile_name: PROFILE.into(),
            },
        )
        .await
        .unwrap();
        for (number, class) in [("311", "A"), ("221", "A"), ("999999", "P")] {
            self.set_up(
                "chart_of_accounts",
                vec![("account", text(number)), ("class", text(class))],
            )
            .await;
        }
        let result = sqlx::query_scalar(
            "SELECT id FROM ledger_accounts WHERE schema_id = $1 AND number = '999999'",
        )
        .bind(self.ids("chart_of_accounts").await.0)
        .fetch_one(self.pool.pool())
        .await
        .unwrap();
        self.set_up("pl_rules", vec![("result_account", link(result))])
            .await;
        accounting::configure_accounting_period(
            &self.pool,
            ConfigureAccountingPeriodRequest {
                profile_name: PROFILE.into(),
                period_start: "2026-01-01".into(),
                period_type: AccountingPeriodType::Month.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .id
    }
}

async fn invoice(pool: sqlx::PgPool, hold: Hold) {
    let f = Fixture::new(pool).await;
    let period = match hold {
        Hold::Period => Some(f.january().await),
        Hold::Sale => {
            f.enable(&["sales"]).await;
            None
        }
        _ => None,
    };
    f.define("customer", vec![column("name", "text"), money("debt")])
        .await;
    f.define("product", vec![money("price")]).await;
    let mut fields = vec![
        column("number", "text"),
        column("product", "link(product)"),
        ColumnDefinition {
            required: true,
            ..column("customer", "link(customer)")
        },
        money("total"),
        money("paid"),
        money("unpaid"),
    ];
    if period.is_some() {
        fields.extend([
            column("issued", "date"),
            ColumnDefinition {
                accounting: Some(AccountingDefinition {
                    name_column: "number".into(),
                    tax_point_date_column: "issued".into(),
                    ..Default::default()
                }),
                ..column("accounting", "accounting")
            },
        ]);
    }
    if hold == Hold::Sale {
        fields.push(column("state", "text"));
    }
    f.define("invoice", fields).await;
    f.define(
        "payment",
        vec![column("invoice", "link(invoice)"), money("amount")],
    )
    .await;
    f.formula(
        "invoice",
        "total",
        r#"(steel_get_column "product" "price")"#,
    )
    .await;
    f.formula(
        "invoice",
        "paid",
        r#"(steel_related_aggregate "sum" "payment" "amount" "payment")"#,
    )
    .await;
    f.formula(
        "invoice",
        "unpaid",
        r#"(money-sub (steel_get_column "product" "price") (steel_get_column "paid"))"#,
    )
    .await;
    f.formula(
        "customer",
        "debt",
        r#"(steel_related_aggregate "sum" "invoice" "unpaid" "invoice")"#,
    )
    .await;
    if hold == Hold::Sale {
        f.set_up(
            "sales_rules",
            vec![
                ("Name", text("Orders")),
                ("Document table", int(f.ids("invoice").await.1)),
                ("Workflow", text("order")),
                ("State column", int(f.column_id("invoice", "state").await)),
                (
                    "Customer column",
                    int(f.column_id("invoice", "customer").await),
                ),
                ("Total column", int(f.column_id("invoice", "total").await)),
            ],
        )
        .await;
    }
    if hold == Hold::Owner {
        f.own("invoice", "customer").await;
    }
    let customer = f.insert("customer", vec![("name", text("A"))]).await;
    let product = f.insert("product", vec![("price", eur("100"))]).await;
    let data = |buyer| {
        vec![
            ("number", text("I1")),
            ("product", link(product)),
            ("customer", link(buyer)),
        ]
    };
    let mut row = data(customer);
    let date = || cell(Kind::Temporal("2026-01-10".into()));
    if period.is_some() {
        row.extend([
            ("issued", date()),
            ("account", text("311")),
            ("debit", eur("100")),
        ]);
    }
    let id = f.insert("invoice", row).await;
    let pay = |amount| vec![("invoice", link(id)), ("amount", eur(amount))];
    f.insert("payment", pay("0")).await;
    assert_eq!(f.read("invoice", id, "unpaid").await, "100.00");
    match hold {
        Hold::Frozen => f.lock("invoice", id, RowLockLevel::Frozen, vec![]).await,
        Hold::Owner => {
            f.lock("customer", customer, RowLockLevel::Frozen, vec![])
                .await
        }
        Hold::Sale => {
            f.update("invoice", id, vec![("state", text("confirmed"))])
                .await
        }
        Hold::Period => {
            let other = f.insert("customer", vec![("name", text("B"))]).await;
            let mut credit = data(other);
            credit.extend([
                ("issued", date()),
                ("account", text("221")),
                ("credit", eur("100")),
            ]);
            f.insert("invoice", credit).await;
            let (schema, table) = f.ids("invoice").await;
            let journal_id = sqlx::query_scalar(
                "SELECT journal_book_id FROM journal_lines
                 WHERE schema_id = $1 AND source_table_definition_id = $2 AND source_record_id = $3 AND NOT deleted LIMIT 1",
            )
            .bind(schema).bind(table).bind(id).fetch_one(f.pool.pool()).await.unwrap();
            accounting::close_journal(
                &f.pool,
                CloseJournalRequest {
                    profile_name: PROFILE.into(),
                    journal_id,
                },
                Uuid::nil(),
            )
            .await
            .unwrap();
            accounting::close_accounting_period(
                &f.pool,
                CloseAccountingPeriodRequest {
                    period_id: period.unwrap(),
                    ..Default::default()
                },
                Uuid::nil(),
            )
            .await
            .unwrap();
        }
    }
    let before = f.history("invoice", id).await;
    f.update("product", product, vec![("price", eur("150"))])
        .await;
    assert_eq!(f.read("invoice", id, "unpaid").await, "100.00");
    f.insert("payment", pay("100")).await;
    assert_eq!(f.read("invoice", id, "unpaid").await, "100.00");
    assert_eq!(f.read("invoice", id, "paid").await, "0.00");
    assert_eq!(f.read("invoice", id, "total").await, "100.00");
    assert_eq!(f.read("customer", customer, "debt").await, "100.00");
    assert_eq!(f.history("invoice", id).await, before);
}

#[sqlx::test(migrations = false)]
async fn frozen_row(pool: sqlx::PgPool) {
    invoice(pool, Hold::Frozen).await
}
#[sqlx::test(migrations = false)]
async fn frozen_owner(pool: sqlx::PgPool) {
    invoice(pool, Hold::Owner).await
}
#[sqlx::test(migrations = false)]
async fn closed_period(pool: sqlx::PgPool) {
    invoice(pool, Hold::Period).await
}
#[sqlx::test(migrations = false)]
async fn confirmed_sale(pool: sqlx::PgPool) {
    invoice(pool, Hold::Sale).await
}
#[sqlx::test(migrations = false)]
async fn confirmed_sale_line_keeps_its_amount(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    holds::define_sale(&f, "order").await;
    f.define(
        "payment",
        vec![column("line", "link(deal_line)"), money("paid")],
    )
    .await;
    let [product, deal, line] = holds::insert_sale(
        &f,
        r#"(money-sub
        (money-mul (steel_get_column "product" "price") (steel_get_column "quantity"))
        (steel_related_aggregate "sum" "payment" "paid" "payment"))"#,
    )
    .await;
    f.update("deal", deal, vec![("approval", text("confirmed"))])
        .await;
    let before = f.history("deal_line", line).await;
    f.update("product", product, vec![("price", eur("15"))])
        .await;
    f.insert("payment", vec![("line", link(line)), ("paid", eur("20"))])
        .await;
    assert_eq!(f.read("deal_line", line, "amount").await, "20.00");
    assert_eq!(f.read("deal", deal, "total").await, "20.00");
    assert_eq!(f.history("deal_line", line).await, before);
}
