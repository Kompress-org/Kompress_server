use super::*;
use crate::modules::accounting;
use crate::table_definition::{lifecycle_policy::TableLifecyclePolicy, set_table_lifecycle_policy};
use common::proto::kompress::accounting::{
    AccountingPeriodType, CloseAccountingPeriodRequest, CloseJournalRequest,
    ConfigureAccountingPeriodRequest,
};
use common::proto::kompress::table_definition::{
    AccountingDefinition, ConversionDefinition, CreateCustomExchangeRatesTableRequest,
    LiveWhenLockedWarning, ModuleScope, SetTableLifecyclePolicyRequest,
    SetModuleConfigurationRequest, module_scope,
};

#[derive(Clone, Copy, PartialEq)]
enum Hold {
    Frozen,
    Owner,
    Period,
    Sale,
}

impl Fixture {
    pub(super) async fn choose(&self, table: &str, names: &[&str]) -> Result<(), Status> {
        let table_id = self.ids(table).await.1;
        let revision =
            sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
                .bind(table_id)
                .fetch_one(self.pool.pool())
                .await
                .unwrap();
        let policy = TableLifecyclePolicy {
            live_when_locked: names.iter().map(|name| name.to_string()).collect(),
            ..Default::default()
        };
        set_table_lifecycle_policy(&self.pool, PROFILE, table, policy, revision).await?;
        Ok(())
    }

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

async fn invoice(pool: sqlx::PgPool, hold: Hold, chosen: bool) {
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
        money("ordinary"),
    ];
    if period.is_some() {
        fields.extend([
            column("issued", "date"),
            ColumnDefinition {
                accounting: Some(AccountingDefinition {
                    name_column: "number".into(),
                    tax_point_date_column: "issued".into(),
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
    let due = r#"(money-sub (steel_get_column "product" "price") (steel_get_column "paid"))"#;
    for name in ["unpaid", "ordinary"] {
        f.formula("invoice", name, due).await;
    }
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
    let live = ["paid", "unpaid"];
    if hold == Hold::Owner {
        let revision =
            sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
                .bind(f.ids("invoice").await.1)
                .fetch_one(f.pool.pool())
                .await
                .unwrap();
        set_table_lifecycle_policy(
            &f.pool,
            PROFILE,
            "invoice",
            TableLifecyclePolicy {
                owner_link_column: Some("customer".into()),
                live_when_locked: live.map(String::from).into(),
                ..Default::default()
            },
            revision,
        )
        .await
        .unwrap();
    } else if chosen {
        f.choose("invoice", &live).await.unwrap();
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
    let expected = if chosen { "0.00" } else { "100.00" };
    assert_eq!(f.read("invoice", id, "unpaid").await, expected);
    assert_eq!(
        f.read("invoice", id, "paid").await,
        if chosen { "100.00" } else { "0.00" }
    );
    assert_eq!(f.read("invoice", id, "ordinary").await, "100.00");
    assert_eq!(f.read("invoice", id, "total").await, "100.00");
    if hold != Hold::Owner {
        assert_eq!(f.read("customer", customer, "debt").await, expected);
    }
    assert_eq!(f.history("invoice", id).await, before);
    if !chosen {
        f.choose("invoice", &live).await.unwrap();
        assert_eq!(f.read("invoice", id, "unpaid").await, "0.00");
        assert_eq!(f.read("customer", customer, "debt").await, "0.00");
        f.formula(
            "invoice",
            "unpaid",
            r#"(steel_get_column "product" "price")"#,
        )
        .await;
        assert_eq!(f.read("invoice", id, "unpaid").await, "100.00");
        f.choose("invoice", &["paid"]).await.unwrap();
        if hold == Hold::Sale {
            let (schema, table) = f.ids("invoice").await;
            let locked: Vec<String> = sqlx::query_scalar(
                "SELECT locked_columns FROM table_row_locks
                 WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3 AND owner_module = 'sales'",
            )
            .bind(schema).bind(table).bind(id).fetch_one(f.pool.pool()).await.unwrap();
            assert!(locked.contains(&f.physical("invoice", "unpaid").await));
            assert!(!locked.contains(&f.physical("invoice", "paid").await));
        }
        f.formula("invoice", "unpaid", due).await;
        f.insert("payment", pay("10")).await;
        assert_eq!(f.read("invoice", id, "paid").await, "110.00");
        assert_eq!(f.read("invoice", id, "unpaid").await, "100.00");
        assert_eq!(f.history("invoice", id).await, before);
    }
}

#[sqlx::test(migrations = false)]
async fn frozen_row(pool: sqlx::PgPool) {
    invoice(pool, Hold::Frozen, true).await
}
#[sqlx::test(migrations = false)]
async fn frozen_owner(pool: sqlx::PgPool) {
    invoice(pool, Hold::Owner, true).await
}
#[sqlx::test(migrations = false)]
async fn closed_period(pool: sqlx::PgPool) {
    invoice(pool, Hold::Period, true).await
}
#[sqlx::test(migrations = false)]
async fn confirmed_sale(pool: sqlx::PgPool) {
    invoice(pool, Hold::Sale, true).await
}
#[sqlx::test(migrations = false)]
async fn results_wait_until_chosen(pool: sqlx::PgPool) {
    invoice(pool, Hold::Frozen, false).await
}

#[sqlx::test(migrations = false)]
async fn a_posting_formula_cannot_be_chosen(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("invoice", vec![column("name", "text"), balance("paid")])
        .await;
    f.define(
        "payment",
        vec![
            column("invoice", "link(invoice)"),
            money("amount"),
            posted("sent", &[("invoice", "paid")]),
        ],
    )
    .await;
    f.formula("payment", "sent", r#"(steel_get_column "amount")"#)
        .await;
    let error = f.choose("payment", &["sent"]).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(
        error.message(),
        crate::i18n::status(Code::InvalidArgument, "server-live-locked-column").message()
    );
}

#[sqlx::test(migrations = false)]
async fn a_journal_column_and_the_setting_exclude_each_other(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.january().await;
    f.define(
        "entry",
        vec![
            column("number", "text"),
            column("title", "text"),
            column("account", "link(chart_of_accounts)"),
            column("issued", "date"),
            money("debit"),
            money("credit"),
        ],
    )
    .await;
    f.formula("entry", "number", r#"(steel_get_column "title")"#)
        .await;
    let id = f.ids("entry").await.1;
    let name = f.physical("entry", "number").await;
    let account = f.physical("entry", "account").await;
    let date = f.physical("entry", "issued").await;
    let debit = f.physical("entry", "debit").await;
    let credit = f.physical("entry", "credit").await;
    f.choose("entry", &["number"]).await.unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    let error = accounting::register_accounting_definition(
        &mut tx, id, &name, &account, &date, &debit, &credit,
    )
    .await
    .unwrap_err();
    tx.rollback().await.unwrap();
    assert_eq!(
        error.message(),
        crate::i18n::status(Code::InvalidArgument, "server-live-locked-column").message()
    );
    f.choose("entry", &[]).await.unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    accounting::register_accounting_definition(
        &mut tx, id, &name, &account, &date, &debit, &credit,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let refused = f.choose("entry", &["number"]).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(refused.message(), error.message());
    f.formula("entry", "title", r#"(string-append "I" "1")"#).await;
    f.choose("entry", &["title"]).await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn already_confirmed_sale(pool: sqlx::PgPool) {
    invoice(pool, Hold::Sale, false).await
}

#[sqlx::test(migrations = false)]
async fn confirmed_sale_line_uses_its_held_price(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let [product, deal, line] = holds::sale(&f, "order").await;
    f.define(
        "payment",
        vec![column("line", "link(deal_line)"), money("paid")],
    )
    .await;
    f.formula(
        "deal_line",
        "amount",
        r#"(money-sub
        (money-mul (steel_get_column "product" "price") (steel_get_column "quantity"))
        (steel_related_aggregate "sum" "payment" "paid" "payment"))"#,
    )
    .await;
    f.choose("deal_line", &["amount"]).await.unwrap();
    f.update("deal", deal, vec![("approval", text("confirmed"))])
        .await;
    let before = f.history("deal_line", line).await;
    f.update("product", product, vec![("price", eur("15"))])
        .await;
    f.insert("payment", vec![("line", link(line)), ("paid", eur("20"))])
        .await;
    assert_eq!(f.read("deal_line", line, "amount").await, "0.00");
    assert_eq!(f.read("deal", deal, "total").await, "20.00");
    assert_eq!(f.history("deal_line", line).await, before);
}

#[sqlx::test(migrations = false)]
async fn adding_a_ledger_effect_to_a_chosen_formula_is_refused(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define(
        "item",
        vec![
            column("name", "text"),
            ColumnDefinition {
                quantity_ledger: true,
                ..column("stock", "int")
            },
        ],
    )
    .await;
    f.define(
        "movement",
        vec![
            column("item", "link(item)"),
            column("amount", "int"),
            column("sent", "int"),
        ],
    )
    .await;
    f.formula("movement", "sent", r#"(steel_get_column "amount")"#)
        .await;
    f.choose("movement", &["sent"]).await.unwrap();
    let error = post_table_script(
        &f.pool,
        PostTableScriptRequest {
            table_definition_id: f.ids("movement").await.1,
            target_column: "sent".into(),
            script: r#"(quantity-add "item" "stock" (steel_get_column "amount"))"#.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.message(),
        crate::i18n::status(Code::InvalidArgument, "server-live-locked-column").message()
    );
}

async fn save_choice(f: &Fixture, table: &str, names: &[&str]) -> Vec<LiveWhenLockedWarning> {
    use crate::auth::{jwt::Claims, middleware::AuthenticatedUser, rbac};
    use crate::table_definition::{grpc::TableDefinitionService, lifecycle_policy::lifecycle_policy_to_proto};
    use common::proto::kompress::table_definition::table_definition_server::TableDefinition;

    let _ = rbac::init_rbac(f.pool.pool()).await;
    let revision = sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
        .bind(f.ids(table).await.1)
        .fetch_one(f.pool.pool()).await.unwrap();
    let mut request = tonic::Request::new(SetTableLifecyclePolicyRequest {
        profile_name: PROFILE.into(),
        table_name: table.into(),
        policy: Some(lifecycle_policy_to_proto(TableLifecyclePolicy {
            live_when_locked: names.iter().map(|name| name.to_string()).collect(),
            ..Default::default()
        })),
        expected_row_version: revision,
    });
    request.extensions_mut().insert(Claims { sub: Uuid::nil(), exp: i64::MAX, iat: 0, epoch: 0 });
    request.extensions_mut().insert(AuthenticatedUser { id: Uuid::nil(), role: rbac::SUPERADMIN.into() });
    TableDefinitionService::new(f.pool.clone())
        .set_table_lifecycle_policy(request).await.unwrap().into_inner().warnings
}

#[sqlx::test(migrations = false)]
async fn locked_inputs_are_reported_on_save_and_resave(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("invoice", vec![money("Price"), money("Total"), money("Paid"), money("Unpaid")]).await;
    f.define("payment", vec![column("invoice", "link(invoice)"), money("amount")]).await;
    f.formula("invoice", "Total", r#"(steel_get_column "Price")"#).await;
    f.formula("invoice", "Paid", r#"(steel_related_aggregate "sum" "payment" "amount" "payment")"#).await;
    f.formula("invoice", "Unpaid", r#"(money-sub (steel_get_column "Total") (steel_get_column "Paid"))"#).await;
    let warnings = save_choice(&f, "invoice", &["Unpaid"]).await;
    let id = f.insert("invoice", vec![("Price", eur("100"))]).await;
    let pay = |amount| vec![("invoice", link(id)), ("amount", eur(amount))];
    f.insert("payment", pay("0")).await;
    f.lock("invoice", id, RowLockLevel::Frozen, vec![]).await;
    f.insert("payment", pay("100")).await;
    assert_eq!(f.read("invoice", id, "Paid").await, "0.00");
    assert_eq!(f.read("invoice", id, "Unpaid").await, "100.00");
    assert_eq!(warnings, [LiveWhenLockedWarning {
        column: "Unpaid".into(),
        locked_inputs: vec!["Paid".into(), "Total".into()],
        locked_conversion: None,
    }]);
    assert_eq!(save_choice(&f, "invoice", &["Unpaid"]).await, warnings);
    assert!(save_choice(&f, "invoice", &["Total", "Paid", "Unpaid"]).await.is_empty());
    assert!(save_choice(&f, "invoice", &[]).await.is_empty());
}

async fn converted_line(f: &Fixture) {
    f.january().await;
    f.define("product", vec![ColumnDefinition { currency: "USD".into(), ..money("price") }]).await;
    f.define("line", vec![
        column("product", "link(product)"),
        ColumnDefinition { required: true, ..column("issued", "date") },
        ColumnDefinition {
            currency: "USD".into(),
            conversion: Some(ConversionDefinition {
                column: String::new(),
                target_currency: "EUR".into(),
                date_column: "issued".into(),
            }),
            ..money("Cost")
        },
        balance("Paid"),
        money("Due"),
    ]).await;
    f.formula("line", "Cost", r#"(steel_get_column "product" "price")"#).await;
    f.formula("line", "Due", r#"(money-sub (steel_get_column "Cost in EUR") (steel_get_column "Paid"))"#).await;
}

#[sqlx::test(migrations = false)]
async fn locked_inputs_include_ledgers_and_conversions(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    converted_line(&f).await;
    assert_eq!(save_choice(&f, "line", &["Due", "Cost"]).await, [
        LiveWhenLockedWarning {
            column: "Cost".into(),
            locked_inputs: vec![],
            locked_conversion: Some("Cost in EUR".into()),
        },
        LiveWhenLockedWarning {
            column: "Due".into(),
            locked_inputs: vec!["Cost in EUR".into(), "Paid".into()],
            locked_conversion: None,
        },
    ]);
}

#[sqlx::test(migrations = false)]
async fn recorded_conversion_names_the_line_blocking_a_price_edit(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    converted_line(&f).await;
    f.set_up("rate_sources", vec![
        ("foreign_currency", text("USD")),
        ("source_id", text("ecb")),
        ("is_default", cell(Kind::Boolean(true))),
    ]).await;
    let date = |day: &str| cell(Kind::Temporal(day.into()));
    let usd = |amount: &str| cell(Kind::Money(Money { amount: amount.into(), currency: "USD".into() }));
    let rate = f.insert("custom_rates", vec![
        ("rate_date", date("2026-01-09")),
        ("accounting_currency", text("EUR")),
        ("accounting_units", cell(Kind::Decimal("1".into()))),
        ("foreign_currency", text("USD")),
        ("foreign_units", cell(Kind::Decimal("1.10".into()))),
    ]).await;
    let product = f.insert("product", vec![("price", usd("110"))]).await;
    let line = f.insert("line", vec![
        ("product", link(product)),
        ("issued", date("2026-01-10")),
        ("Cost in EUR rate mode", text("rate")),
        ("Cost in EUR rate", link(rate)),
    ]).await;
    assert_eq!(f.read("line", line, "Cost in EUR").await, "100.00");
    let direct = f.try_update("line", line, vec![("issued", date("2026-01-11"))]).await.unwrap_err();
    assert_eq!(direct.metadata().get("kompress-message-key").unwrap(), "server-conversion-final");
    let error = f.try_update("product", product, vec![("price", usd("220"))]).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(error.message(), crate::i18n::status_args(
        error.code(), "server-live-result-refused",
        &[("table", "line".into()), ("row", line.to_string()), ("reason", direct.message().into())],
    ).message());
    assert_eq!(f.read("product", product, "price").await, "110.00");
}
