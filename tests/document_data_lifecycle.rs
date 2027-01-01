#[path = "common/mod.rs"]
mod test_support;

use common::proto::kompress::common::{CellValue, LinkValue, cell_value::Kind};
use common::proto::kompress::table_definition::{
    ApplyInvoiceTemplateTableRequest, ColumnDefinition, GeneratedColumnAlias,
    InvoiceTemplateFieldBinding, InvoiceTemplateTableDefinition, PostTableDefinitionRequest,
};
use serde_json::json;
use server::documents::{
    DocumentFormat, DocumentState, DocumentTemplateRevisionInput,
    DocumentRevisionInput, refresh_document_draft, undo_document_template_change,
    get_latest_snapshot_for_run, get_snapshot_revision_for_run, list_enabled_document_templates,
    register_document_template_revision,
};
use server::table_definition::{apply_invoice_template_table, post_table_definition};

use crate::test_support::{setup_isolated_db, test_profile_name, unique_profile_name};

async fn issue_document(pool: &sqlx::PgPool, input: DocumentRevisionInput) -> anyhow::Result<jiff::Timestamp> {
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(pool).await?;
    server::documents::issue_document(pool, input, actor, None).await
}

async fn issued_graph(
    db: &sqlx::PgPool,
    document: &server::documents::DocumentDataSnapshotRow,
) -> common::proto::kompress::tables_data::RecordVersionGraph {
    use common::proto::kompress::document_data::{DocumentRevisionRef, document_data_service_server::DocumentDataService};
    let service = server::documents::grpc::DocumentDataServiceImpl { db_pool: db.clone() };
    let request = DocumentRevisionRef {
        profile_name: document.profile_name.clone(),
        document_id: document.document_run_id,
        document_revision: document.revision,
    };
    service.get_document_sources(test_support::superadmin_request(request)).await.unwrap().into_inner()
}

fn issued_text(
    graph: &common::proto::kompress::tables_data::RecordVersionGraph,
    source: &common::proto::kompress::document_data::SourceRecord,
    name: &str,
) -> String {
    let member = &graph.members[source.member_index.unwrap() as usize];
    assert_eq!((member.table_id, member.row_id), (source.table_def_id, source.record_id));
    let field = member.fields.iter().find(|field| field.name == name).unwrap();
    let Some(Kind::Text(value)) = &field.value.as_ref().unwrap().kind else { panic!() };
    value.clone()
}

async fn edit_source(
    db: &server::db::DatabaseContext,
    source: &common::proto::kompress::document_data::SourceRecord,
    column: &str,
    text: &str,
) {
    use common::proto::kompress::tables_data::{GetTableDataRequest, PutTableDataRequest};
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let row = server::tables_data::get_table_data(db, GetTableDataRequest {
        profile_name: source.profile_name.clone(),
        table_name: source.table_name.clone(),
        id: source.record_id,
    }).await.unwrap();
    server::tables_data::put_table_data(db, PutTableDataRequest {
        profile_name: source.profile_name.clone(),
        table_name: source.table_name.clone(),
        id: source.record_id,
        expected_revision: row.data["row_revision"].parse().unwrap(),
        data: common::cell_input::value_writes([(column.into(), CellValue {
            kind: Some(Kind::Text(text.into())),
        })]),
    }, &indexer).await.unwrap();
}

async fn automatic_document(
    db: &server::db::DatabaseContext,
    profile: &str,
    template: &str,
    record: i64,
) -> server::documents::DocumentDataSnapshotRow {
    server::documents::list_documents(db, profile, Some(template), None, None, Some(record), 1)
        .await.unwrap().into_iter()
        .next()
        .expect("record save should create a draft")
}

mod single_entry_scenarios {
    use super::*;
    use common::proto::kompress::common::Money;
    use common::proto::kompress::single_entry_accounting::{
        self as book, single_entry_accounting_server::SingleEntryAccounting,
    };
    use common::proto::kompress::table_definition::{
        self as td, table_definition_server::TableDefinition,
    };
    use server::auth::{jwt::Claims, rbac};
    use server::db::DatabaseContext;
    use server::modules::single_entry_accounting::grpc::SingleEntryAccountingService;
    use tonic::{Code, Request};
    use uuid::Uuid;

    /// The lines of the standard Slovak form, created as the client's standard set would be.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    enum S {
        GoodsSales,
        ProductsAndServices,
        OtherIncome,
        TotalIncome,
        StockPurchases,
        Services,
        Wages,
        InsuranceAndContributions,
        SocialFundExpense,
        OtherExpense,
        TotalExpense,
        IncomeLessExpense,
        IntangibleAssets,
        TangibleAssets,
        FinancialAssets,
        Inventory,
        InventoryMaterials,
        InventoryGoods,
        InventoryOther,
        Receivables,
        ShortTermFinancialAssets,
        Cash,
        BankBalances,
        OtherShortTermFinancialAssets,
        TransfersInTransit,
        ActiveValuationAdjustment,
        TotalAssets,
        Provisions,
        Payables,
        Loans,
        PassiveValuationAdjustment,
        TotalLiabilities,
        AssetsLessLiabilities,
    }

    /// Form lines in form order with their section, or with their parts for a
    /// total. Totals follow the lines they add.
    fn standard_form() -> Vec<(
        book::Statement,
        Option<book::LineSection>,
        S,
        Vec<(S, bool)>,
    )> {
        use book::{LineSection as L, Statement as St};
        let detail = |statement, section, line| (statement, Some(section), line, Vec::new());
        let total = |statement, line, parts: &[(S, bool)]| (statement, None, line, parts.to_vec());
        let income = St::IncomeAndExpenses;
        let assets = St::AssetsAndLiabilities;
        vec![
            detail(income, L::Income, S::GoodsSales),
            detail(income, L::Income, S::ProductsAndServices),
            detail(income, L::Income, S::OtherIncome),
            total(
                income,
                S::TotalIncome,
                &[
                    (S::GoodsSales, false),
                    (S::ProductsAndServices, false),
                    (S::OtherIncome, false),
                ],
            ),
            detail(income, L::Expense, S::StockPurchases),
            detail(income, L::Expense, S::Services),
            detail(income, L::Expense, S::Wages),
            detail(income, L::Expense, S::InsuranceAndContributions),
            detail(income, L::Expense, S::SocialFundExpense),
            detail(income, L::Expense, S::OtherExpense),
            total(
                income,
                S::TotalExpense,
                &[
                    (S::StockPurchases, false),
                    (S::Services, false),
                    (S::Wages, false),
                    (S::InsuranceAndContributions, false),
                    (S::SocialFundExpense, false),
                    (S::OtherExpense, false),
                ],
            ),
            total(
                income,
                S::IncomeLessExpense,
                &[(S::TotalIncome, false), (S::TotalExpense, true)],
            ),
            detail(assets, L::Asset, S::IntangibleAssets),
            detail(assets, L::Asset, S::TangibleAssets),
            detail(assets, L::Asset, S::FinancialAssets),
            detail(assets, L::Asset, S::InventoryMaterials),
            detail(assets, L::Asset, S::InventoryGoods),
            detail(assets, L::Asset, S::InventoryOther),
            total(
                assets,
                S::Inventory,
                &[
                    (S::InventoryMaterials, false),
                    (S::InventoryGoods, false),
                    (S::InventoryOther, false),
                ],
            ),
            detail(assets, L::Asset, S::Receivables),
            detail(assets, L::Asset, S::Cash),
            detail(assets, L::Asset, S::BankBalances),
            detail(assets, L::Asset, S::OtherShortTermFinancialAssets),
            total(
                assets,
                S::ShortTermFinancialAssets,
                &[
                    (S::Cash, false),
                    (S::BankBalances, false),
                    (S::OtherShortTermFinancialAssets, false),
                ],
            ),
            detail(assets, L::Asset, S::TransfersInTransit),
            detail(assets, L::Asset, S::ActiveValuationAdjustment),
            total(
                assets,
                S::TotalAssets,
                &[
                    (S::IntangibleAssets, false),
                    (S::TangibleAssets, false),
                    (S::FinancialAssets, false),
                    (S::Inventory, false),
                    (S::Receivables, false),
                    (S::ShortTermFinancialAssets, false),
                    (S::TransfersInTransit, false),
                    (S::ActiveValuationAdjustment, false),
                ],
            ),
            detail(assets, L::Liability, S::Provisions),
            detail(assets, L::Liability, S::Payables),
            detail(assets, L::Liability, S::Loans),
            detail(assets, L::Liability, S::PassiveValuationAdjustment),
            total(
                assets,
                S::TotalLiabilities,
                &[
                    (S::Provisions, false),
                    (S::Payables, false),
                    (S::Loans, false),
                    (S::PassiveValuationAdjustment, false),
                ],
            ),
            total(
                assets,
                S::AssetsLessLiabilities,
                &[(S::TotalAssets, false), (S::TotalLiabilities, true)],
            ),
        ]
    }

    async fn scenario<F, Fut>(test: F)
    where
        F: FnOnce(Fixture) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        scenario_in("EUR", test).await;
    }

    /// A scenario whose profile keeps its books in `currency`.
    async fn scenario_in<F, Fut>(currency: &str, test: F)
    where
        F: FnOnce(Fixture) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        use futures::FutureExt;
        let db = setup_isolated_db().await;
        let result = std::panic::AssertUnwindSafe(async {
            test(Fixture::new(db.clone(), currency).await).await;
        })
        .catch_unwind()
        .await;
        test_support::close_isolated_db_and_wait(&db).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }

    struct Fixture {
        db: DatabaseContext,
        profile: String,
        actor: Uuid,
        service: SingleEntryAccountingService,
        lines: std::collections::BTreeMap<S, String>,
    }

    impl Fixture {
        async fn new(db: DatabaseContext, currency: &str) -> Self {
            let profile = unique_profile_name();
            post_table_definition(
                &db,
                PostTableDefinitionRequest {
                    profile_name: profile.clone(),
                    table_name: "evidence".into(),
                    columns: vec![ColumnDefinition {
                        name: "Document".into(),
                        field_type: "text".into(),
                        ..Default::default()
                    }],
                    row_display_columns: vec!["Document".into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            match rbac::init_rbac(&db).await {
                Ok(()) => {}
                Err(server::auth::error::AuthError::ConfigError(message))
                    if message == "RBAC already initialized" => {}
                Err(error) => panic!("RBAC initialization failed: {error}"),
            }
            server::table_definition::grpc::TableDefinitionService::new(db.clone())
                .set_module_configuration(test_support::superadmin_request(
                    td::SetModuleConfigurationRequest {
                        scope: Some(td::ModuleScope {
                            target: Some(td::module_scope::Target::ProfileName(profile.clone())),
                        }),
                        enabled_modules: vec![
                            "single_entry_accounting".into(),
                            "documents".into(),
                        ],
                        accounting_currency: currency.into(),
                        data_access_updates: vec![],
                    },
                ))
                .await
                .unwrap();
            let actor = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ($1, 'accountant', 'SK') RETURNING id")
                .bind(format!("scenario_{}", Uuid::new_v4().simple())).fetch_one(&db).await.unwrap();
            sqlx::query("INSERT INTO role_permissions (role, object, action) SELECT 'accountant', $1, action FROM unnest(ARRAY['read', 'insert', 'update', 'delete']) action")
                .bind(format!("data:{profile}/*")).execute(&db).await.unwrap();
            rbac::reload(&db).await.unwrap();
            let service = SingleEntryAccountingService {
                db_pool: db.pool().clone(),
            };
            let mut fixture = Self {
                db,
                profile,
                actor,
                service,
                lines: Default::default(),
            };
            let mut rows = std::collections::BTreeMap::new();
            for (statement, section, line, parts) in standard_form() {
                let row = rows.entry(statement as i32).or_insert(0);
                *row += 1;
                let saved = fixture
                    .service
                    .save_form_line(
                        fixture.request(book::SaveFormLineRequest {
                            profile_name: fixture.profile.clone(),
                            line: Some(book::FormLine {
                                statement: statement as i32,
                                form_row: *row,
                                label: format!("{line:?}"),
                                section: section.map_or(0, |value| value as i32),
                                parts: parts
                                    .iter()
                                    .map(|(part, subtract)| book::FormLinePart {
                                        line_id: fixture.line(*part),
                                        subtract: *subtract,
                                    })
                                    .collect(),
                                ..Default::default()
                            }),
                        }),
                    )
                    .await
                    .unwrap()
                    .into_inner();
                fixture.lines.insert(line, saved.id);
            }
            fixture
                .service
                .save_settings(fixture.request(book::SaveSettingsRequest {
                    profile_name: fixture.profile.clone(),
                    settings: Some(book::Settings {
                        transit_line_id: fixture.line(S::TransfersInTransit),
                        ..Default::default()
                    }),
                }))
                .await
                .unwrap();
            fixture
        }

        fn line(&self, line: S) -> String {
            self.lines[&line].clone()
        }

        fn request<T>(&self, input: T) -> Request<T> {
            let mut request = Request::new(input);
            request.extensions_mut().insert(Claims {
                sub: self.actor,
                exp: i64::MAX,
                iat: 0,
                epoch: 0,
            });
            request
        }

        async fn period(&self, start: &str, end: &str) -> book::Period {
            self.service
                .open_period(self.request(book::OpenPeriodRequest {
                    profile_name: self.profile.clone(),
                    starts_on: start.into(),
                    ends_on: end.into(),
                }))
                .await
                .unwrap()
                .into_inner()
        }

        async fn account(&self, name: &str, currency: &str, item: S) -> book::CashAccount {
            self.service
                .save_cash_account(self.request(book::SaveCashAccountRequest {
                    profile_name: self.profile.clone(),
                    account: Some(book::CashAccount {
                        name: name.into(),
                        currency: currency.into(),
                        kind: book::CashAccountKind::Bank as i32,
                        line_id: self.line(item),
                        overdraft_line_id: self.line(S::Loans),
                        ..Default::default()
                    }),
                }))
                .await
                .unwrap()
                .into_inner()
        }

        async fn category(&self, name: &str, kind: book::CategoryKind, item: S) -> String {
            self.service
                .save_category(self.request(book::SaveCategoryRequest {
                    profile_name: self.profile.clone(),
                    category: Some(book::Category {
                        name: name.into(),
                        kind: kind as i32,
                        line_id: self.line(item),
                        ..Default::default()
                    }),
                }))
                .await
                .unwrap()
                .into_inner()
                .id
        }

        async fn book_class(&self, name: &str, book: book::ClassBook, item: S) -> String {
            self.service
                .save_book_class(self.request(book::SaveBookClassRequest {
                    profile_name: self.profile.clone(),
                    book_class: Some(book::BookClass {
                        name: name.into(),
                        book: book as i32,
                        line_id: self.line(item),
                        ..Default::default()
                    }),
                }))
                .await
                .unwrap()
                .into_inner()
                .id
        }

        /// The categories of the scenarios, created as the client's standard set would be.
        async fn categories(&self) -> Categories {
            use book::CategoryKind as C;
            Categories {
                goods_sales: self.category("Goods sales", C::Income, S::GoodsSales).await,
                products_and_services: self
                    .category("Products and services", C::Income, S::ProductsAndServices)
                    .await,
                other_income: self
                    .category("Other taxable income", C::Income, S::OtherIncome)
                    .await,
                services: self.category("Services", C::Expense, S::Services).await,
                other_expense: self
                    .category("Other deductible expense", C::Expense, S::OtherExpense)
                    .await,
            }
        }

        async fn post(&self, input: book::Posting) -> book::Posting {
            self.service
                .post(self.request(book::PostRequest {
                    profile_name: self.profile.clone(),
                    request_key: Uuid::new_v4().to_string(),
                    posting: Some(input),
                }))
                .await
                .unwrap()
                .into_inner()
        }

        async fn preview(&self, period: &book::Period) -> book::Statements {
            self.service
                .get_statements(self.request(book::StatementsRequest {
                    profile_name: self.profile.clone(),
                    period_id: period.id.clone(),
                }))
                .await
                .unwrap()
                .into_inner()
        }

        async fn close(
            &self,
            preview: &book::Statements,
        ) -> Result<book::Statements, tonic::Status> {
            self.service
                .close_period(self.request(book::ClosePeriodRequest {
                    profile_name: self.profile.clone(),
                    period_id: preview.period.as_ref().unwrap().id.clone(),
                    expected_fingerprint: preview.fingerprint.clone(),
                }))
                .await
                .map(tonic::Response::into_inner)
        }

        async fn workspace(&self, period: &book::Period) -> book::Workspace {
            self.service
                .get_workspace(self.request(book::WorkspaceRequest {
                    profile_name: self.profile.clone(),
                    period_id: period.id.clone(),
                }))
                .await
                .unwrap()
                .into_inner()
        }

        async fn configure_workflow(&self, workflow: book::TableWorkflow) {
            let admin: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ($1, 'superadmin', 'SK') RETURNING id")
                .bind(format!("scenario_admin_{}", Uuid::new_v4().simple())).fetch_one(&self.db).await.unwrap();
            let mut request = self.request(book::SaveTableWorkflowRequest {
                profile_name: self.profile.clone(),
                workflow: Some(workflow),
            });
            request.extensions_mut().get_mut::<Claims>().unwrap().sub = admin;
            self.service.save_table_workflow(request).await.unwrap();
        }
    }

    struct Categories {
        goods_sales: String,
        products_and_services: String,
        other_income: String,
        services: String,
        other_expense: String,
    }

    fn money(amount: &str, currency: &str) -> Option<Money> {
        Some(Money {
            amount: amount.into(),
            currency: currency.into(),
        })
    }

    fn eur(amount: &str) -> Option<Money> {
        money(amount, "EUR")
    }

    /// The same line with its accounting amount in Czech koruna.
    fn koruna(line: book::PostingLine) -> book::PostingLine {
        let amount = line.amount_accounting.as_ref().unwrap().amount.clone();
        book::PostingLine {
            amount_accounting: money(&amount, "CZK"),
            ..line
        }
    }

    /// The amount a response sends, already padded to its currency.
    fn shown(value: &Option<Money>) -> &str {
        &value.as_ref().unwrap().amount
    }

    fn category(id: &str, amount: &str) -> book::PostingLine {
        book::PostingLine {
            target: book::LineTarget::Category as i32,
            category_id: id.into(),
            amount_accounting: eur(amount),
            ..Default::default()
        }
    }

    fn cash(account: &str, amount: &str) -> book::PostingLine {
        book::PostingLine {
            target: book::LineTarget::CashAccount as i32,
            item_id: account.into(),
            amount_accounting: eur(amount),
            ..Default::default()
        }
    }

    fn transit(reference: &str, amount: &str) -> book::PostingLine {
        book::PostingLine {
            target: book::LineTarget::Transit as i32,
            transfer_reference: reference.into(),
            amount_accounting: eur(amount),
            ..Default::default()
        }
    }

    fn posting(
        period: &book::Period,
        date: &str,
        kind: book::PostingKind,
        lines: Vec<book::PostingLine>,
    ) -> book::Posting {
        book::Posting {
            period_id: period.id.clone(),
            booked_on: date.into(),
            document_number: Uuid::new_v4().to_string(),
            description: "Scenario accounting document".into(),
            kind: kind as i32,
            lines,
            ..Default::default()
        }
    }

    fn amount(lines: &[book::StatementLine], item: S) -> &str {
        &lines
            .iter()
            .find(|line| line.label == format!("{item:?}"))
            .unwrap()
            .amount_accounting
            .as_ref()
            .unwrap()
            .amount
    }

    async fn assert_midyear_category_only_reversal(fixture: Fixture, zero_book_line: bool) {
        use book::{CategoryKind as C, LineTarget as L, PostingKind as K};
        let period = fixture.period("2026-01-01", "2026-12-31").await;
        let income = fixture
            .category("Closing income", C::Income, S::OtherIncome)
            .await;
        let expense = fixture
            .category("Closing expense", C::Expense, S::OtherExpense)
            .await;
        let item = fixture
            .service
            .save_register_item(
                fixture.request(book::SaveRegisterItemRequest {
                    profile_name: fixture.profile.clone(),
                    item: Some(book::RegisterItem {
                        class_id: fixture
                            .book_class("Goods", book::ClassBook::Register, S::InventoryGoods)
                            .await,
                        name: "Goods".into(),
                        reference: "GOODS".into(),
                        quantity_unit: "pcs".into(),
                        ..Default::default()
                    }),
                }),
            )
            .await
            .unwrap()
            .into_inner();
        let original = fixture
            .post(posting(
                &period,
                "2026-02-01",
                K::Ordinary,
                vec![book::PostingLine {
                    target: L::RegisterItem as i32,
                    item_id: item.id.clone(),
                    amount_accounting: eur("100"),
                    quantity: "10".into(),
                    ..Default::default()
                }],
            ))
            .await;
        let mut closing_lines = vec![category(&income, "40"), category(&expense, "40")];
        if zero_book_line {
            closing_lines.push(book::PostingLine {
                target: L::RegisterItem as i32,
                item_id: item.id.clone(),
                amount_accounting: eur("0"),
                quantity: "0".into(),
                ..Default::default()
            });
        }
        let closing = fixture
            .post(book::Posting {
                closes_posting_id: original.id.clone(),
                ..posting(&period, "2026-12-31", K::Closing, closing_lines)
            })
            .await;
        let before = fixture.preview(&period).await;
        assert_eq!(amount(&before.income_and_expenses, S::OtherIncome), "40.00");
        assert_eq!(amount(&before.income_and_expenses, S::OtherExpense), "40.00");

        let request = book::ReverseRequest {
            profile_name: fixture.profile.clone(),
            request_key: Uuid::new_v4().to_string(),
            posting_id: original.id.clone(),
            booked_on: "2026-06-15".into(),
            document_number: "EVENT-REVERSAL".into(),
            reason: "The book event was recorded in error".into(),
        };
        let reversal = fixture
            .service
            .reverse(fixture.request(request.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reversal.reverses_posting_id, original.id);
        assert_eq!(reversal.booked_on, "2026-06-15");
        assert_eq!(reversal.kind, K::Reversal as i32);
        assert_eq!(shown(&reversal.lines[0].amount_accounting), "-100.00");
        assert_eq!(reversal.lines[0].quantity, "-10");
        assert_eq!(
            fixture
                .service
                .reverse(fixture.request(request))
                .await
                .unwrap()
                .into_inner(),
            reversal
        );

        let workspace = fixture.workspace(&period).await;
        let closing_reversals: Vec<_> = workspace
            .postings
            .iter()
            .filter(|value| value.reverses_posting_id == closing.id)
            .collect();
        assert_eq!(closing_reversals.len(), 1);
        let closing_reversal = closing_reversals[0];
        assert_eq!(closing_reversal.booked_on, "2026-12-31");
        assert_eq!(closing_reversal.kind, K::Reversal as i32);
        for id in [&income, &expense] {
            let line = closing_reversal
                .lines
                .iter()
                .find(|line| line.category_id == *id)
                .unwrap();
            assert_eq!(shown(&line.amount_accounting), "-40.00");
        }
        if zero_book_line {
            let line = closing_reversal
                .lines
                .iter()
                .find(|line| line.target == L::RegisterItem as i32)
                .unwrap();
            assert_eq!(shown(&line.amount_accounting), "0.00");
            assert_eq!(line.quantity, "0");
        }
        assert_eq!(
            workspace.postings.len(),
            4,
            "retrying the reversal must not duplicate either posting"
        );
        let item = workspace
            .register_items
            .iter()
            .find(|value| value.id == item.id)
            .unwrap();
        assert_eq!(item.quantity, "0");
        assert_eq!(shown(&item.value_accounting), "0.00");
        let after = fixture.preview(&period).await;
        assert_eq!(amount(&after.income_and_expenses, S::OtherIncome), "0.00");
        assert_eq!(amount(&after.income_and_expenses, S::OtherExpense), "0.00");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn stale_category_rename_cannot_undo_another_editors_archive() {
        scenario(|fixture| async move {
            let created = fixture.service.save_category(fixture.request(book::SaveCategoryRequest {
                profile_name: fixture.profile.clone(), category: Some(book::Category {
                    name: "Consulting".into(), kind: book::CategoryKind::Income as i32,
                    line_id: fixture.line(S::ProductsAndServices), ..Default::default()
                }),
            })).await.unwrap().into_inner();
            assert_eq!(created.revision, "1");
            let other_actor: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ($1, 'accountant', 'SK') RETURNING id")
                .bind(format!("category_editor_{}", Uuid::new_v4().simple())).fetch_one(&fixture.db).await.unwrap();
            let archived = fixture.service.save_category(fixture.request(book::SaveCategoryRequest {
                profile_name: fixture.profile.clone(), category: Some(book::Category { retired: true, ..created.clone() }),
            })).await.unwrap().into_inner();
            assert_eq!(archived.revision, "2");
            assert!(archived.retired);

            let mut stale = fixture.request(book::SaveCategoryRequest {
                profile_name: fixture.profile.clone(), category: Some(book::Category { name: "Consulting renamed".into(), ..created }),
            });
            stale.extensions_mut().get_mut::<Claims>().unwrap().sub = other_actor;
            let refused = fixture.service.save_category(stale).await.unwrap_err();
            assert_eq!(
                refused.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
                common::grpc_error::ROW_STALE_REASON,
            );
            let workspace = fixture.service.get_workspace(fixture.request(book::WorkspaceRequest {
                profile_name: fixture.profile.clone(), period_id: String::new(),
            })).await.unwrap().into_inner();
            assert_eq!(workspace.categories.iter().find(|value| value.id == archived.id).unwrap(), &archived);
            let history: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM se_category_history WHERE category_id = $1")
                .bind(archived.id.parse::<i64>().unwrap()).fetch_one(&fixture.db).await.unwrap();
            assert_eq!(history, 2, "a rejected edit must not create category history");

            let mut current = fixture.request(book::SaveCategoryRequest {
                profile_name: fixture.profile.clone(), category: Some(book::Category { name: "Consulting renamed".into(), ..archived }),
            });
            current.extensions_mut().get_mut::<Claims>().unwrap().sub = other_actor;
            let renamed = fixture.service.save_category(current).await.unwrap().into_inner();
            assert_eq!(renamed.revision, "3");
            assert_eq!(renamed.name, "Consulting renamed");
            assert!(renamed.retired);
        }).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn linked_category_only_posting_can_be_reversed_midyear() {
        scenario(|fixture| assert_midyear_category_only_reversal(fixture, false)).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn zero_valued_book_line_does_not_force_year_end_reversal() {
        scenario(|fixture| assert_midyear_category_only_reversal(fixture, true)).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn refunds_are_corrected_at_closing_and_closed_statements_remain_unchanged() {
        use book::PostingKind as K;
        scenario(|fixture| async move {
            let t = fixture.categories().await;
            let prior = fixture.period("2025-01-01", "2025-12-31").await;
            let bank = fixture.account("EUR bank", "EUR", S::BankBalances).await;
            fixture
                .post(posting(
                    &prior,
                    "2025-06-01",
                    K::Ordinary,
                    vec![cash(&bank.id, "100"), category(&t.goods_sales, "100")],
                ))
                .await;
            let prior_closed = fixture.close(&fixture.preview(&prior).await).await.unwrap();
            assert!(prior_closed.r#final);
            assert_eq!(
                amount(&prior_closed.income_and_expenses, S::TotalIncome),
                "100.00"
            );
            assert_eq!(
                fixture
                    .service
                    .reopen_period(fixture.request(book::ReopenPeriodRequest {
                        profile_name: fixture.profile.clone(),
                        period_id: prior.id.clone(),
                        reason: "Correction".into(),
                        expected_fingerprint: prior_closed.fingerprint.clone(),
                        preview_token: String::new(),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                Code::FailedPrecondition
            );

            let current = fixture.period("2026-01-01", "2026-12-31").await;
            fixture
                .post(posting(
                    &current,
                    "2026-02-01",
                    K::Ordinary,
                    vec![cash(&bank.id, "-40"), category(&t.goods_sales, "-40")],
                ))
                .await;
            fixture
                .post(posting(
                    &current,
                    "2026-02-02",
                    K::Ordinary,
                    vec![cash(&bank.id, "20"), category(&t.services, "-20")],
                ))
                .await;
            let before = fixture.preview(&current).await;
            assert_eq!(amount(&before.income_and_expenses, S::GoodsSales), "-40.00");
            assert_eq!(amount(&before.income_and_expenses, S::Services), "-20.00");
            // Explicit accountant-selected closing reclassification for the no-income/no-expense case.
            fixture
                .post(posting(
                    &current,
                    "2026-12-31",
                    K::Closing,
                    vec![
                        category(&t.goods_sales, "40"),
                        category(&t.other_expense, "40"),
                        category(&t.services, "20"),
                        category(&t.other_income, "20"),
                    ],
                ))
                .await;
            assert_eq!(
                fixture.close(&before).await.unwrap_err().code(),
                Code::Aborted
            );
            let closed = fixture
                .close(&fixture.preview(&current).await)
                .await
                .unwrap();
            assert_eq!(amount(&closed.income_and_expenses, S::TotalIncome), "20.00");
            assert_eq!(amount(&closed.income_and_expenses, S::TotalExpense), "40.00");
            assert_eq!(
                amount(&closed.income_and_expenses, S::IncomeLessExpense),
                "-20.00"
            );
            assert_eq!(
                amount(&closed.assets_and_liabilities, S::BankBalances),
                "80.00"
            );
            assert_eq!(fixture.preview(&prior).await, prior_closed);
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn negative_categories_close_without_reclassification_and_preserve_signed_amounts() {
        use book::PostingKind as K;
        scenario(|fixture| async move {
            let t = fixture.categories().await;
            let period = fixture.period("2026-01-01", "2026-12-31").await;
            let bank = fixture.account("Bank", "EUR", S::BankBalances).await;
            fixture
                .post(posting(
                    &period,
                    "2026-01-02",
                    K::Ordinary,
                    vec![
                        cash(&bank.id, "1000"),
                        category(&t.products_and_services, "1000"),
                    ],
                ))
                .await;
            fixture
                .post(posting(
                    &period,
                    "2026-02-01",
                    K::Ordinary,
                    vec![cash(&bank.id, "-50"), category(&t.goods_sales, "-50")],
                ))
                .await;
            fixture
                .post(posting(
                    &period,
                    "2026-02-02",
                    K::Ordinary,
                    vec![cash(&bank.id, "20"), category(&t.services, "-20")],
                ))
                .await;
            let preview = fixture.preview(&period).await;
            assert_eq!(amount(&preview.income_and_expenses, S::GoodsSales), "-50.00");
            assert_eq!(amount(&preview.income_and_expenses, S::Services), "-20.00");
            assert_eq!(amount(&preview.income_and_expenses, S::TotalIncome), "950.00");
            assert_eq!(amount(&preview.income_and_expenses, S::TotalExpense), "-20.00");
            assert_eq!(
                amount(&preview.income_and_expenses, S::IncomeLessExpense),
                "970.00"
            );
            let closed = fixture.close(&preview).await.unwrap();
            assert!(closed.r#final);
            assert_eq!(
                closed.period.as_ref().unwrap().state,
                book::PeriodState::Closed as i32
            );
            assert_eq!(closed.income_and_expenses, preview.income_and_expenses);
            assert_eq!(
                amount(&closed.assets_and_liabilities, S::BankBalances),
                "970.00"
            );
            assert_eq!(fixture.preview(&period).await, closed);
            assert_eq!(fixture.close(&preview).await.unwrap(), closed);
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn currencies_transit_comparatives_and_next_year_preserve_separate_balances() {
        use book::PostingKind as K;
        scenario(|fixture| async move {
            let t = fixture.categories().await;
            let period = fixture.period("2026-01-01", "2026-12-31").await;
            let bank = fixture.account("EUR", "EUR", S::BankBalances).await;
            let usd = fixture.account("USD", "USD", S::BankBalances).await;
            let deposit = fixture
                .account("Term deposit", "EUR", S::FinancialAssets)
                .await;
            fixture
                .post(posting(
                    &period,
                    "2026-01-01",
                    K::Opening,
                    vec![cash(&bank.id, "1000"), cash(&deposit.id, "500")],
                ))
                .await;
            fixture
                .post(book::Posting {
                    exchange_rate_evidence: "Opening valuation document".into(),
                    ..posting(
                        &period,
                        "2026-01-01",
                        K::Opening,
                        vec![book::PostingLine {
                            amount: money("100", "USD"),
                            ..cash(&usd.id, "90")
                        }],
                    )
                })
                .await;
            fixture
                .post(posting(
                    &period,
                    "2026-01-01",
                    K::Opening,
                    vec![transit("PRIOR-TRANSFER", "25")],
                ))
                .await;
            let comparison = fixture
                .service
                .save_comparatives(fixture.request(book::SaveComparativesRequest {
                    profile_name: fixture.profile.clone(),
                    comparatives: Some(book::Comparatives {
                        period_id: period.id.clone(),
                        previous_starts_on: "2025-01-01".into(),
                        previous_ends_on: "2025-12-31".into(),
                        source_reference: "Previous signed statement".into(),
                        balances: vec![book::StatementLine {
                            line_id: fixture.line(S::BankBalances),
                            amount_accounting: eur("777"),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                }))
                .await
                .unwrap()
                .into_inner();
            let imported = fixture.preview(&period).await;
            assert_eq!(
                amount(&imported.assets_and_liabilities, S::BankBalances),
                "1090.00"
            );
            assert_eq!(
                imported
                    .assets_and_liabilities
                    .iter()
                    .find(|line| line.line_id == fixture.line(S::BankBalances))
                    .unwrap()
                    .previous_amount_accounting
                    .as_ref()
                    .unwrap()
                    .amount,
                "777.00"
            );
            let omit = book::SaveComparativesRequest {
                profile_name: fixture.profile.clone(),
                comparatives: Some(book::Comparatives {
                    period_id: period.id.clone(),
                    revision: comparison.revision.clone(),
                    omitted: true,
                    source_reference: "Imported into wrong profile".into(),
                    ..Default::default()
                }),
            };
            fixture
                .service
                .save_comparatives(fixture.request(omit.clone()))
                .await
                .unwrap();
            assert_eq!(
                fixture
                    .service
                    .save_comparatives(fixture.request(omit))
                    .await
                    .unwrap_err()
                    .code(),
                Code::Aborted
            );
            assert!(
                fixture
                    .preview(&period)
                    .await
                    .assets_and_liabilities
                    .iter()
                    .all(|line| line.previous_amount_accounting.is_none())
            );
            fixture
                .post(posting(
                    &period,
                    "2026-02-01",
                    K::Ordinary,
                    vec![cash(&bank.id, "25"), transit("PRIOR-TRANSFER", "-25")],
                ))
                .await;
            fixture
                .post(posting(
                    &period,
                    "2026-12-31",
                    K::Ordinary,
                    vec![cash(&bank.id, "-100"), transit("YEAR-END", "100")],
                ))
                .await;
            assert_eq!(
                fixture
                    .close(&fixture.preview(&period).await)
                    .await
                    .unwrap_err()
                    .code(),
                Code::FailedPrecondition
            );
            let rule = book::RevaluationRule {
                cash_account_id: usd.id.clone(),
                mode: book::RevaluationMode::Manual as i32,
                gain_category_id: t.other_income.clone(),
                loss_category_id: t.other_expense.clone(),
                ..Default::default()
            };
            fixture
                .service
                .save_revaluation_rule(fixture.request(book::SaveRevaluationRuleRequest {
                    profile_name: fixture.profile.clone(),
                    rule: Some(rule),
                }))
                .await
                .unwrap();
            let valuation = fixture
                .service
                .revalue(fixture.request(book::RevalueRequest {
                    profile_name: fixture.profile.clone(),
                    request_key: Uuid::new_v4().to_string(),
                    period_id: period.id.clone(),
                    target: book::LineTarget::CashAccount as i32,
                    item_id: usd.id.clone(),
                    exchange_rate: "1".into(),
                    exchange_rate_evidence: "Closing rate evidence".into(),
                    document_number: "FX-2026".into(),
                    description: "Closing-rate valuation".into(),
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(valuation.lines.len(), 2);
            let closed = fixture
                .close(&fixture.preview(&period).await)
                .await
                .unwrap();
            assert_eq!(
                amount(&closed.assets_and_liabilities, S::BankBalances),
                "1025.00"
            );
            assert_eq!(
                amount(&closed.assets_and_liabilities, S::FinancialAssets),
                "500.00"
            );
            assert_eq!(
                amount(&closed.assets_and_liabilities, S::TransfersInTransit),
                "100.00"
            );
            assert_eq!(
                amount(&closed.assets_and_liabilities, S::TotalAssets),
                "1625.00"
            );
            assert_eq!(amount(&closed.income_and_expenses, S::TotalIncome), "10.00");
            let workspace = fixture.workspace(&period).await;
            let foreign = workspace
                .cash_accounts
                .iter()
                .find(|account| account.id == usd.id)
                .unwrap();
            assert_eq!(shown(&foreign.balance), "100.00");
            assert_eq!(shown(&foreign.balance_accounting), "100.00");
            let next = fixture.period("2027-01-01", "2027-12-31").await;
            fixture
                .post(posting(
                    &next,
                    "2027-01-02",
                    K::Ordinary,
                    vec![cash(&deposit.id, "100"), transit("YEAR-END", "-100")],
                ))
                .await;
            // A fee charged on the transfer leaves the transit only through its classification.
            let corrected = fixture
                .post(posting(
                    &next,
                    "2027-02-01",
                    K::Ordinary,
                    vec![transit("YEAR-END", "-5"), category(&t.services, "5")],
                ))
                .await;
            let after = fixture.preview(&next).await;
            assert_eq!(shown(&after.transfers_in_transit_accounting), "-5.00");
            assert_eq!(amount(&after.income_and_expenses, S::TotalIncome), "0.00");
            assert_eq!(amount(&after.income_and_expenses, S::TotalExpense), "5.00");
            assert_eq!(
                amount(&after.assets_and_liabilities, S::BankBalances),
                "1025.00"
            );
            fixture
                .service
                .reverse(fixture.request(book::ReverseRequest {
                    profile_name: fixture.profile.clone(),
                    posting_id: corrected.id,
                    booked_on: "2027-02-02".into(),
                    document_number: "CORRECTION-REVERSAL".into(),
                    reason: "The fee was charged in error".into(),
                    request_key: Uuid::new_v4().to_string(),
                }))
                .await
                .unwrap();
            assert_eq!(
                shown(&fixture.preview(&next).await.transfers_in_transit_accounting),
                "0.00"
            );
            assert_eq!(fixture.preview(&period).await, closed);
        })
        .await;
    }
    #[tokio::test]
    #[serial_test::serial]
    async fn company_tables_inventory_and_document_modules_preserve_accounting_evidence() {
        use book::WorkflowField as F;
        use common::proto::kompress::tables_data::{GetTableDataCountRequest, PostTableDataRequest};
        scenario(|fixture| async move {
            let period = fixture.period("2026-01-01", "2026-12-31").await;
            let bank = fixture.account("Receipts", "EUR", S::BankBalances).await;
            post_table_definition(&fixture.db, PostTableDefinitionRequest {
                profile_name: fixture.profile.clone(), table_name: "company_receipts".into(),
                columns: [("Receipt number", "text"), ("Gross amount", "text"), ("Post", "boolean")]
                    .into_iter().map(|(name, field_type)| ColumnDefinition {
                        name: name.into(), field_type: field_type.into(), ..Default::default()
                    }).collect(),
                row_display_columns: vec!["Receipt number".into()], ..Default::default()
            }).await.unwrap();
            let table_id: i64 = sqlx::query_scalar("SELECT t.id FROM table_definitions t JOIN schemas s ON s.id = t.schema_id WHERE s.name = $1 AND t.table_name = 'company_receipts'")
                .bind(&fixture.profile).fetch_one(&fixture.db).await.unwrap();
            let columns: Vec<(String, i64)> = sqlx::query_as("SELECT display_name, id FROM table_definition_columns WHERE table_definition_id = $1")
                .bind(table_id).fetch_all(&fixture.db).await.unwrap();
            let column = |name: &str| columns.iter().find(|(label, _)| label == name).unwrap().1.to_string();
            let constant = |value: &str| Some(book::WorkflowValue { constant: value.into(), ..Default::default() });
            let mut fields: Vec<_> = [
                (F::Period, period.id.as_str()), (F::Date, "2026-06-01"), (F::Description, "Company service receipt"),
            ].into_iter().map(|(field, value)| book::WorkflowMapping { field: field as i32, value: constant(value) }).collect();
            fields.push(book::WorkflowMapping { field: F::Kind as i32, value: constant(&(book::PostingKind::Ordinary as i32).to_string()) });
            fields.push(book::WorkflowMapping { field: F::Document as i32, value: Some(book::WorkflowValue { column_id: column("Receipt number"), ..Default::default() }) });
            let gross = || Some(book::WorkflowValue { column_id: column("Gross amount"), ..Default::default() });
            let sales = fixture.category("Products and services", book::CategoryKind::Income, S::ProductsAndServices).await;
            fixture.configure_workflow(book::TableWorkflow {
                    table_id: table_id.to_string(), enabled: true, operation: book::WorkflowOperation::Post as i32,
                    posting_column_id: column("Post"), fields,
                    lines: vec![
                        book::WorkflowLine { target: book::LineTarget::CashAccount as i32, item: constant(&bank.id), amount_accounting: gross(), ..Default::default() },
                        book::WorkflowLine { target: book::LineTarget::Category as i32, category_id: sales.clone(), amount_accounting: gross(), ..Default::default() },
                    ], ..Default::default()
            }).await;
            let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
            let text = |value: &str| common::proto::kompress::common::CellValue { kind: Some(common::proto::kompress::common::cell_value::Kind::Text(value.into())) };
            let receipt = |number: &str, amount: &str| PostTableDataRequest {
                profile_name: fixture.profile.clone(), table_name: "company_receipts".into(),
                data: common::cell_input::value_writes([
                    ("Receipt number".into(), text(number)), ("Gross amount".into(), text(amount)),
                    ("Post".into(), common::proto::kompress::common::CellValue { kind: Some(common::proto::kompress::common::cell_value::Kind::Boolean(true)) }),
                ]),
            };
            let request_key = Uuid::new_v4();
            let inserted = server::tables_data::post_table_data_idempotent_for_timezone(
                &fixture.db, receipt("RECEIPT-001", "123"), fixture.actor, request_key, &indexer, "Europe/Bratislava", Some("SK"),
            ).await.unwrap();
            let replay = server::tables_data::post_table_data_idempotent_for_timezone(
                &fixture.db, receipt("RECEIPT-001", "123"), fixture.actor, request_key, &indexer, "Europe/Bratislava", Some("SK"),
            ).await.unwrap();
            assert_eq!(inserted.inserted_id, replay.inserted_id);
            assert!(server::tables_data::post_table_data_idempotent_for_timezone(
                &fixture.db, receipt("INVALID-RECEIPT", "not a number"), fixture.actor, Uuid::new_v4(), &indexer, "Europe/Bratislava", Some("SK"),
            ).await.is_err());
            assert_eq!(server::tables_data::get_table_data_count(&fixture.db, GetTableDataCountRequest {
                profile_name: fixture.profile.clone(), table_name: "company_receipts".into(),
            }).await.unwrap().count, 1);
            let workspace = fixture.workspace(&period).await;
            assert_eq!(workspace.postings.len(), 1);
            let posted = &workspace.postings[0];
            assert_eq!(posted.document_number, "RECEIPT-001");
            assert!(posted.lines.iter().any(|line| line.item_id == bank.id && shown(&line.amount_accounting) == "123.00"));
            let source = posted.source.as_ref().unwrap();
            assert_eq!(source.table_id, table_id.to_string());
            assert_eq!(source.record_id, inserted.inserted_id.to_string());
            assert!(!source.revision.is_empty());

            let stock = fixture.service.save_register_item(fixture.request(book::SaveRegisterItemRequest {
                profile_name: fixture.profile.clone(), item: Some(book::RegisterItem {
                    class_id: fixture.book_class("Goods", book::ClassBook::Register, S::InventoryGoods).await,
                    name: "Stock counted by accountant".into(),
                    reference: "STOCK-001".into(), quantity_unit: "pieces".into(), ..Default::default()
                }),
            })).await.unwrap().into_inner();
            for (date, kind, quantity, value, document, reason) in [
                ("2026-01-01", book::PostingKind::Opening, "10", "50", "OPENING-INVENTORY", "Opening inventory list"),
                ("2026-12-30", book::PostingKind::Ordinary, "-2", "-10", "COUNT-001", "Physical count found eight pieces"),
                ("2026-12-31", book::PostingKind::Ordinary, "1", "5", "COUNT-002", "Correction of COUNT-001: one additional piece found"),
            ] {
                fixture.post(book::Posting { document_number: document.into(), description: reason.into(), ..posting(&period, date, kind, vec![book::PostingLine {
                    target: book::LineTarget::RegisterItem as i32, item_id: stock.id.clone(), amount_accounting: eur(value), quantity: quantity.into(), ..Default::default()
                }]) }).await;
            }
            let inventory = fixture.workspace(&period).await;
            assert_eq!(inventory.register_items[0].quantity, "9");
            assert_eq!(shown(&inventory.register_items[0].value_accounting), "45.00");
            assert_eq!(inventory.postings.len(), 4);
            assert!(inventory.postings.iter().any(|posting| posting.document_number == "COUNT-001" && posting.lines[0].quantity == "-2"));
            assert_eq!(fixture.close(&fixture.preview(&period).await).await.unwrap_err().code(), Code::FailedPrecondition);
            let count = |counted_quantity: &str, counted_value_accounting: &str| book::SaveInventoryCountRequest {
                profile_name: fixture.profile.clone(), request_key: Uuid::new_v4().to_string(), count: Some(book::InventoryCount {
                    period_id: period.id.clone(), counted_on: "2026-12-31".into(), document_number: "INV-2026".into(), responsible: "Store keeper".into(),
                    lines: vec![book::InventoryCountLine { item_id: stock.id.clone(), counted_quantity: counted_quantity.into(),
                        counted_value_accounting: eur(counted_value_accounting), ..Default::default() }],
                    ..Default::default()
                }),
            };
            let recorded = fixture.service.save_inventory_count(fixture.request(count("8", "40"))).await.unwrap().into_inner();
            assert_eq!((recorded.lines[0].book_quantity.as_str(), shown(&recorded.lines[0].book_value_accounting)), ("9", "45.00"));
            let checklist = fixture.service.get_closing_checklist(fixture.request(book::StatementsRequest {
                profile_name: fixture.profile.clone(), period_id: period.id.clone(),
            })).await.unwrap().into_inner();
            let agrees = checklist.checks.iter().find(|check| check.kind == book::ClosingCheckKind::InventoryAgrees as i32).unwrap();
            assert!(!agrees.passed && agrees.blocking);
            assert_eq!(fixture.close(&fixture.preview(&period).await).await.unwrap_err().code(), Code::FailedPrecondition);
            fixture.service.save_inventory_count(fixture.request(count("9", "45"))).await.unwrap();
            let summary = fixture.service.get_book_summary(fixture.request(book::StatementsRequest {
                profile_name: fixture.profile.clone(), period_id: period.id.clone(),
            })).await.unwrap().into_inner();
            // Every book numbers its items on its own, a bank account can have the same number.
            let stock_line = summary.lines.iter()
                .find(|line| line.book == book::BookKind::Register as i32 && line.item_id == stock.id).unwrap();
            assert_eq!((shown(&stock_line.opening_accounting), shown(&stock_line.increases_accounting), shown(&stock_line.decreases_accounting), shown(&stock_line.closing_accounting)), ("50.00", "5.00", "10.00", "45.00"));
            assert_eq!((stock_line.opening_quantity.as_str(), stock_line.closing_quantity.as_str()), ("10", "9"));
            let closed = fixture.close(&fixture.preview(&period).await).await.unwrap();
            assert_eq!(amount(&closed.income_and_expenses, S::TotalIncome), "123.00");
            assert_eq!(amount(&closed.assets_and_liabilities, S::InventoryGoods), "45.00");
            assert_eq!(amount(&closed.assets_and_liabilities, S::TotalAssets), "168.00");

            let template_name = format!("statement_{}", Uuid::new_v4().simple());
            let template = register_document_template_revision(&fixture.db, DocumentTemplateRevisionInput {
                pdf_layout: None,
                template_name: template_name.clone(), input_table_name: "statement_evidence".into(), format: DocumentFormat::PlainText,
                source_code: "Income EUR {{statement.income}}; inventory EUR {{statement.inventory}}; assets EUR {{statement.assets}}".into(),
                renderer_version: common::text_template::VERSION.into(), created_by: Some(fixture.actor),
            }).await.unwrap();
            apply_invoice_template_table(&fixture.db, ApplyInvoiceTemplateTableRequest {
                issue_closure: None,
                clear_issue_closure: false,
                profile_name: fixture.profile.clone(), template_name: template_name.clone(), template_revision_id: template.id,
                existing_tables: None, detach: false,
                tables: vec![InvoiceTemplateTableDefinition { collection_path: String::new(), definition: Some(PostTableDefinitionRequest {
                    profile_name: fixture.profile.clone(), table_name: "statement_evidence".into(),
                    columns: ["income", "inventory", "assets"].into_iter().map(|name| ColumnDefinition {
                        name: name.into(), field_type: "text".into(), ..Default::default()
                    }).collect(), row_display_columns: vec!["income".into()], ..Default::default()
                }) }],
                field_bindings: ["income", "inventory", "assets"].into_iter().map(|name| regular_binding(&format!("statement.{name}"), "", name)).collect(),
            }).await.unwrap();
            let values = [
                ("income", amount(&closed.income_and_expenses, S::TotalIncome)),
                ("inventory", amount(&closed.assets_and_liabilities, S::InventoryGoods)),
                ("assets", amount(&closed.assets_and_liabilities, S::TotalAssets)),
            ];
            let statement_row = server::tables_data::post_table_data(&fixture.db, PostTableDataRequest {
                profile_name: fixture.profile.clone(), table_name: "statement_evidence".into(),
                data: values.iter().map(|(name, value)| ((*name).into(), text(value).into())).collect(),
            }, &indexer).await.unwrap();
            let draft = automatic_document(&fixture.db, &fixture.profile, &template_name, statement_row.inserted_id).await;
            let issued_at = issue_document(&fixture.db, DocumentRevisionInput {
                profile_name: fixture.profile.clone(), document_run_id: draft.document_run_id, expected_revision: 1,
            }).await.unwrap();
            let output = server::documents::get_document_output(&fixture.db, &fixture.profile, draft.document_run_id, 1).await.unwrap();
            assert_eq!(output.content, b"Income EUR 123.00; inventory EUR 45.00; assets EUR 168.00");
            let frozen = get_latest_snapshot_for_run(&fixture.db, &fixture.profile, draft.document_run_id).await.unwrap().unwrap();
            assert_eq!(frozen.state, DocumentState::Issued);
            assert_eq!(frozen.issued_at, Some(issued_at));
            assert_eq!(frozen.template_revision_id, template.id);
        }).await;
    }
    /// The profile blueprint section and full JSON of a profile's export.
    async fn exported_setup(db: &DatabaseContext, profile: &str) -> (String, serde_json::Value) {
        let exported = server::table_definition::export_profile_blueprint(
            db,
            td::ExportProfileBlueprintRequest {
                profile_name: profile.into(),
                table_names: vec![],
            },
        )
        .await
        .unwrap();
        let contract: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
        (
            exported.blueprint_json,
            contract["profile"]["single_entry_accounting"].clone(),
        )
    }

    async fn plan_import(
        db: &DatabaseContext,
        target: &str,
        blueprint: String,
    ) -> td::PlanProfileBlueprintImportResponse {
        server::table_definition::plan_profile_blueprint_import(
            db,
            td::PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
                target_profile_name: target.into(),
                blueprint_json: blueprint,
            },
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn blueprint_carries_the_setup_into_another_profile() {
        scenario(|fixture| async move {
            fixture.categories().await;
            fixture.service.save_category(fixture.request(book::SaveCategoryRequest {
                profile_name: fixture.profile.clone(), category: Some(book::Category {
                    name: "Loan received".into(), kind: book::CategoryKind::Income as i32, ..Default::default()
                }),
            })).await.unwrap();
            let customers = fixture.book_class("Customers", book::ClassBook::Receivable, S::Receivables).await;
            fixture.book_class("Suppliers", book::ClassBook::Payable, S::Payables).await;
            fixture.service.save_revaluation_rule(fixture.request(book::SaveRevaluationRuleRequest {
                profile_name: fixture.profile.clone(), rule: Some(book::RevaluationRule {
                    class_id: customers, mode: book::RevaluationMode::Manual as i32, ..Default::default()
                }),
            })).await.unwrap();
            fixture.account("Main bank", "EUR", S::BankBalances).await;

            let (blueprint, setup) = exported_setup(&fixture.db, &fixture.profile).await;
            assert_eq!(setup["version"], json!(2));
            assert_eq!(setup["accounting_currency"], json!("EUR"));
            assert_eq!(setup["lines"].as_array().unwrap().len(), 33);
            assert_eq!(setup["settings"], json!({ "allow_reopening": false, "transit_row": 13 }));
            assert!(setup["categories"].as_array().unwrap().contains(&json!({ "name": "Loan received", "kind": "income", "line_row": null })));
            assert_eq!(setup["revaluation_rules"], json!([
                { "class": "Customers", "mode": "manual", "reason": "", "rate_policy": null, "rate_source": "" }
            ]));

            let imported = unique_profile_name();
            let plan = plan_import(&fixture.db, &imported, blueprint.clone()).await;
            assert!(plan.can_import, "{:?}", plan.actions);
            server::table_definition::import_profile_blueprint(&fixture.db, td::ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
                target_profile_name: imported.clone(), blueprint_json: blueprint.clone(), expected_plan_sha256: plan.plan_sha256,
            }, fixture.actor).await.unwrap();
            assert_eq!(exported_setup(&fixture.db, &imported).await.1, setup);
            let currency: Option<String> = sqlx::query_scalar("SELECT accounting_currency FROM schemas WHERE name = $1")
                .bind(&imported).fetch_one(&fixture.db).await.unwrap();
            assert_eq!(currency.as_deref(), Some("EUR"), "the setup brings the currency its books are kept in");
            let accounts: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM se_cash_accounts account JOIN schemas profile ON profile.id = account.schema_id WHERE profile.name = $1",
            ).bind(&imported).fetch_one(&fixture.db).await.unwrap();
            assert_eq!(accounts, 0, "cash accounts are the entity's own and are not copied");

            let again = plan_import(&fixture.db, &imported, blueprint.clone()).await;
            assert!(again.actions.iter().any(|action| action.action == "reuse" && action.resource.ends_with("single-entry-setup")), "{:?}", again.actions);
            let mut changed: serde_json::Value = serde_json::from_str(&blueprint).unwrap();
            changed["profile"]["single_entry_accounting"]["settings"]["allow_reopening"] = json!(true);
            let conflict = plan_import(&fixture.db, &imported, changed.to_string()).await;
            assert!(!conflict.can_import);
            assert!(conflict.actions.iter().any(|action| action.action == "conflict" && action.resource.ends_with("single-entry-setup")), "{:?}", conflict.actions);

            let koruna = unique_profile_name();
            post_table_definition(&fixture.db, PostTableDefinitionRequest {
                profile_name: koruna.clone(), table_name: "evidence".into(),
                columns: vec![ColumnDefinition { name: "Document".into(), field_type: "text".into(), ..Default::default() }],
                row_display_columns: vec!["Document".into()], ..Default::default()
            }).await.unwrap();
            sqlx::query("UPDATE schemas SET accounting_currency = 'CZK' WHERE name = $1").bind(&koruna).execute(&fixture.db).await.unwrap();
            let other = plan_import(&fixture.db, &koruna, blueprint).await;
            assert!(!other.can_import);
            assert!(other.actions.iter().any(|action| action.action == "conflict" && action.resource.ends_with("accounting_currency")), "{:?}", other.actions);
        }).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn books_follow_the_profile_accounting_currency() {
        use book::PostingKind as K;
        scenario_in("CZK", |fixture| async move {
            let t = fixture.categories().await;
            let period = fixture.period("2026-01-01", "2026-12-31").await;
            let bank = fixture.account("Koruna bank", "CZK", S::BankBalances).await;
            let euro = fixture.account("Euro bank", "EUR", S::BankBalances).await;
            fixture
                .post(posting(
                    &period,
                    "2026-02-01",
                    K::Ordinary,
                    vec![
                        koruna(cash(&bank.id, "1000.50")),
                        koruna(category(&t.products_and_services, "1000.50")),
                    ],
                ))
                .await;
            fixture
                .post(book::Posting {
                    exchange_rate_evidence: "Bank statement rate".into(),
                    ..posting(
                        &period,
                        "2026-02-02",
                        K::Ordinary,
                        vec![
                            book::PostingLine {
                                amount: eur("100"),
                                ..koruna(cash(&euro.id, "2512.30"))
                            },
                            koruna(category(&t.products_and_services, "2512.30")),
                        ],
                    )
                })
                .await;
            let missing = fixture
                .service
                .post(fixture.request(book::PostRequest {
                    profile_name: fixture.profile.clone(),
                    request_key: Uuid::new_v4().to_string(),
                    posting: Some(posting(
                        &period,
                        "2026-02-03",
                        K::Ordinary,
                        vec![koruna(cash(&euro.id, "25")), koruna(category(&t.services, "-25"))],
                    )),
                }))
                .await
                .unwrap_err();
            assert_eq!(
                missing.code(),
                Code::InvalidArgument,
                "a euro line needs its euro amount in a koruna profile"
            );

            let workspace = fixture.workspace(&period).await;
            assert_eq!(workspace.accounting_currency, "CZK");
            let euro = workspace
                .cash_accounts
                .iter()
                .find(|account| account.id == euro.id)
                .unwrap();
            assert_eq!(
                (shown(&euro.balance), shown(&euro.balance_accounting)),
                ("100.00", "2512.30")
            );
            let statements = fixture.preview(&period).await;
            assert_eq!(statements.accounting_currency, "CZK");
            assert_eq!(shown(&statements.bank_balance_accounting), "3512.80");
            assert_eq!(
                amount(&statements.assets_and_liabilities, S::BankBalances),
                "3512.80"
            );
            assert_eq!(
                amount(&statements.income_and_expenses, S::TotalIncome),
                "3512.80"
            );
            let summary = fixture
                .service
                .get_book_summary(fixture.request(book::StatementsRequest {
                    profile_name: fixture.profile.clone(),
                    period_id: period.id.clone(),
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(summary.accounting_currency, "CZK");

            let unset = unique_profile_name();
            post_table_definition(
                &fixture.db,
                PostTableDefinitionRequest {
                    profile_name: unset.clone(),
                    table_name: "evidence".into(),
                    columns: vec![ColumnDefinition {
                        name: "Document".into(),
                        field_type: "text".into(),
                        ..Default::default()
                    }],
                    row_display_columns: vec!["Document".into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let refused =
                server::table_definition::grpc::TableDefinitionService::new(fixture.db.clone())
                    .set_module_configuration(test_support::superadmin_request(
                        td::SetModuleConfigurationRequest {
                            scope: Some(td::ModuleScope {
                                target: Some(td::module_scope::Target::ProfileName(unset)),
                            }),
                            enabled_modules: vec!["single_entry_accounting".into()],
                            accounting_currency: String::new(),
                            data_access_updates: vec![],
                        },
                    ))
                    .await
                    .unwrap_err();
            assert_eq!(
                refused.code(),
                Code::FailedPrecondition,
                "single-entry books need an accounting currency"
            );
        })
        .await;
    }
}

#[tokio::test]
async fn profile_scoped_drafts_issue_and_archive_only_on_request() {
    use common::proto::kompress::tables_data::PostTableDataRequest;

    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    test_support::enable_profile_modules(
        &pool,
        &profile_name,
        &["documents", "legal_archive"],
    )
    .await;
    let template_name = format!("invoice_{}", uuid::Uuid::new_v4().simple());
    let input = DocumentTemplateRevisionInput {
        pdf_layout: None,
        template_name: template_name.clone(),
        input_table_name: "sales_invoice".into(),
        format: DocumentFormat::PlainText,
        source_code: "Invoice {{invoice.number}}".into(),
        renderer_version: common::text_template::VERSION.into(),
        created_by: None,
    };
    let template = register_document_template_revision(&pool, input.clone())
        .await
        .unwrap();
    let reused = register_document_template_revision(&pool, input.clone())
        .await
        .unwrap();
    assert_eq!(reused.id, template.id);
    let changed = register_document_template_revision(
        &pool,
        DocumentTemplateRevisionInput {
            source_code: "Invoice no. {{invoice.number}}".into(),
            ..input
        },
    )
    .await
    .unwrap();
    assert_eq!((template.template_version, changed.template_version), (None, None));
    let applied = apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            issue_closure: None,
            clear_issue_closure: false,
            profile_name: profile_name.clone(),
            template_name: template_name.clone(),
            template_revision_id: template.id,
            existing_tables: None, detach: false,
            tables: vec![InvoiceTemplateTableDefinition {
                collection_path: String::new(),
                definition: Some(PostTableDefinitionRequest {
                    profile_name: profile_name.clone(),
                    table_name: "sales_invoice".into(),
                    columns: vec![ColumnDefinition {
                        name: "number".into(),
                        field_type: "text".into(),
                        ..Default::default()
                    }],
                    row_display_columns: vec!["number".into()],
                    ..Default::default()
                }),
            }],
            field_bindings: vec![regular_binding("invoice.number", "", "number")],
        },
    )
    .await
    .unwrap();
    assert_eq!(applied.template_revision_id, template.id);
    let table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = $1 AND definition.table_name = 'sales_invoice'",
    ).bind(&profile_name).fetch_one(&pool).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let inserted = server::tables_data::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "sales_invoice".into(),
            data: common::cell_input::value_writes([(
                "number".into(),
                common::proto::kompress::common::CellValue {
                    kind: Some(common::proto::kompress::common::cell_value::Kind::Text("INV-001".into())),
                },
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let drafts = server::documents::list_documents(
        &pool,
        &profile_name,
        Some(&template_name),
        None,
        None,
        None,
        10,
    )
    .await
    .unwrap();
    assert_eq!(drafts.len(), 1);
    let draft = drafts.into_iter().next().unwrap();
    assert_eq!(draft.template_revision_id, template.id);
    assert_eq!(draft.data["invoice"]["number"], "INV-001");
    assert_eq!(draft.source_records.len(), 1);
    assert_eq!(draft.source_records[0].table_def_id, table_id);
    assert_eq!(draft.source_records[0].record_id, inserted.inserted_id);
    assert_eq!(draft.state, DocumentState::Draft);
    let archived: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM legal_archive")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(archived, 0);
    edit_source(&pool, &draft.source_records[0], "number", "INV-002").await;
    let revised = automatic_document(&pool, &profile_name, &template_name, inserted.inserted_id).await;
    assert_eq!(revised.revision, 2);
    let old = get_snapshot_revision_for_run(&pool, &profile_name, draft.document_run_id, Some(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.data["invoice"]["number"], "INV-001");
    assert_eq!(old.template_revision_id, template.id);
    let issue = DocumentRevisionInput {
        profile_name: profile_name.clone(),
        document_run_id: draft.document_run_id,
        expected_revision: 1,
    };
    assert!(issue_document(&pool, issue.clone()).await.is_err());
    let issue = DocumentRevisionInput {
        expected_revision: 2,
        ..issue
    };
    issue_document(&pool, issue.clone()).await.unwrap();
    assert!(issue_document(&pool, issue).await.is_err());
    let issued = get_latest_snapshot_for_run(&pool, &profile_name, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!((issued.document_version, issued.draft_revision), (1, 2));
    assert_eq!(issued.state, DocumentState::Issued);
    let earlier = get_snapshot_revision_for_run(&pool, &profile_name, draft.document_run_id, Some(1)).await.unwrap().unwrap();
    assert_eq!(earlier.state, DocumentState::Draft);
    let archived: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM legal_archive")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(archived, 0);
    let db = server::db::DatabaseContext::uncached(pool.pool().clone());
    let archive = |profile: &str| common::proto::kompress::legal_archive::StoreDocumentRequest {
        profile_name: profile.into(),
        document_id: draft.document_run_id,
        document_revision: 2,
        ..Default::default()
    };
    let entry =
        server::modules::legal_archive::service::store_document(&db, archive(&profile_name), None)
            .await
            .unwrap();
    let unchanged = refresh_document_draft(&pool, DocumentRevisionInput {
        profile_name: profile_name.clone(),
        document_run_id: draft.document_run_id,
        expected_revision: 2,
    }, Some(template.id), None).await.unwrap();
    assert_eq!(unchanged.state, DocumentState::Issued);
    assert_eq!(unchanged.revision, 2);
    let archive_id = entry.id;
    assert_eq!(entry.content, b"Invoice INV-002");
    assert_eq!(entry.media_type, "text/plain");
    assert_eq!(entry.search_text, "Invoice INV-002");
    assert_eq!(entry.source.unwrap().table_name, "sales_invoice");
    let metadata: serde_json::Value = serde_json::from_str(&entry.metadata_json).unwrap();
    assert_eq!(metadata["template_version_id"], template.id);
    assert_eq!(metadata["template_version"], 1);
    assert_eq!(metadata["data"]["invoice"]["number"], "INV-002");
    assert_eq!(metadata["version_number"], 1);
    assert_eq!(metadata["draft_version"], 2);
    assert!(
        sqlx::query("UPDATE legal_archive SET content = $1 WHERE id = $2")
            .bind(b"changed".as_slice())
            .bind(archive_id)
            .execute(&pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("DELETE FROM legal_archive WHERE id = $1")
            .bind(archive_id)
            .execute(&pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE doc_versions SET source_code = 'changed' WHERE id = $1")
            .bind(template.id)
            .execute(&pool)
            .await
            .is_err()
    );

    let other_profile = unique_profile_name();
    test_support::enable_profile_modules(
        &pool,
        &other_profile,
        &["documents", "legal_archive"],
    )
    .await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: other_profile.clone(),
            table_name: "notes".into(),
            columns: vec![ColumnDefinition {
                name: "text".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["text".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        get_latest_snapshot_for_run(&pool, &other_profile, draft.document_run_id)
            .await
            .unwrap()
            .is_none()
    );
    let error = server::modules::legal_archive::service::get_entry(&db, &other_profile, archive_id)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(
        server::modules::legal_archive::service::store_document(&db, archive(&other_profile), None)
            .await
            .is_err()
    );
    use common::proto::kompress::tables_data::{GetTableDataCountRequest, GetTableDataRequest};
    let metadata = server::tables_data::get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "legal_archive".into(),
            id: archive_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(metadata.data["kind"], "document");
    for hidden in ["content", "metadata", "schema_id"] {
        assert!(!metadata.data.contains_key(hidden));
    }
    assert!(
        server::tables_data::get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: other_profile.clone(),
                table_name: "legal_archive".into(),
                id: archive_id,
            }
        )
        .await
        .is_err()
    );
    for (profile, table, expected) in [
        (&profile_name, "doc_runs", 1),
        (&profile_name, "doc_snapshots", 2),
        (&profile_name, "legal_archive", 1),
        (&other_profile, "legal_archive", 0),
    ] {
        assert_eq!(
            server::tables_data::get_table_data_count(
                &pool,
                GetTableDataCountRequest {
                    profile_name: profile.clone(),
                    table_name: table.into(),
                }
            )
            .await
            .unwrap()
            .count,
            expected
        );
    }
    let indexed: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM search_index_outbox WHERE profile_name = $1 AND table_name IN ('doc_runs', 'doc_snapshots', 'legal_archive')")
        .bind(&profile_name).fetch_one(&pool).await.unwrap();
    assert_eq!(indexed, 4);
    let typst = register_document_template_revision(
        &pool,
        template_input("#let invoice = 1", "typst 0.13.1"),
    )
    .await
    .unwrap();
    assert_eq!(typst.format, DocumentFormat::Typst);
    assert!(
        apply_invoice_template_table(
            &pool,
            ApplyInvoiceTemplateTableRequest {
                issue_closure: None,
                clear_issue_closure: false,
                profile_name,
                template_name: typst.template_name,
                template_revision_id: typst.id,
                existing_tables: None, detach: false,
                tables: vec![],
                field_bindings: vec![],
            }
        )
        .await
        .is_err()
    );
}

#[tokio::test]
#[serial_test::serial]
async fn document_reads_show_archive_entry_only_to_legal_archive_readers() {
    use common::proto::kompress::document_data::document_data_service_server::DocumentDataService;
    use common::proto::kompress::document_data::{
        DocumentRevisionRef, GetDocumentRequest, GetDocumentsRequest,
    };
    use common::proto::kompress::tables_data::PostTableDataRequest;
    use server::auth::{jwt::Claims, middleware::AuthenticatedUser, rbac};
    use server::documents::grpc::DocumentDataServiceImpl;

    fn as_role<T>(role: &str, message: T) -> tonic::Request<T> {
        let id = uuid::Uuid::new_v4();
        let mut request = tonic::Request::new(message);
        request.extensions_mut().insert(Claims {
            sub: id,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        request.extensions_mut().insert(AuthenticatedUser {
            id,
            role: role.into(),
        });
        request
    }

    /// Archive status as seen by `role` through GetDocument, GetDocumentRevision
    /// and GetDocuments, in that order.
    async fn statuses(
        service: &DocumentDataServiceImpl,
        role: &str,
        profile_name: &str,
        document_id: i64,
    ) -> Vec<(Option<i64>, String)> {
        let latest = service
            .get_document(as_role(
                role,
                GetDocumentRequest {
                    document_id,
                    profile_name: profile_name.into(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .document
            .unwrap();
        let version = service
            .get_document_revision(as_role(
                role,
                DocumentRevisionRef {
                    document_id,
                    document_revision: 1,
                    profile_name: profile_name.into(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .document
            .unwrap();
        let listed = service
            .get_documents(as_role(
                role,
                GetDocumentsRequest {
                    profile_name: profile_name.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .documents;
        assert_eq!(listed.len(), 1);
        [latest, version, listed.into_iter().next().unwrap()]
            .into_iter()
            .map(|document| {
                assert_eq!(document.document_id, document_id);
                (document.archive_entry_id, document.archived_at)
            })
            .collect()
    }

    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    test_support::enable_profile_modules(&pool, &profile_name, &["documents"]).await;
    let template = register_document_template_revision(
        &pool,
        DocumentTemplateRevisionInput {
            pdf_layout: None,
            template_name: format!("invoice_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "sales_invoice".into(),
            format: DocumentFormat::PlainText,
            source_code: "Invoice {{invoice.number}}".into(),
            renderer_version: common::text_template::VERSION.into(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            issue_closure: None,
            clear_issue_closure: false,
            profile_name: profile_name.clone(),
            template_name: template.template_name.clone(),
            template_revision_id: template.id,
            existing_tables: None, detach: false,
            tables: vec![InvoiceTemplateTableDefinition {
                collection_path: String::new(),
                definition: Some(PostTableDefinitionRequest {
                    profile_name: profile_name.clone(),
                    table_name: "sales_invoice".into(),
                    columns: vec![ColumnDefinition {
                        name: "number".into(),
                        field_type: "text".into(),
                        ..Default::default()
                    }],
                    row_display_columns: vec!["number".into()],
                    ..Default::default()
                }),
            }],
            field_bindings: vec![regular_binding("invoice.number", "", "number")],
        },
    )
    .await
    .unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    server::tables_data::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "sales_invoice".into(),
            data: common::cell_input::value_writes([(
                "number".into(),
                CellValue {
                    kind: Some(Kind::Text("INV-001".into())),
                },
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let document_id = server::documents::list_documents(&pool, &profile_name, None, None, None, None, 10)
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
        .document_run_id;

    // Both roles read the invoice; only the archivist reads the archive.
    let reader = format!("doc_reader_{}", uuid::Uuid::new_v4().simple());
    let archivist = format!("doc_archivist_{}", uuid::Uuid::new_v4().simple());
    for (role, tables) in [
        (&reader, &["sales_invoice"][..]),
        (&archivist, &["sales_invoice", "legal_archive"][..]),
    ] {
        sqlx::query("INSERT INTO roles (name, kind, built_in, parent) VALUES ($1, 'data', FALSE, NULL)")
            .bind(role)
            .execute(&pool)
            .await
            .unwrap();
        for table in tables {
            sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, 'read')")
                .bind(role)
                .bind(format!("data:{profile_name}/{table}"))
                .execute(&pool)
                .await
                .unwrap();
        }
    }
    rbac::reload(&pool).await.unwrap();
    let service = DocumentDataServiceImpl {
        db_pool: pool.clone(),
    };
    let unarchived = vec![(None, String::new()); 3];

    // legal_archive disabled: no archive status even for the archivist.
    assert_eq!(statuses(&service, &archivist, &profile_name, document_id).await, unarchived);

    test_support::enable_profile_modules(&pool, &profile_name, &["legal_archive"]).await;
    assert_eq!(statuses(&service, &archivist, &profile_name, document_id).await, unarchived);

    let db = server::db::DatabaseContext::uncached(pool.pool().clone());
    issue_document(&pool, DocumentRevisionInput {
        profile_name: profile_name.clone(),
        document_run_id: document_id,
        expected_revision: 1,
    }).await.unwrap();
    let entry = server::modules::legal_archive::service::store_document(
        &db,
        common::proto::kompress::legal_archive::StoreDocumentRequest {
            profile_name: profile_name.clone(),
            document_id,
            document_revision: 1,
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();

    let archived = statuses(&service, &archivist, &profile_name, document_id).await;
    for (entry_id, archived_at) in &archived {
        assert_eq!(*entry_id, Some(entry.id));
        archived_at.parse::<jiff::Timestamp>().unwrap();
    }
    assert_eq!(statuses(&service, &reader, &profile_name, document_id).await, unarchived);
}

#[tokio::test]
async fn both_formats_copy_template_configuration_and_shared_sources_without_history() {
    use common::proto::kompress::document_data::{
        PrepareDocumentRequest, document_data_service_server::DocumentDataService,
    };
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        ModuleScope, PlanProfileBlueprintImportRequest, SetModuleConfigurationRequest,
        module_scope, table_definition_server::TableDefinition,
    };
    use server::table_definition::{
        copy_profile, export_profile_blueprint, import_profile_blueprint,
        plan_profile_blueprint_import,
    };

    let pool = setup_isolated_db().await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let shared_table = format!("doc_c_{}", uuid::Uuid::new_v4().simple());
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: true,
            table_name: shared_table.clone(),
            columns: vec![ColumnDefinition {
                name: "Company Name".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["Company Name".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let shared = insert_source_row(
        &pool,
        "global",
        &shared_table,
        &[("Company Name", Kind::Text("Shared customer".into()))],
    )
    .await;
    let template_name = format!("doc_template_{}", uuid::Uuid::new_v4().simple());
    for format in [DocumentFormat::Typst, DocumentFormat::PlainText] {
        let profile = unique_profile_name();
        test_support::enable_profile_modules(&pool, &profile, &["documents"]).await;
        let template = register_document_template_revision(
            &pool,
            DocumentTemplateRevisionInput {
                pdf_layout: None,
                template_name: template_name.clone(),
                input_table_name: "invoices".into(),
                format,
                source_code: match format {
                    DocumentFormat::Typst => {
                        "#let kompress_fields = (\"invoice.number\", \"buyer.name\")\n#let kompress_render(data) = [#data.invoice.number #data.buyer.name]".into()
                    }
                    DocumentFormat::PlainText => "{{invoice.number}} / {{buyer.name}}".into(),
                },
                renderer_version: match format {
                    DocumentFormat::Typst => "typst 0.13.1".into(),
                    DocumentFormat::PlainText => {
                        common::text_template::VERSION.into()
                    }
                },
                created_by: None,
            },
        )
        .await
        .unwrap();
        let mut buyer = regular_binding("buyer.name", "", "Buyer");
        buyer.source_table_name = shared_table.clone();
        buyer.source_column_name = "Company Name".into();
        let request = ApplyInvoiceTemplateTableRequest {
            issue_closure: None,
            clear_issue_closure: false,
                profile_name: profile.clone(),
                template_name: template_name.clone(),
                template_revision_id: template.id,
                existing_tables: None, detach: false,
                tables: vec![InvoiceTemplateTableDefinition {
                    collection_path: String::new(),
                    definition: Some(PostTableDefinitionRequest {
                        profile_name: profile.clone(),
                        table_name: "invoices".into(),
                        columns: vec![
                            ColumnDefinition {
                                name: "Invoice No".into(),
                                field_type: "text".into(),
                                ..Default::default()
                            },
                            ColumnDefinition {
                                name: "Buyer".into(),
                                field_type: format!("link({shared_table})"),
                                link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32,
                                ..Default::default()
                            },
                        ],
                        row_display_columns: vec!["Invoice No".into()],
                        ..Default::default()
                    }),
                }],
                field_bindings: vec![regular_binding("invoice.number", "", "Invoice No"), buyer],
            };
        apply_invoice_template_table(&pool, request).await.unwrap();
        let bindings =
            server::documents::list_document_template_field_bindings(&pool, &profile, template.id)
                .await
                .unwrap();
        assert_eq!(bindings[0].column_name, "Invoice No");
        assert_eq!(bindings[1].source_profile_name, "global");
        assert_eq!(bindings[1].source_column_name, "Company Name");
        let invoice = insert_source_row(
            &pool,
            &profile,
            "invoices",
            &[
                ("Invoice No", Kind::Text("D-001".into())),
                ("Buyer", Kind::Link(LinkValue { id: shared.record_id })),
            ],
        )
        .await;
        let service = server::documents::grpc::DocumentDataServiceImpl {
            db_pool: pool.clone(),
        };
        let prepared = service.get_record_document(test_support::superadmin_request(PrepareDocumentRequest {
            profile_name: profile.clone(),
            template_name: template_name.clone(),
            expected_template_revision_id: template.id,
            record_id: invoice.record_id,
        })).await.unwrap().into_inner().document.unwrap();
        assert_eq!(prepared.source_records.len(), 2);
        assert_eq!(prepared.source_records[0], invoice);
        let mut copied = prepared.source_records[1].clone();
        let path = copied.via.take().unwrap();
        assert_eq!((path.origin_index, path.links.len()), (0, 1));
        assert_eq!(copied, shared);
        let prepared_data: serde_json::Value = serde_json::from_str(&prepared.data_json).unwrap();
        assert_eq!(
            prepared_data,
            json!({"invoice": {"number": "D-001"}, "buyer": {"name": "Shared customer"}})
        );
        let automatic = automatic_document(&pool, &profile, &template_name, invoice.record_id).await;
        assert_eq!(automatic.data, prepared_data);
        // A COPIED customer may change after preview. Both the issued input
        // and the customer link must still name what the invoice copied.
        if format == DocumentFormat::PlainText {
            edit_source(&pool, &shared, "Company Name", "Renamed customer").await;
        }
        let run_id = automatic.document_run_id;
        issue_document(
            &pool,
            DocumentRevisionInput {
                profile_name: profile.clone(),
                document_run_id: run_id,
                expected_revision: 1,
            },
        )
        .await
        .unwrap();
        let issued = get_latest_snapshot_for_run(&pool, &profile, run_id).await.unwrap().unwrap();
        assert_eq!(issued.data, prepared_data);
        let graph = issued_graph(&pool, &issued).await;
        assert_eq!(issued_text(&graph, &issued.source_records[1], "Company Name"), "Shared customer");
        assert!(graph.members[issued.source_records[1].member_index.unwrap() as usize].baseline);
        assert_eq!(issued.source_records[1].via.as_ref(), Some(&path));
        post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                profile_name: profile.clone(),
                table_name: "archive_references".into(),
                columns: vec![ColumnDefinition {
                    name: "Final document".into(),
                    field_type: "link(doc_runs)".into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["Final document".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let reference = insert_source_row(
            &pool,
            &profile,
            "archive_references",
            &[("Final document", Kind::Link(LinkValue { id: run_id }))],
        )
        .await;
        let reference = server::tables_data::get_table_data(
            &pool,
            common::proto::kompress::tables_data::GetTableDataRequest {
                profile_name: profile.clone(),
                table_name: "archive_references".into(),
                id: reference.record_id,
            },
        )
        .await
        .unwrap();
        assert_eq!(reference.resolved_links["Final document"].effective.as_ref().unwrap().data["issue_number"], "1");
        let copied = unique_profile_name();
        copy_profile(
            &pool,
            CopyProfileRequest {
                source_profile_name: profile.clone(),
                target_profile_name: copied.clone(),
                table_names: vec![],
            },
        )
        .await
        .unwrap();
        let exported = export_profile_blueprint(
            &pool,
            ExportProfileBlueprintRequest {
                profile_name: profile.clone(),
                table_names: vec![],
            },
        )
        .await
        .unwrap();
        assert_eq!(exported.templates, 1);
        let contract: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
        assert_eq!(contract["modules"], json!(["documents"]));
        let imported = unique_profile_name();
        let plan = plan_profile_blueprint_import(
            &pool,
            PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
                target_profile_name: imported.clone(),
                blueprint_json: exported.blueprint_json.clone(),
            },
        )
        .await
        .unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        let result = import_profile_blueprint(
            &pool,
            ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
                target_profile_name: imported.clone(),
                blueprint_json: exported.blueprint_json,
                expected_plan_sha256: plan.plan_sha256,
            },
            actor,
        )
        .await
        .unwrap();
        assert_eq!(result.templates_reused, 1);
        for target in [copied, imported] {
            let enabled = list_enabled_document_templates(&pool, &target)
                .await
                .unwrap();
            assert_eq!(enabled.len(), 1);
            assert_eq!(enabled[0].id, template.id);
            assert_eq!(enabled[0].format, format);
            let bindings = server::documents::list_document_template_field_bindings(
                &pool,
                &target,
                template.id,
            )
            .await
            .unwrap();
            assert_eq!(
                bindings[1].source_table_definition_id,
                Some(shared.table_def_id)
            );
            assert_eq!(bindings[1].source_profile_name, "global");
            assert!(
                server::documents::list_documents(&pool, &target, None, None, None, None, 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(
                get_latest_snapshot_for_run(&pool, &target, run_id)
                    .await
                    .unwrap()
                    .is_none()
            );
            let linked_profile: String = sqlx::query_scalar(
                "SELECT target_profile.name FROM table_definition_links link
                 JOIN table_definitions source ON source.id = link.source_table_id
                 JOIN schemas source_profile ON source_profile.id = source.schema_id
                 JOIN table_definitions target ON target.id = link.linked_table_id
                 JOIN schemas target_profile ON target_profile.id = target.schema_id
                 WHERE source_profile.name = $1 AND source.table_name = 'archive_references'",
            )
            .bind(&target)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(linked_profile, target);
            let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
            assert!(
                server::tables_data::post_table_data(
                    &pool,
                    common::proto::kompress::tables_data::PostTableDataRequest {
                        profile_name: target.clone(),
                        table_name: "archive_references".into(),
                        data: common::cell_input::value_writes([(
                            "Final document".into(),
                            CellValue {
                                kind: Some(Kind::Link(LinkValue { id: run_id })),
                            }
                        )]),
                    },
                    &indexer
                )
                .await
                .is_err()
            );
            let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
            let error = service
                .set_module_configuration(test_support::superadmin_request(
                    SetModuleConfigurationRequest {
                        data_access_updates: Vec::new(),
                        accounting_currency: String::new(),
                        scope: Some(ModuleScope {
                            target: Some(module_scope::Target::ProfileName(target)),
                        }),
                        enabled_modules: vec![],
                    },
                ))
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        }
    }
}

#[tokio::test]
async fn shared_documents_isolate_profiles_using_the_same_template() {
    use common::proto::kompress::table_definition::{
        DeleteProfileRequest, ModuleScope, SetModuleConfigurationRequest, module_scope,
        table_definition_server::TableDefinition,
    };
    use common::proto::kompress::tables_data::GetTableDataRequest;
    use server::documents::{
        list_document_template_field_bindings, list_documents, get_document_output,
    };

    let pool = setup_isolated_db().await;
    server::db::migrate(pool.pool()).await.unwrap();
    let versions_before: Vec<i64> = sqlx::query_scalar(
        "SELECT version FROM public._sqlx_migrations_documents ORDER BY version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let profiles = [unique_profile_name(), unique_profile_name()];
    for profile in &profiles {
        test_support::enable_profile_modules(&pool, profile, &["documents"]).await;
    }
    let template = register_document_template_revision(
        &pool,
        DocumentTemplateRevisionInput {
            pdf_layout: None,
            template_name: format!("shared_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "invoices".into(),
            format: DocumentFormat::PlainText,
            source_code: "Invoice {{invoice.number}}".into(),
            renderer_version: common::text_template::VERSION.into(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    let mut drafts = Vec::new();
    for (index, profile) in profiles.iter().enumerate() {
        let alias = format!("Number {}", index + 1);
        apply_invoice_template_table(
            &pool,
            ApplyInvoiceTemplateTableRequest {
                issue_closure: None,
                clear_issue_closure: false,
                profile_name: profile.clone(),
                template_name: template.template_name.clone(),
                template_revision_id: template.id,
                existing_tables: None, detach: false,
                tables: vec![InvoiceTemplateTableDefinition {
                    collection_path: String::new(),
                    definition: Some(PostTableDefinitionRequest {
                        profile_name: profile.clone(),
                        table_name: "invoices".into(),
                        columns: vec![ColumnDefinition {
                            name: alias.clone(),
                            field_type: "TEXT".into(),
                            ..Default::default()
                        }],
                        row_display_columns: vec![alias.clone()],
                        ..Default::default()
                    }),
                }],
                field_bindings: vec![regular_binding("invoice.number", "", &alias)],
            },
        )
        .await
        .unwrap();
        let source = insert_source_row(
            &pool,
            profile,
            "invoices",
            &[(&alias, Kind::Text(format!("{}", index + 1)))],
        )
        .await;
        let auto_generated = list_documents(
            &pool,
            profile,
            Some(&template.template_name),
            None,
            None,
            None,
            10,
        )
        .await
        .unwrap();
        assert_eq!(auto_generated.len(), 1);
        let draft = auto_generated.into_iter().next().unwrap();
        assert_eq!(draft.source_records[0].record_id, source.record_id);
        drafts.push(draft);
    }
    assert_ne!(drafts[0].document_run_id, drafts[1].document_run_id);
    for (index, profile) in profiles.iter().enumerate() {
        let other = &drafts[1 - index];
        let own = &drafts[index];
        let bindings = list_document_template_field_bindings(&pool, profile, template.id)
            .await
            .unwrap();
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].column_name, format!("Number {}", index + 1));
        assert_eq!(
            list_enabled_document_templates(&pool, profile)
                .await
                .unwrap()
                .len(),
            1
        );
        let listed = list_documents(
            &pool,
            profile,
            Some(&template.template_name),
            None,
            None,
            None,
            10,
        )
        .await
        .unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].document_run_id, own.document_run_id);
        assert!(
            get_latest_snapshot_for_run(&pool, profile, other.document_run_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            get_snapshot_revision_for_run(&pool, profile, other.document_run_id, Some(1))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            get_document_output(&pool, profile, other.document_run_id, 1)
                .await
                .is_err()
        );
        assert!(
            issue_document(
                &pool,
                DocumentRevisionInput {
                    profile_name: profile.clone(),
                    document_run_id: other.document_run_id,
                    expected_revision: 1,
                }
            )
            .await
            .is_err()
        );
        let mut metadata_ids = vec![
            ("doc_runs", own.document_run_id, other.document_run_id),
            ("doc_snapshots", own.id, other.id),
        ];
        for table in ["active_templates", "doc_bindings"] {
            let (own_id, other_id): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT own.id, other.id FROM {table} own CROSS JOIN {table} other WHERE own.schema_id = $1 AND other.schema_id = $2"
            ))).bind(own.schema_id).bind(other.schema_id).fetch_one(&pool).await.unwrap();
            assert_ne!(own_id, other_id);
            metadata_ids.push((table, own_id, other_id));
        }
        for (table, own_id, other_id) in metadata_ids {
            let metadata = server::tables_data::get_table_data(
                &pool,
                GetTableDataRequest {
                    profile_name: profile.clone(),
                    table_name: table.into(),
                    id: own_id,
                },
            )
            .await
            .unwrap();
            assert!(!metadata.data.contains_key("schema_id"));
            assert!(!metadata.data.contains_key("data"));
            assert!(
                server::tables_data::get_table_data(
                    &pool,
                    GetTableDataRequest {
                        profile_name: profile.clone(),
                        table_name: table.into(),
                        id: other_id,
                    }
                )
                .await
                .is_err()
            );
            let owners: Vec<String> = sqlx::query_scalar(
                "SELECT profile_name FROM search_index_outbox WHERE table_name = $1 AND row_id = $2",
            ).bind(table).bind(own_id).fetch_all(&pool).await.unwrap();
            assert_eq!(owners, [profile.clone()]);
        }
        let no_local_storage: bool = sqlx::query_scalar(
            "SELECT to_regclass(format('%I.doc_runs', $1::TEXT)) IS NULL
                AND to_regclass(format('%I.active_templates', $1::TEXT)) IS NULL",
        )
        .bind(profile)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(no_local_storage);
    }
    let first = &drafts[0];
    edit_source(&pool, &first.source_records[0], "Number 1", "revised").await;
    assert_eq!(
        get_latest_snapshot_for_run(&pool, &profiles[0], first.document_run_id)
            .await
            .unwrap()
            .unwrap()
            .revision,
        2
    );
    assert_eq!(
        get_latest_snapshot_for_run(&pool, &profiles[1], drafts[1].document_run_id)
            .await
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    let error = sqlx::query(
        "INSERT INTO doc_snapshots (schema_id, document_run_id, template_version_id, source_records, data, data_sha256, change_kind, version_number)
         SELECT $1, document_run_id, template_version_id, source_records, data, data_sha256, change_kind, 99
         FROM doc_snapshots WHERE id = $2",
    ).bind(drafts[1].schema_id).bind(first.id).execute(&pool).await.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("23503")
    );
    let input = DocumentRevisionInput {
        profile_name: profiles[0].clone(),
        document_run_id: first.document_run_id,
        expected_revision: 2,
    };
    let (left, right) = tokio::join!(
        issue_document(&pool, input.clone()),
        issue_document(&pool, input)
    );
    assert_ne!(left.is_ok(), right.is_ok());
    assert!(
        get_latest_snapshot_for_run(&pool, &profiles[1], first.document_run_id)
            .await
            .unwrap()
            .is_none()
    );

    let empty = unique_profile_name();
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
        .bind(&empty)
        .execute(&pool)
        .await
        .unwrap();
    test_support::enable_profile_modules(&pool, &empty, &["documents"]).await;
    let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
    service
        .set_module_configuration(test_support::superadmin_request(
            SetModuleConfigurationRequest {
                data_access_updates: Vec::new(),
                accounting_currency: String::new(),
                scope: Some(ModuleScope {
                    target: Some(module_scope::Target::ProfileName(empty.clone())),
                }),
                enabled_modules: vec![],
            },
        ))
        .await
        .unwrap();
    test_support::enable_profile_modules(&pool, &empty, &["documents"]).await;
    server::table_definition::delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name: empty,
        },
    )
    .await
    .unwrap();
    assert!(
        server::table_definition::delete_profile(
            &pool,
            DeleteProfileRequest {
                profile_name: profiles[0].clone()
            }
        )
        .await
        .is_err()
    );
    assert!(
        get_latest_snapshot_for_run(&pool, &profiles[0], first.document_run_id)
            .await
            .unwrap()
            .is_some()
    );
    server::db::migrate(pool.pool()).await.unwrap();
    let versions_after: Vec<i64> = sqlx::query_scalar(
        "SELECT version FROM public._sqlx_migrations_documents ORDER BY version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(versions_after, versions_before);
}

#[tokio::test]
async fn source_edits_preserve_issued_documents_and_copied_issue_numbers() {
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::tables_data::{GetTableDataRequest, PostTableDataRequest};

    let pool = setup_isolated_db().await;
    server::db::migrate(pool.pool()).await.unwrap();
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&pool, &profile, &["documents"]).await;
    let template = register_document_template_revision(
        &pool,
        DocumentTemplateRevisionInput {
            pdf_layout: None,
            template_name: format!("frozen_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "invoices".into(),
            format: DocumentFormat::PlainText,
            source_code: "Invoice {{invoice.number}}".into(),
            renderer_version: common::text_template::VERSION.into(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            issue_closure: None,
            clear_issue_closure: false,
            profile_name: profile.clone(),
            template_name: template.template_name.clone(),
            template_revision_id: template.id,
            existing_tables: None, detach: false,
            tables: vec![InvoiceTemplateTableDefinition {
                collection_path: String::new(),
                definition: Some(PostTableDefinitionRequest {
                    profile_name: profile.clone(),
                    table_name: "invoices".into(),
                    columns: vec![ColumnDefinition {
                        name: "Number".into(),
                        field_type: "TEXT".into(),
                        ..Default::default()
                    }],
                    row_display_columns: vec!["Number".into()],
                    ..Default::default()
                }),
            }],
            field_bindings: vec![regular_binding("invoice.number", "", "Number")],
        },
    )
    .await
    .unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let inserted = server::tables_data::post_table_data(
        &pool,
        common::proto::kompress::tables_data::PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "invoices".into(),
            data: common::cell_input::value_writes([(
                "Number".into(),
                CellValue {
                    kind: Some(Kind::Text("F-1".into())),
                },
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let drafts = server::documents::list_documents(
        &pool,
        &profile,
        Some(&template.template_name),
        None,
        None,
        None,
        10,
    )
    .await
    .unwrap();
    assert_eq!(drafts.len(), 1);
    let draft = &drafts[0];
    let source = draft.source_records[0].clone();
    assert_eq!(source.record_id, inserted.inserted_id);

    let revision = |expected_revision| DocumentRevisionInput {
        profile_name: profile.clone(),
        document_run_id: draft.document_run_id,
        expected_revision,
    };
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: "references_to_documents".into(),
        columns: vec![
            ColumnDefinition {
                name: "Issued document".into(),
                field_type: "link(doc_runs)".into(),
                link_mode: LinkMode::Copied as i32,
                ..Default::default()
            },
            ColumnDefinition {
                name: "Snapshot".into(),
                field_type: "link(doc_snapshots)".into(),
                link_mode: LinkMode::Copied as i32,
                ..Default::default()
            },
        ],
        row_display_columns: vec!["Issued document".into()],
        ..Default::default()
    }).await.unwrap();
    let reference = || PostTableDataRequest {
        profile_name: profile.clone(),
        table_name: "references_to_documents".into(),
        data: common::cell_input::value_writes([("Issued document".into(), CellValue {
            kind: Some(Kind::Link(LinkValue { id: draft.document_run_id })),
        })]),
    };
    let rejected = server::tables_data::post_table_data(&pool, reference(), &indexer).await.unwrap_err();
    assert_eq!(rejected.metadata().get("kompress-message-key").unwrap(), "server-document-link-draft");

    // The first draft is no issued version, and there is no earlier layout to take back.
    assert!(draft.issued_versions.is_empty());
    assert_eq!(draft.draft.as_ref().map(|draft| (draft.prospective_version, draft.document_revision)), Some((1, 1)));
    assert!(undo_document_template_change(&pool, revision(1)).await.is_err());
    issue_document(&pool, revision(1)).await.unwrap();
    let issued = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(issued.source_records[0].member_index, Some(0));
    assert_eq!(issued.issued_versions[0].template_version, Some(1));
    assert!(issued.draft.is_none(), "an issued document is no draft");
    edit_source(&pool, &source, "Number", "F-2").await;
    let edited = get_snapshot_revision_for_run(&pool, &profile, draft.document_run_id, Some(2)).await.unwrap().unwrap();
    assert_eq!((edited.document_version, edited.draft_revision), (2, 1));
    assert!(issue_document(&pool, revision(1)).await.is_err());

    use common::proto::kompress::document_data::{PrepareDocumentRequest, document_data_service_server::DocumentDataService};
    let service = server::documents::grpc::DocumentDataServiceImpl { db_pool: pool.clone() };
    let lookup = || test_support::superadmin_request(PrepareDocumentRequest {
        profile_name: profile.clone(),
        template_name: template.template_name.clone(),
        expected_template_revision_id: template.id,
        record_id: inserted.inserted_id,
    });
    let printable = service.get_record_document(lookup()).await.unwrap().into_inner().document.unwrap();
    assert_eq!(printable.snapshot_id, draft.id);
    let output = server::documents::get_document_output(&pool, &profile, draft.document_run_id, 1).await.unwrap();
    assert_eq!(output.content, b"Invoice F-1");
    assert!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, edited.revision).await.is_err());

    let with_snapshot = |id| {
        let mut request = reference();
        request.data.insert("Snapshot".into(), CellValue {
            kind: Some(Kind::Link(LinkValue { id })),
        }.into());
        request
    };
    let rejected = server::tables_data::post_table_data(&pool, with_snapshot(edited.id), &indexer).await.unwrap_err();
    assert_eq!(rejected.metadata().get("kompress-message-key").unwrap(), "server-document-link-draft");
    let first_link = server::tables_data::post_table_data(&pool, with_snapshot(draft.id), &indexer).await.unwrap();
    let during = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(during.id, draft.id);
    assert_eq!(during.issued_versions.len(), 1, "a draft is no version");
    let waiting = during.draft.as_ref().unwrap();
    assert_eq!((waiting.prospective_version, waiting.first_revision), (2, edited.revision));
    assert_eq!((waiting.document_revision, waiting.draft_revision), (edited.revision, 1));

    // Two issues can pin the same locked input, including a layout-only change.
    let read_invoice = || server::tables_data::get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), id: source.record_id,
    });
    let row = read_invoice().await.unwrap();
    let locked = server::tables_data::add_manual_lock(
        &pool, &profile, "invoices", source.record_id, row.data["row_revision"].parse().unwrap(), None, "review",
    ).await.unwrap();
    let protected = read_invoice().await.unwrap().data;
    issue_document(&pool, revision(edited.revision)).await.unwrap();
    assert_eq!(read_invoice().await.unwrap().data, protected);
    let printable = service.get_record_document(lookup()).await.unwrap().into_inner().document.unwrap();
    assert_eq!(printable.snapshot_id, edited.id);
    assert_eq!(printable.document_id, draft.document_run_id);
    assert_eq!(printable.document_version, 2);
    assert_eq!(printable.document_revision, edited.revision);
    assert_eq!(printable.issued_versions.iter().map(|version| version.issued_revision).collect::<Vec<_>>(), [1, edited.revision]);
    assert!(printable.draft.is_none());
    let rows = server::documents::list_documents(&pool, &profile, None, None, None, None, 10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].data["invoice"]["number"], "F-2");
    let original = get_snapshot_revision_for_run(&pool, &profile, draft.document_run_id, Some(1)).await.unwrap().unwrap();
    assert_eq!(original.state, DocumentState::Issued);
    assert_eq!(original.data, draft.data);
    let second_link = server::tables_data::post_table_data(&pool, reference(), &indexer).await.unwrap();
    let first_graph = issued_graph(&pool, &original).await;
    assert_eq!(issued_text(&first_graph, &original.source_records[0], "Number"), "F-1");
    let second_graph = issued_graph(&pool, &rows[0]).await;
    assert_eq!(issued_text(&second_graph, &printable.source_records[0], "Number"), "F-2");
    assert_eq!(printable.issued_versions[1].template_version, Some(1));

    let layout = |source: &str| DocumentTemplateRevisionInput {
        template_name: template.template_name.clone(),
        input_table_name: "invoices".into(),
        format: DocumentFormat::PlainText,
        source_code: source.into(),
        renderer_version: common::text_template::VERSION.into(),
        pdf_layout: None,
        created_by: None,
    };
    let apply = |id| ApplyInvoiceTemplateTableRequest {
        issue_closure: None,
        clear_issue_closure: false,
        profile_name: profile.clone(),
        template_name: template.template_name.clone(),
        template_revision_id: id,
        existing_tables: None, detach: false,
        tables: vec![],
        field_bindings: vec![],
    };
    let incompatible = register_document_template_revision(&pool, layout("{{other}}")).await.unwrap();
    assert!(apply_invoice_template_table(&pool, apply(incompatible.id)).await.is_err());
    let alternate = register_document_template_revision(&pool, layout("New {{invoice.number}}")).await.unwrap();
    assert_eq!(alternate.template_version, None);
    apply_invoice_template_table(&pool, apply(alternate.id)).await.unwrap();
    let unchanged = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(unchanged.issued_versions.len(), 2);
    assert!(unchanged.draft.is_none());
    let preview = refresh_document_draft(&pool, revision(edited.revision), Some(alternate.id), None).await.unwrap();
    assert_eq!(preview.template_revision_id, alternate.id);
    assert_eq!(preview.data, edited.data);
    assert_eq!(preview.state, DocumentState::Draft);
    assert!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, preview.revision).await.is_err());
    let restored = undo_document_template_change(&pool, revision(preview.revision)).await.unwrap();
    assert_eq!(restored.id, edited.id);
    assert!(restored.draft.is_none());
    let next = refresh_document_draft(&pool, revision(edited.revision), Some(alternate.id), None).await.unwrap();
    assert!(next.revision > preview.revision);
    assert!(issue_document(&pool, revision(preview.revision)).await.is_err());
    issue_document(&pool, revision(next.revision)).await.unwrap();
    let third = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(third.document_version, 3);
    assert_eq!(issued_text(&issued_graph(&pool, &third).await, &third.source_records[0], "Number"), "F-2");
    assert_eq!(third.issued_versions[2].template_version, Some(2));
    // The number of the draft that was taken back is skipped, so the versions say where they begin.
    assert_eq!((third.issued_versions[2].first_revision, third.issued_versions[2].issued_revision), (next.revision, next.revision));
    assert_eq!(read_invoice().await.unwrap().data, protected);
    server::tables_data::remove_manual_lock(
        &pool, &profile, "invoices", source.record_id, locked.record_revision, None, "reviewed",
    ).await.unwrap();
    assert_eq!(refresh_document_draft(&pool, revision(third.revision), None, None).await.unwrap().id, third.id);
    assert_eq!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, edited.revision)
        .await.unwrap().content, b"Invoice F-2");
    assert_eq!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, third.revision)
        .await.unwrap().content, b"New F-2");
    let new_link = server::tables_data::post_table_data(&pool, reference(), &indexer).await.unwrap();
    for (row, issue) in [(first_link, 1), (second_link, 2), (new_link, 3)] {
        let linked = server::tables_data::get_table_data(&pool, GetTableDataRequest {
            profile_name: profile.clone(), table_name: "references_to_documents".into(), id: row.inserted_id,
        }).await.unwrap();
        let link = &linked.resolved_links["Issued document"];
        assert_eq!(link.effective.as_ref().unwrap().data["issue_number"], issue.to_string());
        assert_eq!(link.available_update.as_ref().map(|value| value.data["issue_number"].as_str()), (issue < 3).then_some("3"));
    }

    let latest = register_document_template_revision(&pool, layout("Final {{invoice.number}}")).await.unwrap();
    apply_invoice_template_table(&pool, apply(latest.id)).await.unwrap();
    edit_source(&pool, &source, "Number", "F-3").await;
    let pending = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(pending.id, third.id);
    let stale = pending.draft.as_ref().unwrap().document_revision;
    let pending = get_snapshot_revision_for_run(&pool, &profile, draft.document_run_id, Some(stale)).await.unwrap().unwrap();
    assert_eq!(pending.template_revision_id, alternate.id);
    edit_source(&pool, &source, "Number", "F-2").await;
    let reverted = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(reverted.issued_versions.len(), 3);
    assert!(reverted.draft.is_none());
    edit_source(&pool, &source, "Number", "F-4").await;
    let fourth = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    let working = revision(fourth.draft.as_ref().unwrap().document_revision);
    assert!(refresh_document_draft(&pool, working.clone(), Some(alternate.id), None).await.is_err());
    let same = refresh_document_draft(&pool, working.clone(), None, None).await.unwrap();
    assert_eq!(same.template_revision_id, alternate.id);
    assert_eq!(same.revision, working.expected_revision);
    let updated = refresh_document_draft(&pool, working, Some(latest.id), None).await.unwrap();
    assert_eq!(updated.data["invoice"]["number"], "F-4");
    assert_eq!(updated.template_revision_id, latest.id);
    assert!(issue_document(&pool, revision(stale)).await.is_err());
    issue_document(&pool, revision(updated.revision)).await.unwrap();
    let fourth = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(fourth.document_version, 4);
    assert_eq!(issued_text(&issued_graph(&pool, &fourth).await, &fourth.source_records[0], "Number"), "F-4");
    assert_eq!(issued_graph(&pool, &original).await, first_graph);
    let named: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM record_versions WHERE table_id = $1 AND row_id = $2")
        .bind(source.table_def_id).bind(source.record_id).fetch_one(pool.pool()).await.unwrap();
    assert_eq!(named, 0);
    assert_eq!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, third.revision)
        .await.unwrap().content, b"New F-2");
    let versions: Vec<_> = fourth.issued_versions.iter()
        .map(|issue| (issue.document_version, issue.template_version))
        .collect();
    assert_eq!(versions, [
        (1, Some(1)),
        (2, Some(1)),
        (3, Some(2)),
        (4, Some(3)),
    ]);
    let reused = register_document_template_revision(&pool, layout("New {{invoice.number}}")).await.unwrap();
    assert_eq!((reused.id, reused.template_version), (alternate.id, Some(2)));

}

#[tokio::test]
async fn archiving_a_document_revision_again_returns_the_stored_entry() {
    use common::proto::kompress::legal_archive::{ListEntriesRequest, StoreDocumentRequest};
    use server::modules::legal_archive::service::{list_entries, store_document};

    let pool = setup_isolated_db().await;
    let db = server::db::DatabaseContext::uncached(pool.pool().clone());
    for format in [DocumentFormat::PlainText, DocumentFormat::Typst] {
        let profile = unique_profile_name();
        test_support::enable_profile_modules(
            &pool,
            &profile,
            &["documents", "legal_archive"],
        )
        .await;
        let template = register_document_template_revision(
            &pool,
            DocumentTemplateRevisionInput {
                pdf_layout: None,
                template_name: format!("archived_{}", uuid::Uuid::new_v4().simple()),
                input_table_name: "invoices".into(),
                format,
                source_code: match format {
                    DocumentFormat::Typst => "#let kompress_fields = (\"invoice.number\",)\n#let kompress_render(data) = [Invoice #data.invoice.number]".into(),
                    DocumentFormat::PlainText => "Invoice {{invoice.number}}".into(),
                },
                renderer_version: match format {
                    DocumentFormat::Typst => "typst 0.13.1".into(),
                    DocumentFormat::PlainText => {
                        common::text_template::VERSION.into()
                    }
                },
                created_by: None,
            },
        )
        .await
        .unwrap();
        apply_invoice_template_table(
            &pool,
            ApplyInvoiceTemplateTableRequest {
                issue_closure: None,
                clear_issue_closure: false,
                profile_name: profile.clone(),
                template_name: template.template_name.clone(),
                template_revision_id: template.id,
                existing_tables: None, detach: false,
                tables: vec![InvoiceTemplateTableDefinition {
                    collection_path: String::new(),
                    definition: Some(PostTableDefinitionRequest {
                        profile_name: profile.clone(),
                        table_name: "invoices".into(),
                        columns: vec![ColumnDefinition {
                            name: "Number".into(),
                            field_type: "text".into(),
                            ..Default::default()
                        }],
                        row_display_columns: vec!["Number".into()],
                        ..Default::default()
                    }),
                }],
                field_bindings: vec![regular_binding("invoice.number", "", "Number")],
            },
        )
        .await
        .unwrap();
        let invoice =
            insert_source_row(&pool, &profile, "invoices", &[("Number", Kind::Text("A-1".into()))])
                .await;
        let generated = automatic_document(&pool, &profile, &template.template_name, invoice.record_id).await;
        let request = |document_revision| StoreDocumentRequest {
            profile_name: profile.clone(),
            document_id: generated.document_run_id,
            document_revision,
            ..Default::default()
        };
        let revision = |expected_revision| DocumentRevisionInput {
            profile_name: profile.clone(),
            document_run_id: generated.document_run_id,
            expected_revision,
        };
        async fn archived(db: &server::db::DatabaseContext, profile: &str) -> usize {
            list_entries(
                db,
                &ListEntriesRequest {
                    profile_name: profile.into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .len()
        }

        let run = generated.document_run_id;
        assert!(store_document(&db, request(1), None).await.is_err());
        assert_eq!(archived(&db, &profile).await, 0);
        assert!(server::documents::get_document_output(&pool, &profile, run, 1).await.is_err());
        issue_document(&pool, revision(1)).await.unwrap();
        let original = server::documents::get_document_output(&pool, &profile, run, 1).await.unwrap();
        assert_eq!(archived(&db, &profile).await, 0);
        edit_source(&pool, &invoice, "Number", "A-1 updated").await;
        let pending = get_latest_snapshot_for_run(&pool, &profile, run).await.unwrap().unwrap();
        assert_eq!(pending.id, generated.id);
        assert_eq!(pending.issued_versions.len(), 1);
        assert_eq!(pending.draft.as_ref().map(|draft| draft.document_revision), Some(2));
        assert!(store_document(&db, request(2), None).await.is_err());
        assert!(server::documents::get_document_output(&pool, &profile, run, 2).await.is_err());

        let first = store_document(&db, request(1), None).await.unwrap();
        assert_eq!(first.content, original.content);
        assert_eq!(first.content_sha256, original.output_sha256);
        assert_eq!(archived(&db, &profile).await, 1);
        if format == DocumentFormat::Typst {
            assert!(first.content.starts_with(b"%PDF-"));
            assert!(first.content.trim_ascii_end().ends_with(b"%%EOF"));
            assert!(issue_document(&pool, revision(1)).await.is_err());
            assert!(server::documents::get_document_output(&pool, &profile, run, 2).await.is_err());
        } else {
            assert_eq!(first.content, b"Invoice A-1");
        }
        issue_document(&pool, revision(2)).await.unwrap();
        let current = get_latest_snapshot_for_run(&pool, &profile, run).await.unwrap().unwrap();
        assert_eq!(current.document_version, 2);
        assert_eq!(store_document(&db, request(1), None).await.unwrap(), first);
        assert_eq!(server::documents::get_document_output(&pool, &profile, run, 1).await.unwrap(), original);
        let latest = store_document(&db, request(2), None).await.unwrap();
        assert_ne!(latest.id, first.id);
        assert_ne!(latest.content, first.content);
        assert_eq!(latest.content, server::documents::get_document_output(&pool, &profile, run, 2).await.unwrap().content);
        assert_eq!(archived(&db, &profile).await, 2);
        edit_source(&pool, &invoice, "Number", "Changed after archiving").await;
        let reopened = get_latest_snapshot_for_run(&pool, &profile, run).await.unwrap().unwrap();
        assert_eq!(reopened.id, current.id);
        assert_eq!(reopened.issued_versions.len(), 2);
        assert_eq!(reopened.draft.as_ref().map(|draft| draft.prospective_version), Some(3));
        let metadata: serde_json::Value = serde_json::from_str(&first.metadata_json).unwrap();
        match format {
            DocumentFormat::Typst => {
                assert!(first.search_text.contains("A-1"), "{}", first.search_text);
                assert_eq!(metadata["render_provenance"], "server");
            }
            DocumentFormat::PlainText => {
                assert_eq!(first.search_text, "Invoice A-1");
                assert_eq!(metadata["render_provenance"], "server");
            }
        }

        let second = insert_source_row(&pool, &profile, "invoices", &[("Number", Kind::Text("A-2".into()))]).await;
        let other = automatic_document(&pool, &profile, &template.template_name, second.record_id).await;
        let read_second = || server::tables_data::get_table_data(
            &pool, common::proto::kompress::tables_data::GetTableDataRequest {
                profile_name: profile.clone(), table_name: "invoices".into(), id: second.record_id,
            },
        );
        test_support::seal_test_rows(&pool, &profile, "invoices", &[second.record_id]).await;
        let sealed = read_second().await.unwrap().data;
        issue_document(&pool, DocumentRevisionInput {
            profile_name: profile.clone(),
            document_run_id: other.document_run_id,
            expected_revision: other.revision,
        }).await.unwrap();
        assert_eq!(read_second().await.unwrap().data, sealed);
        let issued = get_latest_snapshot_for_run(&pool, &profile, other.document_run_id).await.unwrap().unwrap();
        assert_eq!(issued.source_records[0].member_index, Some(0));
        let matches = server::documents::list_documents(
            &pool, &profile, None, Some(&profile), Some("invoices"), Some(invoice.record_id), 1,
        ).await.unwrap();
        assert_eq!(matches[0].id, current.id);
        let supplied = store_document(
            &db,
            StoreDocumentRequest {
                document_id: other.document_run_id,
                search_text: "  supplied words  ".into(),
                ..request(other.revision)
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(supplied.search_text, "supplied words");
    }
}

#[tokio::test]
async fn issued_runs_and_snapshots_are_immutable_in_database() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&pool, &profile, &["documents"]).await;
    let template = register_document_template_revision(
        &pool,
        DocumentTemplateRevisionInput {
            pdf_layout: None,
            template_name: format!("immutable_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "invoices".into(),
            format: DocumentFormat::PlainText,
            source_code: "Invoice {{invoice.number}}".into(),
            renderer_version: common::text_template::VERSION.into(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            issue_closure: None,
            clear_issue_closure: false,
            profile_name: profile.clone(),
            template_name: template.template_name.clone(),
            template_revision_id: template.id,
            existing_tables: None, detach: false,
            tables: vec![InvoiceTemplateTableDefinition {
                collection_path: String::new(),
                definition: Some(PostTableDefinitionRequest {
                    profile_name: profile.clone(),
                    table_name: "invoices".into(),
                    columns: vec![ColumnDefinition {
                        name: "Number".into(),
                        field_type: "text".into(),
                        ..Default::default()
                    }],
                    row_display_columns: vec!["Number".into()],
                    ..Default::default()
                }),
            }],
            field_bindings: vec![regular_binding("invoice.number", "", "Number")],
        },
    )
    .await
    .unwrap();
    let invoice =
        insert_source_row(&pool, &profile, "invoices", &[("Number", Kind::Text("A-1".into()))])
            .await;
    let snapshot = automatic_document(&pool, &profile, &template.template_name, invoice.record_id).await;
    let rejection = |error: sqlx::Error| error.as_database_error().unwrap().message().to_string();

    for statement in [
        "UPDATE doc_snapshots SET data_sha256 = 'tampered' WHERE id = $1 AND schema_id = $2",
        "DELETE FROM doc_snapshots WHERE id = $1 AND schema_id = $2",
    ] {
        let error = sqlx::query(statement)
            .bind(snapshot.id)
            .bind(snapshot.schema_id)
            .execute(&pool)
            .await
            .unwrap_err();
        assert_eq!(rejection(error), "Document snapshots are immutable");
    }

    // A draft run still moves forward and may be removed while empty.
    edit_source(&pool, &invoice, "Number", "A-2").await;
    let revised = automatic_document(&pool, &profile, &template.template_name, invoice.record_id).await;
    assert_eq!(revised.revision, snapshot.revision + 1);
    let empty_draft: i64 =
        sqlx::query_scalar("INSERT INTO doc_runs (schema_id) VALUES ($1) RETURNING id")
            .bind(snapshot.schema_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("DELETE FROM doc_runs WHERE id = $1 AND schema_id = $2")
        .bind(empty_draft)
        .bind(snapshot.schema_id)
        .execute(&pool)
        .await
        .unwrap();

    issue_document(
        &pool,
        DocumentRevisionInput {
            profile_name: profile.clone(),
            document_run_id: snapshot.document_run_id,
            expected_revision: revised.revision,
        },
    )
    .await
    .unwrap();
    for statement in [
        "UPDATE doc_draft_cycles SET issued_output = NULL WHERE document_run_id = $1 AND schema_id = $2",
        "UPDATE doc_draft_cycles SET output_sha256 = 'tampered' WHERE document_run_id = $1 AND schema_id = $2",
        "UPDATE doc_runs SET finalized_at = NULL WHERE id = $1 AND schema_id = $2",
        "UPDATE doc_runs SET issue_number = issue_number + 1 WHERE id = $1 AND schema_id = $2",
        "UPDATE doc_runs SET updated_at = CURRENT_TIMESTAMP WHERE id = $1 AND schema_id = $2",
        "DELETE FROM doc_runs WHERE id = $1 AND schema_id = $2",
    ] {
        let error = sqlx::query(statement)
            .bind(snapshot.document_run_id)
            .bind(snapshot.schema_id)
            .execute(&pool)
            .await
            .unwrap_err();
        assert_eq!(rejection(error), "Finalized document runs are immutable");
    }
    let issued: bool = sqlx::query_scalar(
        "SELECT finalized_at IS NOT NULL FROM doc_runs WHERE id = $1 AND schema_id = $2",
    )
    .bind(snapshot.document_run_id)
    .bind(snapshot.schema_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(issued);
}

async fn insert_source_row(
    pool: &server::db::DatabaseContext,
    profile: &str,
    table: &str,
    values: &[(&str, Kind)],
) -> common::proto::kompress::document_data::SourceRecord {
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let inserted = server::tables_data::post_table_data(
        pool,
        common::proto::kompress::tables_data::PostTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            data: values
                .iter()
                .map(|(name, value)| {
                    (
                        (*name).into(),
                        CellValue {
                            kind: Some(value.clone()),
                        }.into(),
                    )
                })
                .collect(),
        },
        &indexer,
    )
    .await
    .unwrap();
    let table_def_id = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = $1 AND definition.table_name = $2",
    ).bind(profile).bind(table).fetch_one(pool).await.unwrap();
    common::proto::kompress::document_data::SourceRecord {
        profile_name: profile.into(),
        table_name: table.into(),
        table_def_id,
        record_id: inserted.inserted_id,
        member_index: None,
        via: None,
    }
}

#[tokio::test]
async fn invoice_paths_follow_declared_links_and_reject_scalar_hops() {
    use common::proto::kompress::document_data::{
        PrepareDocumentRequest, document_data_service_server::DocumentDataService,
    };
    use common::proto::kompress::table_definition::LinkMode;

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents"]).await;
    let column = |name: &str, kind: &str| ColumnDefinition {
        name: name.into(), field_type: kind.into(), required: true, ..Default::default()
    };
    let table = |name: &str, columns: Vec<ColumnDefinition>| PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: name.into(),
        row_display_columns: vec![columns[0].name.clone()],
        columns,
        ..Default::default()
    };
    post_table_definition(&db, table("countries", vec![column("C.Name", "text")])).await.unwrap();
    post_table_definition(&db, table("customers", vec![
        column("Name", "text"), column("Country", "link(countries)"),
    ])).await.unwrap();
    post_table_definition(&db, table("orders", vec![
        column("Number", "text"), column("Buyer", "link(customers)"),
    ])).await.unwrap();
    let link = |id| Kind::Link(LinkValue { id });
    let country = insert_source_row(&db, &profile, "countries", &[("C.Name", Kind::Text("Slovensko".into()))]).await;
    let customer = insert_source_row(&db, &profile, "customers", &[
        ("Name", Kind::Text("ABC".into())), ("Country", link(country.record_id)),
    ]).await;
    let order = insert_source_row(&db, &profile, "orders", &[
        ("Number", Kind::Text("123".into())), ("Buyer", link(customer.record_id)),
    ]).await;
    for (path, valid) in [("orders.Buyer.Name.country", false), (r#"orders.Buyer.Country."C.Name""#, true)] {
        let template = register_document_template_revision(&db, DocumentTemplateRevisionInput {
            template_name: format!("links_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "invoices".into(),
            format: DocumentFormat::PlainText,
            source_code: format!("{{{{ {path} }}}}"),
            renderer_version: common::text_template::VERSION.into(),
            pdf_layout: None,
            created_by: None,
        }).await.unwrap();
        let mut binding = regular_binding(path, "", "Order");
        binding.source_table_name = "orders".into();
        binding.source_column_name = "Buyer".into();
        let result = apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
            issue_closure: None,
            clear_issue_closure: false,
            profile_name: profile.clone(),
            template_name: template.template_name.clone(),
            template_revision_id: template.id,
            existing_tables: None, detach: false,
            tables: vec![InvoiceTemplateTableDefinition {
                collection_path: String::new(),
                definition: Some(table("invoices", vec![column("Number", "text"), ColumnDefinition {
                    link_mode: LinkMode::Copied as i32, ..column("Order", "link(orders)")
                }])),
            }],
            field_bindings: vec![binding],
        }).await;
        if !valid {
            let error = result.unwrap_err();
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-template-c84faf41eb59");
            continue;
        }
        result.unwrap();
        let invoice = insert_source_row(&db, &profile, "invoices", &[
            ("Number", Kind::Text("1508".into())), ("Order", link(order.record_id)),
        ]).await;
        let service = server::documents::grpc::DocumentDataServiceImpl { db_pool: db.clone() };
        let prepared = service.get_record_document(test_support::superadmin_request(PrepareDocumentRequest {
            profile_name: profile.clone(),
            template_name: template.template_name,
            expected_template_revision_id: template.id,
            record_id: invoice.record_id,
        })).await.unwrap().into_inner().document.unwrap();
        let expected = json!({"orders": {"Buyer": {"Country": {"C.Name": "Slovensko"}}}});
        assert_eq!(serde_json::from_str::<serde_json::Value>(&prepared.data_json).unwrap(), expected);
        assert_eq!(prepared.source_records.len(), 4);
        assert_eq!(prepared.source_records[0], invoice);
        for (index, expected) in [&order, &customer, &country].into_iter().enumerate() {
            let mut source = prepared.source_records[index + 1].clone();
            let via = source.via.take().unwrap();
            assert_eq!(via.origin_index, 0);
            assert_eq!(via.links.len(), index + 1);
            assert_eq!(&source, expected);
        }
        let drafts = server::documents::list_documents(&db, &profile, None, None, None, None, 10).await.unwrap();
        assert_eq!(drafts.len(), 1);
        assert_eq!(drafts[0].data, expected);

        // Only the invoice-to-order hop is COPIED. Neither the order nor
        // customer has a saved snapshot, and Country is not a label field.
        edit_source(&db, &country, "C.Name", "Changed country").await;
        let revision = DocumentRevisionInput {
            profile_name: profile.clone(),
            document_run_id: drafts[0].document_run_id,
            expected_revision: drafts[0].revision,
        };
        let refreshed = refresh_document_draft(&db, revision.clone(), None, None).await.unwrap();
        assert_eq!(refreshed.id, drafts[0].id);
        assert_eq!(refreshed.data, expected);
        issue_document(&db, revision).await.unwrap();
        let issued = get_latest_snapshot_for_run(&db, &profile, drafts[0].document_run_id)
            .await.unwrap().unwrap();
        assert_eq!(issued.data, expected);
        let graph = issued_graph(&db, &issued).await;
        assert!(issued.source_records[1..].iter().all(|source| graph.members[source.member_index.unwrap() as usize].baseline));
        assert_eq!(issued.source_records[3].via, prepared.source_records[3].via);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn an_empty_required_link_is_null_and_the_template_decides() {
    use common::proto::kompress::document_data::{
        DocumentRevisionRef, RenderDocumentPreviewRequest,
        document_data_service_server::DocumentDataService, render_document_preview_request::Source,
    };
    use common::proto::kompress::table_definition::{LinkMode, SetColumnRequiredRequest};

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents"]).await;
    let column = |name: &str, kind: &str| ColumnDefinition {
        name: name.into(), field_type: kind.into(), ..Default::default()
    };
    let table = |name: &str, columns: Vec<ColumnDefinition>| PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: name.into(),
        row_display_columns: vec![columns[0].name.clone()],
        columns,
        ..Default::default()
    };
    post_table_definition(&db, table("buyers", vec![column("Name", "text")])).await.unwrap();
    let name = format!("invoice_{}", uuid::Uuid::new_v4().simple());
    let template = register_document_template_revision(&db, DocumentTemplateRevisionInput {
        template_name: name.clone(),
        input_table_name: "invoices".into(),
        format: DocumentFormat::Typst,
        source_code: r#"#let kompress_fields = ("buyer.name",)
#let kompress_render(data) = {
  if data.buyer.name == none { [#metadata("Chýba kupujúci") <kompress-warning>] }
  [Buyer #data.buyer.name]
}"#.into(),
        renderer_version: "typst 0.15.1".into(),
        pdf_layout: None,
        created_by: None,
    }).await.unwrap();
    let mut binding = regular_binding("buyer.name", "", "Buyer");
    binding.source_table_name = "buyers".into();
    binding.source_column_name = "Name".into();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        issue_closure: None,
        clear_issue_closure: false,
        profile_name: profile.clone(), template_name: name.clone(), template_revision_id: template.id,
        existing_tables: None, detach: false,
        tables: vec![InvoiceTemplateTableDefinition {
            collection_path: String::new(),
            definition: Some(table("invoices", vec![column("Number", "text"), ColumnDefinition {
                link_mode: LinkMode::Lookup as i32, ..column("Buyer", "link(buyers)")
            }])),
        }],
        field_bindings: vec![binding],
    }).await.unwrap();
    let invoice = insert_source_row(&db, &profile, "invoices", &[("Number", Kind::Text("1".into()))]).await;

    // The row is older than the rule that requires its link.
    let (column_id, expected_table_revision): (i64, i64) = sqlx::query_as(
        "SELECT col.id, own.row_revision FROM table_definition_columns col JOIN table_definitions own ON own.id = col.table_definition_id
         WHERE own.id = $1 AND col.display_name = 'Buyer'",
    ).bind(invoice.table_def_id).fetch_one(&db).await.unwrap();
    server::table_definition::set_column_required(&db, SetColumnRequiredRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), column_id, required: true, expected_table_revision,
    }).await.unwrap();

    let draft = automatic_document(&db, &profile, &name, invoice.record_id).await;
    let refreshed = refresh_document_draft(&db, DocumentRevisionInput {
        profile_name: profile.clone(),
        document_run_id: draft.document_run_id,
        expected_revision: draft.revision,
    }, None, None).await.unwrap();
    assert_eq!(refreshed.data, json!({"buyer": {"name": null}}));
    let service = server::documents::grpc::DocumentDataServiceImpl { db_pool: db.clone() };
    let pdf = service.render_document_preview(test_support::superadmin_request(RenderDocumentPreviewRequest {
        source: Some(Source::DocumentRevision(DocumentRevisionRef {
            profile_name: profile.clone(),
            document_id: refreshed.document_run_id,
            document_revision: refreshed.revision,
        })),
        ..Default::default()
    })).await.unwrap().into_inner();
    assert!(pdf.content.starts_with(b"%PDF-"));
    assert_eq!(pdf.warnings, ["Chýba kupujúci"]);
}

#[tokio::test]
#[serial_test::serial]
async fn lookup_refresh_preserves_the_layout_and_requires_review_before_issue() {
    use common::proto::kompress::table_definition::LinkMode;

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents"]).await;
    let table = |name: &str, column: ColumnDefinition| PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: name.into(),
        row_display_columns: vec![column.name.clone()],
        columns: vec![column],
        ..Default::default()
    };
    post_table_definition(&db, table("buyers", ColumnDefinition {
        name: "Name".into(), field_type: "text".into(), ..Default::default()
    })).await.unwrap();
    let buyer = insert_source_row(&db, &profile, "buyers", &[("Name", Kind::Text("First".into()))]).await;
    let name = format!("invoice_{}", uuid::Uuid::new_v4().simple());
    let layout = |text: &str| DocumentTemplateRevisionInput {
        template_name: name.clone(),
        input_table_name: "invoices".into(),
        format: DocumentFormat::PlainText,
        source_code: text.into(),
        renderer_version: common::text_template::VERSION.into(),
        pdf_layout: None,
        created_by: None,
    };
    let original = register_document_template_revision(&db, layout("Buyer {{buyer.name}}")).await.unwrap();
    let mut binding = regular_binding("buyer.name", "", "Buyer");
    binding.source_table_name = "buyers".into();
    binding.source_column_name = "Name".into();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        issue_closure: None,
        clear_issue_closure: false,
        profile_name: profile.clone(), template_name: name.clone(), template_revision_id: original.id,
        existing_tables: None, detach: false,
        tables: vec![InvoiceTemplateTableDefinition {
            collection_path: String::new(),
            definition: Some(table("invoices", ColumnDefinition {
                name: "Buyer".into(), field_type: "link(buyers)".into(),
                link_mode: LinkMode::Lookup as i32, ..Default::default()
            })),
        }],
        field_bindings: vec![binding],
    }).await.unwrap();
    let invoice = insert_source_row(&db, &profile, "invoices", &[
        ("Buyer", Kind::Link(LinkValue { id: buyer.record_id })),
    ]).await;
    let draft = automatic_document(&db, &profile, &name, invoice.record_id).await;
    let revision = |expected_revision| DocumentRevisionInput {
        profile_name: profile.clone(), document_run_id: draft.document_run_id, expected_revision,
    };
    assert_eq!(draft.data["buyer"]["name"], "First");
    let other = register_document_template_revision(&db, layout("New {{buyer.name}}")).await.unwrap();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        issue_closure: None,
        clear_issue_closure: false,
        profile_name: profile.clone(), template_name: name.clone(), template_revision_id: other.id,
        existing_tables: None, detach: false,
        tables: vec![], field_bindings: vec![],
    }).await.unwrap();

    edit_source(&db, &buyer, "Name", "Second").await;
    let preview = refresh_document_draft(&db, revision(1), None, None).await.unwrap();
    assert_eq!(preview.data["buyer"]["name"], "Second");
    assert_eq!(preview.template_revision_id, original.id);
    assert_eq!(preview.revision, 2);
    assert_eq!(refresh_document_draft(&db, revision(2), None, None).await.unwrap().id, preview.id);

    edit_source(&db, &buyer, "Name", "Third").await;
    let conflict = issue_document(&db, revision(2)).await.unwrap_err();
    assert_eq!(conflict.downcast_ref::<tonic::Status>().unwrap().code(), tonic::Code::Aborted);
    let latest = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(latest.state, DocumentState::Draft);
    assert_eq!(latest.revision, 3);
    assert_eq!(latest.data["buyer"]["name"], "Third");
    assert_eq!(latest.template_revision_id, original.id);
    assert!(latest.issued_versions.is_empty());
    assert_eq!(latest.draft.as_ref().map(|draft| (draft.first_revision, draft.draft_revision)), Some((1, 3)));
    assert!(issue_document(&db, revision(2)).await.is_err());
    issue_document(&db, revision(3)).await.unwrap();
    let issued = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(issued.state, DocumentState::Issued);
    assert_eq!(issued.issued_versions[0].template_version, Some(1));
    assert_eq!((issued.issued_versions[0].first_revision, issued.issued_versions[0].issued_revision), (1, 3));
    assert_eq!(issued.source_records[0].member_index, Some(0));
    assert_eq!(issued.source_records[1].member_index, Some(1));
    assert_eq!(refresh_document_draft(&db, revision(3), None, None).await.unwrap().id, issued.id);
    edit_source(&db, &buyer, "Name", "Fourth").await;
    assert_eq!(issued_text(&issued_graph(&db, &issued).await, &issued.source_records[1], "Name"), "Third");
    let unchanged = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(unchanged.issued_versions.len(), 1);
    assert!(unchanged.draft.is_none());
    let next = refresh_document_draft(&db, revision(3), None, None).await.unwrap();
    assert_eq!(next.state, DocumentState::Draft);
    assert_eq!((next.document_version, next.revision), (2, 4));
    assert_eq!(next.template_revision_id, original.id);
    assert_eq!(next.data["buyer"]["name"], "Fourth");
    assert!(refresh_document_draft(&db, revision(3), None, None).await.is_err());
    assert_eq!(refresh_document_draft(&db, revision(4), None, None).await.unwrap().id, next.id);
    let current = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(current.id, issued.id);
    let output = server::documents::get_document_output(&db, &profile, draft.document_run_id, 3).await.unwrap();
    assert_eq!(output.content, b"Buyer Third");

    edit_source(&db, &buyer, "Name", "Third").await;
    assert_eq!(refresh_document_draft(&db, revision(4), None, None).await.unwrap().id, issued.id);
    let row = server::tables_data::get_table_data(&db, common::proto::kompress::tables_data::GetTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), id: invoice.record_id,
    }).await.unwrap();
    let locked = server::tables_data::add_manual_lock(
        &db, &profile, "invoices", invoice.record_id, row.data["row_revision"].parse().unwrap(), None, "review",
    ).await.unwrap();
    edit_source(&db, &buyer, "Name", "Fifth").await;
    assert_eq!(refresh_document_draft(&db, revision(3), None, None).await.unwrap().id, issued.id);
    test_support::reviewed_unlock(&db, &profile, "invoices", invoice.record_id, locked.record_revision, false).await;
    let restored = refresh_document_draft(&db, revision(3), None, None).await.unwrap();
    assert_eq!(restored.state, DocumentState::Draft);
    assert_eq!(restored.data["buyer"]["name"], "Fifth");
    assert_eq!(restored.template_revision_id, original.id);
}

#[tokio::test]
#[serial_test::serial]
async fn template_design_changes_keep_the_bound_data() {
    use common::proto::kompress::document_data::{
        DocumentRevisionRef, IssueDocumentRequest,
        document_data_service_server::DocumentDataService,
    };
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest, LinkMode,
        PlanProfileBlueprintImportRequest,
    };
    use server::documents::{DocumentDataSnapshotRow, list_document_template_field_bindings};
    use server::table_definition::{
        copy_profile, export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
    };

    fn as_writer<T>(actor: uuid::Uuid, value: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(value);
        request.extensions_mut().insert(server::auth::jwt::Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
        request
    }

    let db = setup_isolated_db().await;
    let admin: uuid::Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&db).await.unwrap();
    let column = |name: &str, kind: &str| ColumnDefinition {
        name: name.into(), field_type: kind.into(), ..Default::default()
    };
    for format in [DocumentFormat::PlainText, DocumentFormat::Typst] {
        let profile = unique_profile_name();
        test_support::enable_profile_modules(&db, &profile, &["documents"]).await;
        let writer = test_support::data_writer(&db, &profile).await;
        let table = |name: &str, columns: Vec<ColumnDefinition>| PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: name.into(),
            row_display_columns: vec![columns[0].name.clone()], columns, ..Default::default()
        };
        post_table_definition(&db, table("buyers", vec![column("Name", "text")])).await.unwrap();
        let buyer = insert_source_row(&db, &profile, "buyers", &[("Name", Kind::Text("A & B".into()))]).await;
        let name = format!("design_{}", uuid::Uuid::new_v4().simple());
        let register = async |text: &str, fields: &str| {
            let (source_code, renderer_version) = match format {
                DocumentFormat::PlainText => (text.to_owned(), common::text_template::VERSION.into()),
                DocumentFormat::Typst => (format!("#let kompress_fields = ({fields},)\n#let kompress_render(data) = [Invoice #data.number]"), "typst 0.13.1".into()),
            };
            register_document_template_revision(&db, DocumentTemplateRevisionInput {
                template_name: name.clone(), input_table_name: "invoices".into(), format,
                source_code, renderer_version, pdf_layout: None, created_by: None,
            }).await.unwrap()
        };
        let apply = |version: i64| apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
            issue_closure: None,
            clear_issue_closure: false,
            profile_name: profile.clone(), template_name: name.clone(), template_revision_id: version,
            existing_tables: None, detach: false,
            tables: vec![], field_bindings: vec![],
        });
        let bindings = async |profile: &str, version: i64| {
            list_document_template_field_bindings(&db, profile, version).await.unwrap().into_iter()
                .map(|binding| (binding.field_path, binding.column_name, binding.source_table_name, binding.source_column_name))
                .collect::<Vec<_>>()
        };
        let full = register(
            "{{number}} {{date}} {{buyer.name}} {{#lines}}{{item}}{{/lines}}",
            r#""number", "date", "buyer.name", "lines[].item""#,
        ).await;
        let mut buyer_name = regular_binding("buyer.name", "", "Buyer");
        buyer_name.source_table_name = "buyers".into();
        buyer_name.source_column_name = "Name".into();
        apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
            issue_closure: None,
            clear_issue_closure: false,
            profile_name: profile.clone(), template_name: name.clone(), template_revision_id: full.id,
            existing_tables: None, detach: false,
            tables: vec![
                InvoiceTemplateTableDefinition {
                    collection_path: String::new(),
                    definition: Some(table("invoices", vec![
                        column("Number", "text"), column("Issue date", "date"),
                        ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column("Buyer", "link(buyers)") },
                    ])),
                },
                InvoiceTemplateTableDefinition {
                    collection_path: "lines[]".into(),
                    definition: Some(table("lines", vec![
                        column("Item", "text"),
                        ColumnDefinition { required: true, ..column("Invoice", "link(invoices)") },
                    ])),
                },
            ],
            field_bindings: vec![
                regular_binding("number", "", "Number"), regular_binding("date", "", "Issue date"), buyer_name,
                regular_binding("lines[].item", "lines[]", "Item"),
            ],
        }).await.unwrap();
        let mapped = bindings(&profile, full.id).await;
        assert_eq!(mapped.len(), 4);

        let revision = |document: &DocumentDataSnapshotRow| DocumentRevisionRef {
            profile_name: profile.clone(), document_id: document.document_run_id,
            document_revision: document.revision,
        };
        let invoice = async |number: &str| {
            let invoice = insert_source_row(&db, &profile, "invoices", &[
                ("Number", Kind::Text(number.into())), ("Issue date", Kind::Temporal("2027-01-02".into())),
                ("Buyer", Kind::Link(LinkValue { id: buyer.record_id })),
            ]).await;
            insert_source_row(&db, &profile, "lines", &[
                ("Invoice", Kind::Link(LinkValue { id: invoice.record_id })),
                ("Item", Kind::Text("Mouse".into())),
            ]).await;
            invoice.record_id
        };

        let first = invoice("FA-1").await;
        let second = invoice("FA-2").await;
        let issued = automatic_document(&db, &profile, &name, first).await;
        let documents = server::documents::grpc::DocumentDataServiceImpl { db_pool: db.clone() };
        documents.issue_document(as_writer(writer, IssueDocumentRequest {
            expected_closure: None,
            expected_revision: Some(revision(&issued)),
        })).await.unwrap();
        let output = server::documents::get_document_output(
            &db, &profile, issued.document_run_id, issued.revision,
        ).await.unwrap().content;
        let mut draft = automatic_document(&db, &profile, &name, second).await;
        let expected_data = draft.data.clone();

        // Remove a header field, then the linked field, then the collection.
        let mut last = full.id;
        for (text, fields) in [
            ("{{number}} {{buyer.name}} {{#lines}}{{item}}{{/lines}}", r#""number", "buyer.name", "lines[].item""#),
            ("{{number}} {{#lines}}{{item}}{{/lines}}", r#""number", "lines[].item""#),
            ("{{number}}", r#""number""#),
        ] {
            let version = register(text, fields).await;
            apply(version.id).await.unwrap();
            assert_eq!(bindings(&profile, version.id).await, mapped);
            draft = refresh_document_draft(&db, DocumentRevisionInput {
                profile_name: profile.clone(), document_run_id: draft.document_run_id,
                expected_revision: draft.revision,
            }, Some(version.id), None).await.unwrap();
            assert_eq!(draft.template_revision_id, version.id);
            assert_eq!(draft.data, expected_data);
            last = version.id;
        }
        let third = invoice("FA-2").await;
        let fresh = automatic_document(&db, &profile, &name, third).await;
        assert_eq!(fresh.template_revision_id, last);
        if format == DocumentFormat::PlainText {
            issue_document(&db, DocumentRevisionInput {
                profile_name: profile.clone(), document_run_id: fresh.document_run_id,
                expected_revision: fresh.revision,
            }).await.unwrap();
            let shown = server::documents::get_document_output(
                &db, &profile, fresh.document_run_id, fresh.revision,
            ).await.unwrap();
            assert_eq!(shown.content, b"FA-2");
        }

        // A field without a binding is refused by name and changes nothing.
        let unbound = register("{{number}} {{buyer.phone}} {{total}}", r#""number", "buyer.phone", "total""#).await;
        let refused = apply(unbound.id).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert_eq!(refused.metadata().get("kompress-message-key").unwrap(), "server-document-mapping-changed");
        assert!(refused.message().contains("buyer.phone, total"), "{}", refused.message());
        assert_eq!(list_enabled_document_templates(&db, &profile).await.unwrap()[0].id, last);
        assert!(bindings(&profile, unbound.id).await.is_empty());

        // The issued document keeps its template, input and output.
        let unchanged = get_latest_snapshot_for_run(&db, &profile, issued.document_run_id).await.unwrap().unwrap();
        assert_eq!((unchanged.id, unchanged.template_revision_id), (issued.id, full.id));
        assert_eq!(unchanged.data, issued.data);
        assert_eq!(server::documents::get_document_output(
            &db, &profile, issued.document_run_id, issued.revision,
        ).await.unwrap().content, output);

        let copied = unique_profile_name();
        copy_profile(&db, CopyProfileRequest {
            source_profile_name: profile.clone(), target_profile_name: copied.clone(), table_names: vec![],
        }).await.unwrap();
        let export = async |profile: &str| export_profile_blueprint(&db, ExportProfileBlueprintRequest {
            profile_name: profile.into(), table_names: vec![],
        }).await.unwrap().blueprint_json;
        let blueprint = export(&profile).await;
        let imported = unique_profile_name();
        let plan = plan_profile_blueprint_import(&db, PlanProfileBlueprintImportRequest {
            target_profile_name: imported.clone(), keep_existing_tables: vec![], blueprint_json: blueprint.clone(),
        }).await.unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        import_profile_blueprint(&db, ImportProfileBlueprintRequest {
            target_profile_name: imported.clone(), keep_existing_tables: vec![],
            blueprint_json: blueprint.clone(), expected_plan_sha256: plan.plan_sha256,
        }, admin).await.unwrap();
        for target in [&copied, &imported] {
            assert_eq!(list_enabled_document_templates(&db, target).await.unwrap()[0].id, last);
            assert_eq!(bindings(target, last).await, mapped);
        }
        let documents_of = |json: &str| {
            let value: serde_json::Value = serde_json::from_str(json).unwrap();
            value["profile"]["documents"].clone()
        };
        let contract = documents_of(&blueprint);
        assert_eq!(contract["invoice_bindings"].as_array().unwrap().len(), 4);
        assert_eq!(documents_of(&export(&imported).await), contract);

        // Showing a removed field again needs no new mapping.
        apply(full.id).await.unwrap();
        assert_eq!(bindings(&profile, full.id).await, mapped);
        let restored = refresh_document_draft(&db, DocumentRevisionInput {
            profile_name: profile.clone(), document_run_id: draft.document_run_id,
            expected_revision: draft.revision,
        }, Some(full.id), None).await.unwrap();
        assert_eq!(restored.data, expected_data);
    }
}

#[tokio::test]
async fn issued_lines_keep_distinct_movements_for_the_same_product() {
    use common::proto::kompress::table_definition::{LedgerPostingDefinition, LedgerPostingDirection, LinkMode};

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents"]).await;
    let column = |name: &str, kind: &str| ColumnDefinition {
        name: name.into(), field_type: kind.into(), ..Default::default()
    };
    let table = |name: &str, columns: Vec<ColumnDefinition>| PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: name.into(),
        row_display_columns: vec![columns[0].name.clone()], columns, ..Default::default()
    };
    post_table_definition(&db, table("goods", vec![
        column("name", "text"), ColumnDefinition { quantity_ledger: true, ..column("stock", "int") },
    ])).await.unwrap();
    post_table_definition(&db, table("moves", vec![
        column("goods", "link(goods)"),
        ColumnDefinition {
            ledger_postings: vec![LedgerPostingDefinition {
                link_column: "goods".into(), target_column: "stock".into(),
                date_column: String::new(), direction: LedgerPostingDirection::Add.into(),
            }],
            ..column("count", "int")
        },
    ])).await.unwrap();
    let product = insert_source_row(&db, &profile, "goods", &[("name", Kind::Text("Desk".into()))]).await;
    let template = register_document_template_revision(&db, DocumentTemplateRevisionInput {
        template_name: format!("stock_{}", uuid::Uuid::new_v4().simple()),
        input_table_name: "invoices".into(), format: DocumentFormat::PlainText,
        source_code: "{{number}} {{#items}}{{stock}}{{/items}}".into(),
        renderer_version: common::text_template::VERSION.into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    let mut stock = regular_binding("items[].stock", "items[]", "product");
    stock.source_table_name = "goods".into();
    stock.source_column_name = "stock".into();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        issue_closure: None,
        clear_issue_closure: false,
        profile_name: profile.clone(), template_name: template.template_name.clone(),
        template_revision_id: template.id,
        existing_tables: None, detach: false,
        tables: vec![
            InvoiceTemplateTableDefinition {
                collection_path: String::new(),
                definition: Some(table("invoices", vec![column("number", "text")])),
            },
            InvoiceTemplateTableDefinition {
                collection_path: "items[]".into(),
                definition: Some(table("lines", vec![
                    ColumnDefinition { required: true, ..column("invoice", "link(invoices)") },
                    ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column("product", "link(goods)") },
                ])),
            },
        ],
        field_bindings: vec![regular_binding("number", "", "number"), stock],
    }).await.unwrap();
    let invoice = insert_source_row(&db, &profile, "invoices", &[("number", Kind::Text("1001".into()))]).await;
    let link = |id| Kind::Link(LinkValue { id });
    let mut lines = Vec::new();
    for count in [3, 5] {
        insert_source_row(&db, &profile, "moves", &[("goods", link(product.record_id)), ("count", Kind::Integer(count))]).await;
        lines.push(insert_source_row(&db, &profile, "lines", &[
            ("invoice", link(invoice.record_id)), ("product", link(product.record_id)),
        ]).await);
    }

    let draft = automatic_document(&db, &profile, &template.template_name, invoice.record_id).await;
    issue_document(&db, DocumentRevisionInput {
        profile_name: profile.clone(), document_run_id: draft.document_run_id, expected_revision: draft.revision,
    }).await.unwrap();
    insert_source_row(&db, &profile, "moves", &[("goods", link(product.record_id)), ("count", Kind::Integer(2))]).await;
    test_support::set_single_column_alias(&db, test_support::SingleColumnAliasChange {
        profile_name: profile.clone(), table_name: "lines".into(),
        old_column_name: "product".into(), new_column_name: "renamed product".into(),
    }).await.unwrap();
    let issued = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(issued.data["items"], json!([{"stock": "3"}, {"stock": "8"}]));
    let products = issued.source_records.iter().filter(|row| row.table_def_id == product.table_def_id).collect::<Vec<_>>();
    assert_eq!(products.len(), 2);
    assert_ne!(products[0].member_index, products[1].member_index);
    assert_ne!(products[0].via.as_ref().unwrap().movement_digest, products[1].via.as_ref().unwrap().movement_digest);
    let graph = issued_graph(&db, &issued).await;
    let mut movements = Vec::new();
    for (index, row) in products.iter().enumerate() {
        let via = row.via.as_ref().unwrap();
        let origin = &issued.source_records[via.origin_index as usize];
        assert_eq!(origin.record_id, lines[index].record_id);
        assert_eq!(via.links[0].column_name, "product");
        let position = &graph.members[row.member_index.unwrap() as usize];
        assert_eq!(position.row_id, product.record_id);
        assert_eq!(position.record_revision, via.source_revision);
        assert!(position.baseline);
        assert_eq!(position.movements.len(), 1);
        let movement = &position.movements[0];
        assert_eq!(movement.balance, Some(test_support::decimal_cell([3, 8][index])));
        movements.push(movement.entry_id.unwrap());
    }
    assert_ne!(movements[0], movements[1]);
}

#[tokio::test]
async fn a_record_opens_its_automatic_draft_without_creating_a_run() {
    use common::proto::kompress::document_data::{
        PrepareDocumentRequest, document_data_service_server::DocumentDataService,
    };
    use server::documents::grpc::DocumentDataServiceImpl;

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents"]).await;
    let template = register_document_template_revision(
        &db,
        DocumentTemplateRevisionInput {
            template_name: format!("nested_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "invoices".into(),
            format: DocumentFormat::PlainText,
            source_code: concat!(
                "{{invoice.number}} {{#invoice.lines}}",
                "{{#details.taxes}}{{label}} {{price}}{{/details.taxes}}{{/invoice.lines}}"
            ).into(),
            renderer_version: common::text_template::VERSION.into(),
            pdf_layout: None,
            created_by: None,
        },
    ).await.unwrap();
    let column = |name: &str, kind: &str| ColumnDefinition {
        name: name.into(),
        field_type: kind.into(),
        required: true,
        ..Default::default()
    };
    let table = |name: &str, path: &str, columns: Vec<ColumnDefinition>| InvoiceTemplateTableDefinition {
        collection_path: path.into(),
        definition: Some(PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: name.into(),
            row_display_columns: vec![columns.last().unwrap().name.clone()],
            columns,
            ..Default::default()
        }),
    };
    let price = ColumnDefinition {
        currency: "EUR".into(),
        ..column("price", "money")
    };
    let lines = "invoice.lines[]";
    let taxes = "invoice.lines[].details.taxes[]";
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        issue_closure: None,
        clear_issue_closure: false,
        profile_name: profile.clone(),
        template_name: template.template_name.clone(),
        template_revision_id: template.id,
        existing_tables: None, detach: false,
        tables: vec![
            table("invoices", "", vec![column("number", "text")]),
            table("positions", lines, vec![column("invoice", "link(invoices)")]),
            table("taxes", taxes, vec![column("line", "link(positions)"), column("label", "text"), price]),
        ],
        field_bindings: vec![
            regular_binding("invoice.number", "", "number"),
            regular_binding("invoice.lines[].details.taxes[].label", taxes, "label"),
            regular_binding("invoice.lines[].details.taxes[].price", taxes, "price"),
        ],
    }).await.unwrap();
    let invoice = insert_source_row(&db, &profile, "invoices", &[("number", Kind::Text("1508".into()))]).await;
    let link = |id| Kind::Link(LinkValue { id });
    let line = insert_source_row(&db, &profile, "positions", &[("invoice", link(invoice.record_id))]).await;
    let tax = insert_source_row(&db, &profile, "taxes", &[
        ("line", link(line.record_id)),
        ("label", Kind::Text("VAT".into())),
        ("price", Kind::Money(common::proto::kompress::common::Money {
            amount: "10.5".into(), currency: "EUR".into(),
        })),
    ]).await;
    let service = DocumentDataServiceImpl { db_pool: db.clone() };
    let request = PrepareDocumentRequest {
        profile_name: profile.clone(),
        template_name: template.template_name.clone(),
        expected_template_revision_id: template.id,
        record_id: invoice.record_id,
    };
    let mut denied = test_support::superadmin_request(request.clone());
    denied.extensions_mut().get_mut::<server::auth::middleware::AuthenticatedUser>()
        .unwrap().role = "no_invoice_access".into();
    let error = service.get_record_document(denied).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);

    let prepared = service.get_record_document(test_support::superadmin_request(request.clone()))
        .await.unwrap().into_inner().document.unwrap();
    let data: serde_json::Value = serde_json::from_str(&prepared.data_json).unwrap();
    assert_eq!(data, json!({"invoice": {"number": "1508", "lines": [
        {"details": {"taxes": [{"label": "VAT", "price": {"amount": "10.50", "currency": "EUR"}}]}}
    ]}}));
    assert_eq!(prepared.source_records, vec![invoice, line, tax.clone()]);
    let drafts = server::documents::list_documents(&db, &profile, None, None, None, None, 10).await.unwrap();
    assert_eq!(drafts.len(), 1);
    assert_eq!(drafts[0].revision, 3);
    assert_eq!(drafts[0].data, data);

    let run = drafts[0].document_run_id;
    issue_document(&db, DocumentRevisionInput {
        profile_name: profile.clone(), document_run_id: run, expected_revision: 3,
    }).await.unwrap();
    edit_source(&db, &tax, "label", "Changed").await;
    let issued = get_latest_snapshot_for_run(&db, &profile, run).await.unwrap().unwrap();
    assert_eq!(issued.data, data);
    assert_eq!(issued.revision, 3);
    assert_eq!(issued_text(&issued_graph(&db, &issued).await, &issued.source_records[2], "label"), "VAT");
    let draft = get_snapshot_revision_for_run(&db, &profile, run, Some(4)).await.unwrap().unwrap();
    assert_eq!((draft.document_version, draft.draft_revision), (2, 1));
    assert_eq!(draft.data["invoice"]["lines"][0]["details"]["taxes"][0]["label"], "Changed");
    issue_document(&db, DocumentRevisionInput {
        profile_name: profile.clone(), document_run_id: run, expected_revision: draft.revision,
    }).await.unwrap();
    let second = get_latest_snapshot_for_run(&db, &profile, run).await.unwrap().unwrap();
    assert_eq!(second.data, draft.data);
    assert_eq!(issued_text(&issued_graph(&db, &second).await, &second.source_records[2], "label"), "Changed");

    let stale = PrepareDocumentRequest { expected_template_revision_id: template.id + 1, ..request.clone() };
    let error = service.get_record_document(test_support::superadmin_request(stale)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let missing = PrepareDocumentRequest { record_id: i64::MAX, ..request };
    let error = service.get_record_document(test_support::superadmin_request(missing)).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-record-missing");
}

#[tokio::test]
async fn admin_applies_typed_template_tables_and_order_independent_accounting_bindings() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    crate::test_support::enable_profile_modules(
        &pool,
        &profile_name,
        &["accounting", "exchange_rates", "documents"],
    )
    .await;
    let template_name = format!("xaa_{}", uuid::Uuid::new_v4().simple());
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
            columns: vec![ColumnDefinition {
                name: "account".to_string(),
                field_type: "account".to_string(),
                ..Default::default()
            }],
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            row_display_columns: vec!["account".to_string()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let template = register_document_template_revision(
        &pool,
        DocumentTemplateRevisionInput {
            pdf_layout: None,
            format: DocumentFormat::Typst,
            template_name: template_name.clone(),
            input_table_name: "sales_invoice".to_string(),
            source_code: r#"#let kompress_fields = (
                "footer.credit",
                "header.number",
                "items[].quantity",
                "posting.account",
                "description",
                "dates.tax_point",
                "summary.debit",
            )
            #let kompress_render(data) = [#data.header.number]"#
            .to_string(),
            renderer_version: "typst 0.13.1".to_string(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    let response = apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            issue_closure: None,
            clear_issue_closure: false,
            profile_name: profile_name.clone(),
            template_name: template_name.clone(),
            template_revision_id: template.id,
            existing_tables: None, detach: false,
            tables: vec![
                InvoiceTemplateTableDefinition {
                    collection_path: String::new(),
                    definition: Some(PostTableDefinitionRequest {
                        profile_name: profile_name.clone(),
                        table_name: "sales_invoice".to_string(),
                        columns: vec![
                            ColumnDefinition {
                                name: "invoice_number".to_string(),
                                field_type: "text".to_string(),
                                required: true,
                                ..Default::default()
                            },
                            ColumnDefinition {
                                name: "accounting".to_string(),
                                field_type: "accounting".to_string(),
                                currency: "EUR".to_string(),
                                ..Default::default()
                            },
                        ],
                        accounting_currency: "EUR".to_string(),
                        rate_source_id: "ecb".to_string(),
                        row_display_columns: vec!["invoice_number".to_string()],
                        generated_aliases: vec![
                            GeneratedColumnAlias {
                                generated_name: "name".to_string(),
                                alias: "5".to_string(),
                            },
                            GeneratedColumnAlias {
                                generated_name: "tax_point_date".to_string(),
                                alias: "Tax date".to_string(),
                            },
                            GeneratedColumnAlias {
                                generated_name: "account".to_string(),
                                alias: "Posting account".to_string(),
                            },
                            GeneratedColumnAlias {
                                generated_name: "debit".to_string(),
                                alias: "debit_total".to_string(),
                            },
                            GeneratedColumnAlias {
                                generated_name: "credit".to_string(),
                                alias: "credit_total".to_string(),
                            },
                        ],
                        ..Default::default()
                    }),
                },
                InvoiceTemplateTableDefinition {
                    collection_path: "items[]".to_string(),
                    definition: Some(PostTableDefinitionRequest {
                        profile_name: profile_name.clone(),
                        table_name: "sales_invoice_items".to_string(),
                        columns: vec![
                            ColumnDefinition {
                                name: "sales_invoice".to_string(),
                                field_type: "link(sales_invoice)".to_string(),
                                required: true,
                                ..Default::default()
                            },
                            ColumnDefinition {
                                name: "quantity".to_string(),
                                field_type: "int".to_string(),
                                ..Default::default()
                            },
                        ],
                        accounting_currency: "EUR".to_string(),
                        rate_source_id: "ecb".to_string(),
                        ..Default::default()
                    }),
                },
            ],
            field_bindings: vec![
                accounting_binding("posting.account", "account"),
                accounting_binding("footer.credit", "credit"),
                regular_binding("items[].quantity", "items[]", "quantity"),
                regular_binding("header.number", "", "invoice_number"),
                accounting_binding("summary.debit", "debit"),
                accounting_binding("description", "name"),
                accounting_binding("dates.tax_point", "tax_point_date"),
            ],
        },
    )
    .await
    .unwrap();
    assert_eq!(response.template_revision_id, template.id);
    assert_eq!(response.tables.len(), 2);

    let visible = list_enabled_document_templates(&pool, &profile_name)
        .await
        .unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].template_name, template_name);
    assert_eq!(visible[0].id, template.id);

    let binding_table = "doc_bindings";
    let bindings = sqlx::query_as::<_, (String, String, String, Option<String>)>(
        sqlx::AssertSqlSafe(format!(
            r#"SELECT binding.field_path, definition.table_name,
                  column_mapping.display_name, binding.module_role
           FROM {binding_table} binding
           JOIN table_definitions definition ON definition.id = binding.table_definition_id
           JOIN table_definition_columns column_mapping
             ON column_mapping.id = binding.column_definition_id
           JOIN schemas profile ON profile.id = binding.schema_id
           WHERE profile.name = $1 AND binding.template_version_id = $2
           ORDER BY binding.ordinal"#
        )),
    )
    .bind(&profile_name)
    .bind(template.id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(bindings.len(), 7);
    assert_eq!(
        bindings[0],
        (
            "posting.account".into(),
            "sales_invoice".into(),
            "Posting account".into(),
            Some("accounting:account".into())
        )
    );
    assert_eq!(
        bindings[1],
        (
            "footer.credit".into(),
            "sales_invoice".into(),
            "credit_total".into(),
            Some("accounting:credit".into())
        )
    );
    assert_eq!(
        bindings[2],
        (
            "items[].quantity".into(),
            "sales_invoice_items".into(),
            "quantity".into(),
            None
        )
    );
    assert_eq!(
        bindings[4],
        (
            "summary.debit".into(),
            "sales_invoice".into(),
            "debit_total".into(),
            Some("accounting:debit".into())
        )
    );
    assert_eq!(
        bindings[5],
        (
            "description".into(),
            "sales_invoice".into(),
            "5".into(),
            Some("accounting:name".into())
        )
    );
    assert_eq!(
        bindings[6],
        (
            "dates.tax_point".into(),
            "sales_invoice".into(),
            "Tax date".into(),
            Some("accounting:tax_point_date".into())
        )
    );

    let types = sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT binding.field_path, column_mapping.field_type
           FROM {binding_table} binding
           JOIN table_definition_columns column_mapping
             ON column_mapping.id = binding.column_definition_id
           WHERE binding.template_version_id = $1
           ORDER BY binding.field_path"#
    )))
    .bind(template.id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(types.contains(&("items[].quantity".to_string(), "int".to_string())));
    assert!(types.contains(&("dates.tax_point".to_string(), "date".to_string())));
    assert!(types.contains(&("summary.debit".to_string(), "money".to_string())));

    let (table_id, row_revision): (i64, i64) = sqlx::query_as(
        "SELECT definition.id, definition.row_revision FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = 'sales_invoice'",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    let roles: (String, String, String, String, String) = sqlx::query_as(
        "SELECT name_physical_column, tax_point_date_physical_column, account_physical_column,
                debit_physical_column, credit_physical_column
         FROM table_accounting_definitions WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let binding_sql = "SELECT binding.field_path, binding.column_definition_id, column_mapping.physical_name, binding.module_role
                       FROM doc_bindings binding
                       JOIN table_definition_columns column_mapping ON column_mapping.id = binding.column_definition_id
                       WHERE binding.table_definition_id = $1 AND binding.template_version_id = $2
                       ORDER BY binding.ordinal";
    let identities: Vec<(String, i64, String, Option<String>)> = sqlx::query_as(binding_sql)
        .bind(table_id)
        .bind(template.id)
        .fetch_all(&pool)
        .await
        .unwrap();
    for (path, role, physical) in [
        ("description", "name", &roles.0),
        ("dates.tax_point", "tax_point_date", &roles.1),
        ("posting.account", "account", &roles.2),
        ("summary.debit", "debit", &roles.3),
        ("footer.credit", "credit", &roles.4),
    ] {
        let binding = identities.iter().find(|binding| binding.0 == path).unwrap();
        assert_eq!(&binding.2, physical);
        assert_eq!(
            binding.3.as_deref(),
            Some(format!("accounting:{role}").as_str())
        );
    }

    let columns: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal DESC",
    ).bind(table_id).fetch_all(&pool).await.unwrap();
    server::table_definition::set_column_presentation(
        &pool,
        common::proto::kompress::table_definition::SetColumnPresentationRequest {
            profile_name: profile_name.clone(),
            table_name: "sales_invoice".into(),
            expected_table_revision: row_revision,
            columns: columns
                .iter()
                .map(
                    |id| common::proto::kompress::table_definition::ColumnPresentation {
                        column_id: *id,
                        alias: format!("Renamed {id}"),
                    },
                )
                .collect(),
        },
    )
    .await
    .unwrap();
    let after: Vec<(String, i64, String, Option<String>)> = sqlx::query_as(binding_sql)
        .bind(table_id)
        .bind(template.id)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(after, identities);
    let visible =
        server::documents::list_document_template_field_bindings(&pool, &profile_name, template.id)
            .await
            .unwrap();
    for (path, column_id, _, _) in &identities {
        let binding = visible
            .iter()
            .find(|binding| &binding.field_path == path)
            .unwrap();
        assert_eq!(binding.column_name, format!("Renamed {column_id}"));
    }

    let exported = server::table_definition::export_profile_blueprint(
        &pool,
        common::proto::kompress::table_definition::ExportProfileBlueprintRequest {
            profile_name: profile_name.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let plan = server::table_definition::plan_profile_blueprint_import(
        &pool,
        common::proto::kompress::table_definition::PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: unique_profile_name(),
            blueprint_json: exported.blueprint_json,
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
}

fn regular_binding(path: &str, scope: &str, column: &str) -> InvoiceTemplateFieldBinding {
    InvoiceTemplateFieldBinding {
        field_path: path.to_string(),
        collection_path: scope.to_string(),
        column_name: column.to_string(),
        module_role: None,
        source_table_name: String::new(),
        source_column_name: String::new(),
    }
}

fn accounting_binding(path: &str, role: &str) -> InvoiceTemplateFieldBinding {
    InvoiceTemplateFieldBinding {
        field_path: path.to_string(),
        collection_path: String::new(),
        column_name: String::new(),
        module_role: Some(common::proto::kompress::table_definition::ModuleColumnRole {
            module_id: "accounting".into(),
            name: role.into(),
        }),
        source_table_name: String::new(),
        source_column_name: String::new(),
    }
}

fn template_input(source_code: &str, compiler: &str) -> DocumentTemplateRevisionInput {
    DocumentTemplateRevisionInput {
        pdf_layout: None,
        format: DocumentFormat::Typst,
        template_name: "invoice.typ".to_string(),
        input_table_name: "sales_invoice".to_string(),
        source_code: format!("#let kompress_fields = (\"invoice.number\",)\n#let kompress_render(data) = [#data.invoice.number]\n{source_code}"),
        renderer_version: compiler.to_string(),
        created_by: None,
    }
}

#[tokio::test]
async fn generated_collection_ownership_survives_copy_import_and_rejected_line_moves() {
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        PlanProfileBlueprintImportRequest,
    };
    use common::proto::kompress::tables_data::{GetTableDataRequest, PutTableDataRequest};
    use server::table_definition::{
        copy_profile, export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
    };

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents"]).await;
    let template = register_document_template_revision(&db, DocumentTemplateRevisionInput {
        template_name: format!("owned_{}", uuid::Uuid::new_v4().simple()),
        input_table_name: "invoices".into(),
        format: DocumentFormat::PlainText,
        source_code: "{{number}} {{#lines}}{{item}}{{/lines}}".into(),
        renderer_version: common::text_template::VERSION.into(),
        pdf_layout: None,
        created_by: None,
    }).await.unwrap();
    let column = |name: &str, kind: &str, required| ColumnDefinition {
        name: name.into(), field_type: kind.into(), required, ..Default::default()
    };
    let table = |name: &str, path: &str, columns: Vec<ColumnDefinition>| InvoiceTemplateTableDefinition {
        collection_path: path.into(),
        definition: Some(PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: name.into(),
            row_display_columns: vec![columns.last().unwrap().name.clone()],
            columns, ..Default::default()
        }),
    };
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        issue_closure: None,
        clear_issue_closure: false,
        profile_name: profile.clone(), template_name: template.template_name.clone(),
        template_revision_id: template.id,
        existing_tables: None, detach: false,
        tables: vec![
            table("invoices", "", vec![column("Number", "text", true)]),
            table("items", "lines[]", vec![
                column("Other invoice", "link(invoices)", false),
                column("Owner", "link(invoices)", true),
                column("Item", "text", true),
            ]),
        ],
        field_bindings: vec![
            regular_binding("number", "", "Number"),
            regular_binding("lines[].item", "lines[]", "Item"),
        ],
    }).await.unwrap();

    let copied = unique_profile_name();
    copy_profile(&db, CopyProfileRequest {
        source_profile_name: profile.clone(), target_profile_name: copied.clone(), table_names: vec![],
    }).await.unwrap();
    let exported = export_profile_blueprint(&db, ExportProfileBlueprintRequest {
        profile_name: profile.clone(), table_names: vec![],
    }).await.unwrap();
    let imported = unique_profile_name();
    let plan = plan_profile_blueprint_import(&db, PlanProfileBlueprintImportRequest {
        target_profile_name: imported.clone(), keep_existing_tables: vec![],
        blueprint_json: exported.blueprint_json.clone(),
    }).await.unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&db).await.unwrap();
    import_profile_blueprint(&db, ImportProfileBlueprintRequest {
        target_profile_name: imported.clone(), keep_existing_tables: vec![],
        blueprint_json: exported.blueprint_json, expected_plan_sha256: plan.plan_sha256,
    }, actor).await.unwrap();
    for target in [&profile, &copied, &imported] {
        let (owner, revision): (String, i64) = sqlx::query_as(
            "SELECT col.display_name, child.row_revision FROM table_definitions child
             JOIN schemas profile ON profile.id = child.schema_id
             JOIN table_definitions root ON root.id = child.root_table_definition_id
             JOIN table_definition_columns col ON col.table_definition_id = child.id
                AND col.physical_name = child.lifecycle_policy->>'owner_link_column'
             WHERE profile.name = $1 AND child.table_name = 'items' AND root.table_name = 'invoices'
               AND child.table_kind = 'dynamic' AND root.table_kind = 'dynamic'",
        ).bind(target).fetch_one(&db).await.unwrap();
        assert_eq!(owner, "Owner");
        let rewired = common::lifecycle_policy::TableLifecyclePolicy {
            owner_link_column: Some("Other invoice".into()),
            ..Default::default()
        };
        assert!(server::table_definition::set_table_lifecycle_policy(
            &db, target, "items", rewired, revision,
        ).await.is_err());
    }

    use common::proto::kompress::document_data::{ReviewDocumentTemplateDeletionRequest, document_data_service_server::DocumentDataService};
    let service = server::documents::grpc::DocumentDataServiceImpl { db_pool: db.clone() };
    let review = service.review_document_template_deletion(test_support::superadmin_request(
        ReviewDocumentTemplateDeletionRequest { expected_template_revision_id: template.id, profile_name: None },
    )).await.unwrap().into_inner();
    assert_eq!(review.deletion_tables.len(), 6);
    for target in [&profile, &copied, &imported] {
        for name in ["invoices", "items"] {
            assert!(review.deletion_tables.iter().any(|t| t.profile_name == *target
                && t.table_name == name && t.applied_template_revision_id == template.id));
        }
    }
    let first = insert_source_row(&db, &imported, "invoices", &[("Number", Kind::Text("A".into()))]).await;
    let second = insert_source_row(&db, &imported, "invoices", &[("Number", Kind::Text("B".into()))]).await;
    let link = |id| Kind::Link(LinkValue { id });
    let item = insert_source_row(&db, &imported, "items", &[
        ("Owner", link(first.record_id)), ("Other invoice", link(second.record_id)),
        ("Item", Kind::Text("Mouse".into())),
    ]).await;
    let before = automatic_document(&db, &imported, &template.template_name, first.record_id).await;
    let other = automatic_document(&db, &imported, &template.template_name, second.record_id).await;
    assert_eq!(before.data["lines"], json!([{"item": "Mouse"}]));
    assert_eq!(other.data["lines"], json!([]));
    issue_document(&db, DocumentRevisionInput {
        profile_name: imported.clone(), document_run_id: before.document_run_id,
        expected_revision: before.revision,
    }).await.unwrap();

    let item_request = GetTableDataRequest {
        profile_name: imported.clone(), table_name: "items".into(), id: item.record_id,
    };
    let row = server::tables_data::get_table_data(&db, item_request.clone()).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let rejected = server::tables_data::put_table_data(&db, PutTableDataRequest {
        profile_name: imported.clone(), table_name: "items".into(), id: item.record_id,
        expected_revision: row.data["row_revision"].parse().unwrap(),
        data: common::cell_input::value_writes([("Owner".into(), CellValue {
            kind: Some(link(second.record_id)),
        })]),
    }, &indexer).await.unwrap_err();
    assert_eq!(rejected.code(), tonic::Code::FailedPrecondition);
    assert_eq!(rejected.metadata().get("kompress-message-key").unwrap(), "server-review-required");
    let unchanged = server::tables_data::get_table_data(&db, item_request).await.unwrap();
    assert_eq!(unchanged.data["Owner"], row.data["Owner"]);
    assert_eq!(unchanged.data["row_revision"], row.data["row_revision"]);

    let issue = get_latest_snapshot_for_run(&db, &imported, before.document_run_id).await.unwrap().unwrap();
    assert_eq!(issue.id, before.id);
    assert_eq!(issue.data, before.data);
    assert!(get_snapshot_revision_for_run(
        &db, &imported, before.document_run_id, Some(before.revision + 1),
    ).await.unwrap().is_none());
    let draft = get_latest_snapshot_for_run(&db, &imported, other.document_run_id).await.unwrap().unwrap();
    assert_eq!(draft.id, other.id);
    assert_eq!(draft.data, other.data);
}

#[path = "document_data_lifecycle/attach_text_template/mod.rs"]
mod attach_text_template;
