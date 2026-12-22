#[path = "common/mod.rs"]
mod test_support;

use common::proto::kompress::common::{CellValue, LinkValue, cell_value::Kind};
use common::proto::kompress::table_definition::{
    ApplyInvoiceTemplateTableRequest, ColumnDefinition, GeneratedColumnAlias,
    InvoiceTemplateFieldBinding, InvoiceTemplateTableDefinition, PostTableDefinitionRequest,
};
use common::typst_contract::RenderInput;
use serde_json::json;
use server::documents::{
    DocumentFormat, DocumentState, DocumentTemplateVersionInput,
    FinalizeDocumentInput, discard_document_draft, refresh_document_draft,
    get_latest_snapshot_for_run, get_snapshot_version_for_run, list_enabled_document_templates,
    register_document_template_version,
};
use server::table_definition::{apply_invoice_template_table, post_table_definition};

use crate::test_support::{setup_isolated_db, test_profile_name, unique_profile_name};

async fn finalize_document(pool: &sqlx::PgPool, input: FinalizeDocumentInput) -> anyhow::Result<jiff::Timestamp> {
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(pool).await?;
    let draft = get_snapshot_version_for_run(
        pool, &input.profile_name, input.document_run_id, Some(input.expected_version_number),
    ).await?.ok_or_else(|| anyhow::anyhow!("Missing test revision"))?;
    let template = server::documents::get_document_template_version(
        pool, &input.profile_name, draft.template_version_id,
    ).await?.unwrap();
    let pdf = match template.format {
        DocumentFormat::Typst => {
            let input = RenderInput {
                snapshot_id: draft.id,
                template_version_id: template.id,
                template_source: &template.source_code,
                data_json: &draft.data.to_string(),
            };
            Some(input.rendered_pdf(
                format!("%PDF-1.7\nrevision {}\n%%EOF\n", draft.version_number).into_bytes(),
                template.renderer_version,
            ))
        }
        DocumentFormat::PlainText => None,
    };
    server::documents::finalize_document(pool, input, actor, pdf).await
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
                            "documents_text".into(),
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
    #[ignore = "Explicit run only: existing harness creates a disposable database via TEST_DATABASE_URL"]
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
                profile_name: fixture.profile.clone(), category: Some(book::Category { archived: true, ..created.clone() }),
            })).await.unwrap().into_inner();
            assert_eq!(archived.revision, "2");
            assert!(archived.archived);

            let mut stale = fixture.request(book::SaveCategoryRequest {
                profile_name: fixture.profile.clone(), category: Some(book::Category { name: "Consulting renamed".into(), ..created }),
            });
            stale.extensions_mut().get_mut::<Claims>().unwrap().sub = other_actor;
            let error = fixture.service.save_category(stale).await.unwrap_err();
            assert_eq!(error.code(), Code::FailedPrecondition);
            assert_eq!(error.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
                common::grpc_error::ROW_STALE_REASON);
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
            assert!(renamed.archived);
        }).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    #[ignore = "Explicit run only: existing harness creates a disposable database via TEST_DATABASE_URL"]
    async fn linked_category_only_posting_can_be_reversed_midyear() {
        scenario(|fixture| assert_midyear_category_only_reversal(fixture, false)).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    #[ignore = "Explicit run only: existing harness creates a disposable database via TEST_DATABASE_URL"]
    async fn zero_valued_book_line_does_not_force_year_end_reversal() {
        scenario(|fixture| assert_midyear_category_only_reversal(fixture, true)).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    #[ignore = "Explicit run only: existing harness creates a disposable database via TEST_DATABASE_URL"]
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
    #[ignore = "Explicit run only: existing harness creates a disposable database via TEST_DATABASE_URL"]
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
    #[ignore = "Explicit run only: existing harness creates a disposable database via TEST_DATABASE_URL"]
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
    #[ignore = "Explicit run only: existing harness creates a disposable database via TEST_DATABASE_URL"]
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
            let stock_line = summary.lines.iter().find(|line| line.book == book::BookKind::Register as i32 && line.item_id == stock.id).unwrap();
            assert_eq!((shown(&stock_line.opening_accounting), shown(&stock_line.increases_accounting), shown(&stock_line.decreases_accounting), shown(&stock_line.closing_accounting)), ("50.00", "5.00", "10.00", "45.00"));
            assert_eq!((stock_line.opening_quantity.as_str(), stock_line.closing_quantity.as_str()), ("10", "9"));
            let closed = fixture.close(&fixture.preview(&period).await).await.unwrap();
            assert_eq!(amount(&closed.income_and_expenses, S::TotalIncome), "123.00");
            assert_eq!(amount(&closed.assets_and_liabilities, S::InventoryGoods), "45.00");
            assert_eq!(amount(&closed.assets_and_liabilities, S::TotalAssets), "168.00");

            let template_name = format!("statement_{}", Uuid::new_v4().simple());
            let template = register_document_template_version(&fixture.db, DocumentTemplateVersionInput {
                pdf_layout: None,
                template_name: template_name.clone(), input_table_name: "statement_evidence".into(), format: DocumentFormat::PlainText,
                source_code: "Income EUR {{statement.income}}; inventory EUR {{statement.inventory}}; assets EUR {{statement.assets}}".into(),
                renderer_version: server::modules::documents_text::template::VERSION.into(), created_by: Some(fixture.actor),
            }).await.unwrap();
            apply_invoice_template_table(&fixture.db, ApplyInvoiceTemplateTableRequest {
                profile_name: fixture.profile.clone(), template_name: template_name.clone(), template_version_id: template.id,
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
            let finalized_at = finalize_document(&fixture.db, FinalizeDocumentInput {
                profile_name: fixture.profile.clone(), document_run_id: draft.document_run_id, expected_version_number: 1,
            }).await.unwrap();
            let output = server::documents::get_document_output(&fixture.db, &fixture.profile, draft.document_run_id, 1).await.unwrap();
            assert_eq!(output.content, b"Income EUR 123.00; inventory EUR 45.00; assets EUR 168.00");
            let frozen = get_latest_snapshot_for_run(&fixture.db, &fixture.profile, draft.document_run_id).await.unwrap().unwrap();
            assert_eq!(frozen.state, DocumentState::Finalized);
            assert_eq!(frozen.finalized_at, Some(finalized_at));
            assert_eq!(frozen.template_version_id, template.id);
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
    #[ignore = "Explicit run only: existing harness creates a disposable database via TEST_DATABASE_URL"]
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
    #[ignore = "Explicit run only: existing harness creates a disposable database via TEST_DATABASE_URL"]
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
async fn profile_scoped_drafts_finalize_and_archive_only_on_request() {
    use common::proto::kompress::tables_data::PostTableDataRequest;

    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    test_support::enable_profile_modules(
        &pool,
        &profile_name,
        &["documents_text", "legal_archive"],
    )
    .await;
    let template_name = format!("invoice_{}", uuid::Uuid::new_v4().simple());
    let input = DocumentTemplateVersionInput {
        pdf_layout: None,
        template_name: template_name.clone(),
        input_table_name: "sales_invoice".into(),
        format: DocumentFormat::PlainText,
        source_code: "Invoice {{invoice.number}}".into(),
        renderer_version: server::modules::documents_text::template::VERSION.into(),
        created_by: None,
    };
    let template = register_document_template_version(&pool, input.clone())
        .await
        .unwrap();
    let reused = register_document_template_version(&pool, input.clone())
        .await
        .unwrap();
    assert_eq!(reused.id, template.id);
    let changed = register_document_template_version(
        &pool,
        DocumentTemplateVersionInput {
            source_code: "Invoice no. {{invoice.number}}".into(),
            ..input
        },
    )
    .await
    .unwrap();
    assert_eq!((template.version, changed.version), (0, 0));
    let applied = apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            profile_name: profile_name.clone(),
            template_name: template_name.clone(),
            template_version_id: template.id,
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
    assert_eq!(applied.template_version_id, template.id);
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
    assert_eq!(draft.template_version_id, template.id);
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
    assert_eq!(revised.version_number, 2);
    let old = get_snapshot_version_for_run(&pool, &profile_name, draft.document_run_id, Some(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.data["invoice"]["number"], "INV-001");
    assert_eq!(old.template_version_id, template.id);
    let finalize = FinalizeDocumentInput {
        profile_name: profile_name.clone(),
        document_run_id: draft.document_run_id,
        expected_version_number: 1,
    };
    assert!(finalize_document(&pool, finalize.clone()).await.is_err());
    let finalize = FinalizeDocumentInput {
        expected_version_number: 2,
        ..finalize
    };
    finalize_document(&pool, finalize.clone()).await.unwrap();
    assert!(finalize_document(&pool, finalize).await.is_err());
    let issued = get_latest_snapshot_for_run(&pool, &profile_name, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!((issued.document_version, issued.draft_version), (1, 2));
    assert_eq!(issued.state, DocumentState::Finalized);
    let earlier = get_snapshot_version_for_run(&pool, &profile_name, draft.document_run_id, Some(1)).await.unwrap().unwrap();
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
        expected_version_number: 2,
        ..Default::default()
    };
    let entry =
        server::modules::legal_archive::service::store_document(&db, archive(&profile_name), None)
            .await
            .unwrap();
    let unchanged = refresh_document_draft(&pool, FinalizeDocumentInput {
        profile_name: profile_name.clone(),
        document_run_id: draft.document_run_id,
        expected_version_number: 2,
    }, Some(template.id), None).await.unwrap();
    assert_eq!(unchanged.state, DocumentState::Finalized);
    assert_eq!(unchanged.version_number, 2);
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
        &["documents_typst", "legal_archive"],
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
    let typst = register_document_template_version(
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
                profile_name,
                template_name: typst.template_name,
                template_version_id: typst.id,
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
        GetDocumentRequest, GetDocumentVersionRequest, GetDocumentsRequest,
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

    /// Archive status as seen by `role` through GetDocument, GetDocumentVersion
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
            .get_document_version(as_role(
                role,
                GetDocumentVersionRequest {
                    document_id,
                    version_number: 1,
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
    test_support::enable_profile_modules(&pool, &profile_name, &["documents_text"]).await;
    let template = register_document_template_version(
        &pool,
        DocumentTemplateVersionInput {
            pdf_layout: None,
            template_name: format!("invoice_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "sales_invoice".into(),
            format: DocumentFormat::PlainText,
            source_code: "Invoice {{invoice.number}}".into(),
            renderer_version: server::modules::documents_text::template::VERSION.into(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            profile_name: profile_name.clone(),
            template_name: template.template_name.clone(),
            template_version_id: template.id,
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
        db_pool: pool.pool().clone(),
    };
    let unarchived = vec![(None, String::new()); 3];

    // legal_archive disabled: no archive status even for the archivist.
    assert_eq!(statuses(&service, &archivist, &profile_name, document_id).await, unarchived);

    test_support::enable_profile_modules(&pool, &profile_name, &["legal_archive"]).await;
    assert_eq!(statuses(&service, &archivist, &profile_name, document_id).await, unarchived);

    let db = server::db::DatabaseContext::uncached(pool.pool().clone());
    finalize_document(&pool, FinalizeDocumentInput {
        profile_name: profile_name.clone(),
        document_run_id: document_id,
        expected_version_number: 1,
    }).await.unwrap();
    let entry = server::modules::legal_archive::service::store_document(
        &db,
        common::proto::kompress::legal_archive::StoreDocumentRequest {
            profile_name: profile_name.clone(),
            document_id,
            expected_version_number: 1,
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
        test_support::enable_profile_modules(&pool, &profile, &[format.module_id()]).await;
        let template = register_document_template_version(
            &pool,
            DocumentTemplateVersionInput {
                pdf_layout: None,
                template_name: template_name.clone(),
                input_table_name: "invoices".into(),
                format,
                source_code: match format {
                    DocumentFormat::Typst => {
                        "#let kompress_fields = (\"invoice.number\", \"buyer.name\")".into()
                    }
                    DocumentFormat::PlainText => "{{invoice.number}} / {{buyer.name}}".into(),
                },
                renderer_version: match format {
                    DocumentFormat::Typst => "typst 0.13.1".into(),
                    DocumentFormat::PlainText => {
                        server::modules::documents_text::template::VERSION.into()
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
                profile_name: profile.clone(),
                template_name: template_name.clone(),
                template_version_id: template.id,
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
                ("Buyer", Kind::Link(LinkValue { id: shared.record_id, version: None })),
            ],
        )
        .await;
        let service = server::documents::grpc::DocumentDataServiceImpl {
            db_pool: pool.pool().clone(),
        };
        let prepared = service.prepare_document(test_support::superadmin_request(PrepareDocumentRequest {
            profile_name: profile.clone(),
            template_name: template_name.clone(),
            expected_template_version_id: template.id,
            record_id: invoice.record_id,
        })).await.unwrap().into_inner();
        assert_eq!(prepared.linked_records, 1);
        assert_eq!(prepared.source_records, vec![invoice.clone(), shared.clone()]);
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
        finalize_document(
            &pool,
            FinalizeDocumentInput {
                profile_name: profile.clone(),
                document_run_id: run_id,
                expected_version_number: 1,
            },
        )
        .await
        .unwrap();
        let issued = get_latest_snapshot_for_run(&pool, &profile, run_id).await.unwrap().unwrap();
        assert_eq!(issued.data, prepared_data);
        assert_eq!(issued.source_records[1].row_version, Some(if format == DocumentFormat::Typst { 1 } else { 2 }));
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
            &[("Final document", Kind::Link(LinkValue { id: run_id, version: None }))],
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
        assert_eq!(
            reference.resolved_links["Final document"]
                .saved
                .as_ref()
                .unwrap()
                .version,
            1
        );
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
        assert_eq!(contract["modules"], json!([format.module_id()]));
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
                                kind: Some(Kind::Link(LinkValue { id: run_id, version: None })),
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
        test_support::enable_profile_modules(&pool, profile, &["documents_text"]).await;
    }
    let template = register_document_template_version(
        &pool,
        DocumentTemplateVersionInput {
            pdf_layout: None,
            template_name: format!("shared_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "invoices".into(),
            format: DocumentFormat::PlainText,
            source_code: "Invoice {{invoice.number}}".into(),
            renderer_version: server::modules::documents_text::template::VERSION.into(),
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
                profile_name: profile.clone(),
                template_name: template.template_name.clone(),
                template_version_id: template.id,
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
            get_snapshot_version_for_run(&pool, profile, other.document_run_id, Some(1))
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
            finalize_document(
                &pool,
                FinalizeDocumentInput {
                    profile_name: profile.clone(),
                    document_run_id: other.document_run_id,
                    expected_version_number: 1,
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
            .version_number,
        2
    );
    assert_eq!(
        get_latest_snapshot_for_run(&pool, &profiles[1], drafts[1].document_run_id)
            .await
            .unwrap()
            .unwrap()
            .version_number,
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
    let input = FinalizeDocumentInput {
        profile_name: profiles[0].clone(),
        document_run_id: first.document_run_id,
        expected_version_number: 2,
    };
    let (left, right) = tokio::join!(
        finalize_document(&pool, input.clone()),
        finalize_document(&pool, input)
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
    test_support::enable_profile_modules(&pool, &empty, &["documents_text"]).await;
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
    test_support::enable_profile_modules(&pool, &empty, &["documents_text"]).await;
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
async fn source_edits_preserve_issued_documents_and_versioned_links() {
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::tables_data::{GetTableDataRequest, PostTableDataRequest};

    let pool = setup_isolated_db().await;
    server::db::migrate(pool.pool()).await.unwrap();
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&pool, &profile, &["documents_text"]).await;
    let template = register_document_template_version(
        &pool,
        DocumentTemplateVersionInput {
            pdf_layout: None,
            template_name: format!("frozen_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "invoices".into(),
            format: DocumentFormat::PlainText,
            source_code: "Invoice {{invoice.number}}".into(),
            renderer_version: server::modules::documents_text::template::VERSION.into(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            profile_name: profile.clone(),
            template_name: template.template_name.clone(),
            template_version_id: template.id,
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

    let revision = |expected_version_number| FinalizeDocumentInput {
        profile_name: profile.clone(),
        document_run_id: draft.document_run_id,
        expected_version_number,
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
            kind: Some(Kind::Link(LinkValue { id: draft.document_run_id, version: None })),
        })]),
    };
    let rejected = server::tables_data::post_table_data(&pool, reference(), &indexer).await.unwrap_err();
    assert_eq!(rejected.metadata().get("kompress-message-key").unwrap(), "server-document-link-draft");

    assert!(discard_document_draft(&pool, revision(1)).await.is_err());
    finalize_document(&pool, revision(1)).await.unwrap();
    let issued = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(issued.source_records[0].row_version, Some(1));
    assert_eq!(issued.history[0].template_version, Some(1));
    edit_source(&pool, &source, "Number", "F-2").await;
    let edited = get_snapshot_version_for_run(&pool, &profile, draft.document_run_id, Some(2)).await.unwrap().unwrap();
    assert_eq!((edited.document_version, edited.draft_version), (2, 1));
    assert!(finalize_document(&pool, revision(1)).await.is_err());

    use common::proto::kompress::document_data::{PrepareDocumentRequest, document_data_service_server::DocumentDataService};
    let service = server::documents::grpc::DocumentDataServiceImpl { db_pool: pool.pool().clone() };
    let lookup = || test_support::superadmin_request(PrepareDocumentRequest {
        profile_name: profile.clone(),
        template_name: template.template_name.clone(),
        expected_template_version_id: template.id,
        record_id: inserted.inserted_id,
    });
    let printable = service.get_record_document(lookup()).await.unwrap().into_inner().document.unwrap();
    assert_eq!(printable.snapshot_id, draft.id);
    let output = server::documents::get_document_output(&pool, &profile, draft.document_run_id, 1).await.unwrap();
    assert_eq!(output.content, b"Invoice F-1");
    assert!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, edited.version_number).await.is_err());

    let with_snapshot = |id| {
        let mut request = reference();
        request.data.insert("Snapshot".into(), CellValue {
            kind: Some(Kind::Link(LinkValue { id, version: None })),
        }.into());
        request
    };
    let rejected = server::tables_data::post_table_data(&pool, with_snapshot(edited.id), &indexer).await.unwrap_err();
    assert_eq!(rejected.metadata().get("kompress-message-key").unwrap(), "server-document-link-draft");
    let first_link = server::tables_data::post_table_data(&pool, with_snapshot(draft.id), &indexer).await.unwrap();
    let during = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(during.id, draft.id);
    assert_eq!(during.history.last().unwrap().last_revision, edited.version_number);
    assert!(!during.history.last().unwrap().finalized);

    // Two issues can pin the same locked input, including a layout-only change.
    let read_invoice = || server::tables_data::get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), id: source.record_id,
    });
    let row = read_invoice().await.unwrap();
    let locked = server::tables_data::freeze_row(
        &pool, &profile, "invoices", source.record_id, row.data["row_revision"].parse().unwrap(), None, "review",
    ).await.unwrap();
    let protected = read_invoice().await.unwrap().data;
    finalize_document(&pool, revision(edited.version_number)).await.unwrap();
    assert_eq!(read_invoice().await.unwrap().data, protected);
    let printable = service.get_record_document(lookup()).await.unwrap().into_inner().document.unwrap();
    assert_eq!(printable.snapshot_id, edited.id);
    assert_eq!(printable.document_id, draft.document_run_id);
    assert_eq!(printable.document_version, 2);
    assert_eq!(printable.history.len(), 2);
    let rows = server::documents::list_documents(&pool, &profile, None, None, None, None, 10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].data["invoice"]["number"], "F-2");
    let original = get_snapshot_version_for_run(&pool, &profile, draft.document_run_id, Some(1)).await.unwrap().unwrap();
    assert_eq!(original.state, DocumentState::Finalized);
    assert_eq!(original.data, draft.data);
    let second_link = server::tables_data::post_table_data(&pool, reference(), &indexer).await.unwrap();
    assert_eq!(printable.source_records[0].row_version, Some(2));
    assert_eq!(printable.history[1].template_version, Some(1));

    let layout = |source: &str| DocumentTemplateVersionInput {
        template_name: template.template_name.clone(),
        input_table_name: "invoices".into(),
        format: DocumentFormat::PlainText,
        source_code: source.into(),
        renderer_version: common::text_template::VERSION.into(),
        pdf_layout: None,
        created_by: None,
    };
    let apply = |id| ApplyInvoiceTemplateTableRequest {
        profile_name: profile.clone(),
        template_name: template.template_name.clone(),
        template_version_id: id,
        tables: vec![],
        field_bindings: vec![],
    };
    let incompatible = register_document_template_version(&pool, layout("{{other}}")).await.unwrap();
    assert!(apply_invoice_template_table(&pool, apply(incompatible.id)).await.is_err());
    let alternate = register_document_template_version(&pool, layout("New {{invoice.number}}")).await.unwrap();
    assert_eq!(alternate.version, 0);
    apply_invoice_template_table(&pool, apply(alternate.id)).await.unwrap();
    let unchanged = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(unchanged.history.len(), 2);
    let held = refresh_document_draft(&pool, revision(edited.version_number), Some(alternate.id), None).await.unwrap();
    assert_eq!(held.id, edited.id);
    assert_eq!(held.history.len(), 2);
    server::tables_data::unfreeze_row(
        &pool, &profile, "invoices", source.record_id, locked.row_revision, None, "change design",
    ).await.unwrap();
    let preview = refresh_document_draft(&pool, revision(edited.version_number), Some(alternate.id), None).await.unwrap();
    assert_eq!(preview.template_version_id, alternate.id);
    assert_eq!(preview.data, edited.data);
    assert_eq!(preview.state, DocumentState::Draft);
    assert!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, preview.version_number).await.is_err());
    let restored = discard_document_draft(&pool, revision(preview.version_number)).await.unwrap();
    assert_eq!(restored.id, edited.id);
    let next = refresh_document_draft(&pool, revision(edited.version_number), Some(alternate.id), None).await.unwrap();
    assert!(next.version_number > preview.version_number);
    assert!(finalize_document(&pool, revision(preview.version_number)).await.is_err());
    let row = read_invoice().await.unwrap();
    let locked = server::tables_data::freeze_row(
        &pool, &profile, "invoices", source.record_id, row.data["row_revision"].parse().unwrap(), None, "reviewed",
    ).await.unwrap();
    let protected = read_invoice().await.unwrap().data;
    finalize_document(&pool, revision(next.version_number)).await.unwrap();
    let third = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(third.document_version, 3);
    assert_eq!(third.source_records[0].row_version, Some(2));
    assert_eq!(third.history[2].template_version, Some(2));
    assert_eq!(read_invoice().await.unwrap().data, protected);
    server::tables_data::unfreeze_row(
        &pool, &profile, "invoices", source.record_id, locked.row_revision, None, "reviewed",
    ).await.unwrap();
    assert_eq!(refresh_document_draft(&pool, revision(third.version_number), None, None).await.unwrap().id, third.id);
    assert_eq!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, edited.version_number)
        .await.unwrap().content, b"Invoice F-2");
    assert_eq!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, third.version_number)
        .await.unwrap().content, b"New F-2");
    let new_link = server::tables_data::post_table_data(&pool, reference(), &indexer).await.unwrap();
    for (row, issue) in [(first_link, 1), (second_link, 2), (new_link, 3)] {
        let linked = server::tables_data::get_table_data(&pool, GetTableDataRequest {
            profile_name: profile.clone(), table_name: "references_to_documents".into(), id: row.inserted_id,
        }).await.unwrap();
        let link = &linked.resolved_links["Issued document"];
        assert_eq!(link.saved.as_ref().unwrap().version, issue);
        assert_eq!(link.newer.as_ref().map(|value| value.version), (issue < 3).then_some(3));
    }

    let latest = register_document_template_version(&pool, layout("Final {{invoice.number}}")).await.unwrap();
    apply_invoice_template_table(&pool, apply(latest.id)).await.unwrap();
    edit_source(&pool, &source, "Number", "F-3").await;
    let pending = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(pending.id, third.id);
    let stale = pending.history.last().unwrap().last_revision;
    let pending = get_snapshot_version_for_run(&pool, &profile, draft.document_run_id, Some(stale)).await.unwrap().unwrap();
    assert_eq!(pending.template_version_id, alternate.id);
    edit_source(&pool, &source, "Number", "F-2").await;
    let reverted = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(reverted.history.len(), 3);
    edit_source(&pool, &source, "Number", "F-4").await;
    let fourth = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    let working = revision(fourth.history.last().unwrap().last_revision);
    assert!(refresh_document_draft(&pool, working.clone(), Some(alternate.id), None).await.is_err());
    let same = refresh_document_draft(&pool, working.clone(), None, None).await.unwrap();
    assert_eq!(same.template_version_id, alternate.id);
    assert_eq!(same.version_number, working.expected_version_number);
    let updated = refresh_document_draft(&pool, working, Some(latest.id), None).await.unwrap();
    assert_eq!(updated.data["invoice"]["number"], "F-4");
    assert_eq!(updated.template_version_id, latest.id);
    assert!(finalize_document(&pool, revision(stale)).await.is_err());
    finalize_document(&pool, revision(updated.version_number)).await.unwrap();
    let fourth = get_latest_snapshot_for_run(&pool, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(fourth.document_version, 4);
    assert_eq!(fourth.source_records[0].row_version, Some(3));
    assert_eq!(server::documents::get_document_output(&pool, &profile, draft.document_run_id, third.version_number)
        .await.unwrap().content, b"New F-2");
    let versions: Vec<_> = fourth.history.iter()
        .map(|issue| (issue.document_version, issue.row_version, issue.template_version))
        .collect();
    assert_eq!(versions, [
        (1, Some(1), Some(1)),
        (2, Some(2), Some(1)),
        (3, Some(2), Some(2)),
        (4, Some(3), Some(3)),
    ]);
    let reused = register_document_template_version(&pool, layout("New {{invoice.number}}")).await.unwrap();
    assert_eq!((reused.id, reused.version), (alternate.id, 2));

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
            &[format.module_id(), "legal_archive"],
        )
        .await;
        let template = register_document_template_version(
            &pool,
            DocumentTemplateVersionInput {
                pdf_layout: None,
                template_name: format!("archived_{}", uuid::Uuid::new_v4().simple()),
                input_table_name: "invoices".into(),
                format,
                source_code: match format {
                    DocumentFormat::Typst => "#let kompress_fields = (\"invoice.number\",)".into(),
                    DocumentFormat::PlainText => "Invoice {{invoice.number}}".into(),
                },
                renderer_version: match format {
                    DocumentFormat::Typst => "typst 0.13.1".into(),
                    DocumentFormat::PlainText => {
                        server::modules::documents_text::template::VERSION.into()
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
                profile_name: profile.clone(),
                template_name: template.template_name.clone(),
                template_version_id: template.id,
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
        let request = |expected_version_number| StoreDocumentRequest {
            profile_name: profile.clone(),
            document_id: generated.document_run_id,
            expected_version_number,
            ..Default::default()
        };
        let revision = |expected_version_number| FinalizeDocumentInput {
            profile_name: profile.clone(),
            document_run_id: generated.document_run_id,
            expected_version_number,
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
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool).await.unwrap();
        let reviewed = RenderInput {
            snapshot_id: generated.id,
            template_version_id: template.id,
            template_source: &template.source_code,
            data_json: &generated.data.to_string(),
        };
        let mut swapped = reviewed.rendered_pdf(b"%PDF-1.7\nA-1\n%%EOF".to_vec(), template.renderer_version.clone());
        swapped.content = b"%PDF-1.7\nB-2\n%%EOF".to_vec();
        for invalid in [
            reviewed.rendered_pdf(b"%PDF-1.7\n%%EOF".to_vec(), "wrong version".into()),
            reviewed.rendered_pdf(b"%PDF-1.7 truncated".to_vec(), template.renderer_version.clone()),
            swapped,
        ] {
            assert!(server::documents::finalize_document(&pool, revision(1), actor, Some(invalid)).await.is_err());
            assert!(server::documents::get_document_output(&pool, &profile, run, 1).await.is_err());
        }
        if format == DocumentFormat::Typst {
            assert!(server::documents::finalize_document(&pool, revision(1), actor, None).await.is_err());
        }
        finalize_document(&pool, revision(1)).await.unwrap();
        let original = server::documents::get_document_output(&pool, &profile, run, 1).await.unwrap();
        assert_eq!(archived(&db, &profile).await, 0);
        edit_source(&pool, &invoice, "Number", "A-1 updated").await;
        let pending = get_latest_snapshot_for_run(&pool, &profile, run).await.unwrap().unwrap();
        assert_eq!(pending.id, generated.id);
        assert_eq!(pending.history.len(), 2);
        assert!(!pending.history[1].finalized);
        assert!(store_document(&db, request(2), None).await.is_err());
        assert!(server::documents::get_document_output(&pool, &profile, run, 2).await.is_err());

        let first = store_document(&db, request(1), None).await.unwrap();
        assert_eq!(first.content, original.content);
        assert_eq!(first.content_sha256, original.output_sha256);
        assert_eq!(archived(&db, &profile).await, 1);
        if format == DocumentFormat::Typst {
            assert_eq!(first.content, b"%PDF-1.7\nrevision 1\n%%EOF\n");
            let old = reviewed.rendered_pdf(first.content.clone(), template.renderer_version.clone());
            let error = server::documents::finalize_document(&pool, revision(2), actor, Some(old)).await.unwrap_err();
            assert_eq!(error.downcast_ref::<tonic::Status>().unwrap().code(), tonic::Code::FailedPrecondition);
            assert!(server::documents::get_document_output(&pool, &profile, run, 2).await.is_err());
        } else {
            assert_eq!(first.content, b"Invoice A-1");
        }
        finalize_document(&pool, revision(2)).await.unwrap();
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
        assert_eq!(reopened.history.len(), 3);
        assert!(!reopened.history[2].finalized);
        let metadata: serde_json::Value = serde_json::from_str(&first.metadata_json).unwrap();
        match format {
            DocumentFormat::Typst => {
                assert!(first.search_text.contains("A-1"), "{}", first.search_text);
                assert_eq!(metadata["render_provenance"], "client_supplied");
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
        let row = read_second().await.unwrap();
        server::tables_data::seal_row(
            &pool, &profile, "invoices", second.record_id, row.data["row_revision"].parse().unwrap(), None, "final",
        ).await.unwrap();
        let sealed = read_second().await.unwrap().data;
        finalize_document(&pool, FinalizeDocumentInput {
            profile_name: profile.clone(),
            document_run_id: other.document_run_id,
            expected_version_number: other.version_number,
        }).await.unwrap();
        assert_eq!(read_second().await.unwrap().data, sealed);
        let issued = get_latest_snapshot_for_run(&pool, &profile, other.document_run_id).await.unwrap().unwrap();
        assert_eq!(issued.source_records[0].row_version, Some(1));
        let matches = server::documents::list_documents(
            &pool, &profile, None, Some(&profile), Some("invoices"), Some(invoice.record_id), 1,
        ).await.unwrap();
        assert_eq!(matches[0].id, current.id);
        let supplied = store_document(
            &db,
            StoreDocumentRequest {
                document_id: other.document_run_id,
                search_text: "  supplied words  ".into(),
                ..request(other.version_number)
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(supplied.search_text, "supplied words");
    }
}

#[tokio::test]
async fn finalized_runs_and_snapshots_are_immutable_in_database() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&pool, &profile, &["documents_text"]).await;
    let template = register_document_template_version(
        &pool,
        DocumentTemplateVersionInput {
            pdf_layout: None,
            template_name: format!("immutable_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "invoices".into(),
            format: DocumentFormat::PlainText,
            source_code: "Invoice {{invoice.number}}".into(),
            renderer_version: server::modules::documents_text::template::VERSION.into(),
            created_by: None,
        },
    )
    .await
    .unwrap();
    apply_invoice_template_table(
        &pool,
        ApplyInvoiceTemplateTableRequest {
            profile_name: profile.clone(),
            template_name: template.template_name.clone(),
            template_version_id: template.id,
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
    assert_eq!(revised.version_number, snapshot.version_number + 1);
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

    finalize_document(
        &pool,
        FinalizeDocumentInput {
            profile_name: profile.clone(),
            document_run_id: snapshot.document_run_id,
            expected_version_number: revised.version_number,
        },
    )
    .await
    .unwrap();
    for statement in [
        "UPDATE doc_draft_cycles SET issued_output = NULL WHERE document_run_id = $1 AND schema_id = $2",
        "UPDATE doc_draft_cycles SET output_sha256 = 'tampered' WHERE document_run_id = $1 AND schema_id = $2",
        "UPDATE doc_draft_cycles SET invoice_validation = 'tampered' WHERE document_run_id = $1 AND schema_id = $2",
        "UPDATE doc_draft_cycles SET invoice_validation_sha256 = 'tampered' WHERE document_run_id = $1 AND schema_id = $2",
        "UPDATE doc_draft_cycles SET corrects_xml_sha256 = 'tampered' WHERE document_run_id = $1 AND schema_id = $2",
        "UPDATE doc_draft_cycles SET invoice_correction = 'tampered' WHERE document_run_id = $1 AND schema_id = $2",
        "UPDATE doc_draft_cycles SET invoice_correction_sha256 = 'tampered' WHERE document_run_id = $1 AND schema_id = $2",
        "UPDATE doc_runs SET finalized_at = NULL WHERE id = $1 AND schema_id = $2",
        "UPDATE doc_runs SET version = version + 1 WHERE id = $1 AND schema_id = $2",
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
    let finalized: bool = sqlx::query_scalar(
        "SELECT finalized_at IS NOT NULL FROM doc_runs WHERE id = $1 AND schema_id = $2",
    )
    .bind(snapshot.document_run_id)
    .bind(snapshot.schema_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(finalized);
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
        row_version: None,
        via: None,
        collection_link_column_id: None,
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
    test_support::enable_profile_modules(&db, &profile, &["documents_text"]).await;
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
    let link = |id| Kind::Link(LinkValue { id, version: None });
    let country = insert_source_row(&db, &profile, "countries", &[("C.Name", Kind::Text("Slovensko".into()))]).await;
    let customer = insert_source_row(&db, &profile, "customers", &[
        ("Name", Kind::Text("ABC".into())), ("Country", link(country.record_id)),
    ]).await;
    let order = insert_source_row(&db, &profile, "orders", &[
        ("Number", Kind::Text("123".into())), ("Buyer", link(customer.record_id)),
    ]).await;
    for (path, valid) in [("orders.Buyer.Name.country", false), (r#"orders.Buyer.Country."C.Name""#, true)] {
        let template = register_document_template_version(&db, DocumentTemplateVersionInput {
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
            profile_name: profile.clone(),
            template_name: template.template_name.clone(),
            template_version_id: template.id,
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
        let service = server::documents::grpc::DocumentDataServiceImpl { db_pool: db.pool().clone() };
        let prepared = service.prepare_document(test_support::superadmin_request(PrepareDocumentRequest {
            profile_name: profile.clone(),
            template_name: template.template_name,
            expected_template_version_id: template.id,
            record_id: invoice.record_id,
        })).await.unwrap().into_inner();
        let expected = json!({"orders": {"Buyer": {"Country": {"C.Name": "Slovensko"}}}});
        assert_eq!(serde_json::from_str::<serde_json::Value>(&prepared.data_json).unwrap(), expected);
        assert_eq!(prepared.source_records, vec![invoice, order.clone(), customer.clone(), country.clone()]);
        let drafts = server::documents::list_documents(&db, &profile, None, None, None, None, 10).await.unwrap();
        assert_eq!(drafts.len(), 1);
        assert_eq!(drafts[0].data, expected);

        // Only the invoice-to-order hop is COPIED. Neither the order nor
        // customer has a saved snapshot, and Country is not a label field.
        edit_source(&db, &country, "C.Name", "Changed country").await;
        let revision = FinalizeDocumentInput {
            profile_name: profile.clone(),
            document_run_id: drafts[0].document_run_id,
            expected_version_number: drafts[0].version_number,
        };
        let refreshed = refresh_document_draft(&db, revision.clone(), None, None).await.unwrap();
        assert_eq!(refreshed.id, drafts[0].id);
        assert_eq!(refreshed.data, expected);
        finalize_document(&db, revision).await.unwrap();
        let issued = get_latest_snapshot_for_run(&db, &profile, drafts[0].document_run_id)
            .await.unwrap().unwrap();
        assert_eq!(issued.data, expected);
        assert_eq!(issued.source_records[3].row_version, Some(1));
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_bound_lookup_requires_buyer_access_and_keeps_the_reviewed_buyer_on_lock() {
    use common::proto::kompress::document_data::{
        ListEnabledDocumentTemplatesRequest, PrepareDocumentRequest,
        document_data_service_server::DocumentDataService,
    };
    use common::proto::kompress::table_definition::{LinkMode, LinkedValueDefinition};
    use server::auth::{middleware::AuthenticatedUser, rbac};
    use server::documents::grpc::DocumentDataServiceImpl;

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents_text"]).await;
    post_table_definition(&db, PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: "buyers".into(),
        columns: vec![ColumnDefinition { name: "Name".into(), field_type: "text".into(), ..Default::default() }],
        row_display_columns: vec!["Name".into()],
        ..Default::default()
    }).await.unwrap();
    let template = register_document_template_version(&db, DocumentTemplateVersionInput {
        template_name: format!("invoice_{}", uuid::Uuid::new_v4().simple()),
        input_table_name: "invoices".into(),
        format: DocumentFormat::PlainText,
        source_code: "Buyer {{buyer.name}}".into(),
        renderer_version: common::text_template::VERSION.into(),
        pdf_layout: None,
        created_by: None,
    }).await.unwrap();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        profile_name: profile.clone(),
        template_name: template.template_name.clone(),
        template_version_id: template.id,
        tables: vec![InvoiceTemplateTableDefinition {
            collection_path: String::new(),
            definition: Some(PostTableDefinitionRequest {
                profile_name: profile.clone(),
                table_name: "invoices".into(),
                columns: vec![
                    ColumnDefinition {
                        name: "Buyer".into(), field_type: "link(buyers)".into(),
                        link_mode: LinkMode::Lookup as i32, ..Default::default()
                    },
                    ColumnDefinition {
                        name: "Buyer name".into(),
                        linked_value: Some(LinkedValueDefinition {
                            link_column: "Buyer".into(), source_column: "Name".into(),
                            mode: LinkMode::Lookup as i32, overridable: false,
                        }),
                        ..Default::default()
                    },
                ],
                row_display_columns: vec!["Buyer".into()],
                ..Default::default()
            }),
        }],
        field_bindings: vec![regular_binding("buyer.name", "", "Buyer name")],
    }).await.unwrap();
    let buyer = insert_source_row(&db, &profile, "buyers", &[("Name", Kind::Text("First".into()))]).await;
    let invoice = insert_source_row(&db, &profile, "invoices", &[
        ("Buyer", Kind::Link(LinkValue { id: buyer.record_id, version: None })),
    ]).await;
    let draft = automatic_document(&db, &profile, &template.template_name, invoice.record_id).await;
    assert_eq!(draft.data["buyer"]["name"], "First");
    assert_eq!(draft.source_records, vec![invoice.clone(), buyer.clone()]);

    let role = format!("invoice_reader_{}", uuid::Uuid::new_v4().simple());
    sqlx::query("INSERT INTO roles (name, kind, built_in, parent) VALUES ($1, 'data', FALSE, NULL)")
        .bind(&role).execute(&db).await.unwrap();
    let service = DocumentDataServiceImpl { db_pool: db.pool().clone() };
    for (table, visible) in [("invoices", false), ("buyers", true)] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, 'read')")
            .bind(&role).bind(format!("data:{profile}/{table}")).execute(&db).await.unwrap();
        rbac::reload(&db).await.unwrap();
        let mut list = test_support::superadmin_request(ListEnabledDocumentTemplatesRequest {
            profile_name: profile.clone(),
        });
        list.extensions_mut().get_mut::<AuthenticatedUser>().unwrap().role = role.clone();
        let templates = service.list_enabled_document_templates(list).await.unwrap().into_inner().templates;
        assert_eq!(!templates.is_empty(), visible);
        let mut prepare = test_support::superadmin_request(PrepareDocumentRequest {
            profile_name: profile.clone(), template_name: template.template_name.clone(),
            expected_template_version_id: template.id, record_id: invoice.record_id,
        });
        prepare.extensions_mut().get_mut::<AuthenticatedUser>().unwrap().role = role.clone();
        let result = service.prepare_document(prepare).await;
        if visible {
            assert_eq!(result.unwrap().into_inner().source_records, draft.source_records);
            assert_eq!(templates[0].field_bindings[0].column_name, "Buyer name");
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::PermissionDenied);
        }
    }

    let revision = |expected_version_number| FinalizeDocumentInput {
        profile_name: profile.clone(), document_run_id: draft.document_run_id, expected_version_number,
    };
    edit_source(&db, &buyer, "Name", "Reviewed").await;
    let conflict = finalize_document(&db, revision(1)).await.unwrap_err();
    assert_eq!(conflict.downcast_ref::<tonic::Status>().unwrap().code(), tonic::Code::Aborted);
    let reviewed = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(reviewed.data["buyer"]["name"], "Reviewed");
    let row = server::tables_data::get_table_data(&db, common::proto::kompress::tables_data::GetTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), id: invoice.record_id,
    }).await.unwrap();
    let locked = server::tables_data::freeze_row(
        &db, &profile, "invoices", invoice.record_id, row.data["row_revision"].parse().unwrap(), None, "review",
    ).await.unwrap();
    edit_source(&db, &buyer, "Name", "Later").await;
    let retained = refresh_document_draft(&db, revision(reviewed.version_number), None, None).await.unwrap();
    assert_eq!(retained.data, reviewed.data);
    // Simulate the database clock moving backwards between lock and issue.
    let held: jiff_sqlx::Timestamp = sqlx::query_scalar(
        "UPDATE table_row_locks SET held_since = clock_timestamp() + INTERVAL '1 hour'
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3 RETURNING held_since",
    ).bind(draft.schema_id).bind(invoice.table_def_id).bind(invoice.record_id).fetch_one(&db).await.unwrap();
    let finalized = finalize_document(&db, revision(retained.version_number)).await.unwrap();
    assert!(finalized >= held.to_jiff());
    let run_at: jiff_sqlx::Timestamp = sqlx::query_scalar("SELECT finalized_at FROM doc_runs WHERE schema_id = $1 AND id = $2")
        .bind(draft.schema_id).bind(draft.document_run_id).fetch_one(&db).await.unwrap();
    assert_eq!(run_at.to_jiff(), finalized);
    let issued = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(issued.state, DocumentState::Finalized);
    assert_eq!(issued.data, reviewed.data);
    assert_eq!(issued.source_records[1].record_id, buyer.record_id);
    let saved = server::tables_data::get_table_data_version_for_timezone(
        &db,
        common::proto::kompress::tables_data::GetTableDataVersionRequest {
            profile_name: profile.clone(), table_name: "buyers".into(),
            id: buyer.record_id, version: issued.source_records[1].row_version.unwrap(),
        },
        "UTC",
    ).await.unwrap();
    assert_eq!(saved.data["Name"], "Reviewed");
    server::tables_data::unfreeze_row(
        &db, &profile, "invoices", invoice.record_id, locked.row_revision, None, "reviewed",
    ).await.unwrap();
    assert_eq!(refresh_document_draft(&db, revision(issued.version_number), None, None).await.unwrap().id, issued.id);
}

#[tokio::test]
async fn lookup_refresh_preserves_the_layout_and_requires_review_before_issue() {
    use common::proto::kompress::table_definition::LinkMode;

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents_text"]).await;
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
    let layout = |text: &str| DocumentTemplateVersionInput {
        template_name: name.clone(),
        input_table_name: "invoices".into(),
        format: DocumentFormat::PlainText,
        source_code: text.into(),
        renderer_version: common::text_template::VERSION.into(),
        pdf_layout: None,
        created_by: None,
    };
    let original = register_document_template_version(&db, layout("Buyer {{buyer.name}}")).await.unwrap();
    let mut binding = regular_binding("buyer.name", "", "Buyer");
    binding.source_table_name = "buyers".into();
    binding.source_column_name = "Name".into();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        profile_name: profile.clone(), template_name: name.clone(), template_version_id: original.id,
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
        ("Buyer", Kind::Link(LinkValue { id: buyer.record_id, version: None })),
    ]).await;
    let draft = automatic_document(&db, &profile, &name, invoice.record_id).await;
    let revision = |expected_version_number| FinalizeDocumentInput {
        profile_name: profile.clone(), document_run_id: draft.document_run_id, expected_version_number,
    };
    assert_eq!(draft.data["buyer"]["name"], "First");
    let other = register_document_template_version(&db, layout("New {{buyer.name}}")).await.unwrap();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        profile_name: profile.clone(), template_name: name.clone(), template_version_id: other.id,
        tables: vec![], field_bindings: vec![],
    }).await.unwrap();

    edit_source(&db, &buyer, "Name", "Second").await;
    let preview = refresh_document_draft(&db, revision(1), None, None).await.unwrap();
    assert_eq!(preview.data["buyer"]["name"], "Second");
    assert_eq!(preview.template_version_id, original.id);
    assert_eq!(preview.version_number, 2);
    assert_eq!(refresh_document_draft(&db, revision(2), None, None).await.unwrap().id, preview.id);

    edit_source(&db, &buyer, "Name", "Third").await;
    let conflict = finalize_document(&db, revision(2)).await.unwrap_err();
    assert_eq!(conflict.downcast_ref::<tonic::Status>().unwrap().code(), tonic::Code::Aborted);
    let latest = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(latest.state, DocumentState::Draft);
    assert_eq!(latest.version_number, 3);
    assert_eq!(latest.data["buyer"]["name"], "Third");
    assert_eq!(latest.template_version_id, original.id);
    assert_eq!(latest.history[0].template_version, None);
    assert!(finalize_document(&db, revision(2)).await.is_err());
    finalize_document(&db, revision(3)).await.unwrap();
    let issued = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(issued.state, DocumentState::Finalized);
    assert_eq!(issued.history[0].template_version, Some(1));
    assert_eq!(issued.source_records[0].row_version, Some(1));
    assert_eq!(issued.source_records[1].row_version, Some(1));
    assert_eq!(refresh_document_draft(&db, revision(3), None, None).await.unwrap().id, issued.id);
    edit_source(&db, &buyer, "Name", "Fourth").await;
    let unchanged = get_latest_snapshot_for_run(&db, &profile, draft.document_run_id).await.unwrap().unwrap();
    assert_eq!(unchanged.history.len(), 1);
    let next = refresh_document_draft(&db, revision(3), None, None).await.unwrap();
    assert_eq!(next.state, DocumentState::Draft);
    assert_eq!((next.document_version, next.version_number), (2, 4));
    assert_eq!(next.template_version_id, original.id);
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
    let locked = server::tables_data::freeze_row(
        &db, &profile, "invoices", invoice.record_id, row.data["row_revision"].parse().unwrap(), None, "review",
    ).await.unwrap();
    edit_source(&db, &buyer, "Name", "Fifth").await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    server::tables_data::unfreeze_row(
        &db, &profile, "invoices", invoice.record_id, locked.row_revision, None, "reviewed",
    ).await.unwrap();
    assert_eq!(refresh_document_draft(&db, revision(3), None, None).await.unwrap().id, issued.id);
    let mut restore = common::proto::kompress::tables_data::LookupRestoreRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), ids: vec![invoice.record_id],
        preview_token: String::new(),
    };
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&db).await.unwrap();
    restore.preview_token = server::tables_data::preview_lookup_restore(&db, restore.clone(), actor, None)
        .await.unwrap().preview_token;
    server::tables_data::restore_lookups(&db, restore, actor, None, &indexer).await.unwrap();
    let restored = refresh_document_draft(&db, revision(3), None, None).await.unwrap();
    assert_eq!(restored.state, DocumentState::Draft);
    assert_eq!(restored.data["buyer"]["name"], "Fifth");
    assert_eq!(restored.template_version_id, original.id);
}

#[tokio::test]
#[serial_test::serial]
async fn issued_invoice_xml_preserves_the_reviewed_representation() {
    use common::proto::kompress::document_data::{
        DocumentRevisionRequest, FinalizeDocumentRequest, InvoiceXmlReview,
        document_data_service_server::DocumentDataService,
    };
    use common::proto::kompress::einvoicing::{self as api, einvoicing_server::Einvoicing};
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::xml::{PutXmlMappingRequest, XmlMapping, XmlMappingNode, xml_server::Xml};
    use server::auth::jwt::Claims;
    use server::documents::grpc::DocumentDataServiceImpl;
    use server::modules::{einvoicing::grpc::EinvoicingService, xml::grpc::XmlService};
    use test_support::superadmin_request;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    fn as_writer<T>(actor: uuid::Uuid, value: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(value);
        request.extensions_mut().insert(Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
        request
    }

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents_text", "xml", "einvoicing"]).await;
    let actor = test_support::data_writer(&db, &profile).await;
    let column = |name: &str, kind: &str| ColumnDefinition {
        name: name.into(), field_type: kind.into(), ..Default::default()
    };
    let table = |name: &str, columns: Vec<ColumnDefinition>| PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: name.into(),
        row_display_columns: vec![columns[0].name.clone()], columns, ..Default::default()
    };
    post_table_definition(&db, table("buyers", vec![column("Name", "text")])).await.unwrap();
    let buyer = insert_source_row(&db, &profile, "buyers", &[("Name", Kind::Text("A & B".into()))]).await;
    let template = register_document_template_version(&db, DocumentTemplateVersionInput {
        template_name: format!("xml_{}", uuid::Uuid::new_v4().simple()),
        input_table_name: "invoices".into(), format: DocumentFormat::PlainText,
        source_code: "{{number}} {{buyer.name}} {{date}} {{currency}} {{#lines}}{{price}}{{/lines}}".into(),
        renderer_version: common::text_template::VERSION.into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    let mut name = regular_binding("buyer.name", "", "Buyer");
    name.source_table_name = "buyers".into();
    name.source_column_name = "Name".into();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        profile_name: profile.clone(), template_name: template.template_name.clone(),
        template_version_id: template.id,
        tables: vec![
            InvoiceTemplateTableDefinition {
                collection_path: String::new(),
                definition: Some(table("invoices", vec![
                    column("Number", "text"), column("Issue date", "date"), column("Currency code", "text"),
                    ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column("Buyer", "link(buyers)") },
                    column("Private", "text"),
                ])),
            },
            InvoiceTemplateTableDefinition {
                collection_path: "lines[]".into(),
                definition: Some(table("lines", vec![
                    ColumnDefinition { currency: "EUR".into(), ..column("Price", "money") },
                    ColumnDefinition { required: true, ..column("Invoice", "link(invoices)") },
                ])),
            },
        ],
        field_bindings: vec![
            regular_binding("number", "", "Number"), name, regular_binding("date", "", "Issue date"),
            regular_binding("currency", "", "Currency code"), regular_binding("lines[].price", "lines[]", "Price"),
        ],
    }).await.unwrap();
    let invoice = insert_source_row(&db, &profile, "invoices", &[
        ("Number", Kind::Text("FA-1".into())),
        ("Buyer", Kind::Link(LinkValue { id: buyer.record_id, version: None })),
        ("Issue date", Kind::Temporal("2027-01-02".into())),
        ("Currency code", Kind::Text("USD".into())),
    ]).await;
    insert_source_row(&db, &profile, "lines", &[
        ("Invoice", Kind::Link(LinkValue { id: invoice.record_id, version: None })),
        ("Price", Kind::Money(common::proto::kompress::common::Money { amount: "10.5".into(), currency: "EUR".into() })),
    ]).await;
    edit_source(&db, &buyer, "Name", "Changed buyer").await;

    let (indexer_tx, _receiver) = tokio::sync::mpsc::channel(8);
    let documents = DocumentDataServiceImpl { db_pool: db.pool().clone() };
    let xml = XmlService { db_pool: db.clone(), indexer_tx: indexer_tx.clone() };
    let exchange = EinvoicingService { db_pool: db.clone(), indexer_tx };
    let node = |path: &str, column: &str| XmlMappingNode {
        path: path.into(), column: column.into(), ..Default::default()
    };
    let mapping = |extra| superadmin_request(PutXmlMappingRequest {
        mapping: Some(XmlMapping {
            profile_name: profile.clone(), name: "invoice".into(), table_name: "invoices".into(),
            root_element: "Invoice".into(),
            nodes: vec![
                node("ID", "Number"), node("Date", "Issue date"),
                XmlMappingNode { via_column: "Buyer".into(), ..node("Buyer", "Name") },
                XmlMappingNode { repeat_table: "lines".into(), ..node("Line", "Invoice") },
                node("Line/Price", "Price"),
                XmlMappingNode { via_column: "Invoice".into(), ..node("Line/Price/@currencyID", "Currency code") },
                extra,
            ],
            ..Default::default()
        }),
    });
    let layout = |label: &str| mapping(XmlMappingNode { value: label.into(), ..node("Layout", "") });
    xml.put_xml_mapping(layout("one")).await.unwrap();
    exchange.put_format(superadmin_request(api::PutFormatRequest {
        format: Some(api::Format {
            name: "Invoice".into(), root_element: "Invoice".into(),
            rules: vec![api::Rule {
                path: "ID".into(), required: true, severity: api::Severity::Error.into(), ..Default::default()
            }],
            ..Default::default()
        }),
    })).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    exchange.put_channel(superadmin_request(api::PutChannelRequest {
        channel: Some(api::Channel {
            profile_name: profile.clone(), name: "out".into(), format: "Invoice".into(), mapping: "invoice".into(),
            protocol: api::Protocol::HttpPost.into(), endpoint: format!("http://{}", listener.local_addr().unwrap()),
            ..Default::default()
        }),
    })).await.unwrap();
    let mismatched = automatic_document(&db, &profile, &template.template_name, invoice.record_id).await;
    let wrong = api::CheckDocumentRequest {
        profile_name: profile.clone(), channel: "out".into(),
        document_revision: Some(DocumentRevisionRequest {
            profile_name: profile.clone(), document_id: mismatched.document_run_id,
            expected_version_number: mismatched.version_number,
        }),
    };
    assert_eq!(exchange.check_document(as_writer(actor, wrong.clone())).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    edit_source(&db, &invoice, "Currency code", "EUR").await;
    let draft = automatic_document(&db, &profile, &template.template_name, invoice.record_id).await;
    assert_eq!(exchange.check_document(as_writer(actor, wrong)).await.unwrap_err().code(), tonic::Code::Aborted);
    let revision = DocumentRevisionRequest {
        profile_name: profile.clone(), document_id: draft.document_run_id, expected_version_number: draft.version_number,
    };
    let check = || as_writer(actor, api::CheckDocumentRequest {
        profile_name: profile.clone(), channel: "out".into(), document_revision: Some(revision.clone()),
    });
    let send = || as_writer(actor, api::SendDocumentRequest {
        profile_name: profile.clone(), channel: "out".into(), document_revision: Some(revision.clone()), ..Default::default()
    });
    let finalize = |review_sha256| as_writer(actor, FinalizeDocumentRequest {
        revision: Some(revision.clone()), pdf: None,
        invoice_xml: Some(InvoiceXmlReview { channel: "out".into(), review_sha256 }),
    });
    // XML defaults do not make a field outside the reviewed contract exportable.
    xml.put_xml_mapping(mapping(XmlMappingNode { value: "fallback".into(), ..node("Secret", "Private") })).await.unwrap();
    assert_eq!(exchange.check_document(check()).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    let fixed = |currency: &str, default: &str| {
        let mut request = layout("fixed");
        let nodes = &mut request.get_mut().mapping.as_mut().unwrap().nodes;
        nodes.iter_mut().find(|n| n.path == "Line/Price").unwrap().value = default.into();
        let label = nodes.iter_mut().find(|n| n.path == "Line/Price/@currencyID").unwrap();
        *label = XmlMappingNode { value: currency.into(), ..node("Line/Price/@currencyID", "") };
        request
    };
    xml.put_xml_mapping(fixed("EUR", "")).await.unwrap();
    assert!(exchange.check_document(check()).await.unwrap().into_inner().can_send);
    xml.put_xml_mapping(fixed("USD", "")).await.unwrap();
    assert_eq!(exchange.check_document(check()).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    xml.put_xml_mapping(fixed("EUR", "99.00")).await.unwrap();
    assert_eq!(exchange.check_document(check()).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    xml.put_xml_mapping(layout("one")).await.unwrap();
    let reviewed = exchange.check_document(check()).await.unwrap().into_inner();
    assert!(reviewed.can_send);
    assert!(reviewed.official_validation.is_none() && reviewed.issued_official_validation.is_none());
    assert!(reviewed.correction.is_none());
    assert!(reviewed.xml.contains("<Buyer>A &amp; B</Buyer>"));
    assert!(reviewed.xml.contains("<Price currencyID=\"EUR\">10.50</Price>"));
    assert!(reviewed.xml.contains("<Date>2027-01-02</Date>"));
    assert!(!reviewed.review_sha256.is_empty());
    let mut unversioned = check();
    unversioned.get_mut().document_revision = None;
    assert!(exchange.check_document(unversioned).await.is_err());
    let failed = tokio::time::timeout(std::time::Duration::from_secs(5), exchange.send_document(send())).await.unwrap();
    assert_eq!(failed.unwrap_err().code(), tonic::Code::FailedPrecondition);
    xml.put_xml_mapping(layout("two")).await.unwrap();
    let stale = documents.finalize_document(finalize(reviewed.review_sha256.clone())).await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    let after_error = automatic_document(&db, &profile, &template.template_name, invoice.record_id).await;
    assert_eq!(after_error.state, DocumentState::Draft);
    assert!(after_error.invoice_xml.is_none());
    assert!(documents.get_document_output(as_writer(actor, revision.clone())).await.is_err());

    xml.put_xml_mapping(layout("one")).await.unwrap();
    let review = exchange.check_document(check()).await.unwrap().into_inner();
    documents.finalize_document(finalize(review.review_sha256)).await.unwrap();
    let row = server::tables_data::get_table_data(&db, common::proto::kompress::tables_data::GetTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), id: invoice.record_id,
    }).await.unwrap();
    server::tables_data::unfreeze_row(
        &db, &profile, "invoices", invoice.record_id, row.data["row_revision"].parse().unwrap(), Some(actor), "correct number",
    ).await.unwrap();
    edit_source(&db, &invoice, "Number", "FA-2").await;
    xml.put_xml_mapping(layout("two")).await.unwrap();
    test_support::set_single_column_alias(&db, test_support::SingleColumnAliasChange {
        profile_name: profile.clone(), table_name: "invoices".into(),
        old_column_name: "Buyer".into(), new_column_name: "Customer".into(),
    }).await.unwrap();
    let output = documents.get_document_output(as_writer(actor, revision.clone())).await.unwrap().into_inner();
    assert_eq!(output.content, b"FA-1 A & B 2027-01-02 EUR 10.50");
    let issued = exchange.check_document(check()).await.unwrap().into_inner();
    assert_eq!(issued.xml, reviewed.xml);
    assert!(issued.official_validation.is_none() && issued.issued_official_validation.is_none());
    assert!(issued.correction.is_none());
    assert!(issued.xml.contains("<ID>FA-1</ID>"));
    let latest = automatic_document(&db, &profile, &template.template_name, invoice.record_id).await;
    let summary = latest.invoice_xml.unwrap();
    assert_eq!(summary.channel, "out");
    let mut denied = superadmin_request(check().into_inner());
    denied.extensions_mut().get_mut::<server::auth::middleware::AuthenticatedUser>()
        .unwrap().role = "no_invoice_access".into();
    assert_eq!(exchange.check_document(denied).await.unwrap_err().code(), tonic::Code::PermissionDenied);

    let next = latest.history.last().unwrap().last_revision;
    assert!(next > revision.expected_version_number);
    let mut next_check = check();
    next_check.get_mut().document_revision.as_mut().unwrap().expected_version_number = next;
    let changed = exchange.check_document(next_check).await.unwrap().into_inner();
    assert!(changed.xml.contains("<ID>FA-2</ID>"));
    assert!(changed.xml.contains("<Buyer>A &amp; B</Buyer>"));
    let mut next_issue = finalize(changed.review_sha256);
    next_issue.get_mut().revision.as_mut().unwrap().expected_version_number = next;
    documents.finalize_document(next_issue).await.unwrap();
    let original = exchange.check_document(check()).await.unwrap().into_inner();
    assert_eq!(original.xml, issued.xml);
    assert!(!original.can_send);
    assert!(exchange.send_document(send()).await.unwrap().into_inner().delivery.is_none());
    let next_revision = DocumentRevisionRequest { expected_version_number: next, ..revision.clone() };
    let send_latest = || {
        let mut request = send();
        request.get_mut().document_revision = Some(next_revision.clone());
        request
    };
    let summary = automatic_document(&db, &profile, &template.template_name, invoice.record_id).await.invoice_xml.unwrap();
    assert_eq!(summary.channel, "out");
    let received = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut input = BufReader::new(socket);
        let mut length = None;
        loop {
            let mut line = String::new();
            assert_ne!(input.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" { break; }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        let mut body = vec![0; length.unwrap()];
        input.read_exact(&mut body).await.unwrap();
        input.get_mut().write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n").await.unwrap();
        body
    });
    let delivery = exchange.send_document(send_latest()).await.unwrap().into_inner().delivery.unwrap();
    assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
    assert_eq!(delivery.document_sha256, summary.xml_sha256);
    assert_eq!(delivery.document_revision, Some(next_revision.clone()));
    assert_eq!(received.await.unwrap(), changed.xml.as_bytes());
    assert!(exchange.send_document(send_latest()).await.unwrap().into_inner().delivery.is_none());
}

#[tokio::test]
#[serial_test::serial]
async fn template_design_changes_keep_the_bound_data_and_the_invoice_xml() {
    use common::proto::kompress::document_data::{
        DocumentRevisionRequest, FinalizeDocumentRequest, InvoiceXmlReview,
        document_data_service_server::DocumentDataService,
    };
    use common::proto::kompress::einvoicing::{self as api, einvoicing_server::Einvoicing};
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest, LinkMode,
        PlanProfileBlueprintImportRequest,
    };
    use common::proto::kompress::xml::{PutXmlMappingRequest, XmlMapping, XmlMappingNode, xml_server::Xml};
    use server::documents::{DocumentDataSnapshotRow, list_document_template_field_bindings};
    use server::modules::{einvoicing::grpc::EinvoicingService, xml::grpc::XmlService};
    use server::table_definition::{
        copy_profile, export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
    };
    use test_support::superadmin_request;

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
    let node = |path: &str, column: &str| XmlMappingNode {
        path: path.into(), column: column.into(), ..Default::default()
    };
    for format in [DocumentFormat::PlainText, DocumentFormat::Typst] {
        let profile = unique_profile_name();
        test_support::enable_profile_modules(&db, &profile, &[format.module_id(), "xml", "einvoicing"]).await;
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
                DocumentFormat::Typst => (format!("#let kompress_fields = ({fields},)"), "typst 0.13.1".into()),
            };
            register_document_template_version(&db, DocumentTemplateVersionInput {
                template_name: name.clone(), input_table_name: "invoices".into(), format,
                source_code, renderer_version, pdf_layout: None, created_by: None,
            }).await.unwrap()
        };
        let apply = |version: i64| apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
            profile_name: profile.clone(), template_name: name.clone(), template_version_id: version,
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
            profile_name: profile.clone(), template_name: name.clone(), template_version_id: full.id,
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

        let (indexer_tx, _receiver) = tokio::sync::mpsc::channel(8);
        let xml = XmlService { db_pool: db.clone(), indexer_tx: indexer_tx.clone() };
        let exchange = EinvoicingService { db_pool: db.clone(), indexer_tx };
        xml.put_xml_mapping(superadmin_request(PutXmlMappingRequest {
            mapping: Some(XmlMapping {
                profile_name: profile.clone(), name: "invoice".into(), table_name: "invoices".into(),
                root_element: "Invoice".into(),
                nodes: vec![
                    node("ID", "Number"), node("Date", "Issue date"),
                    XmlMappingNode { via_column: "Buyer".into(), ..node("Buyer", "Name") },
                    XmlMappingNode { repeat_table: "lines".into(), ..node("Line", "Invoice") },
                    node("Line/Item", "Item"),
                ],
                ..Default::default()
            }),
        })).await.unwrap();
        let rules = format!("Design {name}");
        exchange.put_format(superadmin_request(api::PutFormatRequest {
            format: Some(api::Format {
                name: rules.clone(), root_element: "Invoice".into(),
                rules: vec![api::Rule {
                    path: "ID".into(), required: true, severity: api::Severity::Error.into(), ..Default::default()
                }],
                ..Default::default()
            }),
        })).await.unwrap();
        exchange.put_channel(superadmin_request(api::PutChannelRequest {
            channel: Some(api::Channel {
                profile_name: profile.clone(), name: "out".into(), format: rules, mapping: "invoice".into(),
                protocol: api::Protocol::HttpPost.into(), endpoint: "http://127.0.0.1:9".into(),
                ..Default::default()
            }),
        })).await.unwrap();
        let revision = |document: &DocumentDataSnapshotRow| DocumentRevisionRequest {
            profile_name: profile.clone(), document_id: document.document_run_id,
            expected_version_number: document.version_number,
        };
        let check = async |document: &DocumentDataSnapshotRow| {
            exchange.check_document(as_writer(writer, api::CheckDocumentRequest {
                profile_name: profile.clone(), channel: "out".into(),
                document_revision: Some(revision(document)),
            })).await.unwrap().into_inner()
        };
        let invoice = async |number: &str| {
            let invoice = insert_source_row(&db, &profile, "invoices", &[
                ("Number", Kind::Text(number.into())), ("Issue date", Kind::Temporal("2027-01-02".into())),
                ("Buyer", Kind::Link(LinkValue { id: buyer.record_id, version: None })),
            ]).await;
            insert_source_row(&db, &profile, "lines", &[
                ("Invoice", Kind::Link(LinkValue { id: invoice.record_id, version: None })),
                ("Item", Kind::Text("Mouse".into())),
            ]).await;
            invoice.record_id
        };

        let first = invoice("FA-1").await;
        let issued = automatic_document(&db, &profile, &name, first).await;
        assert_eq!(issued.data["number"], "FA-1");
        let second = invoice("FA-2").await;
        let reviewed = check(&issued).await;
        assert!(reviewed.xml.contains("<Buyer>A &amp; B</Buyer>"));
        assert!(reviewed.xml.contains("<Item>Mouse</Item>"));
        let issue_pdf = (format == DocumentFormat::Typst).then(|| RenderInput {
            snapshot_id: issued.id, template_version_id: full.id,
            template_source: &full.source_code, data_json: &issued.data.to_string(),
        }.rendered_pdf(b"%PDF-1.7\n%%EOF\n".to_vec(), full.renderer_version.clone()));
        let documents = server::documents::grpc::DocumentDataServiceImpl { db_pool: db.pool().clone() };
        documents.finalize_document(as_writer(writer, FinalizeDocumentRequest {
            revision: Some(revision(&issued)), pdf: issue_pdf,
            invoice_xml: Some(InvoiceXmlReview { channel: "out".into(), review_sha256: reviewed.review_sha256.clone() }),
        })).await.unwrap();
        let output = server::documents::get_document_output(
            &db, &profile, issued.document_run_id, issued.version_number,
        ).await.unwrap().content;
        let mut draft = automatic_document(&db, &profile, &name, second).await;
        let expected_data = draft.data.clone();
        let expected_xml = check(&draft).await.xml;
        assert!(expected_xml.contains("<ID>FA-2</ID>"));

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
            let held = refresh_document_draft(&db, FinalizeDocumentInput {
                profile_name: profile.clone(), document_run_id: issued.document_run_id,
                expected_version_number: issued.version_number,
            }, Some(version.id), None).await.unwrap();
            assert_eq!(held.id, issued.id);
            assert_eq!(held.history.len(), 1);
            draft = refresh_document_draft(&db, FinalizeDocumentInput {
                profile_name: profile.clone(), document_run_id: draft.document_run_id,
                expected_version_number: draft.version_number,
            }, Some(version.id), None).await.unwrap();
            assert_eq!(draft.template_version_id, version.id);
            assert_eq!(draft.data, expected_data);
            assert_eq!(check(&draft).await.xml, expected_xml);
            last = version.id;
        }
        let third = invoice("FA-2").await;
        let fresh = automatic_document(&db, &profile, &name, third).await;
        assert_eq!(fresh.template_version_id, last);
        assert_eq!(check(&fresh).await.xml, expected_xml);
        if format == DocumentFormat::PlainText {
            finalize_document(&db, FinalizeDocumentInput {
                profile_name: profile.clone(), document_run_id: fresh.document_run_id,
                expected_version_number: fresh.version_number,
            }).await.unwrap();
            let shown = server::documents::get_document_output(
                &db, &profile, fresh.document_run_id, fresh.version_number,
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

        // The issued document keeps its template, input, output and XML.
        let unchanged = get_latest_snapshot_for_run(&db, &profile, issued.document_run_id).await.unwrap().unwrap();
        assert_eq!((unchanged.id, unchanged.template_version_id), (issued.id, full.id));
        assert_eq!(unchanged.data, issued.data);
        assert_eq!(check(&issued).await.xml, reviewed.xml);
        assert_eq!(server::documents::get_document_output(
            &db, &profile, issued.document_run_id, issued.version_number,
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
            value["profile"][format.module_id()].clone()
        };
        let contract = documents_of(&blueprint);
        assert_eq!(contract["invoice_bindings"].as_array().unwrap().len(), 4);
        assert_eq!(documents_of(&export(&imported).await), contract);

        // Showing a removed field again needs no new mapping.
        apply(full.id).await.unwrap();
        assert_eq!(bindings(&profile, full.id).await, mapped);
        let restored = refresh_document_draft(&db, FinalizeDocumentInput {
            profile_name: profile.clone(), document_run_id: draft.document_run_id,
            expected_version_number: draft.version_number,
        }, Some(full.id), None).await.unwrap();
        assert_eq!(check(&restored).await.xml, expected_xml);
    }
}

#[tokio::test]
async fn issued_lines_keep_distinct_movements_for_the_same_product_version() {
    use common::proto::kompress::table_definition::{LedgerPostingDefinition, LedgerPostingDirection, LinkMode};
    use common::proto::kompress::tables_data::{GetTableDataVersionRequest, LedgerPositionRequest, tables_data_server::TablesData};

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents_text"]).await;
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
    let template = register_document_template_version(&db, DocumentTemplateVersionInput {
        template_name: format!("stock_{}", uuid::Uuid::new_v4().simple()),
        input_table_name: "invoices".into(), format: DocumentFormat::PlainText,
        source_code: "{{number}} {{#items}}{{stock}}{{/items}}".into(),
        renderer_version: common::text_template::VERSION.into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    let mut stock = regular_binding("items[].stock", "items[]", "product");
    stock.source_table_name = "goods".into();
    stock.source_column_name = "stock".into();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        profile_name: profile.clone(), template_name: template.template_name.clone(),
        template_version_id: template.id,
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
    let link = |id| Kind::Link(LinkValue { id, version: None });
    let mut lines = Vec::new();
    for count in [3, 5] {
        insert_source_row(&db, &profile, "moves", &[("goods", link(product.record_id)), ("count", Kind::Integer(count))]).await;
        lines.push(insert_source_row(&db, &profile, "lines", &[
            ("invoice", link(invoice.record_id)), ("product", link(product.record_id)),
        ]).await);
    }

    let draft = automatic_document(&db, &profile, &template.template_name, invoice.record_id).await;
    finalize_document(&db, FinalizeDocumentInput {
        profile_name: profile.clone(), document_run_id: draft.document_run_id, expected_version_number: draft.version_number,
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
    assert_eq!(products[0].row_version, products[1].row_version);
    assert_ne!(products[0].via.as_ref().unwrap().movement_digest, products[1].via.as_ref().unwrap().movement_digest);
    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(8);
    let service = server::tables_data::grpc::TablesDataService { db_pool: db.clone(), indexer_tx };
    let mut movements = Vec::new();
    for (index, row) in products.iter().enumerate() {
        let via = row.via.as_ref().unwrap();
        let origin = &issued.source_records[via.origin_index as usize];
        assert_eq!(origin.record_id, lines[index].record_id);
        assert_eq!(via.links[0].column_name, "product");
        let position = service.get_ledger_position(test_support::superadmin_request(LedgerPositionRequest {
            origin: Some(GetTableDataVersionRequest {
                profile_name: origin.profile_name.clone(), table_name: origin.table_name.clone(),
                id: origin.record_id, version: origin.row_version.unwrap(),
            }),
            source_path_ids: via.links.iter().map(|link| link.column_id).collect(),
            ..Default::default()
        })).await.unwrap().into_inner();
        assert_eq!(position.row_id, product.record_id);
        assert_eq!(position.row_version, via.position_version);
        let movement = &position.movements[0];
        assert_eq!(movement.balance, Some(test_support::decimal_cell([3, 8][index])));
        movements.push(movement.entry_id.unwrap());
    }
    assert_ne!(movements[0], movements[1]);
}

#[tokio::test]
async fn manual_preparation_matches_the_automatic_draft_without_creating_a_run() {
    use common::proto::kompress::document_data::{
        PrepareDocumentRequest, document_data_service_server::DocumentDataService,
    };
    use server::documents::grpc::DocumentDataServiceImpl;

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents_text"]).await;
    let template = register_document_template_version(
        &db,
        DocumentTemplateVersionInput {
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
        profile_name: profile.clone(),
        template_name: template.template_name.clone(),
        template_version_id: template.id,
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
    let link = |id| Kind::Link(LinkValue { id, version: None });
    let line = insert_source_row(&db, &profile, "positions", &[("invoice", link(invoice.record_id))]).await;
    let tax = insert_source_row(&db, &profile, "taxes", &[
        ("line", link(line.record_id)),
        ("label", Kind::Text("VAT".into())),
        ("price", Kind::Money(common::proto::kompress::common::Money {
            amount: "10.5".into(), currency: "EUR".into(),
        })),
    ]).await;
    let service = DocumentDataServiceImpl { db_pool: db.pool().clone() };
    let request = PrepareDocumentRequest {
        profile_name: profile.clone(),
        template_name: template.template_name.clone(),
        expected_template_version_id: template.id,
        record_id: invoice.record_id,
    };
    let mut denied = test_support::superadmin_request(request.clone());
    denied.extensions_mut().get_mut::<server::auth::middleware::AuthenticatedUser>()
        .unwrap().role = "no_invoice_access".into();
    let error = service.prepare_document(denied).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);

    let prepared = service.prepare_document(test_support::superadmin_request(request.clone()))
        .await.unwrap().into_inner();
    let data: serde_json::Value = serde_json::from_str(&prepared.data_json).unwrap();
    assert_eq!(data, json!({"invoice": {"number": "1508", "lines": [
        {"details": {"taxes": [{"label": "VAT", "price": "10.50"}]}}
    ]}}));
    assert_eq!(prepared.collection_rows, 2);
    assert_eq!(prepared.source_records, vec![invoice, line, tax.clone()]);
    let drafts = server::documents::list_documents(&db, &profile, None, None, None, None, 10).await.unwrap();
    assert_eq!(drafts.len(), 1);
    assert_eq!(drafts[0].version_number, 3);
    assert_eq!(drafts[0].data, data);

    let run = drafts[0].document_run_id;
    finalize_document(&db, FinalizeDocumentInput {
        profile_name: profile.clone(), document_run_id: run, expected_version_number: 3,
    }).await.unwrap();
    edit_source(&db, &tax, "label", "Changed").await;
    let issued = get_latest_snapshot_for_run(&db, &profile, run).await.unwrap().unwrap();
    assert_eq!(issued.data, data);
    assert_eq!(issued.version_number, 3);
    assert_eq!(issued.source_records.iter().map(|source| source.row_version).collect::<Vec<_>>(), vec![Some(1); 3]);
    let draft = get_snapshot_version_for_run(&db, &profile, run, Some(4)).await.unwrap().unwrap();
    assert_eq!((draft.document_version, draft.draft_version), (2, 1));
    assert_eq!(draft.data["invoice"]["lines"][0]["details"]["taxes"][0]["label"], "Changed");
    finalize_document(&db, FinalizeDocumentInput {
        profile_name: profile.clone(), document_run_id: run, expected_version_number: draft.version_number,
    }).await.unwrap();
    let second = get_latest_snapshot_for_run(&db, &profile, run).await.unwrap().unwrap();
    assert_eq!(second.data, draft.data);
    assert_eq!(
        second.source_records.iter().map(|source| source.row_version).collect::<Vec<_>>(),
        vec![Some(2); 3],
    );

    let stale = PrepareDocumentRequest { expected_template_version_id: template.id + 1, ..request.clone() };
    let error = service.prepare_document(test_support::superadmin_request(stale)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let missing = PrepareDocumentRequest { record_id: i64::MAX, ..request };
    let error = service.prepare_document(test_support::superadmin_request(missing)).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-record-missing");
}

#[tokio::test]
async fn admin_applies_typed_template_tables_and_order_independent_accounting_bindings() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    crate::test_support::enable_profile_modules(
        &pool,
        &profile_name,
        &["accounting", "exchange_rates", "documents_typst"],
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
    let template = register_document_template_version(
        &pool,
        DocumentTemplateVersionInput {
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
            )"#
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
            profile_name: profile_name.clone(),
            template_name: template_name.clone(),
            template_version_id: template.id,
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
    assert_eq!(response.template_version_id, template.id);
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
            expected_row_version: row_revision,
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

fn template_input(source_code: &str, compiler: &str) -> DocumentTemplateVersionInput {
    DocumentTemplateVersionInput {
        pdf_layout: None,
        format: DocumentFormat::Typst,
        template_name: "invoice.typ".to_string(),
        input_table_name: "sales_invoice".to_string(),
        source_code: format!("#let kompress_fields = (\"invoice.number\",)\n{source_code}"),
        renderer_version: compiler.to_string(),
        created_by: None,
    }
}

#[tokio::test]
async fn generated_collection_ownership_survives_copy_import_and_rejected_line_moves() {
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        PlanProfileBlueprintImportRequest, PutTableDefinitionRequest,
    };
    use common::proto::kompress::tables_data::{GetTableDataRequest, PutTableDataRequest};
    use server::table_definition::{
        copy_profile, export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
        put_table_definition,
    };

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents_text"]).await;
    let template = register_document_template_version(&db, DocumentTemplateVersionInput {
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
        profile_name: profile.clone(), template_name: template.template_name.clone(),
        template_version_id: template.id,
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

        // The family is ordinary, but what the template reads stays in place.
        let used = async |table: &str| -> (i64, i64) {
            sqlx::query_as(
                "SELECT col.id, t.row_revision FROM table_definition_columns col
                 JOIN table_definitions t ON t.id = col.table_definition_id
                 JOIN schemas profile ON profile.id = t.schema_id
                 WHERE profile.name = $1 AND t.table_name = $2 AND col.display_name IN ('Number', 'Item')",
            ).bind(target).bind(table).fetch_one(&db).await.unwrap()
        };
        let (item, items_revision) = used("items").await;
        let (_, invoices_revision) = used("invoices").await;
        for (request, key) in [
            (PutTableDefinitionRequest {
                profile_name: target.clone(), table_name: "items".into(), new_table_name: "items".into(),
                remove_column_ids: vec![item], expected_row_version: items_revision, ..Default::default()
            }, "server-document-column-used"),
            (PutTableDefinitionRequest {
                profile_name: target.clone(), table_name: "invoices".into(), new_table_name: "bills".into(),
                expected_row_version: invoices_revision, ..Default::default()
            }, "server-document-table-rename"),
        ] {
            let refused = put_table_definition(&db, request).await.unwrap_err();
            assert_eq!(refused.metadata().get("kompress-message-key").unwrap(), key, "{refused:?}");
        }
    }

    let first = insert_source_row(&db, &imported, "invoices", &[("Number", Kind::Text("A".into()))]).await;
    let second = insert_source_row(&db, &imported, "invoices", &[("Number", Kind::Text("B".into()))]).await;
    let link = |id| Kind::Link(LinkValue { id, version: None });
    let item = insert_source_row(&db, &imported, "items", &[
        ("Owner", link(first.record_id)), ("Other invoice", link(second.record_id)),
        ("Item", Kind::Text("Mouse".into())),
    ]).await;
    let before = automatic_document(&db, &imported, &template.template_name, first.record_id).await;
    let other = automatic_document(&db, &imported, &template.template_name, second.record_id).await;
    assert_eq!(before.data["lines"], json!([{"item": "Mouse"}]));
    assert_eq!(other.data["lines"], json!([]));
    finalize_document(&db, FinalizeDocumentInput {
        profile_name: imported.clone(), document_run_id: before.document_run_id,
        expected_version_number: before.version_number,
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
    assert_eq!(rejected.metadata().get("kompress-message-key").unwrap(), "server-owner-move-review-required");
    let unchanged = server::tables_data::get_table_data(&db, item_request).await.unwrap();
    assert_eq!(unchanged.data["Owner"], row.data["Owner"]);
    assert_eq!(unchanged.data["row_revision"], row.data["row_revision"]);

    let issue = get_latest_snapshot_for_run(&db, &imported, before.document_run_id).await.unwrap().unwrap();
    assert_eq!(issue.id, before.id);
    assert_eq!(issue.data, before.data);
    assert!(get_snapshot_version_for_run(
        &db, &imported, before.document_run_id, Some(before.version_number + 1),
    ).await.unwrap().is_none());
    let draft = get_latest_snapshot_for_run(&db, &imported, other.document_run_id).await.unwrap().unwrap();
    assert_eq!(draft.id, other.id);
    assert_eq!(draft.data, other.data);
}

#[path = "document_data_lifecycle/linked_collections.rs"]
mod linked_collections;
