#[path = "common/mod.rs"]
#[allow(dead_code)]
mod common;

use ::common::cell_input::value_writes;
use ::common::proto::kompress::common::{CellValue, cell_value::Kind};
use ::common::proto::kompress::single_entry_accounting::{
    self as api, accounting_command, single_entry_accounting_server::SingleEntryAccounting,
};
use ::common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use ::common::proto::kompress::tables_data::{PostTableDataRequest, PutTableDataRequest};
use server::auth::jwt::Claims;
use server::db::DatabaseContext;
use server::modules::single_entry_accounting::grpc::SingleEntryAccountingService;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::common::{
    close_isolated_db_and_wait, data_writer, enable_profile_modules, money, setup_isolated_db,
    unique_profile_name,
};

/// Runs a test on its own database and removes that database afterwards, also
/// when the test fails.
async fn with_books<F, Fut>(test: F)
where
    F: FnOnce(Books) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    use futures::FutureExt;
    let db = setup_isolated_db().await;
    let result = std::panic::AssertUnwindSafe(async {
        test(Books::open(db.clone()).await).await;
    })
    .catch_unwind()
    .await;
    close_isolated_db_and_wait(&db).await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

fn done<T>(step: &str, result: Result<Response<T>, Status>) -> T {
    result
        .unwrap_or_else(|status| panic!("setup: {step} must succeed: {status:?}"))
        .into_inner()
}

fn request_as<T>(actor: Uuid, input: T) -> Request<T> {
    let mut request = Request::new(input);
    request.extensions_mut().insert(Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

fn text(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.into())),
    }
}

/// The single-entry books of one profile for the year 2026, kept in EUR.
struct Books {
    db: DatabaseContext,
    profile: String,
    actor: Uuid,
    service: SingleEntryAccountingService,
    period: String,
}

impl Books {
    async fn open(db: DatabaseContext) -> Self {
        let profile = unique_profile_name();
        enable_profile_modules(&db, &profile, &["single_entry_accounting"]).await;
        let actor = data_writer(&db, &profile).await;
        let service = SingleEntryAccountingService {
            db_pool: db.pool().clone(),
        };
        let period = done(
            "opening the period",
            service
                .open_period(request_as(
                    actor,
                    api::OpenPeriodRequest {
                        profile_name: profile.clone(),
                        starts_on: "2026-01-01".into(),
                        ends_on: "2026-12-31".into(),
                    },
                ))
                .await,
        )
        .id;
        Self {
            db,
            profile,
            actor,
            service,
            period,
        }
    }

    fn request<T>(&self, input: T) -> Request<T> {
        request_as(self.actor, input)
    }

    /// The statement line that a book item of the test is shown on.
    async fn asset_line(&self, label: &str) -> String {
        done(
            "saving the statement line",
            self.service
                .save_form_line(self.request(api::SaveFormLineRequest {
                    profile_name: self.profile.clone(),
                    line: Some(api::FormLine {
                        statement: api::Statement::AssetsAndLiabilities as i32,
                        form_row: 1,
                        label: label.into(),
                        section: api::LineSection::Asset as i32,
                        ..Default::default()
                    }),
                }))
                .await,
        )
        .id
    }

    async fn category(&self, name: &str, kind: api::CategoryKind) -> String {
        done(
            "saving the category",
            self.service
                .save_category(self.request(api::SaveCategoryRequest {
                    profile_name: self.profile.clone(),
                    category: Some(api::Category {
                        name: name.into(),
                        kind: kind as i32,
                        ..Default::default()
                    }),
                }))
                .await,
        )
        .id
    }

    async fn workspace(&self) -> api::Workspace {
        done(
            "reading the books",
            self.service
                .get_workspace(self.request(api::WorkspaceRequest {
                    profile_name: self.profile.clone(),
                    period_id: self.period.clone(),
                }))
                .await,
        )
    }
}

/// A receipt row of 100 EUR that the table "company_receipts" posts into a
/// cash desk on 1 January 2026.
struct Receipt {
    cash: String,
    row: i64,
    revision: i64,
}

impl Books {
    async fn post_receipt_row(&self) -> Receipt {
        let line = self.asset_line("Cash").await;
        let cash = done(
            "saving the cash desk",
            self.service
                .save_cash_account(self.request(api::SaveCashAccountRequest {
                    profile_name: self.profile.clone(),
                    account: Some(api::CashAccount {
                        name: "Main cash desk".into(),
                        kind: api::CashAccountKind::Cash as i32,
                        currency: "EUR".into(),
                        line_id: line,
                        ..Default::default()
                    }),
                }))
                .await,
        )
        .id;
        let income = self.category("Sales", api::CategoryKind::Income).await;
        self.bind_receipts(&cash, &income).await;

        let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
        let inserted = server::tables_data::post_table_data_idempotent_for_timezone(
            &self.db,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: "company_receipts".into(),
                data: value_writes([
                    ("Receipt number".into(), text("RECEIPT-001")),
                    ("Gross amount".into(), text("100")),
                    (
                        "Post".into(),
                        CellValue {
                            kind: Some(Kind::Boolean(true)),
                        },
                    ),
                ]),
            },
            self.actor,
            Uuid::new_v4(),
            &indexer,
            "Europe/Bratislava",
            Some("SK"),
        )
        .await
        .unwrap_or_else(|status| panic!("setup: the receipt row must be saved: {status:?}"));
        assert_eq!(
            self.cash_desk(&cash).await,
            ("100.00".to_string(), vec!["2026-01-01 100.00".to_string()]),
            "setup: the receipt row must be posted into the cash desk"
        );
        Receipt {
            cash,
            row: inserted.inserted_id,
            revision: inserted.row_revision,
        }
    }

    /// Creates the table "company_receipts" and lets its rows post cash
    /// receipts, as the user does in the accounting settings of a table.
    async fn bind_receipts(&self, cash: &str, income: &str) {
        server::table_definition::post_table_definition(
            &self.db,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: "company_receipts".into(),
                columns: [
                    ("Receipt number", "text"),
                    ("Gross amount", "text"),
                    ("Post", "boolean"),
                ]
                .into_iter()
                .map(|(name, field_type)| ColumnDefinition {
                    name: name.into(),
                    field_type: field_type.into(),
                    ..Default::default()
                })
                .collect(),
                row_display_columns: vec!["Receipt number".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|status| panic!("setup: the receipts table must be created: {status:?}"));
        let table: i64 = sqlx::query_scalar("SELECT t.id FROM table_definitions t JOIN schemas s ON s.id = t.schema_id WHERE s.name = $1 AND t.table_name = 'company_receipts'")
            .bind(&self.profile)
            .fetch_one(&self.db)
            .await
            .expect("setup: the receipts table must be found");
        let columns: Vec<(String, i64)> = sqlx::query_as(
            "SELECT display_name, id FROM table_definition_columns WHERE table_definition_id = $1",
        )
        .bind(table)
        .fetch_all(&self.db)
        .await
        .expect("setup: the receipts columns must be readable");
        let column_id = |name: &str| {
            columns
                .iter()
                .find(|(label, _)| label == name)
                .unwrap_or_else(|| panic!("setup: column {name} must exist: {columns:?}"))
                .1
                .to_string()
        };
        let column = |name: &str| {
            Some(api::WorkflowValue {
                column_id: column_id(name),
                ..Default::default()
            })
        };
        let constant = |value: &str| {
            Some(api::WorkflowValue {
                constant: value.into(),
                ..Default::default()
            })
        };
        let kind = (api::PostingKind::Ordinary as i32).to_string();
        let fields = [
            (api::WorkflowField::Period, constant(&self.period)),
            (api::WorkflowField::Date, constant("2026-01-01")),
            (api::WorkflowField::Document, column("Receipt number")),
            (api::WorkflowField::Description, constant("Cash receipt")),
            (api::WorkflowField::Kind, constant(&kind)),
        ]
        .into_iter()
        .map(|(field, value)| api::WorkflowMapping {
            field: field as i32,
            value,
        })
        .collect();
        let admin: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('books_admin', 'superadmin', 'SK') RETURNING id")
            .fetch_one(&self.db)
            .await
            .expect("setup: an administrator must be created");
        done(
            "saving the table accounting",
            self.service
                .save_table_workflow(request_as(
                    admin,
                    api::SaveTableWorkflowRequest {
                        profile_name: self.profile.clone(),
                        workflow: Some(api::TableWorkflow {
                            table_id: table.to_string(),
                            enabled: true,
                            operation: api::WorkflowOperation::Post as i32,
                            posting_column_id: column_id("Post"),
                            fields,
                            lines: vec![
                                api::WorkflowLine {
                                    target: api::LineTarget::CashAccount as i32,
                                    item: constant(cash),
                                    amount_accounting: column("Gross amount"),
                                    ..Default::default()
                                },
                                api::WorkflowLine {
                                    target: api::LineTarget::Category as i32,
                                    category_id: income.into(),
                                    amount_accounting: column("Gross amount"),
                                    ..Default::default()
                                },
                            ],
                            ..Default::default()
                        }),
                    },
                ))
                .await,
        );
    }

    /// Pays 80 EUR out of the cash desk, which leaves 20 EUR of the receipt.
    async fn pay_expense(&self, cash: &str, booked_on: &str) {
        let expense = self.category("Purchases", api::CategoryKind::Expense).await;
        done(
            "posting the expense",
            self.service
                .post(self.request(api::PostRequest {
                    profile_name: self.profile.clone(),
                    request_key: Uuid::new_v4().to_string(),
                    posting: Some(api::Posting {
                        period_id: self.period.clone(),
                        booked_on: booked_on.into(),
                        document_number: "EXPENSE-001".into(),
                        description: "Cash expense".into(),
                        kind: api::PostingKind::Ordinary as i32,
                        lines: vec![
                            api::PostingLine {
                                target: api::LineTarget::CashAccount as i32,
                                item_id: cash.into(),
                                amount_accounting: money("-80", "EUR"),
                                ..Default::default()
                            },
                            api::PostingLine {
                                target: api::LineTarget::Category as i32,
                                category_id: expense,
                                amount_accounting: money("80", "EUR"),
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    }),
                }))
                .await,
        );
        assert_eq!(
            self.cash_desk(cash).await.0,
            "20.00",
            "setup: 20 EUR must be left after the expense"
        );
    }

    /// Edits the amount of the posted receipt row. The refusal is returned as
    /// text, because the tests report it.
    async fn correct_receipt(&self, receipt: &Receipt, amount: &str) -> Result<(), String> {
        let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
        server::tables_data::put_table_data_for_actor_timezone(
            &self.db,
            PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: "company_receipts".into(),
                id: receipt.row,
                data: value_writes([("Gross amount".into(), text(amount))]),
                expected_revision: receipt.revision,
            },
            self.actor,
            &indexer,
            "Europe/Bratislava",
            Some("SK"),
        )
        .await
        .map(|_| ())
        .map_err(|status| format!("{:?}: {}", status.code(), status.message()))
    }

    /// The balance of the cash desk and its movements in booking order.
    async fn cash_desk(&self, cash: &str) -> (String, Vec<String>) {
        let workspace = self.workspace().await;
        let balance = workspace
            .cash_accounts
            .iter()
            .find(|account| account.id == cash)
            .and_then(|account| account.balance.as_ref())
            .expect("setup: the cash desk must have a balance")
            .amount
            .clone();
        let mut movements = Vec::new();
        for posting in &workspace.postings {
            for line in posting.lines.iter().filter(|line| line.item_id == cash) {
                let amount = line
                    .amount_accounting
                    .as_ref()
                    .map_or("no amount", |money| money.amount.as_str());
                movements.push(format!("{} {amount}", posting.booked_on));
            }
        }
        (balance, movements)
    }

    /// A valid correction from 100 to 150 EUR leaves 70 EUR after the expense.
    async fn assert_receipt_can_grow(&self, expense_booked_on: &str) {
        let receipt = self.post_receipt_row().await;
        self.pay_expense(&receipt.cash, expense_booked_on).await;

        let saved = self.correct_receipt(&receipt, "150").await;
        let (balance, movements) = self.cash_desk(&receipt.cash).await;
        assert!(
            saved.is_ok() && balance == "70.00",
            "correcting the receipt of 2026-01-01 from 100 to 150 EUR with an expense of 80 EUR on \
             {expense_booked_on} must be saved and leave 70.00 EUR, but the save returned {saved:?} \
             and the cash desk holds {balance} EUR with movements {movements:?}"
        );
    }
}

/// Fails while the bug exists: the reversal of the old receipt is checked
/// before the corrected receipt is booked.
#[tokio::test]
#[serial_test::serial]
async fn correcting_a_posted_receipt_upwards_is_accepted_before_a_later_expense() {
    with_books(|books| async move {
        books.assert_receipt_can_grow("2026-01-02").await;
    })
    .await;
}

/// Fails while the bug exists, and still fails when only the check is moved
/// behind the corrected receipt: on one day the reversal comes before it.
#[tokio::test]
#[serial_test::serial]
async fn correcting_a_posted_receipt_upwards_is_accepted_with_an_expense_on_the_same_day() {
    with_books(|books| async move {
        books.assert_receipt_can_grow("2026-01-01").await;
    })
    .await;
}

/// Control, passes also with the bug: a correction that really overdraws the
/// cash desk stays refused and leaves the books as they were.
#[tokio::test]
#[serial_test::serial]
async fn correcting_a_posted_receipt_below_a_later_expense_is_refused() {
    with_books(|books| async move {
        let receipt = books.post_receipt_row().await;
        books.pay_expense(&receipt.cash, "2026-01-02").await;

        let saved = books.correct_receipt(&receipt, "50").await;
        let (balance, movements) = books.cash_desk(&receipt.cash).await;
        // Only the balance check counts, not a refusal for another reason such as a stale row.
        let refused = matches!(&saved, Err(reason) if reason.contains("negative balance"));
        assert!(
            refused && balance == "20.00" && movements.len() == 2,
            "correcting the receipt from 100 to 50 EUR would leave -30.00 EUR and must be refused \
             without a change, but the save returned {saved:?} and the cash desk holds {balance} \
             EUR with movements {movements:?}"
        );
    })
    .await;
}

impl Books {
    /// An invoice of 100 EUR together with the posting of its document, as
    /// the new receivable form sends it. Once the request has a request key,
    /// set one UUID here, so that both sends of the test carry the same key.
    async fn invoice(&self) -> api::SaveObligationRequest {
        let line = self.asset_line("Receivables").await;
        let class = done(
            "saving the receivable class",
            self.service
                .save_book_class(self.request(api::SaveBookClassRequest {
                    profile_name: self.profile.clone(),
                    book_class: Some(api::BookClass {
                        name: "Trade receivables".into(),
                        book: api::ClassBook::Receivable as i32,
                        line_id: line,
                        ..Default::default()
                    }),
                }))
                .await,
        )
        .id;
        api::SaveObligationRequest {
            profile_name: self.profile.clone(),
            obligation: Some(api::Obligation {
                kind: api::ObligationKind::Receivable as i32,
                document_number: "INVOICE-001".into(),
                counterparty: "Example customer".into(),
                issued_on: "2026-03-01".into(),
                due_on: "2026-03-31".into(),
                description: "Delivered service".into(),
                currency: "EUR".into(),
                class_id: class,
                ..Default::default()
            }),
            posting: Some(api::Posting {
                period_id: self.period.clone(),
                booked_on: "2026-03-01".into(),
                document_number: "INVOICE-001".into(),
                description: "Delivered service".into(),
                kind: api::PostingKind::Ordinary as i32,
                lines: vec![api::PostingLine {
                    target: api::LineTarget::Obligation as i32,
                    amount_accounting: money("100", "EUR"),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// The outstanding amounts of the receivables, and the number of postings.
    async fn receivables(&self) -> (Vec<String>, usize) {
        let workspace = self.workspace().await;
        let outstanding = workspace
            .obligations
            .iter()
            .map(|obligation| {
                obligation
                    .outstanding
                    .as_ref()
                    .map_or("no amount", |money| money.amount.as_str())
                    .to_string()
            })
            .collect();
        (outstanding, workspace.postings.len())
    }
}

/// Fails while the bug exists: the request carries nothing that would let the
/// server recognise that it was sent before.
#[tokio::test]
#[serial_test::serial]
async fn sending_the_same_new_receivable_twice_records_it_once() {
    with_books(|books| async move {
        let invoice = books.invoice().await;
        done(
            "saving the receivable the first time",
            books
                .service
                .save_obligation(books.request(invoice.clone()))
                .await,
        );
        assert_eq!(
            books.receivables().await,
            (vec!["100.00".to_string()], 1),
            "setup: the first request must record one receivable of 100 EUR with one posting"
        );

        let repeated = books
            .service
            .save_obligation(books.request(invoice))
            .await
            .map(|response| response.into_inner().id)
            .map_err(|status| format!("{:?}: {}", status.code(), status.message()));
        let (outstanding, postings) = books.receivables().await;
        assert!(
            outstanding == ["100.00"] && postings == 1,
            "sending the same receivable again, as after a lost answer, must leave one receivable \
             of 100.00 EUR with one posting, but the books hold receivables of {outstanding:?} EUR \
             with {postings} postings; the repeated request returned {repeated:?}"
        );
    })
    .await;
}

/// Control, passes also with the bug: the same receivable inside a batch is
/// recorded once, because a batch carries a request key.
#[tokio::test]
#[serial_test::serial]
async fn sending_the_same_receivable_batch_twice_records_it_once() {
    with_books(|books| async move {
        let batch = api::ExecuteBatchRequest {
            profile_name: books.profile.clone(),
            request_key: Uuid::new_v4().to_string(),
            commands: vec![api::AccountingCommand {
                operation: Some(accounting_command::Operation::SaveObligation(
                    books.invoice().await,
                )),
            }],
        };
        done(
            "running the batch the first time",
            books
                .service
                .execute_batch(books.request(batch.clone()))
                .await,
        );
        let repeated = books
            .service
            .execute_batch(books.request(batch))
            .await
            .map(|response| response.into_inner().results.len())
            .map_err(|status| format!("{:?}: {}", status.code(), status.message()));
        let (outstanding, postings) = books.receivables().await;
        assert!(
            repeated == Ok(1) && outstanding == ["100.00"] && postings == 1,
            "sending the same batch again must return its first result and leave one receivable of \
             100.00 EUR with one posting, but it returned {repeated:?} and the books hold \
             receivables of {outstanding:?} EUR with {postings} postings"
        );
    })
    .await;
}
