use std::collections::HashMap;

use common::proto::kompress::accounting::{
    AccountingPeriodType, ApproveProfileRequest, CloseAccountingPeriodRequest, CloseJournalRequest,
    ConfigureAccountingPeriodRequest, ReopenAccountingPeriodRequest,
};
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, PostTableDataRequest, PostTableDataResponse, PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::modules::accounting::{
    approve_profile, close_journal, configure_accounting_period, reopen_accounting_period,
};
use server::table_definition::lifecycle_policy::{
    ProfileApprovalPolicy, TableLifecyclePolicy, set_table_lifecycle_policy,
};
use server::table_definition::post_table_definition;
use server::tables_data::row_locks::{
    RowLockLevel, RowLockRecord, RowLockSpec, acquire_row_lock, list_row_locks, release_row_lock,
};
use server::tables_data::{delete_table_data, post_table_data, put_table_data};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::common::{
    AccountFixture, close_balance_only_fixture, create_account_fixture, enable_profile_modules,
    provision_accounting, setup_isolated_db, test_profile_name,
};

type Indexer = mpsc::Sender<server::search::IndexCommand>;

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn integer(value: i64) -> Value {
    Value {
        kind: Some(Kind::Integer(value)),
    }
}

fn temporal(value: &str) -> Value {
    Value {
        kind: Some(Kind::Temporal(value.to_string())),
    }
}

fn eur(value: &str) -> Value {
    server::catalog::shared::cell::Cell::Money(
        common::iso_money::money_from_decimal(
            common::decimal::parse_decimal_exact(value).unwrap(),
            "EUR",
        )
        .unwrap(),
    )
    .to_proto()
}

struct Fixture {
    pool: DatabaseContext,
    profile: String,
    indexer: Indexer,
    _indexer_rx: mpsc::Receiver<server::search::IndexCommand>,
}

impl Fixture {
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let profile = test_profile_name(&pool).await;
        let (indexer, _indexer_rx) = mpsc::channel(256);
        Self {
            pool,
            profile,
            indexer,
            _indexer_rx,
        }
    }

    async fn define(&self, table: &str, columns: Vec<ColumnDefinition>) {
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                accounting_currency: "EUR".into(),
                rate_source_id: "ecb".into(),
                columns,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    async fn post(
        &self,
        table: &str,
        data: Vec<(&str, Value)>,
    ) -> Result<PostTableDataResponse, Status> {
        post_table_data(
            &self.pool,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                data: data
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value.into()))
                    .collect(),
            },
            &self.indexer,
        )
        .await
    }

    async fn put(&self, table: &str, id: i64, data: Vec<(&str, Value)>) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        put_table_data(
            &self.pool,
            PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
                data: data
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value.into()))
                    .collect(),
                expected_revision,
            },
            &self.indexer,
        )
        .await
        .map(|_| ())
    }

    async fn delete(&self, table: &str, id: i64) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        delete_table_data(
            &self.pool,
            DeleteTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                record_id: id,
                expected_revision,
            },
            &self.indexer,
            None,
        )
        .await
        .map(|_| ())
    }

    fn relation(&self, table: &str) -> String {
        format!("\"{}\".\"{}\"", self.profile, table)
    }

    async fn revision(&self, table: &str, id: i64) -> i64 {
        let (_, table_definition_id) = self.ids(table).await;
        let source = server::catalog::shared::table_source::load(&*self.pool, table_definition_id)
            .await
            .unwrap();
        let sql = format!("SELECT row_revision FROM {} row_data WHERE id = $1", source.read_sql());
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .fetch_one(&*self.pool)
            .await
            .unwrap()
    }

    async fn freeze_state(&self, table: &str, id: i64) -> String {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT freeze_state FROM {} WHERE id = $1",
            self.relation(table)
        )))
        .bind(id)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn ids(&self, table: &str) -> (i64, i64) {
        sqlx::query_as(
            "SELECT schema_meta.id, definition.id FROM table_definitions definition \
             JOIN schemas schema_meta ON schema_meta.id = definition.schema_id \
             WHERE schema_meta.name = $1 AND definition.table_name = $2 AND NOT definition.deleted",
        )
        .bind(&self.profile)
        .bind(table)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn column_id(&self, table: &str, alias: &str) -> i64 {
        let (_, table_definition_id) = self.ids(table).await;
        sqlx::query_scalar(
            "SELECT id FROM table_definition_columns \
             WHERE table_definition_id = $1 AND display_name = $2",
        )
        .bind(table_definition_id)
        .bind(alias)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn locks(&self, table: &str, row_id: i64) -> Vec<RowLockRecord> {
        let (schema_id, table_definition_id) = self.ids(table).await;
        let mut tx = self.pool.begin().await.unwrap();
        let locks = list_row_locks(&mut tx, schema_id, table_definition_id, row_id)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        locks
    }

    async fn hold(&self, table: &str, row_id: i64, owner_ref: &str) {
        let (schema_id, table_definition_id) = self.ids(table).await;
        let source = server::catalog::shared::table_source::load(&*self.pool, table_definition_id)
            .await
            .unwrap();
        let mut tx = self.pool.begin().await.unwrap();
        acquire_row_lock(
            &mut tx,
            &source,
            schema_id,
            table_definition_id,
            row_id,
            RowLockSpec {
                owner_module: "test".into(),
                owner_ref: owner_ref.into(),
                lock_level: RowLockLevel::Locked,
                locked_columns: Vec::new(),
                locked_by: None,
                reason: "second holder".into(),
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    async fn release(&self, table: &str, row_id: i64, owner_ref: &str) {
        let (schema_id, table_definition_id) = self.ids(table).await;
        let source = server::catalog::shared::table_source::load(&*self.pool, table_definition_id)
            .await
            .unwrap();
        let mut tx = self.pool.begin().await.unwrap();
        release_row_lock(
            &mut tx,
            &source,
            schema_id,
            table_definition_id,
            row_id,
            "test",
            owner_ref,
            None,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    async fn accountant(&self) -> Uuid {
        sqlx::query_scalar(
            "INSERT INTO users (username, role, timezone, phone_country) \
             VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id",
        )
        .bind(format!("module-locks-{}", Uuid::new_v4()))
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    /// One January period and a table whose rows post journals into it.
    async fn accounting(&self) -> i64 {
        provision_accounting(&self.pool, &self.profile).await;
        for account in ["311", "604"] {
            create_account_fixture(
                &self.pool,
                AccountFixture {
                    profile_name: self.profile.clone(),
                    account: account.into(),
                    denomination_currency: String::new(),
                },
            )
            .await
            .unwrap();
        }
        self.define(
            "invoices",
            vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                currency: "EUR".into(),
                ..Default::default()
            }],
        )
        .await;
        configure_accounting_period(
            &self.pool,
            ConfigureAccountingPeriodRequest {
                profile_name: self.profile.clone(),
                period_start: "2027-01-01".into(),
                period_type: AccountingPeriodType::Month as i32,
                period_end: String::new(),
                previous_period_id: None,
            },
        )
        .await
        .unwrap()
        .id
    }

    /// Posts a balanced invoice pair and closes the journal it produced.
    async fn invoice(&self, document: &str, actor: Uuid) -> i64 {
        let inserted = self
            .post(
                "invoices",
                vec![
                    ("name", text(document)),
                    ("tax_point_date", temporal("2027-01-15")),
                    ("account", text("311")),
                    ("debit", eur("100")),
                ],
            )
            .await
            .unwrap();
        self.post(
            "invoices",
            vec![
                ("name", text(document)),
                ("tax_point_date", temporal("2027-01-15")),
                ("account", text("604")),
                ("credit", eur("100")),
            ],
        )
        .await
        .unwrap();
        close_journal(
            &self.pool,
            CloseJournalRequest {
                profile_name: self.profile.clone(),
                journal_id: inserted.module_records[0].record_id,
            },
            actor,
        )
        .await
        .unwrap();
        inserted.inserted_id
    }

    async fn close(&self, period_id: i64, actor: Uuid) {
        close_balance_only_fixture(
            &self.pool,
            CloseAccountingPeriodRequest {
                revaluation_preview: String::new(),
                period_id,
            },
            actor,
        )
        .await
        .unwrap();
    }
}

fn owners(locks: &[RowLockRecord]) -> Vec<(String, String, RowLockLevel)> {
    locks
        .iter()
        .map(|lock| {
            (
                lock.owner_module.clone(),
                lock.owner_ref.clone(),
                lock.lock_level,
            )
        })
        .collect()
}

#[tokio::test]
#[serial_test::serial]
async fn period_close_locks_posted_sources_and_reopen_keeps_other_holders() {
    let fixture = Fixture::new().await;
    let period = fixture.accounting().await;
    let actor = fixture.accountant().await;
    let held = fixture.invoice("INV-1", actor).await;
    let released = fixture.invoice("INV-2", actor).await;
    fixture.close(period, actor).await;

    let period_ref = format!("period:{period}");
    for row in [held, released] {
        assert_eq!(fixture.freeze_state("invoices", row).await, "frozen");
        assert_eq!(
            owners(&fixture.locks("invoices", row).await),
            [(
                "accounting".into(),
                period_ref.clone(),
                RowLockLevel::Locked
            )]
        );
    }
    let edit = fixture
        .put("invoices", released, vec![("name", text("Changed"))])
        .await
        .unwrap_err();
    assert_eq!(edit.code(), Code::FailedPrecondition);
    assert_eq!(
        fixture
            .delete("invoices", released)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );

    fixture.hold("invoices", held, "holder").await;
    reopen_accounting_period(
        &fixture.pool,
        ReopenAccountingPeriodRequest { period_id: period, ..Default::default() },
        actor,
    )
    .await
    .unwrap();

    // Reopening removes only the period's own locks.
    assert!(fixture.locks("invoices", released).await.is_empty());
    assert_eq!(fixture.freeze_state("invoices", released).await, "open");
    assert_eq!(
        owners(&fixture.locks("invoices", held).await),
        [("test".into(), "holder".into(), RowLockLevel::Locked)]
    );
    assert_eq!(fixture.freeze_state("invoices", held).await, "frozen");
    fixture.release("invoices", held, "holder").await;
    assert_eq!(fixture.freeze_state("invoices", held).await, "open");
}

#[tokio::test]
#[serial_test::serial]
async fn profile_approval_seals_tables_and_refuses_new_rows_except_keep_open() {
    let fixture = Fixture::new().await;
    let period = fixture.accounting().await;
    let actor = fixture.accountant().await;
    let invoice = fixture.invoice("INV-1", actor).await;
    let text_column = |name: &str| ColumnDefinition {
        name: name.into(),
        field_type: "text".into(),
        ..Default::default()
    };
    fixture.define("notes", vec![text_column("body")]).await;
    fixture.define("contacts", vec![text_column("name")]).await;
    let note = fixture
        .post("notes", vec![("body", text("kept"))])
        .await
        .unwrap()
        .inserted_id;
    let contact = fixture
        .post("contacts", vec![("name", text("Alice"))])
        .await
        .unwrap()
        .inserted_id;
    let expected: i64 = sqlx::query_scalar(
        "SELECT definition.row_revision FROM table_definitions definition \
         JOIN schemas schema_meta ON schema_meta.id = definition.schema_id \
         WHERE schema_meta.name = $1 AND definition.table_name = 'contacts'",
    )
    .bind(&fixture.profile)
    .fetch_one(&*fixture.pool)
    .await
    .unwrap();
    set_table_lifecycle_policy(
        &fixture.pool,
        &fixture.profile,
        "contacts",
        TableLifecyclePolicy {
            on_profile_approval: ProfileApprovalPolicy::KeepOpen,
            ..TableLifecyclePolicy::default()
        },
        expected,
    )
    .await
    .unwrap();

    fixture.close(period, actor).await;
    approve_profile(
        &fixture.pool,
        ApproveProfileRequest {
            profile_name: fixture.profile.clone(),
        },
        actor,
    )
    .await
    .unwrap();

    for (table, row) in [("invoices", invoice), ("notes", note)] {
        assert_eq!(fixture.freeze_state(table, row).await, "sealed");
        assert!(owners(&fixture.locks(table, row).await).contains(&(
            "accounting".into(),
            "profile_approval".into(),
            RowLockLevel::Sealed
        )));
    }
    let changed = fixture
        .put("notes", note, vec![("body", text("changed"))])
        .await
        .unwrap_err();
    assert_eq!(
        changed.message(),
        "The profile's books are approved. You can no longer change this record."
    );
    let inserted = fixture
        .post("notes", vec![("body", text("late"))])
        .await
        .unwrap_err();
    assert_eq!(inserted.code(), Code::FailedPrecondition);
    assert_eq!(
        inserted.message(),
        "The profile's books are approved, so this table takes no new rows"
    );

    // A table kept open after approval still takes rows and edits.
    assert_eq!(fixture.freeze_state("contacts", contact).await, "open");
    assert!(fixture.locks("contacts", contact).await.is_empty());
    fixture
        .put("contacts", contact, vec![("name", text("Alicia"))])
        .await
        .unwrap();
    fixture
        .post("contacts", vec![("name", text("Bob"))])
        .await
        .unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn sales_states_lock_columns_then_the_record_and_setup_delete_releases() {
    let fixture = Fixture::new().await;
    enable_profile_modules(&fixture.pool, &fixture.profile, &["sales"]).await;
    let column = |name: &str, field_type: &str| ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        required: name == "Customer",
        currency: if field_type == "money" {
            "EUR".into()
        } else {
            String::new()
        },
        ..Default::default()
    };
    fixture
        .define("customers", vec![column("Name", "text")])
        .await;
    fixture
        .define(
            "quotes",
            vec![
                column("Approval", "text"),
                column("Note", "text"),
                column("Customer", "link(customers)"),
                column("Total", "money"),
            ],
        )
        .await;
    let (_, quotes) = fixture.ids("quotes").await;
    let binding = fixture
        .post(
            "sales_rules",
            vec![
                ("Name", text("Offers")),
                ("Document table", integer(quotes)),
                ("Workflow", text("quote")),
                (
                    "State column",
                    integer(fixture.column_id("quotes", "Approval").await),
                ),
                (
                    "Customer column",
                    integer(fixture.column_id("quotes", "Customer").await),
                ),
                (
                    "Total column",
                    integer(fixture.column_id("quotes", "Total").await),
                ),
            ],
        )
        .await
        .unwrap()
        .inserted_id;
    let customer = fixture
        .post("customers", vec![("Name", text("Customer A"))])
        .await
        .unwrap()
        .inserted_id;
    let quote = fixture
        .post(
            "quotes",
            vec![
                ("Note", text("first")),
                ("Customer", crate::common::link_cell(customer)),
                ("Total", eur("100")),
            ],
        )
        .await
        .unwrap()
        .inserted_id;
    fixture
        .put("quotes", quote, vec![("Note", text("draft edit"))])
        .await
        .unwrap();
    assert!(fixture.locks("quotes", quote).await.is_empty());

    // Sent: every business column but the state is locked; the row stays open.
    fixture
        .put("quotes", quote, vec![("Approval", text("sent"))])
        .await
        .unwrap();
    let locks = fixture.locks("quotes", quote).await;
    assert_eq!(
        owners(&locks),
        [(
            "sales".into(),
            "document_state".into(),
            RowLockLevel::Columns
        )]
    );
    assert!(!locks[0].locked_columns.is_empty());
    assert_eq!(fixture.freeze_state("quotes", quote).await, "open");

    // Back to draft releases the lock.
    fixture
        .put("quotes", quote, vec![("Approval", text("draft"))])
        .await
        .unwrap();
    assert!(fixture.locks("quotes", quote).await.is_empty());
    fixture
        .put("quotes", quote, vec![("Approval", text("sent"))])
        .await
        .unwrap();

    // Accepted is terminal: the same lock now covers the record.
    fixture
        .put("quotes", quote, vec![("Approval", text("accepted"))])
        .await
        .unwrap();
    assert_eq!(
        owners(&fixture.locks("quotes", quote).await),
        [(
            "sales".into(),
            "document_state".into(),
            RowLockLevel::Locked
        )]
    );
    assert_eq!(fixture.freeze_state("quotes", quote).await, "frozen");
    assert_eq!(
        fixture.delete("quotes", quote).await.unwrap_err().code(),
        Code::FailedPrecondition
    );

    // Removing the Sales setup releases the document.
    fixture.delete("sales_rules", binding).await.unwrap();
    assert!(fixture.locks("quotes", quote).await.is_empty());
    assert_eq!(fixture.freeze_state("quotes", quote).await, "open");
    fixture
        .put("quotes", quote, vec![("Note", text("after setup"))])
        .await
        .unwrap();
}
