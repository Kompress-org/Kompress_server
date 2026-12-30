use std::collections::HashMap;

use common::proto::kompress::bank_reconciliation::bank_reconciliation_server::BankReconciliation;
use common::proto::kompress::{table_definition as td, tables_data as data};
use prost::Message;
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

use super::*;
use crate::catalog::shared::row_data::PhysicalRow;

const PROFILE: &str = "bank_first";

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.into())),
    }
}

fn invoice_value(name: &str, value: &str) -> Value {
    use crate::catalog::shared::cell::Cell;
    match name {
        "amount" => Cell::parse(value, &common::field_type::FieldType::Money, Some("EUR"), name).unwrap().to_proto(),
        "issued" => Cell::Temporal(value.into()).to_proto(),
        _ => text(value),
    }
}

fn authenticated<T>(actor: Uuid, value: T) -> Request<T> {
    let mut request = Request::new(value);
    request.extensions_mut().insert(crate::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

struct Bank {
    pool: PgPool,
    service: grpc::BankReconciliationService,
    indexer: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    actor: Uuid,
    role: String,
    schema: i64,
    binding: i64,
    invoices: i64,
}

impl Bank {
    async fn setup(pool: PgPool) -> Self {
        crate::db::migrate(&pool).await.unwrap();
        match crate::auth::rbac::init_rbac(&pool).await {
            Ok(()) => {}
            Err(crate::auth::error::AuthError::ConfigError(message))
                if message == "RBAC already initialized" =>
            {
                crate::auth::rbac::reload(&pool).await.unwrap()
            }
            Err(error) => panic!("{error}"),
        }
        let schema: i64 = sqlx::query_scalar("INSERT INTO schemas (name) VALUES ($1) RETURNING id")
            .bind(PROFILE)
            .fetch_one(&pool)
            .await
            .unwrap();
        let db = crate::db::DatabaseContext::uncached(pool.clone());
        crate::capabilities::runtime::configuration::set_configuration(
            &db,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName(PROFILE.into())),
                }),
                enabled_modules: vec![ID.into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let (actor, role): (Uuid, String) =
            sqlx::query_as("SELECT id, role FROM users WHERE username = 'superadmin'")
                .fetch_one(&pool)
                .await
                .unwrap();
        let column = |name: &str, field_type: &str, currency: &str| td::ColumnDefinition {
            name: name.into(),
            field_type: field_type.into(),
            currency: currency.into(),
            ..Default::default()
        };
        for (table, columns) in [
            (
                "accounts",
                vec![column("iban", "text", ""), column("currency", "text", "")],
            ),
            (
                "invoices",
                vec![
                    column("amount", "money", "EUR"),
                    column("issued", "date", ""),
                    column("reference", "text", ""),
                ],
            ),
        ] {
            crate::table_definition::post_table_definition(
                &db,
                td::PostTableDefinitionRequest {
                    profile_name: PROFILE.into(),
                    table_name: table.into(),
                    columns,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        let (indexer, mut receiver) = tokio::sync::mpsc::channel(64);
        tokio::spawn(async move { while receiver.recv().await.is_some() {} });
        let mut bank = Self {
            service: grpc::BankReconciliationService {
                db_pool: pool.clone(),
                indexer_tx: indexer.clone(),
            },
            pool,
            indexer,
            actor,
            role,
            schema,
            binding: 0,
            invoices: 0,
        };
        let accounts = bank.table("accounts").await;
        bank.invoices = bank.table("invoices").await;
        let account = bank
            .insert(
                "accounts",
                &[("iban", "SK3112000000198742637541"), ("currency", "EUR")],
            )
            .await;
        let accounts_columns = bank.columns(accounts).await;
        let invoice_columns = bank.columns(bank.invoices).await;
        let draft = api::Binding {
            name: "Current account".into(),
            bank: api::Bank::Other as i32,
            account_table_id: accounts.to_string(),
            account_row_id: account.to_string(),
            iban_column_id: accounts_columns["iban"].to_string(),
            currency_column_id: accounts_columns["currency"].to_string(),
            ledger_start_date: "2026-01-01".into(),
            ledger_opening_balance: Some(common::proto::kompress::common::Money {
                amount: "0".into(),
                currency: "EUR".into(),
            }),
            sources: vec![api::SourceBinding {
                kind: api::SourceKind::Invoice as i32,
                table_id: bank.invoices.to_string(),
                amount_column_id: invoice_columns["amount"].to_string(),
                date_column_id: invoice_columns["issued"].to_string(),
                reference_column_id: invoice_columns["reference"].to_string(),
                flow: api::Flow::Signed as i32,
                ..Default::default()
            }],
            ..Default::default()
        };
        bank.binding = configuration::save_batch(
            &bank.pool,
            &bank.indexer,
            PROFILE,
            &bank.role,
            bank.actor,
            draft,
            &[],
        )
        .await
        .unwrap();
        bank
    }

    async fn table(&self, name: &str) -> i64 {
        sqlx::query_scalar("SELECT id FROM active_table_definitions WHERE schema_id = $1 AND table_name = $2")
            .bind(self.schema)
            .bind(name)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    /// Column ids by name.
    async fn columns(&self, table: i64) -> HashMap<String, i64> {
        let mut connection = self.pool.acquire().await.unwrap();
        bindings::columns(&mut connection, table)
            .await
            .unwrap()
            .into_iter()
            .map(|column| (column.stored.display_name, column.stored.id))
            .collect()
    }

    async fn physical(&self, table: i64, name: &str) -> String {
        let mut connection = self.pool.acquire().await.unwrap();
        bindings::columns(&mut connection, table)
            .await
            .unwrap()
            .into_iter()
            .find(|column| column.stored.display_name == name)
            .unwrap()
            .stored.physical_name
    }

    async fn insert(&self, table: &str, values: &[(&str, &str)]) -> i64 {
        crate::tables_data::post_table_data(
            &self.pool,
            data::PostTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                data: values
                    .iter()
                    .map(|(name, value)| (name.to_string(), invoice_value(name, value).into()))
                    .collect(),
            },
            &self.indexer,
        )
        .await
        .unwrap()
        .inserted_id
    }

    async fn invoice(&self, amount: &str) -> i64 {
        self.insert(
            "invoices",
            &[("amount", amount), ("issued", "2026-02-01"), ("reference", "FA-1")],
        )
        .await
    }

    async fn revision(&self, invoice: i64) -> i64 {
        let relation = crate::catalog::shared::table_source::load(&self.pool, self.invoices)
            .await
            .unwrap()
            .physical_relation();
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {relation} WHERE id = $1"
        )))
        .bind(invoice)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    async fn edit(&self, invoice: i64, name: &str, value: &str) -> Result<i64, tonic::Status> {
        crate::tables_data::put_table_data(
            &self.pool,
            data::PutTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: "invoices".into(),
                id: invoice,
                data: common::cell_input::value_writes([(name.into(), invoice_value(name, value))]),
                expected_revision: self.revision(invoice).await,
            },
            &self.indexer,
        )
        .await
        .map(|response| response.row_revision)
    }

    async fn delete(&self, invoice: i64) -> Result<(), tonic::Status> {
        crate::tables_data::delete_table_data(
            &self.pool,
            data::DeleteTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: "invoices".into(),
                record_id: invoice,
                expected_revision: self.revision(invoice).await,
            },
            &self.indexer,
            Some(self.actor),
        )
        .await
        .map(|_| ())
    }

    async fn entry(&self, amount: &str) -> i64 {
        let entry = api::Entry {
            booking_date: "2026-02-10".into(),
            amount: Some(common::proto::kompress::common::Money { amount: amount.into(), currency: "EUR".into() }),
            reference: "FA-1".into(),
            ..Default::default()
        };
        sqlx::query_scalar("INSERT INTO bank_entries (schema_id, binding_id, fingerprint, entry) VALUES ($1, $2, $3, $4) RETURNING id")
            .bind(self.schema)
            .bind(self.binding)
            .bind(Uuid::new_v4().to_string())
            .bind(entry.encode_to_vec())
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    async fn confirm(
        &self,
        entry: i64,
        invoice: i64,
        revision: i64,
        amount: &str,
    ) -> Result<api::Match, tonic::Status> {
        let request = api::ConfirmMatchRequest {
            profile_name: PROFILE.into(),
            entry_id: entry.to_string(),
            kind: api::SourceKind::Invoice as i32,
            purpose: api::MatchPurpose::Allocation as i32,
            allocations: vec![api::Allocation {
                record: Some(
                    model::RecordKey {
                        kind: api::SourceKind::Invoice,
                        table_id: self.invoices,
                        row_id: invoice,
                    }
                    .reference(revision),
                ),
                amount: Some(common::proto::kompress::common::Money {
                    amount: amount.into(),
                    currency: "EUR".into(),
                }),
            }],
            operation_id: Uuid::new_v4().to_string(),
            reason: String::new(),
        };
        self.service
            .confirm_match(authenticated(self.actor, request))
            .await
            .map(tonic::Response::into_inner)
    }

    /// The invoice state the statement shows for `entry`.
    async fn state(&self, entry: i64) -> api::EntryState {
        let mut connection = self.pool.acquire().await.unwrap();
        let binding = storage::binding(&mut connection, self.schema, &self.binding.to_string())
            .await
            .unwrap();
        let (_, mut current) = storage::entry(&mut connection, self.schema, &entry.to_string())
            .await
            .unwrap();
        let matches = storage::matches(&mut connection, self.schema, entry).await.unwrap();
        matching::states(&mut connection, self.schema, &self.role, &binding, &mut current, &matches)
            .await
            .unwrap();
        api::EntryState::try_from(current.invoice_state).unwrap()
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn confirmation_checks_the_revision_the_user_saw(pool: PgPool) {
    let bank = Bank::setup(pool).await;
    let invoice = bank.invoice("100").await;
    let entry = bank.entry("100").await;
    let shown = bank.revision(invoice).await;

    // An ordinary edit after the proposal advances the revision.
    let edited = bank.edit(invoice, "amount", "150").await.unwrap();
    assert!(edited > shown);
    let stale = bank.confirm(entry, invoice, shown, "100").await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::FailedPrecondition);

    bank.confirm(entry, invoice, edited, "100").await.unwrap();
    assert_eq!(bank.state(entry).await, api::EntryState::Matched);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn harmless_edits_keep_a_match_and_money_edits_or_deletes_are_refused(pool: PgPool) {
    let bank = Bank::setup(pool).await;
    let invoice = bank.invoice("100").await;
    let entry = bank.entry("100").await;
    bank.confirm(entry, invoice, bank.revision(invoice).await, "100")
        .await
        .unwrap();

    bank.edit(invoice, "reference", "FA-1 paid").await.unwrap();
    assert_eq!(bank.state(entry).await, api::EntryState::Matched);

    let locked = bank.edit(invoice, "amount", "150").await.unwrap_err();
    assert_eq!(locked.code(), tonic::Code::FailedPrecondition);
    assert_eq!(common::grpc_error::protected_record(&locked).unwrap().id, invoice);
    let locked = bank.delete(invoice).await.unwrap_err();
    assert_eq!(locked.code(), tonic::Code::FailedPrecondition);
    // An update cannot delete either: deletion only goes through the delete
    // endpoint, where the guard above runs.
    let deleted = crate::tables_data::put_table_data(
        &bank.pool,
        data::PutTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "invoices".into(),
            id: invoice,
            data: common::cell_input::value_writes([(
                "deleted".into(),
                Value {
                    kind: Some(Kind::Boolean(true)),
                },
            )]),
            expected_revision: bank.revision(invoice).await,
        },
        &bank.indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(deleted.code(), tonic::Code::InvalidArgument);
    assert_eq!(bank.state(entry).await, api::EntryState::Matched);
}

/// Replays the race between an edit and a confirmation: the edit checks that
/// no confirmed match exists, the confirmation then commits a match on the
/// record as it was, and only then does the edit write. Both transactions are
/// serializable, so the edit must not commit.
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_edit_never_commits_over_a_confirmation_it_did_not_see(pool: PgPool) {
    let bank = Bank::setup(pool).await;
    let amount = bank.physical(bank.invoices, "amount").await;
    let relation = crate::catalog::shared::table_source::load(&bank.pool, bank.invoices)
        .await
        .unwrap()
        .physical_relation();
    for (mutation, write) in [
        (RowMutation::Update, format!("SET {} = 150", crate::catalog::shared::table_source::quote(&amount))),
        (RowMutation::Delete, "SET deleted = TRUE".to_string()),
    ] {
        let invoice = bank.invoice("100").await;
        let entry = bank.entry("100").await;
        let revision = bank.revision(invoice).await;

        let mut edit = bank.pool.begin().await.unwrap();
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(&mut *edit)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {relation} WHERE id = $1 FOR UPDATE"
        )))
        .bind(invoice)
        .execute(&mut *edit)
        .await
        .unwrap();
        let previous = PhysicalRow::from_storage(HashMap::from([(amount.clone(), crate::catalog::shared::cell::Cell::Money(common::iso_money::money_from_decimal(rust_decimal::Decimal::from(100), "EUR").unwrap()))]));
        let changes = PhysicalRow::from_storage(HashMap::from([(amount.clone(), crate::catalog::shared::cell::Cell::Money(common::iso_money::money_from_decimal(rust_decimal::Decimal::from(150), "EUR").unwrap()))]));
        let context = RowContext {
            pass: None,
            table: crate::capabilities::TableContext {
                schema_id: bank.schema,
                profile_name: PROFILE,
                table_definition_id: bank.invoices,
                table_name: "invoices",
                qualified_table: &relation,
            },
            mutation,
            result_refresh: false,
            record_id: Some(invoice),
            revision,
            actor_id: Some(bank.actor),
            previous: Some(&previous),
            changes: (mutation == RowMutation::Update).then_some(&changes),
            options: None,
        };
        guard_matched_record(&mut edit, &context).await.unwrap();

        bank.confirm(entry, invoice, revision, "100").await.unwrap();

        let written = match sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {relation} {write} WHERE id = $1"
        )))
        .bind(invoice)
        .execute(&mut *edit)
        .await
        {
            Ok(_) => edit.commit().await,
            Err(error) => Err(error),
        };
        let error = written.expect_err("the edit must not commit over the confirmed match");
        let code = error.as_database_error().and_then(|error| error.code());
        assert_eq!(code.as_deref(), Some("40001"), "{error}");
        assert_eq!(bank.state(entry).await, api::EntryState::Matched);
    }
}
