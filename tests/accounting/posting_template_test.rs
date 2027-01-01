//! Applying a posting template posts the rows of the confirmed preview, once.

use crate::common::{enable_profile_modules, setup_isolated_db};
use common::cell_input::value_writes;
use common::domain::Reviewed;
use common::proto::kompress::common::{CellValue, cell_value::Kind};
use common::proto::kompress::posting_templates::{
    ApplyPostingTemplateRequest, ApplyPostingTemplateResponse, PostingTemplatePreview,
    PreviewPostingTemplateRequest, posting_templates_server::PostingTemplates,
};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::tables_data::PostTableDataRequest;
use server::db::DatabaseContext;
use server::modules::posting_templates::grpc::PostingTemplatesService;
use server::table_definition::post_table_definition;
use std::collections::HashMap;
use std::time::Duration;
use tonic::{Code, Request, Status};
use uuid::Uuid;

const TARGET: &str = "ledger_rows";

struct Books {
    pool: DatabaseContext,
    profile: String,
    service: PostingTemplatesService,
    actor: Uuid,
    schema: i64,
    table: i64,
    template: i64,
}

fn column(name: &str, field_type: &str, currency: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        currency: currency.into(),
        ..Default::default()
    }
}

impl Books {
    /// A received invoice: the base on 518, VAT of 20 % on 343, the rest on 321.
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let profile = format!("posting_{}", Uuid::new_v4().simple());
        enable_profile_modules(&pool, &profile, &["accounting", "exchange_rates"]).await;
        let define = |table: &str, columns, display: &str| PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: table.into(),
            accounting_currency: "EUR".into(),
            rate_source_id: "ecb".into(),
            columns,
            row_display_columns: vec![display.into()],
            ..Default::default()
        };
        let chart = define("chart_of_accounts", vec![column("code", "account", "")], "code");
        post_table_definition(&pool, chart).await.unwrap();
        crate::common::configure_rate_sources_fixture(&pool, &profile).await;
        crate::common::configure_accounting_dates_fixture(&pool, &profile, "2026-01-01", "2027-12-31").await;
        let (indexer_tx, _) = tokio::sync::mpsc::channel(64);
        for account in ["501", "518", "343", "321"] {
            let code = CellValue { kind: Some(Kind::Text(account.into())) };
            let request = PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: "chart_of_accounts".into(),
                data: value_writes([("code".into(), code)]),
            };
            server::tables_data::post_table_data(&pool, request, &indexer_tx).await.unwrap();
        }
        let rows = define(TARGET, vec![column("accounting", "accounting", "EUR"), column("Note", "text", "")], "name");
        post_table_definition(&pool, rows).await.unwrap();
        enable_profile_modules(&pool, &profile, &["posting_templates"]).await;

        let (schema, table): (i64, i64) = sqlx::query_as(
            "SELECT s.id, t.id FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
             WHERE s.name = $1 AND t.table_name = $2",
        )
        .bind(&profile)
        .bind(TARGET)
        .fetch_one(&pool)
        .await
        .unwrap();
        let template: i64 = sqlx::query_scalar(
            "INSERT INTO post_templates (schema_id, name, target_table_id, active)
             VALUES ($1, 'Received invoice', $2, TRUE) RETURNING id",
        )
        .bind(schema)
        .bind(table)
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO post_inputs (schema_id, template_id, key, label, kind) VALUES ($1, $2, 'base', 'Base', 'money')",
        )
        .bind(schema)
        .bind(template)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO post_lines (schema_id, template_id, ordinal, account, side, amount_kind, amount_input, amount_rate)
             VALUES ($1, $2, 1, '518', 'debit', 'input', 'base', NULL),
                    ($1, $2, 2, '343', 'debit', 'rate', 'base', 0.2),
                    ($1, $2, 3, '321', 'credit', 'rest', NULL, NULL)",
        )
        .bind(schema)
        .bind(template)
        .execute(&pool)
        .await
        .unwrap();
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'").fetch_one(&pool).await.unwrap();
        let service = PostingTemplatesService { db_pool: pool.clone(), indexer_tx };
        Self { pool, profile, service, actor, schema, table, template }
    }

    fn values(&self, base: &str) -> PreviewPostingTemplateRequest {
        PreviewPostingTemplateRequest {
            profile_name: self.profile.clone(),
            template_id: self.template,
            document: "FA001".into(),
            date: "2026-10-06".into(),
            inputs: HashMap::from([("base".into(), base.into())]),
        }
    }

    async fn preview(&self, base: &str) -> (PostingTemplatePreview, ApplyPostingTemplateRequest) {
        let values = self.values(base);
        let request = authenticated(self.actor, values.clone());
        let preview = self.service.preview_posting_template(request).await.unwrap().into_inner();
        let reviewed: Reviewed<_> = values.reviewed(&preview).unwrap();
        (preview, reviewed.into())
    }

    async fn apply(&self, operation: Uuid, request: ApplyPostingTemplateRequest) -> Result<ApplyPostingTemplateResponse, Status> {
        self.apply_as(self.actor, operation, request).await
    }

    async fn apply_as(
        &self, actor: Uuid, operation: Uuid, request: ApplyPostingTemplateRequest,
    ) -> Result<ApplyPostingTemplateResponse, Status> {
        let mut request = authenticated(actor, request);
        let metadata = request.metadata_mut();
        metadata.insert("idempotency-key", operation.to_string().parse().unwrap());
        metadata.insert("operation-created-at", jiff::Timestamp::now().to_string().parse().unwrap());
        self.service.apply_posting_template(request).await.map(tonic::Response::into_inner)
    }

    /// Rows in the target table and saved operations.
    async fn posted(&self) -> (i64, i64) {
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT (SELECT COUNT(*) FROM \"{}\".\"{TARGET}\"), (SELECT COUNT(*) FROM post_runs)",
            self.profile,
        )))
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    async fn change(&self, sql: &'static str, id: i64) {
        assert!(sqlx::query(sql).bind(id).execute(&self.pool).await.unwrap().rows_affected() > 0, "{sql}");
    }
}

fn authenticated<T>(actor: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(server::auth::jwt::Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
    request
}

fn refused(result: Result<ApplyPostingTemplateResponse, Status>, code: Code, case: &str) {
    let error = result.expect_err(case);
    assert_eq!(error.code(), code, "{case}: {error:?}");
}

#[tokio::test]
#[parallel(db)]
async fn a_confirmed_preview_is_posted_once_and_a_repeat_returns_it() {
    let books = Books::new().await;
    let (preview, request) = books.preview("100").await;
    let amounts = preview.rows.iter().map(|row| row.amount.as_ref().unwrap().amount.as_str()).collect::<Vec<_>>();
    assert_eq!(amounts, ["100.00", "20.00", "120.00"]);
    assert_eq!(preview.template_revision, 1);

    let operation = Uuid::new_v4();
    let posted = books.apply(operation, request.clone()).await.unwrap();
    assert_eq!(posted.inserted_ids.len(), 3);
    let answer = posted.posting.as_ref().unwrap();
    assert_eq!(answer.rows, preview.rows);
    assert!(answer.review_token.is_empty(), "only a preview is confirmed");
    assert_eq!(books.posted().await, (3, 1));

    assert_eq!(books.apply(operation, request.clone()).await.unwrap(), posted);
    // The answer was lost, and the person looked at the same values again.
    books.change("UPDATE post_lines SET amount_rate = 0.23 WHERE template_id = $1 AND amount_kind = 'rate'", books.template).await;
    let (_, again) = books.preview("100").await;
    assert_ne!(again.review_token, request.review_token);
    assert_eq!(books.apply(operation, again).await.unwrap(), posted);
    let unreviewed = ApplyPostingTemplateRequest { review_token: String::new(), ..request.clone() };
    assert_eq!(books.apply(operation, unreviewed).await.unwrap(), posted, "operations saved before tokens existed");
    // Switched off since, the template posts nothing new and still answers.
    books.change("UPDATE post_templates SET active = FALSE WHERE id = $1", books.template).await;
    assert_eq!(books.apply(operation, request.clone()).await.unwrap(), posted);
    refused(books.apply(Uuid::new_v4(), request.clone()).await, Code::FailedPrecondition, "inactive template");

    let mut other = request;
    other.inputs.insert("base".into(), "200".into());
    refused(books.apply(operation, other).await, Code::AlreadyExists, "one operation has one set of values");
    assert_eq!(books.posted().await, (3, 1));
}

#[tokio::test]
#[parallel(db)]
async fn a_preview_of_an_earlier_state_posts_nothing() {
    let books = Books::new().await;
    for (case, sql, id) in [
        ("rate of a line", "UPDATE post_lines SET amount_rate = 0.23 WHERE template_id = $1 AND amount_kind = 'rate'", books.template),
        ("account of a line", "UPDATE post_lines SET account = '501' WHERE template_id = $1 AND ordinal = 1", books.template),
        ("meaning of an input", "UPDATE post_inputs SET label = 'Total' WHERE template_id = $1", books.template),
        ("constant", "INSERT INTO post_values (schema_id, template_id, column_id, value)
            SELECT t.schema_id, t.id, c.id, 'Invoice' FROM post_templates t
            JOIN table_definition_columns c ON c.table_definition_id = t.target_table_id AND c.display_name = 'Note'
            WHERE t.id = $1", books.template),
        ("template", "UPDATE post_templates SET name = 'Invoice', row_revision = row_revision + 1 WHERE id = $1", books.template),
        ("definition of the target", "UPDATE table_definitions SET row_display_columns = row_display_columns WHERE id = $1", books.table),
        ("rule of the target", "UPDATE table_definitions SET import_revision = import_revision + 1 WHERE id = $1", books.table),
    ] {
        let (_, request) = books.preview("100").await;
        books.change(sql, id).await;
        refused(books.apply(Uuid::new_v4(), request).await, Code::FailedPrecondition, case);
        assert_eq!(books.posted().await, (0, 0), "{case}");
    }
    let (preview, request) = books.preview("100").await;
    let posted = books.apply(Uuid::new_v4(), request).await.unwrap();
    assert_eq!(posted.posting.unwrap().rows, preview.rows);
    assert_eq!(books.posted().await, (3, 1));
}

#[tokio::test]
#[parallel(db)]
async fn only_the_reviewed_values_of_the_same_person_are_posted() {
    let books = Books::new().await;
    let (_, request) = books.preview("100").await;
    let operation = Uuid::new_v4();
    let mut amount = request.clone();
    amount.inputs.insert("base".into(), "101".into());
    for (case, changed) in [
        ("amount", amount),
        ("document", ApplyPostingTemplateRequest { document: "FA002".into(), ..request.clone() }),
        ("date", ApplyPostingTemplateRequest { date: "2026-10-07".into(), ..request.clone() }),
        ("token", ApplyPostingTemplateRequest { review_token: "0".repeat(64), ..request.clone() }),
    ] {
        refused(books.apply(operation, changed).await, Code::FailedPrecondition, case);
    }
    let unreviewed = ApplyPostingTemplateRequest { review_token: String::new(), ..request.clone() };
    refused(books.apply(operation, unreviewed).await, Code::InvalidArgument, "no preview");

    let colleague: Uuid = sqlx::query_scalar(
        "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ('colleague', 'superadmin', 'Europe/Bratislava', 'SK') RETURNING id",
    )
    .fetch_one(&books.pool)
    .await
    .unwrap();
    refused(books.apply_as(colleague, operation, request.clone()).await, Code::FailedPrecondition, "another person");
    assert_eq!(books.posted().await, (0, 0));

    // A refused operation left nothing behind, so its id still posts once.
    books.apply(operation, request).await.unwrap();
    assert_eq!(books.posted().await, (3, 1));
}

#[tokio::test]
#[parallel(db)]
async fn the_same_operation_sent_twice_at_once_posts_once() {
    let books = Books::new().await;
    let (_, request) = books.preview("100").await;
    let operation = Uuid::new_v4();
    let (first, second) = tokio::join!(
        books.apply(operation, request.clone()),
        books.apply(operation, request.clone()),
    );
    assert_eq!(first.unwrap(), second.unwrap());
    assert_eq!(books.posted().await, (3, 1));
}

#[tokio::test]
#[parallel(db)]
async fn a_posting_waits_for_an_open_edit_of_its_template_and_then_refuses() {
    let books = Books::new().await;
    let (_, request) = books.preview("100").await;
    let mut edit = books.pool.begin().await.unwrap();
    let editor: i32 = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *edit).await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('posting-templates:' || $1::TEXT, 0))")
        .bind(books.schema.to_string())
        .execute(&mut *edit)
        .await
        .unwrap();
    sqlx::query("UPDATE post_lines SET amount_rate = 0.23 WHERE template_id = $1 AND amount_kind = 'rate'")
        .bind(books.template)
        .execute(&mut *edit)
        .await
        .unwrap();
    let finish = async {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                                WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(editor)
            .fetch_one(&books.pool)
            .await
            .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the posting should wait for the edit");
        edit.commit().await.unwrap();
    };
    let (result, ()) = tokio::join!(books.apply(Uuid::new_v4(), request), finish);
    refused(result, Code::FailedPrecondition, "edited while waiting");
    assert_eq!(books.posted().await, (0, 0));
}
