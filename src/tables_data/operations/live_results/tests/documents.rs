use super::*;

async fn register_layout(f: &Fixture, source: &str) -> crate::documents::DocumentTemplateVersionRow {
    use crate::documents::{DocumentFormat, DocumentTemplateVersionInput, register_document_template_version};

    register_document_template_version(
        &f.pool,
        DocumentTemplateVersionInput {
            template_name: "invoice".into(),
            input_table_name: "sales".into(),
            format: DocumentFormat::PlainText,
            source_code: source.into(),
            renderer_version: common::text_template::VERSION.into(),
            pdf_layout: None,
            created_by: None,
        },
    )
    .await
    .unwrap()
}

fn layout(id: i64) -> common::proto::kompress::table_definition::ApplyInvoiceTemplateTableRequest {
    common::proto::kompress::table_definition::ApplyInvoiceTemplateTableRequest {
        profile_name: PROFILE.into(),
        template_name: "invoice".into(),
        template_version_id: id,
        ..Default::default()
    }
}

async fn document_draft(f: &Fixture) -> crate::documents::FinalizeDocumentInput {
    use crate::table_definition::apply_invoice_template_table;
    use common::proto::kompress::table_definition::{
        ApplyInvoiceTemplateTableRequest, InvoiceTemplateFieldBinding, InvoiceTemplateTableDefinition,
    };

    f.enable(&["documents_text"]).await;
    let first = register_layout(f, "{{number}}").await;
    apply_invoice_template_table(
        &f.pool,
        ApplyInvoiceTemplateTableRequest {
            tables: vec![InvoiceTemplateTableDefinition {
                definition: Some(PostTableDefinitionRequest {
                    profile_name: PROFILE.into(),
                    table_name: "sales".into(),
                    columns: vec![column("number", "text")],
                    row_display_columns: vec!["number".into()],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            field_bindings: vec![InvoiceTemplateFieldBinding {
                field_path: "number".into(),
                column_name: "number".into(),
                ..Default::default()
            }],
            ..layout(first.id)
        },
    )
    .await
    .unwrap();
    f.insert("sales", vec![("number", text("I1"))]).await;
    let run = sqlx::query_scalar("SELECT id FROM doc_runs")
        .fetch_one(f.pool.pool()).await.unwrap();
    crate::documents::FinalizeDocumentInput {
        profile_name: PROFILE.into(),
        document_run_id: run,
        expected_version_number: 1,
    }
}

#[sqlx::test(migrations = false)]
async fn issuing_a_new_document_version_updates_the_lookup_of_its_issue_time(pool: sqlx::PgPool) {
    use crate::documents::{finalize_document, refresh_document_draft};

    let f = Fixture::new(pool).await;
    let mut input = document_draft(&f).await;
    let first = finalize_document(&f.pool, input.clone(), Uuid::nil(), None, None).await.unwrap();
    f.define("report", vec![column("document", "link(doc_runs)"), column("issued", "text")]).await;
    f.formula("report", "issued", r#"(steel_get_column "document" "finalized_at")"#).await;
    let report = f.insert("report", vec![("document", link(input.document_run_id))]).await;
    assert_eq!(f.read("report", report, "issued").await.parse::<jiff::Timestamp>().unwrap(), first);

    let next = register_layout(&f, "Invoice {{number}}").await;
    crate::table_definition::apply_invoice_template_table(&f.pool, layout(next.id)).await.unwrap();
    let draft = refresh_document_draft(&f.pool, input.clone(), Some(next.id), Some(Uuid::nil()))
        .await.unwrap();
    input.expected_version_number = draft.version_number;
    let second = finalize_document(&f.pool, input, Uuid::nil(), None, None).await.unwrap();
    assert_ne!(first, second);
    assert_eq!(f.read("report", report, "issued").await.parse::<jiff::Timestamp>().unwrap(), second);
}

#[sqlx::test(migrations = false)]
async fn concurrent_finalization_of_the_same_revision_reports_an_already_issued_document(pool: sqlx::PgPool) {
    use crate::documents::finalize_document;

    let f = Fixture::new(pool).await;
    let input = document_draft(&f).await;
    let mut lock = f.pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM doc_runs WHERE id = $1 FOR UPDATE")
        .bind(input.document_run_id).execute(&mut *lock).await.unwrap();
    let issue = || finalize_document(&f.pool, input.clone(), Uuid::nil(), None, None);
    let release = async {
        concurrent::blocked_by(&mut lock).await;
        lock.commit().await.unwrap();
    };
    let (a, b, ()) = tokio::join!(issue(), issue(), release);
    let error = match (a, b) {
        (Ok(_), Err(error)) | (Err(error), Ok(_)) => crate::documents::status(error),
        results => panic!("Expected one issue and one refusal, got {results:?}"),
    };
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-2c06c3a6c5f8");
}

#[sqlx::test(migrations = false)]
async fn finalizing_changed_sources_commits_a_replacement_draft_for_review(pool: sqlx::PgPool) {
    use crate::documents::{DocumentState, finalize_document, get_latest_snapshot_for_run};

    let f = Fixture::new(pool).await;
    let input = document_draft(&f).await;
    let run = input.document_run_id;
    // Simulate a source change that did not run the document generation hook.
    let source = table_source::load(f.pool.pool(), f.ids("sales").await.1).await.unwrap();
    let number = f.physical("sales", "number").await;
    let mut tx = write_transaction::begin(&f.pool).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE {} SET "{number}" = 'I2'"#, source.physical_relation(),
    )))
    .execute(&mut *tx).await.unwrap();
    write_transaction::commit(tx, None).await.unwrap();

    let error = finalize_document(&f.pool, input, Uuid::nil(), None, None).await.unwrap_err();
    let error = crate::documents::status(error);
    assert_eq!(error.code(), Code::Aborted);
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-review-again");
    let draft = get_latest_snapshot_for_run(&f.pool, PROFILE, run).await.unwrap().unwrap();
    assert_eq!(draft.state, DocumentState::Draft);
    assert_eq!(draft.version_number, 2);
    assert_eq!(draft.data["number"], "I2");
}
