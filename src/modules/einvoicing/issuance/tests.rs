use super::*;
use crate::modules::xml::tests::database::{PROFILE, create_table, insert, setup};

const XML: &str = "<Invoice>\r\n  <ID>42</ID>\r\n</Invoice>\n";
const PDF: &[u8] = b"%PDF-1.7\nreviewed bytes\n%%EOF\n";

fn reviewed() -> (api::OutgoingInvoicePreview, api::IssueOutgoingInvoiceRequest) {
    let review_sha256 = sha256_hex(b"review");
    let preview = api::OutgoingInvoicePreview {
        xml: XML.into(),
        pdf: PDF.to_vec(),
        review_sha256: review_sha256.clone(),
        can_issue: true,
        ..Default::default()
    };
    let request = api::IssueOutgoingInvoiceRequest {
        document: Some(api::InvoiceDocumentRequest { profile_name: PROFILE.into(), ..Default::default() }),
        review_sha256,
        ..Default::default()
    };
    (preview, request)
}

#[test]
fn missing_files_and_validation_errors_require_independent_confirmation() {
    let confirm = |preview: &api::OutgoingInvoicePreview, request: &api::IssueOutgoingInvoiceRequest| {
        Issue { invoice: &Default::default(), preview, request, snapshot: &Value::Null }.confirm().map(drop)
    };
    for (xml, pdf) in [(true, true), (true, false), (false, true), (false, false)] {
        let (mut preview, mut request) = reviewed();
        if !xml {
            preview.xml.clear();
        }
        if !pdf {
            preview.pdf.clear();
        }
        assert_eq!(confirm(&preview, &request).is_ok(), xml && pdf);
        preview.requires_validation_override = true;
        request.confirm_missing_file = true;
        assert_eq!(confirm(&preview, &request).unwrap_err().code(), Code::FailedPrecondition);
        request.accept_validation_errors = true;
        request.confirm_missing_file = false;
        assert_eq!(confirm(&preview, &request).is_ok(), xml && pdf);
        request.confirm_missing_file = true;
        confirm(&preview, &request).unwrap();
        request.review_sha256 = sha256_hex(b"stale");
        assert_eq!(confirm(&preview, &request).unwrap_err().code(), Code::Aborted);
    }
}

#[tokio::test]
async fn a_changed_invoice_goes_back_to_the_person_after_one_comparison() {
    use crate::error::fake_database::database_error;

    let (preview, mut request) = reviewed();
    request.review_sha256 = sha256_hex(b"stale");
    let confirm = || {
        Issue { invoice: &Default::default(), preview: &preview, request: &request, snapshot: &Value::Null }
            .confirm().map(drop).unwrap_err()
    };
    let refusals: [&dyn Fn() -> Status; 2] = [&outgoing::stale, &confirm];
    for refuse in refusals {
        // A real conflict before the comparison still runs again.
        for conflicts in [0, 1] {
            let attempts = std::cell::Cell::new(0);
            let error = write_transaction::retry(|| {
                attempts.set(attempts.get() + 1);
                let failure = if attempts.get() <= conflicts {
                    crate::error::database(database_error("40001", "could not serialize access"))
                } else {
                    refuse()
                };
                async move { Err::<(), _>(failure) }
            }).await.unwrap_err();
            assert_eq!(attempts.get(), conflicts + 1);
            assert_eq!(error.code(), Code::Aborted);
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-review-again");
            assert_eq!(error.message(), "Source data changed. Review the refreshed draft before issuing.");
        }
    }
}

#[test]
fn confirming_a_missing_xml_does_not_drop_the_reviewed_pdf() {
    let (mut preview, mut request) = reviewed();
    preview.xml.clear();
    request.confirm_missing_file = true;
    let confirm = |request: &api::IssueOutgoingInvoiceRequest| {
        Issue { invoice: &Default::default(), preview: &preview, request, snapshot: &Value::Null }.confirm().map(drop)
    };
    confirm(&request).unwrap();
    assert_eq!(preview.pdf, PDF);
    request.confirm_missing_file = false;
    assert_eq!(confirm(&request).unwrap_err().code(), Code::FailedPrecondition);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn original_bytes_and_the_first_manual_send_remain_independent(pool: sqlx::PgPool) {
    let (db, writer) = setup(&pool, &["xml", "legal_archive", "einvoicing"]).await;
    create_table(&db, "invoices", &[("Number", "text")]).await;
    let record_id = insert(&db, "invoices", &[("Number", "42")]).await;
    let (schema, table) = sqlx::query_as::<_, (i64, i64)>(
        "SELECT s.id, t.id FROM schemas s JOIN table_definitions t ON t.schema_id = s.id
         WHERE s.name = $1 AND t.table_name = 'invoices'",
    ).bind(PROFILE).fetch_one(&pool).await.unwrap();
    let role = "manual_operator";
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ($1, 'data', FALSE)")
        .bind(role).execute(&pool).await.unwrap();
    for grant in [action::READ, action::UPDATE] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, $3)")
            .bind(role).bind(rbac::table_object(PROFILE, "invoices")).bind(grant)
            .execute(&pool).await.unwrap();
    }
    let sender = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('sender', $1, 'SK') RETURNING id")
        .bind(role).fetch_one(&pool).await.unwrap();
    if rbac::init_rbac(&pool).await.is_err() {
        rbac::reload(&pool).await.unwrap();
    }
    let mut invoice = api::PreparedInvoice { record_id, number: "42".into(), ..Default::default() };
    let snapshot = json!({ "table_ids": [table], "mapping": "original", "number": "42" });
    let (preview, mut request) = reviewed();
    request.document.as_mut().unwrap().record_id = record_id;
    // Nothing invents a missing date.
    let mut tx = db.begin().await.unwrap();
    let undated = Issue { invoice: &invoice, request: &request, preview: &preview, snapshot: &snapshot };
    let refused = store(&mut tx, schema, table, writer.actor, undated).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    tx.rollback().await.unwrap();
    invoice.issue_date = "2027-01-05".into();
    let issue = || Issue { invoice: &invoice, request: &request, preview: &preview, snapshot: &snapshot };
    let mut tx = db.begin().await.unwrap();
    let first = store(&mut tx, schema, table, writer.actor, issue()).await.unwrap();
    assert_eq!(first.state(), api::ManualInvoiceState::Issued);
    assert_eq!(first.issued_by, "xml-test");
    assert_eq!(first.xml_sha256, sha256_hex(XML.as_bytes()));
    assert_eq!(first.pdf_sha256, sha256_hex(PDF));
    assert_eq!(original(&mut tx, schema, table, record_id).await.unwrap(), Some((XML.into(), "original".into())));
    tx.commit().await.unwrap();

    let mut tx = db.begin().await.unwrap();
    assert_eq!(store(&mut tx, schema, table, writer.actor, issue()).await.unwrap_err().code(), Code::AlreadyExists);
    tx.rollback().await.unwrap();
    let archived = legal_archive::service::get_entry(&db, PROFILE, first.archive_id).await.unwrap();
    assert_eq!(archived.content, serde_json::to_vec(&snapshot).unwrap());
    assert_eq!(archived.archived_by, writer.actor.to_string());
    let mut input = api::IssuedInvoiceRequest { profile_name: PROFILE.into(), ..Default::default() };
    assert_eq!(mark_sent(&db, role, sender, &input).await.unwrap_err().code(), Code::NotFound);
    input.issue_id = first.id;
    let sent = mark_sent(&db, role, sender, &input).await.unwrap();
    assert_eq!(sent.sent_by, "sender");
    assert!(!sent.sent_at.is_empty());
    assert_eq!(sent.state(), api::ManualInvoiceState::MarkedSent);
    assert_eq!(sent.issued_at, first.issued_at);
    assert_eq!(mark_sent(&db, role, writer.actor, &input).await.unwrap(), sent);
    let read = get(&db, role, &input).await.unwrap();
    assert_eq!(read.issue, Some(sent));
    assert_eq!(read.xml, XML);
    assert_eq!(read.pdf, PDF);
    assert!(!read.derived_xml && !read.derived_pdf);
    let mut conn = pool.acquire().await.unwrap();
    assert_eq!(legal_archive::chain::verify_chain_on(&mut conn, schema).await.unwrap(), 3);
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM einvoicing_deliveries")
        .fetch_one(&mut *conn).await.unwrap(), 0);
}
