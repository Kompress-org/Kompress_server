//! The list says the same about a document as its checklist.

use super::*;
use api::InboxView::{self, *};

impl Case {
    async fn list(&self, view: InboxView, year: &str) -> api::ListReceivedDocumentsResponse {
        let input = api::ListReceivedDocumentsRequest {
            profile_name: SHARED.into(),
            view: view.into(),
            year: year.into(),
            ..Default::default()
        };
        let response = self
            .server
            .list_received_documents(request(self.anna, input))
            .await;
        response.unwrap().into_inner()
    }
}

fn ids(page: &api::ListReceivedDocumentsResponse) -> Vec<i64> {
    page.documents.iter().map(|document| document.id).collect()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn every_document_is_in_exactly_one_view(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.table(
        YEAR,
        "Bills",
        &[("Number", "text"), ("Document", "link(received_invoices)")],
    )
    .await;
    let receive = async |remote: &str, linked: bool| {
        let id = case.receive(remote, FULL_INVOICE).await;
        if linked {
            let row = case.read(id).await.items[0].row;
            case.insert(
                YEAR,
                "Bills",
                &[("Number", remote), ("Document", &text(row))],
            )
            .await;
        }
        id
    };
    let open = receive("1", false).await;
    let ticked = receive("2", true).await;
    // Approved although something is still open, and rejected although all is linked.
    let approved = receive("3", false).await;
    case.decide(case.decision(approved, Approval::Approved))
        .await
        .unwrap();
    let rejected = receive("4", true).await;
    case.decide(case.decision(rejected, Approval::Rejected))
        .await
        .unwrap();
    let refused = receive("5", false).await;
    let deleted = receive("6", false).await;
    let lost = receive("7", false).await;
    for (id, change) in [
        (
            refused,
            "import_id = NULL, import_error = 'unknown currency'",
        ),
        (
            lost,
            "import_id = NULL, import_error = 'too large', fetched = FALSE",
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE e_inbox SET {change} WHERE id = $1"
        )))
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    }
    let record: i64 = sqlx::query_scalar("SELECT kept.record_id FROM e_inbox JOIN xml_imports kept ON kept.id = import_id WHERE e_inbox.id = $1")
        .bind(deleted)
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE global.received_invoices SET deleted = TRUE WHERE id = $1")
        .bind(record)
        .execute(&pool)
        .await
        .unwrap();

    // A document nobody could take into the tables can still be decided.
    let checklist = case.read(refused).await;
    assert!(checklist.items.is_empty());
    assert_eq!(checklist.unavailable, "unknown currency");
    assert!(case.read(deleted).await.unavailable.contains("no longer"));
    let decided = receive("8", false).await;
    sqlx::query("UPDATE e_inbox SET import_id = NULL, import_error = 'unknown type' WHERE id = $1")
        .bind(decided)
        .execute(&pool)
        .await
        .unwrap();
    case.decide(case.decision(decided, Approval::Approved))
        .await
        .unwrap();

    let all = case.list(Unspecified, YEAR).await;
    let counts = all.counts.unwrap();
    let mut seen = Vec::new();
    for (view, expected, count) in [
        (NotFinished, vec![open], counts.not_finished),
        (ToApprove, vec![ticked], counts.to_approve),
        (Approved, vec![decided, approved], Some(counts.approved)),
        (Rejected, vec![rejected], Some(counts.rejected)),
        (Problem, vec![lost, deleted, refused], Some(counts.problem)),
    ] {
        let page = case.list(view, YEAR).await;
        assert_eq!(ids(&page), expected, "{view:?}");
        assert_eq!(
            (count, page.counts),
            (Some(expected.len() as u32), Some(counts)),
            "{view:?}"
        );
        seen.extend(expected);
    }
    seen.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!((ids(&all), counts.all as usize), (seen.clone(), seen.len()));
    // Each row says the same as the checklist of its document.
    for document in &all.documents {
        assert_eq!(
            document.checklist.as_ref(),
            Some(summary(&case.read(document.id).await)),
            "{}",
            document.id
        );
    }

    // Without a year only the decisions and the problems are known.
    let without = case.list(Unspecified, "").await;
    assert_eq!(ids(&without), seen);
    let counts = without.counts.unwrap();
    assert_eq!(
        (
            counts.not_finished,
            counts.to_approve,
            counts.approved,
            counts.rejected,
            counts.problem
        ),
        (None, None, 2, 1, 3)
    );
    let row = without
        .documents
        .iter()
        .find(|document| document.id == approved)
        .unwrap();
    let told = row.checklist.as_ref().unwrap();
    assert_eq!(
        (told.total, told.decision.as_ref().unwrap().approval()),
        (0, Approval::Approved)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_page_goes_on_where_the_last_one_ended(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.table(
        YEAR,
        "Bills",
        &[("Number", "text"), ("Document", "link(received_invoices)")],
    )
    .await;
    let mut open = Vec::new();
    for number in 1..=5 {
        let id = case.receive(&number.to_string(), FULL_INVOICE).await;
        if number % 2 == 1 {
            open.push(id);
        } else {
            let row = case.read(id).await.items[0].row;
            case.insert(YEAR, "Bills", &[("Number", "1"), ("Document", &text(row))])
                .await;
        }
    }
    let mut input = api::ListReceivedDocumentsRequest {
        profile_name: SHARED.into(),
        view: NotFinished.into(),
        year: YEAR.into(),
        page_size: 2,
        ..Default::default()
    };
    let mut found = Vec::new();
    for page in 0..2 {
        let response = case
            .server
            .list_received_documents(request(case.anna, input.clone()))
            .await
            .unwrap()
            .into_inner();
        // Only the first page counts, and it counts them all.
        assert_eq!(
            response
                .counts
                .map(|counts| (counts.all, counts.not_finished)),
            (page == 0).then_some((5, Some(3)))
        );
        found.extend(ids(&response));
        input.before_id = response.next_before_id;
    }
    open.reverse();
    assert_eq!((found, input.before_id), (open, 0));

    // A year that does not exist is no empty year.
    input.year = "missing".into();
    let error = case
        .server
        .list_received_documents(request(case.anna, input))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn without_the_right_to_the_inbox_nothing_is_told(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.table(
        YEAR,
        "Bills",
        &[("Number", "text"), ("Document", "link(received_invoices)")],
    )
    .await;
    let id = case.receive("1", FULL_INVOICE).await;
    let (inbox, bills) = (
        rbac::table_object(SHARED, "e_inbox"),
        rbac::table_object(YEAR, "Bills"),
    );
    role(&case.db, "checklist_reader", &[(&inbox, "read")]).await;
    role(&case.db, "checklist_stranger", &[(&bills, "read")]).await;
    let reader = user(&case.db, "reader", "checklist_reader").await;
    let stranger = user(&case.db, "stranger", "checklist_stranger").await;
    let input = || api::ListReceivedDocumentsRequest {
        profile_name: SHARED.into(),
        year: YEAR.into(),
        ..Default::default()
    };
    // The inbox alone is enough to see how far a document is.
    let page = case
        .server
        .list_received_documents(request(reader, input()))
        .await
        .unwrap()
        .into_inner();
    let counts = page.counts.unwrap();
    assert_eq!(
        (page.documents[0].id, counts.all, counts.not_finished),
        (id, 1, Some(1))
    );

    let target = case.asked(id).document.unwrap();
    let pdf = api::GetInvoicePdfRequest {
        profile_name: SHARED.into(),
        document: Some(api::get_invoice_pdf_request::Document::InboxId(id)),
        source: api::PdfSource::Auto.into(),
        ..Default::default()
    };
    let refused = [
        case.server
            .list_received_documents(request(stranger, input()))
            .await
            .err(),
        case.server
            .get_received_document(request(stranger, target.clone()))
            .await
            .err(),
        case.server
            .get_invoice_pdf(request(stranger, pdf))
            .await
            .err(),
        case.server
            .get_received_envelope(request(stranger, target.clone()))
            .await
            .err(),
        case.server
            .get_download_history(request(stranger, target))
            .await
            .err(),
        case.server
            .get_invoice_checklist(request(stranger, case.asked(id)))
            .await
            .err(),
    ];
    for error in refused {
        assert_eq!(error.unwrap().code(), Code::PermissionDenied);
    }
}
