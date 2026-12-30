use super::*;
use crate::{PdfSource, WarningCode};

#[tokio::test]
async fn warnings_from_list_and_silent_detail_keep_unknown_codes() {
    let (url,server)=mock(vec![
 json(r#"{"documents":[{"id":7,"updated_at":"2026-12-01T10:00:02Z","warnings":[{"code":"iban_changed","message":"…7541 → …5671"},{"code":"new_supplier","message":"New"},{"code":"sender_mismatch","message":"Different"}]},{"id":8,"updated_at":"2026-12-01T10:00:03Z","warnings":null}],"nextCursor":"next","hasMore":false}"#),
 json(r#"{"id":7,"warnings":[{"code":"later","message":"Keep this"}]}"#)
 ]).await;
    let provider = test_provider(&url);
    let list = provider.inbox(COMPANY, None).await.unwrap();
    let warnings = list.items[0].warnings.as_ref().unwrap();
    assert_eq!(warnings[0].code, WarningCode::IbanChanged);
    assert_eq!(warnings[1].code, WarningCode::NewSupplier);
    assert_eq!(warnings[2].code, WarningCode::SenderMismatch);
    assert!(list.items[1].warnings.is_none());
    // Neither row tells its approval. That is not the same as having none.
    assert!(list.items.iter().all(|item| item.approval.is_none()));
    let detail = provider.invoice_warnings("7").await.unwrap().unwrap();
    assert_eq!(detail[0].code, WarningCode::Unknown("later".into()));
    assert_eq!(detail[0].message, "Keep this");
    assert!(server.await.unwrap()[1].contains("/inbox/7?silentDownload=true"));
}

#[tokio::test]
async fn pdf_auto_asks_once_per_document_and_keeps_incoming_download_silent() {
    let (url, server) = mock(vec![
        json("%PDF-1.7"),
        json("%PDF-1.4"),
        Reply(404, "", "{}"),
        json("wrong"),
    ]).await;
    let p = test_provider(&url);
    for (direction, id) in [(Direction::Incoming, "7"), (Direction::Outgoing, "8")] {
        assert_eq!(p.pdf(direction, id, PdfSource::Auto).await.unwrap().source, PdfSource::Auto);
    }
    assert_eq!(
        p.pdf(Direction::Incoming, "7", PdfSource::Auto).await.unwrap_err().http_status,
        404
    );
    assert!(p.pdf(Direction::Outgoing, "8", PdfSource::Generated).await.is_err());
    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests[0].contains("/inbox/7/pdf?silentDownload=true&source=auto"));
    assert!(requests[1].contains("/invoices/8/pdf?source=auto"));
    assert!(requests[2].contains("/inbox/7/pdf?silentDownload=true&source=auto"));
    assert!(requests[3].contains("/invoices/8/pdf?source=generated"));
}

#[tokio::test]
async fn threshold_uses_the_documented_request() {
    let (url, server) = mock(vec![Reply(204, "", "")]).await;
    test_provider(&url).set_threshold(80).await.unwrap();
    let request = &server.await.unwrap()[0];
    assert!(request.starts_with("PUT /api/v1/account/notify-threshold "));
    assert!(request.ends_with(r#"{"pct":80}"#));
}

#[tokio::test]
async fn download_state_is_silent_and_uses_only_the_named_fields() {
    let (url, server) = mock(vec![json(r#"{"id":7,"read":false,"downloaded":null,"downloads":[{"at":"2026-12-01T10:00:00Z"}]}"#)]).await;
    let state = test_provider(&url).download_state("7").await.unwrap();
    assert_eq!((state.read, state.downloaded), (Some(false), None));
    assert!(server.await.unwrap()[0].contains("/inbox/7?silentDownload=true"));
}
