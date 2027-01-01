//! The buyer uses the same editable records as a supplier. Reuse all of the
//! Billing fields but make selecting a self-billed type an explicit choice.
use super::{PROFILE, api, presets, service};
use crate::modules::xml::service as xml;

pub(super) const INVOICE: (&str, &str, &str) = (
    "eFaktúra samofaktúra",
    "Peppol BIS Self-Billing 3.0 (SK eFaktúra 2027)",
    "Peppol self-billing invoice",
);
pub(super) const CREDIT: (&str, &str, &str) = (
    "eFaktúra samofaktúra dobropis",
    "Peppol BIS Self-Billing 3.0 credit note (SK eFaktúra 2027)",
    "Peppol self-billing credit note",
);

#[sqlx::test(migrations = false)]
async fn self_billed_documents_cannot_be_submitted_on_a_supplier_channel(pool: sqlx::PgPool) {
    use super::{build_preset, fill_credit_note, type_over};
    use crate::modules::einvoicing::format::Format;
    use crate::modules::einvoicing::postman::routing;
    use crate::modules::xml::parse;
    let (db, _) = super::setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [id, _, note, _] = fill_credit_note(&db).await;
    for ((_, name, mapping), record, code) in [(INVOICE, id, "389"), (CREDIT, note, "261")] {
        let template = xml::template(&db, PROFILE, mapping).await.unwrap();
        let buyer = Format::from_proto(&service::get_format(&db, name).await.unwrap()).unwrap();
        let untyped = xml::export(&db, PROFILE, &template, record).await.unwrap();
        assert!(routing::Metadata::of(&parse(&untyped).unwrap(), jiff::Timestamp::now()).is_err());
        type_over(&db, "einvoices", record, &[("Type code", code)]).await;
        let xml = xml::export(&db, PROFILE, &template, record).await.unwrap();
        // The wording the law asks for is up to the person who writes the invoice.
        assert!(!xml.contains("<cbc:Note>"));
        let document = parse(&xml).unwrap();
        let checked = buyer.check(&document);
        assert!(checked.can_send(), "{:?}", checked.problems);
        let now = jiff::Timestamp::now();
        let route = routing::Metadata::for_sender(&document, now, "0245:2020654321").unwrap();
        assert_eq!(route.receiver_participant_id, "0245:2020123456");
        assert!(routing::Metadata::for_sender(&document, now, "0245:2020123456").is_err());
    }
}

#[sqlx::test(migrations = false)]
async fn bundled_self_billed_debit_note_names_the_buyer_as_sender(pool: sqlx::PgPool) {
    use super::{fill_invoice, import_blueprint, preview, setup, try_type_over};
    use crate::modules::einvoicing::postman::routing;
    let (db, writer) = setup(&pool, &[]).await;
    let profile = "buyer";
    import_blueprint(&db, profile, &super::local_setup(), writer.actor).await;
    let invoice = fill_invoice(&db, profile, "2020123456").await;
    try_type_over(&db, profile, "einvoices", invoice, &[("Type code", "527")])
        .await
        .unwrap();
    super::insert(&db, profile, "einvoice_references", &[
        ("Invoice", &invoice.to_string()), ("Original invoice number", "SB-41"), ("Purpose", "change"),
    ]).await;
    let seen = preview(&db, profile, invoice).await.unwrap();
    assert!(seen.can_issue && !seen.requires_validation_override, "{:?}", seen.problems);
    assert!(seen.xml.contains("<cbc:InvoiceTypeCode>527</cbc:InvoiceTypeCode>"));
    let document = crate::modules::xml::parse(&seen.xml).unwrap();
    let route = routing::Metadata::for_sender(&document, jiff::Timestamp::now(), "0245:2020654321").unwrap();
    assert_eq!(route.sender_participant_id, "0245:2020654321");
    assert_eq!(route.receiver_participant_id, "0245:2020123456");
    assert_eq!(route.process_id, presets::SELF_BILLING_PROCESS);
    assert_eq!(route.document_type_id, format!("{}::Invoice##{}::2.1", super::UBL, presets::SELF_BILLING));
}

#[sqlx::test(migrations = false)]
async fn seller_receives_self_billed_invoice_and_credit_without_swapping_legal_roles(
    pool: sqlx::PgPool,
) {
    use super::{
        CHANNEL, UBL, UBL_CREDIT_NOTE, access_point, build_preset, fill_credit_note, listed,
        outgoing_sapi_channel, receive_documents, sapi_stub, setup, type_over,
    };
    use serde_json::json;

    let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [id, _, credit, _] = fill_credit_note(&db).await;
    type_over(&db, "einvoices", id, &[("Type code", "389")]).await;
    type_over(
        &db,
        "einvoices",
        credit,
        &[("Type code", "261")],
    )
    .await;
    let template = xml::template(&db, PROFILE, INVOICE.2).await.unwrap();
    let invoice = xml::export(&db, PROFILE, &template, id).await.unwrap();
    let template = xml::template(&db, PROFILE, CREDIT.2).await.unwrap();
    let note = xml::export(&db, PROFILE, &template, credit).await.unwrap();

    let envelope = |id: &str, namespace: &str, root: &str| {
        let mut metadata = listed(id);
        metadata["senderParticipantId"] = "0245:2020654321".into();
        metadata["receiverParticipantId"] = "0245:2020123456".into();
        metadata["processId"] = presets::SELF_BILLING_PROCESS.into();
        metadata["documentTypeId"] =
            format!("{namespace}::{root}##{}::2.1", presets::SELF_BILLING).into();
        metadata
    };
    let first = envelope("sb-invoice", UBL, "Invoice");
    let second = envelope("sb-credit", UBL_CREDIT_NOTE, "CreditNote");
    let (endpoint, _) = sapi_stub(Box::new(move |request, before| {
        let body = match request.path.as_str() {
            "/sapi/document/receive" => json!({"documents":[first, second]}),
            "/sapi/document/receive/sb-invoice" => {
                json!({"metadata":first, "payload":invoice, "payloadFormat":"XML"})
            }
            "/sapi/document/receive/sb-credit" => {
                json!({"metadata":second, "payload":note, "payloadFormat":"XML"})
            }
            _ => return access_point(request, before),
        };
        (200, body.to_string())
    }))
    .await;
    service::put_channel(&db, outgoing_sapi_channel(endpoint))
        .await
        .unwrap();
    let received = receive_documents(
        &db,
        writer.actor,
        &api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
        },
    )
    .await
    .unwrap();
    assert!(received.failures.is_empty(), "{:?}", received.failures);
    assert_eq!(received.documents.len(), 2);
    for doc in received.documents {
        assert!(doc.import_error.is_empty(), "{}", doc.import_error);
        assert!(doc.settled && doc.archive_id.is_some());
        assert_eq!(doc.sender_participant_id, "0245:2020654321");
        assert_eq!(doc.receiver_participant_id, "0245:2020123456");
        let [code, contract, process, seller, buyer]: [String; 5] = super::values(
            &db, PROFILE, "received_invoices", doc.record_id.unwrap(), &[
                "Type code", "Specification ID", "Business process", "Seller electronic address", "Buyer electronic address",
            ],
        ).await.try_into().unwrap();
        assert_eq!(
            code,
            if doc.provider_document_id == "sb-invoice" {
                "389"
            } else {
                "261"
            }
        );
        assert_eq!(contract, presets::SELF_BILLING);
        assert_eq!(process, presets::SELF_BILLING_PROCESS);
        assert_eq!(seller, "2020123456");
        assert_eq!(buyer, "2020654321");
    }
}
