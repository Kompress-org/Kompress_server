//! The buyer uses the same editable records as a supplier. Reuse all of the
//! Billing fields but make selecting a self-billed type an explicit choice.
use super::{
    DatabaseContext, PROFILE, api, credit_note_format, credit_note_mapping, peppol_format,
    peppol_mapping, presets, service, xml_api,
};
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

fn mapping(mut mapping: xml_api::XmlMapping, name: &str) -> xml_api::XmlMapping {
    mapping.name = name.into();
    for node in &mut mapping.nodes {
        match node.path.as_str() {
            "cbc:CustomizationID" => node.value = presets::SELF_BILLING.into(),
            "cbc:ProfileID" => node.value = presets::SELF_BILLING_PROCESS.into(),
            "cbc:InvoiceTypeCode" | "cbc:CreditNoteTypeCode" => node.value.clear(),
            "cbc:Note" => node.value = presets::SELF_BILLING_NOTE.into(),
            _ => {}
        }
    }
    mapping
}

fn format(mut format: api::Format, name: &str) -> api::Format {
    format.name = name.into();
    format.description =
        "Peppol BIS Self-Billing 3.0. The buyer sends to the supplier under a written agreement."
            .into();
    for rule in &mut format.rules {
        rule.allowed_values = match rule.path.as_str() {
            "cbc:CustomizationID" => vec![presets::SELF_BILLING.into()],
            "cbc:ProfileID" => vec![presets::SELF_BILLING_PROCESS.into()],
            "cbc:InvoiceTypeCode" if !rule.required => vec!["389".into(), "527".into()],
            "cbc:CreditNoteTypeCode" if !rule.required => vec!["261".into()],
            _ => continue,
        };
    }
    format
}

pub(super) async fn install(db: &DatabaseContext) {
    for ((_, format_name, mapping_name), base_format, base_mapping) in [
        (INVOICE, peppol_format(), peppol_mapping(PROFILE)),
        (CREDIT, credit_note_format(), credit_note_mapping(PROFILE)),
    ] {
        xml::put_mapping(db, mapping(base_mapping, mapping_name))
            .await
            .unwrap();
        service::put_format(db, format(base_format, format_name))
            .await
            .unwrap();
    }
}

#[sqlx::test(migrations = false)]
async fn self_billed_documents_cannot_be_submitted_on_a_supplier_channel(pool: sqlx::PgPool) {
    use super::{CREDIT_NOTE_MAPPING, MAPPING, build_preset, fill_credit_note, type_over};
    use crate::modules::einvoicing::format::Format;
    use crate::modules::xml::parse;
    let (db, _) = super::setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [id, _, note, _] = fill_credit_note(&db).await;
    let date = super::date(2027, 2, 4);
    for ((_, name, mapping), table, record, base, original, code) in [
        (INVOICE, "einvoices", id, peppol_format(), MAPPING, "389"),
        (
            CREDIT,
            "einvoice_credit_notes",
            note,
            credit_note_format(),
            CREDIT_NOTE_MAPPING,
            "261",
        ),
    ] {
        let template = xml::template(&db, PROFILE, mapping).await.unwrap();
        let buyer = Format::from_proto(&format(base.clone(), name)).unwrap();
        let supplier = Format::from_proto(&base).unwrap();
        let untyped = xml::export(&db, PROFILE, &template, record).await.unwrap();
        assert!(!buyer.check(&parse(&untyped).unwrap(), date).can_send());
        type_over(&db, table, record, &[("Type code", code)]).await;
        let xml = xml::export(&db, PROFILE, &template, record).await.unwrap();
        assert!(xml.contains(presets::SELF_BILLING_NOTE));
        let checked = buyer.check(&parse(&xml).unwrap(), date);
        assert!(checked.can_send(), "{:?}", checked.issues);
        let wrong = xml::template(&db, PROFILE, original).await.unwrap();
        let ordinary = xml::export(&db, PROFILE, &wrong, record).await.unwrap();
        assert!(!supplier.check(&parse(&ordinary).unwrap(), date).can_send());
    }
}

#[sqlx::test(migrations = false)]
async fn bundled_self_billed_debit_note_submits_the_buyer_as_sender(pool: sqlx::PgPool) {
    use super::{
        access_point, fill_invoice, import_blueprint, outgoing_sapi_channel, sapi_stub,
        send_current, setup, try_type_over,
    };
    let (db, writer) = setup(&pool, &[]).await;
    let profile = "buyer";
    import_blueprint(&db, profile, presets::SK_EFAKTURA, writer.actor).await;
    let invoice = fill_invoice(&db, profile, "2020123456").await;
    let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
    let (name, format, mapping) = INVOICE;
    service::put_channel(
        &db,
        api::Channel {
            name: name.into(),
            profile_name: profile.into(),
            mapping: mapping.into(),
            format: format.into(),
            participant_id: "0245:2020654321".into(),
            ..outgoing_sapi_channel(endpoint)
        },
    )
    .await
    .unwrap();
    let today = super::date(2027, 1, 10);
    let request = api::CheckDocumentRequest {
        profile_name: profile.into(),
        channel: name.into(),
        record_id: invoice,
    };
    try_type_over(&db, profile, "einvoices", invoice, &[("Type code", "527")])
        .await
        .unwrap();
    let rejected = service::check_document(&db, &request, None, today)
        .await
        .unwrap();
    assert!(
        rejected
            .issues
            .iter()
            .any(|issue| issue.path.starts_with("cac:BillingReference"))
    );
    try_type_over(
        &db,
        profile,
        "einvoices",
        invoice,
        &[("Original invoice number", "SB-41")],
    )
    .await
    .unwrap();
    let checked = service::check_document(&db, &request, None, today)
        .await
        .unwrap();
    assert!(checked.can_send, "{:?}", checked.issues);
    let sent = send_current(
        &db,
        &api::SendDocumentRequest {
            profile_name: profile.into(),
            channel: name.into(),
            record_id: invoice,
            ..Default::default()
        },
        None,
        today,
    )
    .await
    .unwrap();
    assert_eq!(
        sent.delivery.unwrap().status(),
        api::DeliveryStatus::Accepted
    );
    let request = seen.lock().unwrap().last().cloned().unwrap();
    assert_eq!(request.path, "/sapi/document/send");
    let body: serde_json::Value = serde_json::from_str(&request.body).unwrap();
    assert_eq!(body["metadata"]["senderParticipantId"], "0245:2020654321");
    assert_eq!(body["metadata"]["receiverParticipantId"], "0245:2020123456");
    assert_eq!(body["metadata"]["processId"], presets::SELF_BILLING_PROCESS);
    assert_eq!(
        body["metadata"]["documentTypeId"],
        format!("{}::Invoice##{}::2.1", super::UBL, presets::SELF_BILLING)
    );
    assert!(
        body["payload"]
            .as_str()
            .unwrap()
            .contains("<cbc:InvoiceTypeCode>527</cbc:InvoiceTypeCode>")
    );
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
        "einvoice_credit_notes",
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
        let (code, contract, process, seller, buyer): (String, String, String, String, String) =
            sqlx::query_as(
                "SELECT type_code, specification_id, business_process, seller_electronic_address, buyer_electronic_address
                 FROM inbox_invoices WHERE id = $1 AND schema_id = (SELECT id FROM schemas WHERE name = $2)",
            ).bind(doc.record_id.unwrap()).bind(PROFILE).fetch_one(&pool).await.unwrap();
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
