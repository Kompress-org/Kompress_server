use super::super::{
    CORRECTION_MAPPING, PROFILE, build_preset, fill_invoice, insert, setup, try_type_over,
    type_over, values,
};
use crate::modules::xml::service;

pub(super) fn extend(mapping: &mut super::Mapping) {
    use super::{before, node, outgoing};
    use super::super::{linked, xml_api};
    mapping.namespaces.push(xml_api::XmlNamespace {
        prefix: "fix".into(), uri: "urn:kompress:einvoicing:correction:1".into(),
    });
    let original = |path: &str, column: &str| xml_api::XmlMappingNode {
        direction: xml_api::XmlDirection::Export.into(),
        ..linked(path, "Original invoice", column, "")
    };
    before(mapping, "cac:DespatchDocumentReference", [
        original("cac:BillingReference[2]/cac:InvoiceDocumentReference/cbc:ID", "Original invoice number"),
        original("cac:BillingReference[2]/cac:InvoiceDocumentReference/cbc:IssueDate", "Original issue date"),
        xml_api::XmlMappingNode {
            via_column: "Original invoice".into(),
            ..outgoing("cac:BillingReference[3]", "einvoice_references", "Invoice")
        },
        node("cac:BillingReference[3]/cac:InvoiceDocumentReference/cbc:ID", "Original invoice number"),
        node("cac:BillingReference[3]/cac:InvoiceDocumentReference/cbc:IssueDate", "Original issue date"),
    ]);
    for (path, group, table) in [
        ("cac:AdditionalDocumentReference", "fix:Attachments/cac:AdditionalDocumentReference", "einvoice_attachments"),
        ("cac:PaymentMeans[2]", "fix:Accounts/cac:PaymentMeans", "einvoice_accounts"),
    ] {
        let originals = mapping.nodes.iter().filter(|n| n.path.starts_with(path)).cloned().map(|mut n| {
            n.path = n.path.replacen(path, group, 1);
            if !n.repeat_table.is_empty() {
                n.repeat_table = table.into();
                n.column = "Invoice".into();
                n.via_column = "Original invoice".into();
            }
            n
        }).collect::<Vec<_>>();
        before(mapping, path, originals);
    }
    before(mapping, "cac:PaymentTerms", [
        node("cac:PaymentMeans[2]/fix:ReplacesIBAN", "Replaces IBAN"),
    ]);
    mapping.nodes.extend([
        outgoing("fix:Item", "einvoice_correction_items", "Correction"),
        node("fix:Item/fix:LineID", "Line ID"),
        node("fix:Item/fix:Name", "Corrected item name"),
    ]);
}

#[sqlx::test(migrations = false)]
async fn correction_changes_payment_and_party_details_but_reuses_immutable_adjustments(
    pool: sqlx::PgPool,
) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    let id = invoice.to_string();
    insert(
        &db,
        PROFILE,
        "einvoice_adjustments",
        &[
            ("Invoice", &id),
            ("VAT row", "1"),
            ("Charge", "false"),
            ("Reason", "Discount"),
            ("Amount", "10.00"),
        ],
    )
    .await;
    let table = "einvoice_corrections";
    let correction = insert(
        &db,
        PROFILE,
        table,
        &[
            ("Original invoice", &id),
            ("Number", "OP1"),
            ("Issue date", "2027-01-10"),
        ],
    )
    .await;
    type_over(
        &db,
        table,
        correction,
        &[
            ("Buyer registration id", "00001234"),
            ("Seller vat id", "SK1234567890"),
            ("Due date", "2027-01-20"),
            ("Tax point date", "2027-01-05"),
            ("Payment means", "58"),
            ("Contract reference", "Contract X"),
            ("Buyer email", "fix@example.com"),
        ],
    )
    .await;
    for field in [
        "Line total",
        "Discount total",
        "Rounding amount",
        "Prepaid amount",
        "Payable amount",
    ] {
        let error = try_type_over(&db, PROFILE, table, correction, &[(field, "99.00")])
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    assert_eq!(
        values(
            &db,
            PROFILE,
            table,
            correction,
            &["Tax exclusive total", "Payable amount"]
        )
        .await,
        ["140.00", "172.20"]
    );
    let template = service::template(&db, PROFILE, CORRECTION_MAPPING)
        .await
        .unwrap();
    let xml = service::export(&db, PROFILE, &template, correction)
        .await
        .unwrap();
    assert!(xml.contains("<cbc:PaymentMeansCode>58</cbc:PaymentMeansCode>"));
    assert!(xml.contains("<cbc:DueDate>2027-01-20</cbc:DueDate>"));
    assert!(xml.contains("<cbc:CompanyID>00001234</cbc:CompanyID>"));
    assert!(xml.contains("<cbc:CompanyID>SK1234567890</cbc:CompanyID>"));
    assert!(xml.contains("<cbc:ElectronicMail>fix@example.com</cbc:ElectronicMail>"));
    assert!(xml.contains("Contract X"));
    assert!(xml.contains(r#"<cbc:InvoicedQuantity unitCode="HUR">10</cbc:InvoicedQuantity>"#));
    assert_eq!(xml.matches("<cac:AllowanceCharge>").count(), 1);
    assert!(xml.contains(r#"<cbc:Amount currencyID="EUR">10.00</cbc:Amount>"#));
}

#[sqlx::test(migrations = false)]
async fn correction_uses_the_same_edited_xml_for_export_check_send_and_archive(pool: sqlx::PgPool) {
    use super::super::{
        CHANNEL, CORRECTION_CHANNEL, CORRECTION_FORMAT, MAPPING, access_point, api, check_for_send,
        date, kept_delivery, outgoing_sapi_channel, sapi_stub, send_current, service as billing,
    };
    let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let (endpoint, seen) = sapi_stub(Box::new(|request, earlier| {
        if request.path == "/sapi/document/send" && earlier.iter().any(|r| r.path == request.path) {
            (202, r#"{"providerDocumentId":"doc_2","status":"ACCEPTED"}"#.into())
        } else {
            access_point(request, earlier)
        }
    })).await;
    billing::put_channel(&db, outgoing_sapi_channel(endpoint.clone())).await.unwrap();
    billing::put_channel(&db, api::Channel {
        name: CORRECTION_CHANNEL.into(), format: CORRECTION_FORMAT.into(), mapping: CORRECTION_MAPPING.into(),
        ..outgoing_sapi_channel(endpoint)
    }).await.unwrap();
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    let id = invoice.to_string();
    type_over(&db, "einvoices", invoice, &[
        ("Original invoice number", "ADV-1"), ("Original issue date", "2027-01-02"),
    ]).await;
    insert(&db, PROFILE, "einvoice_references", &[
        ("Invoice", &id), ("Original invoice number", "ADV-2"), ("Original issue date", "2027-01-03"),
    ]).await;
    insert(&db, PROFILE, "einvoice_attachments", &[
        ("Invoice", &id), ("Document ID", "Proof"), ("File name", "Original.pdf"),
        ("MIME type", "application/pdf"), ("Content", "JVBERg=="),
    ]).await;
    for iban in ["SK1", "SK2"] {
        insert(&db, PROFILE, "einvoice_accounts", &[
            ("Invoice", &id), ("Payment means", "30"), ("IBAN", iban),
        ]).await;
    }
    let today = date(2027, 1, 10);
    check_for_send(&db, CHANNEL, invoice).await;
    let issued = send_current(&db, &api::SendDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
        ..Default::default()
    }, Some(writer.actor), today).await.unwrap();
    let (original, _) = kept_delivery(&pool, issued.delivery.unwrap().id).await;
    assert!(!original.contains("urn:kompress:einvoicing:correction"));
    let correction = insert(&db, PROFILE, "einvoice_corrections", &[
        ("Original invoice", &id), ("Number", "OP-1"), ("Issue date", "2027-01-10"),
    ]).await;
    type_over(&db, "einvoice_corrections", correction, &[
        ("Tax point date", "2027-01-05"), ("Buyer street", "Nová 8"),
    ]).await;
    let parent = correction.to_string();
    let template = service::template(&db, PROFILE, CORRECTION_MAPPING).await.unwrap();
    let unchanged = service::export(&db, PROFILE, &template, correction).await.unwrap();
    assert_eq!(unchanged.matches("<cac:BillingReference>").count(), 3);
    assert!(unchanged.find("FA-2027-0001").unwrap() < unchanged.find("ADV-1").unwrap());
    assert!(unchanged.find("ADV-1").unwrap() < unchanged.find("ADV-2").unwrap());
    assert!(unchanged.contains("Original.pdf") && unchanged.contains("JVBERg=="));
    assert!(unchanged.contains(">SK1<") && unchanged.contains(">SK2<"));
    insert(&db, PROFILE, "einvoice_correction_items", &[
        ("Correction", &parent), ("Line ID", "2"), ("Corrected item name", "Travel & tickets"),
    ]).await;
    let renamed = service::export(&db, PROFILE, &template, correction).await.unwrap();
    assert_eq!(renamed, unchanged.replace(">Travel<", ">Travel &amp; tickets<"));
    assert_ne!(renamed, unchanged);
    insert(&db, PROFILE, "einvoice_correction_attachments", &[
        ("Correction", &parent), ("Document ID", "New proof"), ("URI", "https://example.com/new"),
    ]).await;
    insert(&db, PROFILE, "einvoice_correction_accounts", &[
        ("Correction", &parent), ("Payment means", "30"), ("IBAN", "SK3"), ("Replaces IBAN", "SK 1"),
    ]).await;
    insert(&db, PROFILE, "einvoice_correction_accounts", &[
        ("Correction", &parent), ("Payment means", "30"), ("IBAN", "SK4"),
    ]).await;
    let xml = service::export(&db, PROFILE, &template, correction).await.unwrap();
    for kept in ["Nová 8", "ADV-1", "ADV-2", "Travel &amp; tickets", "Original.pdf", "New proof",
        ">SK2<", ">SK3<", ">SK4<", "Consulting"]
    {
        assert_eq!(xml.matches(kept).count(), 1, "{kept}");
    }
    assert_eq!(xml.matches("<cac:PaymentMeans>").count(), 4);
    assert!(!xml.contains(">SK1<") && !xml.contains("fix:") && !xml.contains("xmlns:fix"));
    let checked = super::super::local_gate::fixture_check(&db, &api::CheckDocumentRequest {
        profile_name: PROFILE.into(), channel: CORRECTION_CHANNEL.into(), record_id: correction,
    }, Some(writer.actor), today).await.unwrap();
    assert!(checked.can_send, "{:?}", checked.issues);
    assert_eq!(checked.xml, xml);
    let request = api::SendDocumentRequest {
        profile_name: PROFILE.into(), channel: CORRECTION_CHANNEL.into(), record_id: correction,
        xml_sha256: crate::digest::sha256_hex(unchanged.as_bytes()),
    };
    assert_eq!(billing::send_document(&db, &request, Some(writer.actor), today).await.unwrap_err().code(), tonic::Code::Aborted);
    let sent = billing::send_document(&db, &api::SendDocumentRequest {
        xml_sha256: checked.xml_sha256, ..request
    }, Some(writer.actor), today).await.unwrap();
    let submitted: serde_json::Value = serde_json::from_str(&seen.lock().unwrap().last().unwrap().body).unwrap();
    assert_eq!(submitted["payload"], xml);
    let archived = crate::modules::legal_archive::service::get_entry(&db, PROFILE, sent.archive_id.unwrap()).await.unwrap();
    assert_eq!(archived.content, xml.as_bytes());
    let source = service::template(&db, PROFILE, MAPPING).await.unwrap();
    assert_eq!(service::export(&db, PROFILE, &source, invoice).await.unwrap(), original);
}

#[sqlx::test(migrations = false)]
async fn invalid_correction_edits_never_fall_back_to_the_unedited_invoice(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    let template = service::template(&db, PROFILE, CORRECTION_MAPPING).await.unwrap();
    let correction = insert(&db, PROFILE, "einvoice_corrections", &[
        ("Original invoice", &invoice.to_string()), ("Number", "OP-1"), ("Issue date", "2027-01-10"),
    ]).await;
    let parent = correction.to_string();
    let table = "einvoice_correction_items";
    let edit = insert(&db, PROFILE, table, &[
        ("Correction", &parent), ("Line ID", "999"), ("Corrected item name", "Replacement"),
    ]).await;
    let rejected = async || {
        assert_eq!(service::export(&db, PROFILE, &template, correction).await.unwrap_err().code(),
            tonic::Code::InvalidArgument);
    };
    rejected().await;
    type_over(&db, table, edit, &[("Line ID", "1"), ("Corrected item name", "")]).await;
    rejected().await;
    type_over(&db, table, edit, &[("Corrected item name", "New name")]).await;
    type_over(&db, "einvoice_lines", 2, &[("Line ID", "1")]).await;
    rejected().await;
    type_over(&db, "einvoice_lines", 2, &[("Line ID", "2")]).await;
    assert!(service::export(&db, PROFILE, &template, correction).await.unwrap().contains("New name"));
    let second = insert(&db, PROFILE, table, &[
        ("Correction", &parent), ("Line ID", "1"), ("Corrected item name", "Second name"),
    ]).await;
    rejected().await;
    type_over(&db, table, second, &[("Line ID", "2")]).await;
    let account = insert(&db, PROFILE, "einvoice_correction_accounts", &[
        ("Correction", &parent), ("IBAN", "SK2"), ("Replaces IBAN", "SK1"),
    ]).await;
    rejected().await;
    type_over(&db, "einvoice_correction_accounts", account, &[("Replaces IBAN", "")]).await;
    let xml = service::export(&db, PROFILE, &template, correction).await.unwrap();
    assert!(xml.contains("New name") && xml.contains("Second name"));
    let mut broken = template.clone();
    let instructions = broken.root.children.iter_mut().find(|e| e.name.local == "Item").unwrap();
    instructions.children.pop();
    assert!(service::export(&db, PROFILE, &broken, correction).await.is_err());
    insert(&db, PROFILE, "einvoice_accounts", &[
        ("Invoice", &invoice.to_string()), ("Payment means", "30"), ("IBAN", "SK2"),
    ]).await;
    rejected().await;
    type_over(&db, "einvoice_correction_accounts", account, &[("IBAN", "SK3")]).await;
    insert(&db, PROFILE, "einvoice_attachments", &[
        ("Invoice", &invoice.to_string()), ("Document ID", "Proof"),
    ]).await;
    insert(&db, PROFILE, "einvoice_correction_attachments", &[
        ("Correction", &parent), ("Document ID", "Proof"),
    ]).await;
    rejected().await;
}
