use super::{Document, Mapping, before, node, outgoing};

pub(super) fn add(mapping: &mut Mapping, doc: Document) {
    let group = "cac:AdditionalDocumentReference";
    let file = format!("{group}/cac:Attachment/cbc:EmbeddedDocumentBinaryObject");
    before(
        mapping,
        "cac:AccountingSupplierParty",
        [
            outgoing(group, &doc.table("attachments"), doc.parent()),
            node(&format!("{group}/cbc:ID"), "Document ID"),
            node(&format!("{group}/cbc:DocumentTypeCode"), "Document type code"),
            node(&format!("{group}/cbc:DocumentDescription"), "Description"),
            node(&file, "Content"),
            node(&format!("{file}/@mimeCode"), "MIME type"),
            node(&format!("{file}/@filename"), "File name"),
            node(
                &format!("{group}/cac:Attachment/cac:ExternalReference/cbc:URI"),
                "URI",
            ),
        ],
    );
}

#[sqlx::test(migrations = false)]
async fn embeds_original_file_and_keeps_external_reference_separate(pool: sqlx::PgPool) {
    use super::super::{MAPPING, PROFILE, build_preset, insert, setup};
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let invoice = insert(
        &db,
        PROFILE,
        "einvoices",
        &[("Number", "FA1"), ("Currency code", "EUR")],
    )
    .await
    .to_string();
    for row in [
        vec![
            ("Invoice", invoice.as_str()),
            ("Document ID", "DL-1"),
            ("File name", "A & B.pdf"),
            ("MIME type", "application/pdf"),
            ("Content", "JVBERg=="),
        ],
        vec![
            ("Invoice", invoice.as_str()),
            ("Document ID", "DL-2"),
            ("URI", "https://example.com/slip"),
        ],
    ] {
        insert(&db, PROFILE, "einvoice_attachments", &row).await;
    }
    let template = service::template(&db, PROFILE, MAPPING).await.unwrap();
    let xml = service::export(&db, PROFILE, &template, invoice.parse().unwrap())
        .await
        .unwrap();
    assert_eq!(xml.matches("<cac:AdditionalDocumentReference>").count(), 2);
    assert!(xml.contains(r#"<cbc:EmbeddedDocumentBinaryObject mimeCode="application/pdf" filename="A &amp; B.pdf">JVBERg==</cbc:EmbeddedDocumentBinaryObject>"#));
    assert!(xml.contains("<cbc:URI>https://example.com/slip</cbc:URI>"));
}

#[sqlx::test(migrations = false)]
async fn credit_note_project_is_a_typed_reference_without_a_file(pool: sqlx::PgPool) {
    use super::super::{CREDIT_NOTE_MAPPING, PROFILE, build_preset, fill_credit_note, insert, setup};
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [_, _, credit, _] = fill_credit_note(&db).await;
    insert(&db, PROFILE, "einvoice_credit_note_attachments", &[
        ("Credit note", &credit.to_string()), ("Document ID", "Project X"), ("Document type code", "50"),
    ]).await;
    let template = service::template(&db, PROFILE, CREDIT_NOTE_MAPPING).await.unwrap();
    let xml = service::export(&db, PROFILE, &template, credit).await.unwrap();
    assert!(xml.contains("<cbc:ID>Project X</cbc:ID>"));
    assert!(xml.contains("<cbc:DocumentTypeCode>50</cbc:DocumentTypeCode>"));
    assert!(!xml.contains("<cac:Attachment>"));
}
