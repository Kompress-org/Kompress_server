use super::{Document, Mapping, before, node, outgoing};

pub(super) fn add(mapping: &mut Mapping, doc: Document) {
    before(
        mapping,
        "cac:OrderReference",
        [
            node("cac:InvoicePeriod/cbc:StartDate", "Period start"),
            node("cac:InvoicePeriod/cbc:EndDate", "Period end"),
        ],
    );
    before(
        mapping,
        "cac:BillingReference",
        [node(
            "cac:OrderReference/cbc:SalesOrderID",
            "Sales order reference",
        )],
    );
    let tender = || node("cac:OriginatorDocumentReference/cbc:ID", "Tender reference");
    let mut references = vec![
        node("cac:DespatchDocumentReference/cbc:ID", "Delivery note"),
        node("cac:ReceiptDocumentReference/cbc:ID", "Receipt reference"),
    ];
    // CreditNote declares OriginatorDocumentReference after supporting documents.
    if doc != Document::Credit {
        references.push(tender());
    }
    references.push(node(
        "cac:ContractDocumentReference/cbc:ID",
        "Contract reference",
    ));
    before(mapping, "cac:AdditionalDocumentReference", references);
    before(
        mapping,
        "cac:AccountingSupplierParty",
        [if doc == Document::Credit {
            tender()
        } else {
            node("cac:ProjectReference/cbc:ID", "Project reference")
        }],
    );
    if doc == Document::Credit {
        let path = "cac:BillingReference[2]";
        before(
            mapping,
            "cac:DespatchDocumentReference",
            [
                outgoing(path, &doc.table("references"), doc.parent()),
                node(
                    &format!("{path}/cac:InvoiceDocumentReference/cbc:ID"),
                    "Original invoice number",
                ),
                node(
                    &format!("{path}/cac:InvoiceDocumentReference/cbc:IssueDate"),
                    "Original issue date",
                ),
            ],
        );
    }

    let location = |rest: &str| format!("cac:Delivery/cac:DeliveryLocation/{rest}");
    let mut delivery = Vec::new();
    if doc == Document::Credit {
        delivery.push(node("cac:Delivery/cbc:ActualDeliveryDate", "Delivery date"));
    }
    delivery.extend([
        node(&location("cbc:ID"), "Delivery location ID"),
        node(&location("cac:Address/cbc:StreetName"), "Delivery street"),
        node(&location("cac:Address/cbc:CityName"), "Delivery city"),
        node(
            &location("cac:Address/cbc:PostalZone"),
            "Delivery postal code",
        ),
        node(
            &location("cac:Address/cac:Country/cbc:IdentificationCode"),
            "Delivery country",
        ),
        node(
            "cac:Delivery/cac:DeliveryParty/cac:PartyName/cbc:Name",
            "Delivery name",
        ),
    ]);
    before(
        mapping,
        if doc == Document::Credit {
            "cac:TaxTotal"
        } else {
            "cac:PaymentMeans"
        },
        delivery,
    );

    let line = if doc == Document::Credit {
        "cac:CreditNoteLine"
    } else {
        "cac:InvoiceLine"
    };
    before(
        mapping,
        &format!("{line}/cac:Item"),
        [
            node(
                &format!("{line}/cac:InvoicePeriod/cbc:StartDate"),
                "Period start",
            ),
            node(
                &format!("{line}/cac:InvoicePeriod/cbc:EndDate"),
                "Period end",
            ),
            node(
                &format!("{line}/cac:OrderLineReference/cbc:LineID"),
                "Order line reference",
            ),
        ],
    );
}

#[sqlx::test(migrations = false)]
async fn credit_note_keeps_first_and_additional_invoices_in_order(pool: sqlx::PgPool) {
    use super::super::{
        CREDIT_NOTE_MAPPING, PROFILE, build_preset, fill_credit_note, insert, setup, type_over,
    };
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [_, _, credit, line] = fill_credit_note(&db).await;
    for number in ["FA-2", "FA-3"] {
        insert(
            &db,
            PROFILE,
            "einvoice_credit_note_references",
            &[
                ("Credit note", &credit.to_string()),
                ("Original invoice number", number),
            ],
        )
        .await;
    }
    type_over(
        &db,
        "einvoice_credit_notes",
        credit,
        &[
            ("Contract reference", "Contract X"),
            ("Delivery date", "2027-01-05"),
            ("Period end", "2027-01-31"),
        ],
    )
    .await;
    type_over(
        &db,
        "einvoice_credit_note_lines",
        line,
        &[("Order line reference", "A2")],
    )
    .await;
    let template = service::template(&db, PROFILE, CREDIT_NOTE_MAPPING)
        .await
        .unwrap();
    let xml = service::export(&db, PROFILE, &template, credit)
        .await
        .unwrap();
    assert_eq!(xml.matches("<cac:BillingReference>").count(), 3);
    assert!(xml.find(">FA-2027-0001<").unwrap() < xml.find(">FA-2<").unwrap());
    assert!(xml.find(">FA-2<").unwrap() < xml.find(">FA-3<").unwrap());
    assert!(xml.contains("<cbc:ID>Contract X</cbc:ID>"));
    assert!(xml.contains("<cbc:ActualDeliveryDate>2027-01-05</cbc:ActualDeliveryDate>"));
    assert!(xml.contains("<cbc:EndDate>2027-01-31</cbc:EndDate>"));
    assert!(xml.contains("<cbc:LineID>A2</cbc:LineID>"));
}
