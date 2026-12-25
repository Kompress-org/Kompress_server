use super::{Document, Mapping, Node, before, node, outgoing};

fn bank(path: &str) -> [Node; 3] {
    let account = format!("{path}/cac:PayeeFinancialAccount");
    [
        node(&format!("{account}/cbc:ID"), "IBAN"),
        node(&format!("{account}/cbc:Name"), "Account name"),
        node(
            &format!("{account}/cac:FinancialInstitutionBranch/cbc:ID"),
            "Payment provider ID",
        ),
    ]
}

pub(super) fn add(mapping: &mut Mapping, doc: Document) {
    for (party, org, next) in [
        ("Seller", "Supplier", "cac:AccountingCustomerParty"),
        ("Buyer", "Customer", "cac:Delivery"),
    ] {
        let contact = format!("cac:Accounting{org}Party/cac:Party/cac:Contact");
        before(
            mapping,
            next,
            [
                node(&format!("{contact}/cbc:Name"), &format!("{party} contact")),
                node(
                    &format!("{contact}/cbc:Telephone"),
                    &format!("{party} telephone"),
                ),
                node(
                    &format!("{contact}/cbc:ElectronicMail"),
                    &format!("{party} email"),
                ),
            ],
        );
    }
    if doc == Document::Credit {
        before(
            mapping,
            "cac:TaxTotal",
            [
                node("cac:PaymentMeans/cbc:PaymentMeansCode", "Payment means"),
                node("cac:PaymentMeans/cbc:PaymentDueDate", "Due date"),
                node("cac:PaymentMeans/cbc:PaymentID", "Payment ID"),
            ],
        );
        before(mapping, "cac:TaxTotal", bank("cac:PaymentMeans"));
    } else {
        before(
            mapping,
            "cac:PaymentMeans/cac:PayeeFinancialAccount/cac:FinancialInstitutionBranch",
            [node(
                "cac:PaymentMeans/cac:PayeeFinancialAccount/cbc:Name",
                "Account name",
            )],
        );
    }
    before(
        mapping,
        "cac:PaymentMeans/cac:PayeeFinancialAccount",
        [
            node(
                "cac:PaymentMeans/cac:CardAccount/cbc:PrimaryAccountNumberID",
                "Card last four digits",
            ),
            node(
                "cac:PaymentMeans/cac:CardAccount/cbc:NetworkID",
                "Card network ID",
            ),
            node(
                "cac:PaymentMeans/cac:CardAccount/cbc:HolderName",
                "Card holder",
            ),
        ],
    );
    let more = "cac:PaymentMeans[2]";
    before(
        mapping,
        "cac:TaxTotal",
        [
            node(
                "cac:PaymentMeans/cac:PaymentMandate/cbc:ID",
                "Mandate reference",
            ),
            node(
                "cac:PaymentMeans/cac:PaymentMandate/cac:PayerFinancialAccount/cbc:ID",
                "Debited account",
            ),
            outgoing(more, &doc.table("accounts"), doc.parent()),
            node(&format!("{more}/cbc:PaymentMeansCode"), "Payment means"),
            node(&format!("{more}/cbc:PaymentID"), "Payment ID"),
        ],
    );
    before(mapping, "cac:TaxTotal", bank(more));
    before(
        mapping,
        "cac:TaxTotal",
        [node("cac:PaymentTerms/cbc:Note", "Payment terms")],
    );
}

#[sqlx::test(migrations = false)]
async fn credit_note_has_optional_refund_accounts_and_terms(pool: sqlx::PgPool) {
    use super::super::{
        CREDIT_NOTE_MAPPING, PROFILE, build_preset, fill_credit_note, insert, setup, type_over,
    };
    use crate::modules::xml::service;
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let [_, _, credit, _] = fill_credit_note(&db).await;
    type_over(
        &db,
        "einvoice_credit_notes",
        credit,
        &[
            ("Payment means", "30"),
            ("Due date", "2027-02-20"),
            ("Payment terms", "Within 14 days"),
            ("IBAN", "SK1"),
            ("Account name", "Refunds"),
        ],
    )
    .await;
    insert(
        &db,
        PROFILE,
        "einvoice_credit_note_accounts",
        &[
            ("Credit note", &credit.to_string()),
            ("Payment means", "30"),
            ("IBAN", "SK2"),
        ],
    )
    .await;
    let template = service::template(&db, PROFILE, CREDIT_NOTE_MAPPING)
        .await
        .unwrap();
    let xml = service::export(&db, PROFILE, &template, credit)
        .await
        .unwrap();
    assert_eq!(xml.matches("<cac:PaymentMeans>").count(), 2);
    assert!(xml.contains("<cbc:PaymentDueDate>2027-02-20</cbc:PaymentDueDate>"));
    assert!(xml.contains("<cbc:Note>Within 14 days</cbc:Note>"));
    assert!(xml.contains("<cbc:Name>Refunds</cbc:Name>"));
    assert!(xml.find(">SK1<").unwrap() < xml.find(">SK2<").unwrap());
}
