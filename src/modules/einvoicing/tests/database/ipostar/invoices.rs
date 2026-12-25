use super::super::{TOTALS, insert_in, values};
use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Case {
    Single,
    Kind(&'static str),
    Correction(i64),
    Mixed,
    Rounding,
    Czk,
    Jpy,
    Exempt,
    Filled,
    Sepa,
    Invalid,
}

pub(super) const TYPES: [&str; 12] = [
    "380", "381", "383", "384", "388", "389", "393", "396", "80", "84", "527", "261",
];

pub(super) const CASES: [Case; 7] = [
    Case::Single,
    Case::Mixed,
    Case::Rounding,
    Case::Czk,
    Case::Jpy,
    Case::Exempt,
    Case::Filled,
];

#[derive(Clone, Copy)]
pub(super) enum Validator {
    Fixture,
    Configured,
}

pub(super) struct Document {
    validator: Validator,
    pub channel: &'static str,
    pub id: i64,
    pub lines: Vec<i64>,
    pub vats: Vec<i64>,
    pub check: api::CheckDocumentResponse,
}

pub(super) async fn invoice(
    db: &DatabaseContext,
    sender: &str,
    receiver: &str,
    reference: &str,
    date: Date,
    case: Case,
    validator: Validator,
) -> Document {
    let seller = synthetic_party(
        db,
        tax_id(sender),
        "Kompress Sandbox A",
        "Testovacia 1",
        "Bratislava",
        "81101",
    )
    .await
    .to_string();
    let buyer = synthetic_party(
        db,
        tax_id(receiver),
        "Kompress Sandbox B",
        "Testovacia 2",
        "Žilina",
        "01001",
    )
    .await
    .to_string();
    let currency = match case {
        Case::Czk => "CZK",
        Case::Jpy => "JPY",
        _ => "EUR",
    };
    let day = date.to_string();
    let code = match case {
        Case::Kind(code) => code,
        Case::Correction(_) => "384",
        _ => "380",
    };
    let mut fields = vec![
        ("Number", reference),
        ("Type code", code),
        ("Currency code", currency),
        ("Issue date", &day),
        ("Due date", &day),
        (if code == "388" { "Tax point date" } else { "Delivery date" }, &day),
        ("Seller", &seller),
        ("Buyer", &buyer),
    ];
    if matches!(code, "393" | "396") {
        fields.extend([
            ("Payee name", "Faktor s.r.o."), ("Payee identifier", "9501101530003"),
            ("Payee identifier scheme", "0088"), ("Payee registration ID", "45678901"),
            ("Payee registration scheme", "0060"), ("Note", "Pohľadávka postúpená na Faktor s.r.o."),
        ]);
    }
    if case != Case::Invalid {
        fields.push(("Buyer reference", "SANDBOX"));
    }
    if matches!(case, Case::Czk | Case::Jpy) {
        fields.extend([("VAT currency code", "EUR"), ("VAT in EUR", if case == Case::Czk { "3.46" } else { "0.21" })]);
    }
    if matches!(case, Case::Mixed | Case::Filled) {
        fields.extend([
            ("Note", "Ďakujeme"),
            ("Order reference", "OBJ-12"),
        ]);
    }
    if matches!(case, Case::Correction(_)) {
        fields.push(("Buyer street", "Testovacia 3"));
    }
    if case == Case::Sepa {
        fields.push(("SEPA creditor ID", "SK98ZZZ01234567890"));
    }
    let record_id = insert(db, PROFILE, "einvoices", &fields).await;
    let id = record_id.to_string();
    if let Case::Correction(original) = case {
        insert(db, PROFILE, "einvoice_references", &[
            ("Invoice", &id), ("Original invoice", &original.to_string()),
        ]).await;
    }
    if matches!(case, Case::Kind("381" | "383" | "384" | "396" | "527" | "261")) {
        insert(db, PROFILE, "einvoice_references", &[
            ("Invoice", &id), ("Original invoice number", &format!("ORIG-{reference}")),
            ("Original issue date", &day), ("Purpose", "change"),
        ]).await;
    }
    let mut account = vec![("Invoice", id.as_str())];
    if matches!(case, Case::Mixed | Case::Filled) {
        account.extend([
            ("Payment means", "30"), ("Payment ID", "20270001"),
            ("IBAN", "SK3112000000198742637541"), ("Payment provider ID", "TATRSKBX"),
        ]);
    } else if case == Case::Sepa {
        account.extend([
            ("Payment means", "59"), ("IBAN", "SK6807200002891987426353"),
            ("Mandate reference", "MND-2026-1"), ("Debited account", "SK3112000000198742637541"),
        ]);
    } else {
        account.push(("Payment means", "10"));
    }
    insert(db, PROFILE, "einvoice_accounts", &account).await;
    // One line per VAT row. The last two columns are expected net and VAT.
    let (lines, totals): (&[(&str, &str, &str, &str, &str)], _) = match case {
        Case::Mixed => (
            &[
                ("23", "2", "10.00", "20.00", "4.60"),
                ("19", "3", "2.00", "6.00", "1.14"),
                ("5", "1", "8.00", "8.00", "0.40"),
            ],
            ["34.00", "6.14", "40.14"],
        ),
        Case::Rounding => (
            &[
                ("23", "1.5", "10.01", "15.02", "3.45"),
                ("19", "2", "10.004", "20.01", "3.80"),
            ],
            ["35.03", "7.25", "42.28"],
        ),
        Case::Czk => (
            &[("23", "3", "125.50", "376.50", "86.60")],
            ["376.50", "86.60", "463.10"],
        ),
        Case::Jpy => (
            &[("23", "2", "75", "150", "35")],
            ["150", "35", "185"],
        ),
        Case::Exempt => (
            &[("0", "2", "10.00", "20.00", "0.00")],
            ["20.00", "0.00", "20.00"],
        ),
        _ => (
            &[("23", "2", "10.00", "20.00", "4.60")],
            ["20.00", "4.60", "24.60"],
        ),
    };
    let mut line_ids = vec![];
    let mut vats = vec![];
    for (i, &(rate, qty, price, net, tax)) in lines.iter().enumerate() {
        let mut vat = vec![("Invoice", id.as_str()), ("VAT rate", rate)];
        if case == Case::Exempt {
            vat.extend([
                ("VAT category", "E"),
                ("Exemption reason", "Oslobodené od dane"),
            ]);
        } else {
            vat.push(("VAT category", "S"));
        }
        let vat = insert(db, PROFILE, "einvoice_vat", &vat).await;
        let line = insert_in(
            db,
            PROFILE,
            "einvoice_lines",
            &[
                ("Invoice", &id),
                ("Line ID", &(i + 1).to_string()),
                ("Item", CHAIRS),
                ("Quantity", qty),
                ("Unit", "H87"),
                ("Unit price", price),
                ("VAT row", &vat.to_string()),
            ],
            currency,
        )
        .await;
        line_ids.push(line);
        vats.push(vat);
        assert_eq!(
            values(db, PROFILE, "einvoice_lines", line, &["Line amount"]).await,
            [net]
        );
        assert_eq!(
            values(
                db,
                PROFILE,
                "einvoice_vat",
                vat,
                &["Taxable amount", "Tax amount"]
            )
            .await,
            [net, tax]
        );
    }
    assert_eq!(
        values(db, PROFILE, "einvoices", record_id, &TOTALS).await,
        totals
    );
    let check = check_document(db, CHANNEL, record_id, date, case != Case::Invalid, validator).await;
    if case != Case::Invalid {
        if let Case::Correction(original) = case {
            let number = &values(db, PROFILE, "einvoices", original, &["Number"]).await[0];
            assert!(check.xml.contains("<cbc:InvoiceTypeCode>384</cbc:InvoiceTypeCode>"));
            assert!(check.xml.contains(&format!("<cbc:ID>{number}</cbc:ID>")));
            assert!(check.xml.contains("<cbc:StreetName>Testovacia 3</cbc:StreetName>"));
        }
        let doc = crate::modules::xml::parse(&check.xml).unwrap();
        for (role, participant) in [
            ("AccountingSupplierParty", sender),
            ("AccountingCustomerParty", receiver),
        ] {
            assert!(postman::routing::participant(&doc, role).unwrap() == participant);
        }
        let line = if matches!(code, "381" | "396" | "261") { "<cac:CreditNoteLine>" } else { "<cac:InvoiceLine>" };
        for tag in [line, "<cac:TaxSubtotal>"] {
            assert_eq!(check.xml.matches(tag).count(), lines.len());
        }
        check_amounts(&check.xml, currency, totals);
        assert_eq!(
            check.xml.contains("Oslobodené od dane"),
            case == Case::Exempt
        );
        for text in [
            "Ďakujeme",
            "OBJ-12",
            "20270001",
            "SK3112000000198742637541",
            "TATRSKBX",
        ] {
            assert_eq!(
                check.xml.contains(text),
                matches!(case, Case::Mixed | Case::Filled) || (case == Case::Sepa && text == "SK3112000000198742637541")
            );
        }
    }
    Document {
        validator,
        channel: CHANNEL,
        id: record_id,
        lines: line_ids,
        vats,
        check,
    }
}

async fn check_document(
    db: &DatabaseContext,
    channel: &str,
    record_id: i64,
    date: Date,
    valid: bool,
    validator: Validator,
) -> api::CheckDocumentResponse {
    let request = api::CheckDocumentRequest { profile_name: PROFILE.into(), channel: channel.into(), record_id };
    let result = match validator {
        Validator::Fixture => super::super::local_gate::fixture_check(db, &request, None, date).await,
        Validator::Configured => service::check_document(db, &request, None, date).await,
    };
    let check = checked("blueprint XML check", result);
    if valid {
        assert!(check.requires_provider_validation && !check.already_sent);
        assert!(
            check
                .official_validation
                .iter()
                .flat_map(|r| &r.issues)
                .all(|i| i.severity() != api::Severity::Error),
            "Official validation failed{}", report::issues(&check)
        );
    }
    check
}

pub(super) async fn credit_note(db: &DatabaseContext, original: &Document, date: Date) -> Document {
    let number = &values(db, PROFILE, "einvoices", original.id, &["Number"]).await[0];
    let parties = values(db, PROFILE, "einvoices", original.id, &["Seller", "Buyer"]).await;
    let note = insert(db, PROFILE, "einvoices", &[
        ("Number", &format!("DB-{number}")), ("Issue date", &date.to_string()),
        ("Type code", "381"), ("Buyer reference", "SANDBOX"),
        ("Seller", &parties[0]), ("Buyer", &parties[1]),
    ]).await;
    insert(db, PROFILE, "einvoice_references", &[
        ("Invoice", &note.to_string()), ("Original invoice", &original.id.to_string()), ("Purpose", "change"),
    ]).await;
    let vat = insert(db, PROFILE, "einvoice_vat", &[
        ("Invoice", &note.to_string()), ("VAT category", "S"), ("VAT rate", "23"),
    ]).await;
    let line = insert(db, PROFILE, "einvoice_lines", &[
        ("Invoice", &note.to_string()), ("Item", CHAIRS), ("Line ID", "1"),
        ("VAT row", &vat.to_string()), ("Quantity", "1"), ("Unit price", "10.00"), ("Unit", "H87"),
    ]).await;
    let totals = ["10.00", "2.30", "12.30"];
    assert_eq!(
        values(db, PROFILE, "einvoice_lines", line, &["Item", "Unit price", "Line amount"]).await,
        [CHAIRS, "10.00", "10.00"]
    );
    assert_eq!(
        values(db, PROFILE, "einvoice_vat", vat, &["Taxable amount", "Tax amount"]).await,
        ["10.00", "2.30"]
    );
    assert_eq!(values(db, PROFILE, "einvoices", note, &TOTALS).await, totals);
    let check = check_document(db, CHANNEL, note, date, true, original.validator).await;
    assert!(check.can_send, "Credit note failed{}", report::issues(&check));
    let xml = &check.xml;
    assert!(xml.contains("<cbc:CreditNoteTypeCode>381</cbc:CreditNoteTypeCode>"));
    assert!(xml.contains(r#"<cbc:CreditedQuantity unitCode="H87">1</cbc:CreditedQuantity>"#));
    let (_, reference) = xml.split_once("<cac:InvoiceDocumentReference>").unwrap();
    let (reference, _) = reference.split_once("</cac:InvoiceDocumentReference>").unwrap();
    assert!(reference.contains(&format!("<cbc:ID>{number}</cbc:ID>")));
    check_amounts(xml, "EUR", totals);
    Document { validator: original.validator, channel: CHANNEL, id: note, lines: vec![line], vats: vec![vat], check }
}

fn check_amounts(xml: &str, currency: &str, [net, tax, gross]: [&str; 3]) {
    assert!(xml.contains(&format!("<cbc:DocumentCurrencyCode>{currency}</cbc:DocumentCurrencyCode>")));
    let foreign = currency != "EUR";
    assert_eq!(xml.matches("currencyID=").count(), xml.matches(&format!(r#"currencyID="{currency}""#)).count() + usize::from(foreign));
    if foreign {
        assert!(xml.contains("<cbc:TaxCurrencyCode>EUR</cbc:TaxCurrencyCode>"));
        assert!(xml.contains(r#"<cbc:TaxAmount currencyID="EUR">"#));
    }
    for (tag, amount) in [
        ("TaxExclusiveAmount", net),
        ("TaxAmount", tax),
        ("TaxInclusiveAmount", gross),
        ("PayableAmount", gross),
    ] {
        assert!(xml.contains(&format!(r#"<cbc:{tag} currencyID="{currency}">{amount}</cbc:{tag}>"#)));
    }
}

#[sqlx::test(migrations = false)]
async fn offline_sandbox_invoices(pool: sqlx::PgPool) {
    let (db, actor) = profile(&pool).await;
    let participant = "0245:1234567890";
    configure(&db, participant, "ipk_test_fixture").await;
    let validator = Validator::Configured;
    for case in CASES {
        let sent = invoice(
            &db,
            participant,
            participant,
            &format!("TEST-{case:?}"),
            today(),
            case,
            validator,
        )
        .await;
        assert!(sent.check.can_send, "{case:?} failed{}", report::issues(&sent.check));
        if case == Case::Mixed {
            let id = super::compare::import(&db, actor, &sent.check.xml)
                .await
                .unwrap();
            super::compare::round_trip(&db, &sent, id).await;
        }
    }
}

#[sqlx::test(migrations = false)]
async fn offline_sandbox_credit_note(pool: sqlx::PgPool) {
    let (db, _) = profile(&pool).await;
    let participant = "0245:1234567890";
    configure(&db, participant, "ipk_test_fixture").await;
    let date = today();
    let original = invoice(&db, participant, participant, "TEST-RETURN", date, Case::Single, Validator::Configured).await;
    assert!(original.check.can_send);
    credit_note(&db, &original, date).await;
    let corrected = invoice(&db, participant, participant, "TEST-CORRECTION", date,
        Case::Correction(original.id), Validator::Configured).await;
    assert!(corrected.check.can_send);
}
