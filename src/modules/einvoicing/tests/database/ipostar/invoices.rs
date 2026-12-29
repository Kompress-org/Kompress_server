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
    Full(&'static str),
    Advance,
    Vat(&'static str, &'static str),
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
    if let Case::Vat(category, _) = case {
        use super::super::try_type_over;
        if category == "O" {
            for id in [&seller, &buyer] {
                try_type_over(db, PROFILE, "einvoice_adresar", id.parse().unwrap(), &[("IC DPH", "")]).await.unwrap();
            }
        }
        if matches!(category, "K" | "G") {
            let (country, vat) = if category == "K" { ("AT", "ATU12345678") } else { ("CH", "") };
            try_type_over(db, PROFILE, "einvoice_adresar", buyer.parse().unwrap(), &[
                ("Stat", country), ("IC DPH", vat), ("ICO", ""), ("DIC", ""), ("Registration ID scheme", ""),
                ("Electronic address scheme", "0088"), ("Electronic address", "9501101530003"),
            ]).await.unwrap();
        }
    }
    let code = match case {
        Case::Kind(code) | Case::Full(code) => code,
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
    if let Case::Vat(category @ ("K" | "G"), _) = case {
        fields.push(("Delivery country", if category == "K" { "AT" } else { "CH" }));
    }
    if matches!(case, Case::Full(_)) {
        fields.extend([
            ("Tax point date", day.as_str()), ("Order reference", "PO-1"), ("Sales order reference", "SO-1"),
            ("Delivery note", "DN-1"), ("Receipt reference", "REC-1"), ("Tender reference", "T-1"),
            ("Contract reference", "C-1"), ("Project reference", "P-1"), ("Payment terms", "Splatné dnes"),
            ("Period start", &day), ("Period end", &day), ("Delivery location ID", "LOC-01"),
            ("Delivery name", "Sklad"), ("Delivery street", "Skladová 5"), ("Delivery city", "Bratislava"),
            ("Delivery postal code", "82101"), ("Delivery country", "SK"),
            ("Seller contact", "Predaj"), ("Seller telephone", "+421901111222"), ("Seller email", "a@example.org"),
            ("Seller legal information", "OR Bratislava, Sro, 12345/B"),
            ("Buyer contact", "Nákup"), ("Buyer telephone", "+421902333444"), ("Buyer email", "b@example.org"),
        ]);
    }
    if matches!(code, "393" | "396") || matches!(case, Case::Full(_)) {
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
    // The simple fixtures supply one line per VAT row, including its net and VAT.
    let (lines, totals): (&[(&str, &str, &str, &str, &str)], _) = match case {
        Case::Advance => (&[], ["150.00", "34.50", "184.50"]),
        Case::Full(_) => (&[], ["94.15", "13.13", "107.28"]),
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
        Case::Exempt | Case::Vat(_, _) => (
            &[("0", "2", "10.00", "20.00", "0.00")],
            ["20.00", "0.00", "20.00"],
        ),
        _ => (
            &[("23", "2", "10.00", "20.00", "4.60")],
            ["20.00", "4.60", "24.60"],
        ),
    };
    let [net, tax, gross] = totals;
    fields.extend([("Tax exclusive total", net), ("Tax total", tax), ("Tax inclusive total", gross)]);
    if matches!(case, Case::Full(_)) {
        fields.extend([
            ("Line total", "93.50"), ("Discount total", "2.35"), ("Charge total", "3.00"),
            ("Prepaid amount", "10.00"), ("Rounding amount", "0.02"), ("Payable amount", "97.30"),
        ]);
    } else {
        fields.extend([("Line total", net), ("Payable amount", gross)]);
    }
    let record_id = insert_in(db, PROFILE, "einvoices", &fields, currency).await;
    let id = record_id.to_string();
    if let Case::Correction(original) = case {
        insert(db, PROFILE, "einvoice_references", &[
            ("Invoice", &id), ("Original invoice", &original.to_string()), ("Purpose", "change"),
        ]).await;
    }
    if matches!(case, Case::Full(_) | Case::Advance | Case::Kind("381" | "383" | "384" | "396" | "527" | "261")) {
        insert(db, PROFILE, "einvoice_references", &[
            ("Invoice", &id), ("Original invoice number", &format!("ORIG-{reference}")),
            ("Original issue date", &day), ("Purpose", if case == Case::Advance { "advance" } else { "change" }),
        ]).await;
    }
    let mut account = vec![("Invoice", id.as_str())];
    if case == Case::Full("380") {
        account.extend([("Payment means", "48"), ("Payment ID", "CARD"),
            ("Card last 4 to 6 digits", "123456"), ("Card network ID", "VISA"), ("Card holder", "Ján Novák")]);
    } else if matches!(case, Case::Mixed | Case::Filled | Case::Full(_)) {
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
    if case != Case::Kind("381") {
        insert(db, PROFILE, "einvoice_accounts", &account).await;
    }
    if matches!(case, Case::Full(_) | Case::Advance) {
        return detailed(db, record_id, case, date, validator).await;
    }
    let mut line_ids = vec![];
    let mut vats = vec![];
    for (i, &(rate, qty, price, net, tax)) in lines.iter().enumerate() {
        let mut vat = vec![("Invoice", id.as_str()), ("VAT rate", rate)];
        if let Case::Vat(category, reason) = case {
            if category == "O" {
                vat.pop();
            }
            vat.extend([("VAT category", category), ("Exemption reason code", reason)]);
        } else if case == Case::Exempt {
            vat.extend([
                ("VAT category", "E"),
                ("Exemption reason", "Oslobodené od dane"),
            ]);
        } else {
            vat.push(("VAT category", "S"));
        }
        vat.extend([("Taxable amount", net), ("Tax amount", tax)]);
        let vat = insert_in(db, PROFILE, "einvoice_vat", &vat, currency).await;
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
                ("Price base quantity", "1"),
                ("Line amount", net),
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
        let domestic = if matches!(case, Case::Vat("K" | "G", _)) { 1 } else { 2 };
        assert_eq!(check.xml.matches(r#"<cbc:CompanyID schemeID="0158">"#).count(), domestic);
        let doc = crate::modules::xml::parse(&check.xml).unwrap();
        for (role, participant) in [
            ("AccountingSupplierParty", sender),
            ("AccountingCustomerParty", if matches!(case, Case::Vat("K" | "G", _)) { "0088:9501101530003" } else { receiver }),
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
                matches!(case, Case::Mixed | Case::Filled)
                    || (case == Case::Sepa && text == "SK3112000000198742637541")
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

async fn detailed(db: &DatabaseContext, id: i64, case: Case, date: Date, validator: Validator) -> Document {
    let owner = id.to_string();
    let day = date.to_string();
    let mut vats = Vec::new();
    let mut lines = Vec::new();
    let advance = case == Case::Advance;
    let rates: &[(&str, &str, &str)] = if advance {
        &[("23", "150.00", "34.50")]
    } else {
        &[("23", "21.15", "4.86"), ("19", "33.00", "6.27"), ("5", "40.00", "2.00")]
    };
    for &(rate, taxable, tax) in rates {
        vats.push(insert(db, PROFILE, "einvoice_vat", &[
            ("Invoice", &owner), ("VAT category", "S"), ("VAT rate", rate),
            ("Taxable amount", taxable), ("Tax amount", tax),
        ]).await);
    }
    let items: &[(&str, &str, &str, &str, &str)] = if advance {
        &[("1", "200.00", "1", "200.00", "Service"), ("-1", "50.00", "1", "-50.00", "Advance")]
    } else {
        &[
            ("200", "12.50", "100", "23.50", CHAIRS),
            ("3", "10.00", "1", "30.00", "Konzultácia"),
            ("2", "20.00", "1", "40.00", "Kniha"),
        ]
    };
    for (index, &(quantity, price, base, amount, item)) in items.iter().enumerate() {
        let vat = vats[if advance { 0 } else { index }].to_string();
        let number = (index + 1).to_string();
        let mut fields = vec![
            ("Invoice", owner.as_str()), ("Line ID", &number), ("Item", item), ("VAT row", &vat),
            ("Quantity", quantity), ("Unit", "H87"), ("Unit price", price),
            ("Price base quantity", base), ("Line amount", amount),
        ];
        if index == 0 && !advance {
            fields.extend([
                ("Order line reference", "OL-1"), ("Period start", &day),
                ("Period end", &day), ("Line note", "Poznámka"), ("Description", "Ergonomická stolička"),
                ("Buyer item ID", "BUY-1"), ("Seller item ID", "SKU-1"), ("EAN", "4006381333931"),
                ("Origin country", "SK"),
            ]);
        }
        lines.push(insert(db, PROFILE, "einvoice_lines", &fields).await);
    }
    if advance {
        assert_eq!(values(db, PROFILE, "einvoices", id, &TOTALS).await, ["150.00", "34.50", "184.50"]);
    } else {
        let line = lines[0].to_string();
        for (charge, code, percent, amount) in [("false", "95", "10", "2.50"), ("true", "PC", "4", "1.00")] {
            insert(db, PROFILE, "einvoice_line_discounts", &[
                ("Invoice", &owner), ("Line", &line), ("Charge", charge), ("Reason code", code),
                ("Reason", "Balenie"), ("Base amount", "25.00"), ("Percent", percent), ("Amount", amount),
            ]).await;
        }
        for (vat, charge, code, base, amount) in [(vats[0], "false", "95", "23.50", "2.35"), (vats[1], "true", "FC", "30.00", "3.00")] {
            insert(db, PROFILE, "einvoice_discounts", &[
                ("Invoice", &owner), ("VAT row", &vat.to_string()), ("Charge", charge), ("Reason code", code),
                ("Reason", "Doprava"), ("Base amount", base), ("Percent", "10"), ("Amount", amount),
            ]).await;
        }
        insert(db, PROFILE, "einvoice_line_codes", &[
            ("Line", &line), ("Code", "123456"), ("Scheme", "STI"), ("Scheme version", "1.0"),
        ]).await;
        insert(db, PROFILE, "einvoice_line_properties", &[("Line", &line), ("Name", "Farba"), ("Value", "Modrá")]).await;
        insert(db, PROFILE, "einvoice_attachments", &[
            ("Invoice", &owner), ("Document ID", "PDF"), ("Description", "Dodací list"),
            ("File name", "list.pdf"), ("MIME type", "application/pdf"), ("Content", "JVBERi0xLjQKJSVFT0YK"),
        ]).await;
        insert(db, PROFILE, "einvoice_attachments", &[
            ("Invoice", &owner), ("Document ID", "URI"), ("Description", "Podmienky"), ("URI", "https://example.org/terms"),
        ]).await;
    }
    let check = check_document(db, CHANNEL, id, date, true, validator).await;
    Document { validator, channel: CHANNEL, id, lines, vats, check }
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
        ("Line total", "10.00"), ("Tax exclusive total", "10.00"), ("Tax total", "2.30"),
        ("Tax inclusive total", "12.30"), ("Payable amount", "12.30"),
    ]).await;
    insert(db, PROFILE, "einvoice_references", &[
        ("Invoice", &note.to_string()), ("Original invoice", &original.id.to_string()), ("Purpose", "change"),
    ]).await;
    let vat = insert(db, PROFILE, "einvoice_vat", &[
        ("Invoice", &note.to_string()), ("VAT category", "S"), ("VAT rate", "23"),
        ("Taxable amount", "10.00"), ("Tax amount", "2.30"),
    ]).await;
    let line = insert(db, PROFILE, "einvoice_lines", &[
        ("Invoice", &note.to_string()), ("Item", CHAIRS), ("Line ID", "1"),
        ("VAT row", &vat.to_string()), ("Quantity", "1"), ("Unit price", "10.00"), ("Unit", "H87"),
        ("Price base quantity", "1"), ("Line amount", "10.00"),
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
async fn offline_sandbox_supplied_totals_for_adjustments_and_advances(pool: sqlx::PgPool) {
    let (db, _) = profile(&pool).await;
    let participant = "0245:1234567890";
    configure(&db, participant, "ipk_test_fixture").await;
    for (number, case, lines, gross, payable) in [
        ("TEST-FULL", Case::Full("380"), "93.50", "107.28", "97.30"),
        ("TEST-CREDIT", Case::Full("381"), "93.50", "107.28", "97.30"),
        ("TEST-ADVANCE", Case::Advance, "150.00", "184.50", "184.50"),
    ] {
        let doc = invoice(&db, participant, participant, number, today(), case, Validator::Fixture).await;
        assert!(doc.check.can_send, "{case:?} failed{}", report::issues(&doc.check));
        let (_, totals) = doc.check.xml.split_once("<cac:LegalMonetaryTotal>").unwrap();
        let (totals, _) = totals.split_once("</cac:LegalMonetaryTotal>").unwrap();
        for (tag, amount) in [("LineExtensionAmount", lines), ("TaxInclusiveAmount", gross), ("PayableAmount", payable)] {
            assert!(totals.contains(&format!(r#"<cbc:{tag} currencyID="EUR">{amount}</cbc:{tag}>"#)));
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
