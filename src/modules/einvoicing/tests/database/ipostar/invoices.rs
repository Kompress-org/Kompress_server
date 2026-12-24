use super::super::{TOTALS, insert_in, values};
use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Case {
    Single,
    Mixed,
    Rounding,
    Czk,
    Jpy,
    Exempt,
    Filled,
    Invalid,
}

pub(super) const CASES: [Case; 7] = [
    Case::Single,
    Case::Mixed,
    Case::Rounding,
    Case::Czk,
    Case::Jpy,
    Case::Exempt,
    Case::Filled,
];

pub(super) struct Invoice {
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
) -> Invoice {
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
    let mut fields = vec![
        ("Number", reference),
        ("Type code", "380"),
        ("Currency code", currency),
        ("Issue date", &day),
        ("Due date", &day),
        ("Delivery date", &day),
        ("Seller", &seller),
        ("Buyer", &buyer),
    ];
    if case != Case::Invalid {
        fields.push(("Buyer reference", "SANDBOX"));
    }
    if matches!(case, Case::Mixed | Case::Filled) {
        fields.extend([
            ("Note", "Ďakujeme"),
            ("Order reference", "OBJ-12"),
            ("Payment means", "30"),
            ("Payment ID", "20270001"),
            ("IBAN", "SK3112000000198742637541"),
            ("Payment provider ID", "TATRSKBX"),
        ]);
    } else {
        fields.push(("Payment means", "10"));
    }
    let record_id = insert(db, PROFILE, "einvoices", &fields).await;
    let id = record_id.to_string();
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
    let check = checked(
        "blueprint XML check",
        service::check_document(
            db,
            &api::CheckDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                record_id,
                ..Default::default()
            },
            date,
        )
        .await,
    );
    if case != Case::Invalid {
        assert!(check.requires_provider_validation && !check.already_sent);
        if std::env::var_os("KOMPRESS_PEPPOL_VALIDATORS").is_some_and(|paths| !paths.is_empty()) {
            assert!(
                check.official_validation.is_some(),
                "Configured Peppol validator returned no report"
            );
        }
        assert!(
            check
                .official_validation
                .iter()
                .flat_map(|r| &r.issues)
                .all(|i| i.severity() != api::Severity::Error),
            "Official validation failed{}", report::issues(&check)
        );
        let doc = crate::modules::xml::parse(&check.xml).unwrap();
        for (role, participant) in [
            ("AccountingSupplierParty", sender),
            ("AccountingCustomerParty", receiver),
        ] {
            assert!(postman::routing::participant(&doc, role).unwrap() == participant);
        }
        for tag in ["<cac:InvoiceLine>", "<cac:TaxSubtotal>"] {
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
            );
        }
    }
    Invoice {
        id: record_id,
        lines: line_ids,
        vats,
        check,
    }
}

fn check_amounts(xml: &str, currency: &str, [net, tax, gross]: [&str; 3]) {
    assert!(xml.contains(&format!("<cbc:DocumentCurrencyCode>{currency}</cbc:DocumentCurrencyCode>")));
    assert_eq!(xml.matches("currencyID=").count(), xml.matches(&format!(r#"currencyID="{currency}""#)).count());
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
    report_validator();
    for case in CASES {
        let sent = invoice(
            &db,
            participant,
            participant,
            &format!("TEST-{case:?}"),
            today(),
            case,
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

pub(super) fn report_validator() {
    if std::env::var_os("KOMPRESS_PEPPOL_VALIDATORS").is_none_or(|paths| paths.is_empty()) {
        report_line!("Running built-in local checks. Optional Peppol validator is not configured.");
    }
}
