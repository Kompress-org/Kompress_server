//! Read the actual Sklad a predaj forms beside the profile. A copy in this
//! repository would let a changed form escape the comparison with the XML.

use super::*;
use crate::modules::einvoicing::{received::{CAC, CBC}, ubl::Node, warehouse_preset};
use serde_json::{Value, json};
use std::path::Path;

const IBAN: &str = "SK3112000000198742637541";

async fn warehouse(pool: &sqlx::PgPool, profile: &Path) -> Case {
    let (db, admin) = setup(pool, &[]).await;
    import_blueprint(&db, PROFILE, warehouse_preset(), admin.actor).await;
    import_blueprint(&db, YEAR, &std::fs::read_to_string(profile).unwrap(), admin.actor).await;
    sqlx::query("UPDATE einvoicing_local_validators SET revision = 1, enabled = FALSE")
        .execute(pool).await.unwrap();
    let grants = ["read", "insert", "update", "delete"].map(|action| ("data:*", action));
    let actor = person(&db, "warehouse_clerk", &grants).await;
    let company = async |name: &str, number: &str, tax: &str, street: &str, city: &str, zip: &str| {
        insert(&db, PROFILE, "company_directory", &[
            ("name", name), ("country_code", "SK"), ("registration_number", number),
            ("tax_id", tax), ("vat_id", &format!("SK{tax}")), ("street", street),
            ("city", city), ("postal_code", zip),
        ]).await.to_string()
    };
    let vendor = company("Káva & čaj", "01234567", "2020123456", "Letná 8", "Bratislava", "81101").await;
    let client = company("Hotel", "12345679", "2020654321", "Dlhá 2", "Žilina", "01001").await;
    let seller = insert(&db, PROFILE, "adresar", &[
        ("Firma", &vendor), ("Kontakt", "Eva"), ("tel.", "0900111222"),
        ("Email", "eva@example.org"), ("Register entry", "OR 123/B"),
        ("Banka", "Bank A"), ("Ucet", IBAN), ("Currency code", "EUR"),
    ]).await;
    let customer = insert(&db, PROFILE, "adresar", &[
        ("Firma", &client), ("Kontakt", "Peter"), ("tel.", "0900333444"),
        ("Email", "peter@example.org"), ("Currency code", "EUR"),
        // The buyer has an explicit GLN, distinct from the DIČ and VAT ID.
        ("Electronic address scheme", "0088"), ("Electronic address", "9501101530003"),
    ]).await;
    let (indexer_tx, _) = tokio::sync::mpsc::channel(256);
    Case {
        service: EinvoicingService { db_pool: db.clone(), indexer_tx },
        db, actor, seller, customer,
    }
}

async fn sale(case: &Case, number: &str) -> i64 {
    let db = &case.db;
    let invoice = insert(db, PROFILE, "einvoices", &[
        ("Number", number), ("Seller", &case.seller.to_string()), ("Buyer", &case.customer.to_string()),
        ("Issue date", "2027-01-03"), ("Due date", "2027-01-17"), ("Tax point date", "2027-01-02"),
        ("Order reference", "PO-82"), ("Sales order reference", "SO-91"), ("Delivery date", "2027-01-01"),
        ("Period start", "2027-01-01"), ("Period end", "2027-01-02"),
        ("Payee name", "Inkaso"), ("Payment terms", "Prevodom"),
        ("Delivery note", "DL-101"), ("Buyer reference", "BA-012"),
        ("Delivery name", "Sklad"), ("Delivery street", "Horná 4"), ("Delivery postal code", "94901"),
        ("Delivery city", "Nitra"), ("Delivery country", "SK"), ("Note", "Dodávka 2"),
        ("Currency code", "EUR"), ("Line total", "43.00"), ("Tax exclusive total", "43.00"),
        ("Tax total", "5.35"), ("Tax inclusive total", "48.35"), ("Prepaid amount", "1.00"),
        ("Discount total", "0.00"), ("Charge total", "0.00"),
        ("Rounding amount", "0.00"), ("Payable amount", "47.35"),
    ]).await;
    // Nobody typed the seller's address. The formula of the address book shows it.
    assert_eq!(values(db, PROFILE, "einvoices", invoice, &[
        "Seller electronic address", "Seller electronic address scheme",
    ]).await, ["2020123456", "0245"]);
    let id = invoice.to_string();
    for (iban, provider, account, reference) in [
        (IBAN, "TATRSKBX", "Tržby", "270001"),
        ("SK8975000000000012345671", "CEKOSKBX", "Pobočka", "270002"),
    ] {
        insert(db, PROFILE, "einvoice_accounts", &[
            ("Invoice", &id), ("Payment means", if iban == IBAN { "30" } else { "58" }), ("Payment ID", reference),
            ("IBAN", iban), ("Payment provider ID", provider), ("Account name", account),
        ]).await;
    }
    for (position, name, sku, quantity, price, net, rate, tax, batch) in [
        ("1", "Káva", "A-10", "2", "10.00", "20.00", "23", "4.60", "LOT-21"),
        ("2", "Čaj", "B-20", "3", "5.00", "15.00", "5", "0.75", "LOT-32"),
        ("3", "Servis", "C-30", "1", "8.00", "8.00", "0", "0.00", "LOT-43"),
    ] {
        let (category, code, reason) = if rate == "0" {
            ("AE", "VATEX-EU-AE", "Prenesenie daňovej povinnosti")
        } else {
            ("S", "", "")
        };
        let vat = insert(db, PROFILE, "einvoice_vat", &[
            ("Invoice", &id), ("Taxable amount", net), ("Tax amount", tax),
            ("VAT category", category), ("VAT rate", rate),
            ("Exemption reason code", code), ("Exemption reason", reason),
        ]).await;
        let line = insert(db, PROFILE, "einvoice_lines", &[
            ("Invoice", &id), ("Line ID", position), ("VAT row", &vat.to_string()),
            ("Item", name), ("Seller item ID", sku), ("Quantity", quantity),
            ("Description", &format!("Balenie {sku}")), ("Line note", &format!("Pozícia {position}")),
            ("Unit", if position == "3" { "HUR" } else { "H87" }), ("Unit price", price), ("Price base quantity", "1"),
            ("Line amount", net),
        ]).await;
        insert(db, PROFILE, "einvoice_line_properties", &[
            ("Line", &line.to_string()), ("Name", "Šarža"), ("Value", batch),
        ]).await;
    }
    invoice
}

fn attribute<'a>(node: Node<'a>, name: &str) -> &'a str {
    node.0.attributes.iter()
        .find(|(key, _)| key.namespace.is_none() && key.local == name)
        .unwrap().1.as_str()
}

// Independently project the emitted UBL back into the real template. This
// compares complete rendered text, including the identity of each line,
// its properties and VAT rate, without reading a single invoice row.
fn from_xml(xml: &str) -> Value {
    let document = crate::modules::xml::parse(xml).unwrap();
    let root = Node(&document);
    let order = root.one(CAC, "OrderReference").unwrap();
    let period = root.one(CAC, "InvoicePeriod").unwrap();
    let delivery = root.one(CAC, "Delivery").unwrap();
    let address = delivery.one(CAC, "DeliveryLocation").unwrap().one(CAC, "Address").unwrap();
    let total = root.one(CAC, "LegalMonetaryTotal").unwrap();
    let mut taxes = root.children(CAC, "TaxTotal");
    let tax = taxes.next().unwrap();
    let euros = taxes.next().map(|t| t.value("TaxAmount").unwrap()).unwrap_or_default();
    let mut header = json!({
        "Number": root.value("ID").unwrap(),
        "Type code": root.value("InvoiceTypeCode").unwrap(),
        "Issue date": root.value("IssueDate").unwrap(),
        "Due date": root.value("DueDate").unwrap(),
        "Tax point date": root.value("TaxPointDate").unwrap(),
        "Period start": period.value("StartDate").unwrap(),
        "Period end": period.value("EndDate").unwrap(),
        "Payee name": root.one(CAC, "PayeeParty").unwrap().one(CAC, "PartyName").unwrap().value("Name").unwrap(),
        "Payment terms": root.one(CAC, "PaymentTerms").unwrap().value("Note").unwrap(),
        "Currency code": root.value("DocumentCurrencyCode").unwrap(),
        "VAT currency code": root.value("TaxCurrencyCode").unwrap_or_default(),
        "VAT in EUR": euros,
        "Note": root.value("Note").unwrap(),
        "Delivery note": root.one(CAC, "DespatchDocumentReference").unwrap().value("ID").unwrap(),
        "Buyer reference": root.value("BuyerReference").unwrap(),
        "Order reference": order.value("ID").unwrap(),
        "Sales order reference": order.value("SalesOrderID").unwrap(),
        "Delivery date": delivery.value("ActualDeliveryDate").unwrap(),
        "Delivery name": delivery.one(CAC, "DeliveryParty").unwrap().one(CAC, "PartyName").unwrap().value("Name").unwrap(),
        "Delivery street": address.value("StreetName").unwrap(),
        "Delivery postal code": address.value("PostalZone").unwrap(),
        "Delivery city": address.value("CityName").unwrap(),
        "Delivery country": address.one(CAC, "Country").unwrap().value("IdentificationCode").unwrap(),
        "Tax total": tax.value("TaxAmount").unwrap(),
    });
    for (field, element) in [
        ("Line total", "LineExtensionAmount"), ("Tax exclusive total", "TaxExclusiveAmount"),
        ("Tax inclusive total", "TaxInclusiveAmount"), ("Discount total", "AllowanceTotalAmount"),
        ("Charge total", "ChargeTotalAmount"), ("Prepaid amount", "PrepaidAmount"),
        ("Rounding amount", "PayableRoundingAmount"), ("Payable amount", "PayableAmount"),
    ] {
        header[field] = total.value(element).unwrap().into();
    }
    for (role, element, scheme, id) in [
        ("Seller", "AccountingSupplierParty", "0245", "2020123456"),
        ("Buyer", "AccountingCustomerParty", "0088", "9501101530003"),
    ] {
        let party = root.one(CAC, element).unwrap().one(CAC, "Party").unwrap();
        let endpoint = party.one(CBC, "EndpointID").unwrap();
        assert_eq!((attribute(endpoint, "schemeID"), endpoint.text().unwrap()), (scheme, id));
        let legal = party.one(CAC, "PartyLegalEntity").unwrap();
        let contact = party.one(CAC, "Contact").unwrap();
        let address = party.one(CAC, "PostalAddress").unwrap();
        let tax = |scheme: &str| party.children(CAC, "PartyTaxScheme")
            .find(|tax| tax.one(CAC, "TaxScheme").unwrap().value("ID").unwrap() == scheme)
            .map(|tax| tax.value("CompanyID").unwrap());
        for (field, value) in [
            ("electronic address", endpoint.text().unwrap()),
            ("electronic address scheme", attribute(endpoint, "schemeID")),
            ("registration id", legal.value("CompanyID").unwrap()),
            ("vat id", tax("VAT").unwrap()),
            ("name", legal.value("RegistrationName").unwrap()),
            ("street", address.value("StreetName").unwrap()),
            ("postal code", address.value("PostalZone").unwrap()),
            ("city", address.value("CityName").unwrap()),
            ("country", address.one(CAC, "Country").unwrap().value("IdentificationCode").unwrap()),
            ("contact", contact.value("Name").unwrap()),
            ("telephone", contact.value("Telephone").unwrap()),
            ("email", contact.value("ElectronicMail").unwrap()),
        ] {
            header[format!("{role} {field}")] = value.into();
        }
        if role == "Seller" {
            header["Seller legal information"] = legal.value("CompanyLegalForm").unwrap().into();
            header["Seller tax id"] = tax("TAX").unwrap().into();
        } else {
            // The XML has no element for the DIČ of the buyer.
            assert!(tax("TAX").is_none());
        }
    }
    let accounts = root.children(CAC, "PaymentMeans").map(|payment| {
        let account = payment.one(CAC, "PayeeFinancialAccount").unwrap();
        json!({"einvoice_accounts": {
            "IBAN": account.value("ID").unwrap(),
            "Account name": account.value("Name").unwrap(),
            "Payment provider ID": account.one(CAC, "FinancialInstitutionBranch").unwrap().value("ID").unwrap(),
            "Payment ID": payment.value("PaymentID").unwrap(),
            "Payment means": payment.value("PaymentMeansCode").unwrap(),
        }})
    }).collect::<Vec<_>>();
    assert_eq!(accounts.len(), 2);
    assert_eq!(accounts[0]["einvoice_accounts"]["IBAN"], IBAN);
    let items = root.children(CAC, "InvoiceLine").map(|line| {
        let item = line.one(CAC, "Item").unwrap();
        let category = item.one(CAC, "ClassifiedTaxCategory").unwrap();
        let quantity = line.one(CBC, "InvoicedQuantity").unwrap();
        let property = item.one(CAC, "AdditionalItemProperty").unwrap();
        let price = line.one(CAC, "Price").unwrap();
        json!({
            "einvoice_lines": {
                "Line ID": line.value("ID").unwrap(),
                "VAT rate": category.value("Percent").unwrap(),
                "VAT category": category.value("ID").unwrap(),
                "Item": item.value("Name").unwrap(),
                "Description": item.value("Description").unwrap(),
                "Line note": line.value("Note").unwrap(),
                "Seller item ID": item.one(CAC, "SellersItemIdentification").unwrap().value("ID").unwrap(),
                "Quantity": quantity.text().unwrap(),
                "Unit": attribute(quantity, "unitCode"),
                "Unit price": price.value("PriceAmount").unwrap(),
                "Price base quantity": price.value("BaseQuantity").unwrap(),
                "Line amount": line.value("LineExtensionAmount").unwrap(),
            },
            "properties": [{"einvoice_line_properties": {
                "Name": property.value("Name").unwrap(), "Value": property.value("Value").unwrap()
            }}],
        })
    }).collect::<Vec<_>>();
    let rates = tax.children(CAC, "TaxSubtotal").map(|row| {
        let category = row.one(CAC, "TaxCategory").unwrap();
        json!({"einvoice_vat": {
            "VAT rate": category.value("Percent").unwrap(),
            "VAT category": category.value("ID").unwrap(),
            "Taxable amount": row.value("TaxableAmount").unwrap(),
            "Tax amount": row.value("TaxAmount").unwrap(),
            "Exemption reason": category.value("TaxExemptionReason").unwrap_or_default(),
            "Exemption reason code": category.value("TaxExemptionReasonCode").unwrap_or_default(),
        }})
    }).collect::<Vec<_>>();
    assert_eq!((items.len(), rates.len()), (3, 3));
    assert!(rates.iter().any(|row| row["einvoice_vat"]["Exemption reason code"] == "VATEX-EU-AE"));
    json!({"einvoices": header, "accounts": accounts, "items": items, "rates": rates})
}

#[sqlx::test(migrations = false)]
#[ignore = "requires the parent checkout's Sklad a predaj profile and invoice forms, or CONNECT_ERP2 pointing to the profile"]
#[serial_test::serial]
async fn shipped_warehouse_forms_match_xml_before_and_after_issue_without_a_template(pool: sqlx::PgPool) {
    let path = std::env::var_os("CONNECT_ERP2").map(std::path::PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../profile_export1/sklad_a_predaj/sklad_a_predaj2.kompress-profile.json"));
    let case = warehouse(&pool, &path).await;
    let (db, actor) = (&case.db, case.actor);
    let invoice = sale(&case, "FA-010").await;
    let preview = case.preview(actor, invoice, None).await.unwrap();
    assert!(preview.can_issue && preview.template.is_none() && preview.pdf.is_empty());
    let original = from_xml(&preview.xml);
    let mut request = reviewed(invoice, &preview);
    request.confirm_missing_file = true;
    let issued = case.issue(actor, &request).await.unwrap();
    let data = case.archive(invoice, &issued, &preview.xml, &[]).await;

    try_type_over(db, PROFILE, "adresar", case.seller, &[
        ("Banka", "Bank B"), ("Kontakt", "Adam"), ("tel.", "0900888999"),
        ("Register entry", "OR 456/C"), ("Ucet", "SK1111111111111111111111"),
    ]).await.unwrap();
    assert_eq!(values(db, PROFILE, "adresar", case.seller, &["Banka", "Kontakt"]).await,
        ["Bank B", "Adam"]);
    let current = sale(&case, "FA-011").await;
    let layout = common::text_pdf::TextPdfLayout {
        font_size_pt: 10,
        margin_top_mm: 11,
        margin_bottom_mm: 11,
        margin_left_mm: 20,
        margin_right_mm: 20,
        ..Default::default()
    };
    for name in ["faktura", "faktura_eu", "faktura_eu2"] {
        let source = std::fs::read_to_string(path.with_file_name(format!("{name}.txt"))).unwrap();
        let version = attach_to(db, "einvoices", YEAR, name, &source, layout.clone()).await.unwrap();
        let choice = api::InvoiceTemplate {
            profile_name: YEAR.into(), template_name: name.into(),
            template_revision_id: version, may_use: true, format: docs::DocumentFormat::PlainText as i32,
        };
        let live = case.preview(actor, current, Some(&choice)).await.unwrap();
        let expected = common::text_template::render(&source, &from_xml(&live.xml)).unwrap();
        assert!(expected.contains("Adam") && expected.contains("OR 456/C"));
        assert_layout_pdf(&live.pdf, expected, layout.clone()).await;

        let later = without_tables(&case, issued.id, Some(&choice), "adresar").await;
        assert!(later.pdf_unavailable.is_empty(), "{}", later.pdf_unavailable);
        let expected = common::text_template::render(&source, &original).unwrap();
        assert!(expected.contains("Eva") && expected.contains("OR 123/B"));
        assert_layout_pdf(&later.pdf, expected, layout.clone()).await;
        assert_eq!(later.xml, preview.xml);
        assert!(!later.derived_xml && later.derived_pdf);
    }
    assert_eq!(case.archive(invoice, &issued, &preview.xml, &[]).await, data);
}
