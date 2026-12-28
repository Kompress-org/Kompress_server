//! The fuller invoices of the iPoštár sandbox suite (`ipostar/invoices.rs`), checked by the installed
//! Peppol validator instead of a provider. These are proof tests. A failure is a new finding.
//!
//! The server picks the Peppol release by today's date in Bratislava, not by the issue date: 3.0.22 before
//! 22 February 2027 and 3.1.0 from then on. So 3.1.0 is asked from the same program directly.
//! Self-billed types (389, 527 and 261) are left out. The validator does not cover them.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use tokio::io::AsyncWriteExt;

use super::super::{
    CHANNEL, EXPECTED, PROFILE, api, build_preset, insert, insert_party, service, setup, type_over,
    values,
};
use crate::db::DatabaseContext;
use crate::modules::einvoicing::LocalValidators;
use crate::modules::xml::service as xml;

const DAY: &str = "2027-01-05";
const TIMEOUT: Duration = Duration::from_secs(25);

fn validator() -> PathBuf {
    let paths = std::env::var_os("KOMPRESS_PEPPOL_VALIDATORS")
        .expect("setup: KOMPRESS_PEPPOL_VALIDATORS must name the installed Peppol validator");
    std::env::split_paths(&paths)
        .find(|path| path.is_absolute())
        .expect("setup: KOMPRESS_PEPPOL_VALIDATORS has no absolute path")
}

/// The shipped preset, and proof that both releases find the one error planted in a good invoice.
async fn database(pool: &sqlx::PgPool) -> DatabaseContext {
    validator();
    let (db, _) = setup(pool, &[]).await;
    build_preset(&db).await;
    let planted = EXPECTED.replace("<cbc:BuyerReference>PO-77</cbc:BuyerReference>", "");
    let found = errors(pool, &planted).await;
    assert!(
        found.len() == 2
            && found
                .iter()
                .all(|error| error.contains("PEPPOL-EN16931-R003")),
        "setup: both releases must report only the missing buyer reference, got {found:?}"
    );
    db
}

/// Errors of the release the server uses today, then of 3.1.0.
async fn errors(pool: &sqlx::PgPool, document: &str) -> Vec<String> {
    let (mut found, next) = tokio::join!(
        server_errors(pool, document),
        release_errors(document, "3.1.0")
    );
    found.extend(next);
    found
}

async fn server_errors(pool: &sqlx::PgPool, document: &str) -> Vec<String> {
    // The server runs two checks at a time and gives no report while it is busy.
    let report = tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Some(report) = LocalValidators::load(pool).await.validate(document).await {
                return report.to_proto();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("setup: the installed Peppol validator gave no usable report");
    report
        .issues
        .iter()
        .filter(|issue| issue.severity() == api::Severity::Error)
        .map(|issue| {
            format!(
                "{} {} at {}: {}",
                report.version, issue.rule_id, issue.location, issue.message
            )
        })
        .collect()
}

/// Starts the program the way `local_validation/runner.rs` does, with a release of our choice.
async fn release_errors(document: &str, version: &str) -> Vec<String> {
    let program = validator();
    let mut child = tokio::process::Command::new(&program)
        .env_clear()
        .current_dir(
            program
                .parent()
                .expect("setup: the validator has no folder"),
        )
        .arg(version)
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("setup: start the Peppol validator");
    let mut stdin = child
        .stdin
        .take()
        .expect("setup: the validator has no input");
    stdin
        .write_all(document.as_bytes())
        .await
        .expect("setup: give the invoice to the validator");
    drop(stdin);
    let output = tokio::time::timeout(TIMEOUT, child.wait_with_output())
        .await
        .expect("setup: the Peppol validator did not finish in time")
        .expect("setup: read the report of the Peppol validator");
    assert!(
        output.status.success(),
        "setup: the Peppol validator failed on {version}"
    );
    let report: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("setup: unreadable report");
    assert_eq!(report["version"], version, "setup: wrong release");
    report["issues"]
        .as_array()
        .expect("setup: the report has no issues")
        .iter()
        .filter(|issue| issue["severity"] == "error")
        .map(|issue| {
            format!(
                "{version} {} at {}: {}",
                issue["rule_id"], issue["location"], issue["message"]
            )
        })
        .collect()
}

async fn assert_passes(pool: &sqlx::PgPool, case: &str, document: &str) {
    let found = errors(pool, document).await;
    assert!(
        found.is_empty(),
        "LAYOUTS: Peppol refuses the {case}:\n{}",
        found.join("\n")
    );
}

/// The XML Check and Send use, in the layout the shipped channel picks for the type code.
async fn export(db: &DatabaseContext, invoice: i64) -> String {
    let (schema, channel) = service::load_channel(db, PROFILE, CHANNEL)
        .await
        .expect("setup: load the channel");
    let template = xml::template(db, PROFILE, &channel.mapping)
        .await
        .expect("setup: load the mapping");
    let (_, template) = service::select_layout(
        &mut *db.acquire().await.unwrap(),
        schema,
        &channel,
        invoice,
        template,
    )
    .await
    .expect("setup: select the layout");
    xml::export(db, PROFILE, &template, invoice)
        .await
        .expect("setup: export the invoice")
}

/// A Slovak seller and buyer.
async fn companies(db: &DatabaseContext) -> [String; 2] {
    let seller = insert_party(
        db,
        PROFILE,
        [
            "Dodávateľ s.r.o.",
            "12345678",
            "2020123456",
            "SK2020123456",
            "Hlavná 1",
            "Bratislava",
            "81101",
            "SK",
            "2020123456",
        ],
    )
    .await;
    let buyer = insert_party(
        db,
        PROFILE,
        [
            "Odberateľ a.s.",
            "87654321",
            "2020654321",
            "SK2020654321",
            "Dlhá 2",
            "Košice",
            "04001",
            "SK",
            "2020654321",
        ],
    )
    .await;
    [seller.to_string(), buyer.to_string()]
}

async fn foreign_buyer(db: &DatabaseContext, country: &str, vat_id: &str) -> String {
    let id = insert_party(
        db,
        PROFILE,
        [
            "Käufer GmbH",
            "",
            "",
            vat_id,
            "Hauptstraße 3",
            "Wien",
            "1010",
            country,
            "9501101530003",
        ],
    )
    .await;
    type_over(
        db,
        "einvoice_adresar",
        id,
        &[("Electronic address scheme", "0088")],
    )
    .await;
    id.to_string()
}

async fn header(
    db: &DatabaseContext,
    seller: &str,
    buyer: &str,
    code: &str,
    number: &str,
    more: &[(&str, &str)],
) -> i64 {
    let mut fields = vec![
        ("Number", number),
        ("Type code", code),
        ("Currency code", "EUR"),
        ("Issue date", DAY),
        ("Due date", DAY),
        (
            if code == "388" {
                "Tax point date"
            } else {
                "Delivery date"
            },
            DAY,
        ),
        ("Seller", seller),
        ("Buyer", buyer),
        ("Buyer reference", "AUDIT"),
    ];
    fields.extend_from_slice(more);
    insert(db, PROFILE, "einvoices", &fields).await
}

/// Adds a row that belongs to the invoice and returns its ID.
async fn add(db: &DatabaseContext, invoice: i64, table: &str, more: &[(&str, &str)]) -> String {
    let owner = invoice.to_string();
    let mut fields = vec![("Invoice", owner.as_str())];
    fields.extend_from_slice(more);
    insert(db, PROFILE, table, &fields).await.to_string()
}

/// Two chairs for 10.00 each in the given VAT row.
async fn chairs(db: &DatabaseContext, invoice: i64, vat: &[(&str, &str)]) {
    let row = add(db, invoice, "einvoice_vat", vat).await;
    add(
        db,
        invoice,
        "einvoice_lines",
        &[
            ("Line ID", "1"),
            ("Item", "Stolička"),
            ("Quantity", "2"),
            ("Unit", "H87"),
            ("Unit price", "10.00"),
            ("VAT row", &row),
        ],
    )
    .await;
}

async fn original(db: &DatabaseContext, invoice: i64, purpose: &str) {
    add(
        db,
        invoice,
        "einvoice_references",
        &[
            ("Original invoice number", "ORIG-1"),
            ("Original issue date", DAY),
            ("Purpose", purpose),
        ],
    )
    .await;
}

const FACTOR: [(&str, &str); 6] = [
    ("Payee name", "Faktor s.r.o."),
    ("Payee identifier", "9501101530003"),
    ("Payee identifier scheme", "0088"),
    ("Payee registration ID", "45678901"),
    ("Payee registration scheme", "0060"),
    ("Note", "Pohľadávka postúpená na Faktor s.r.o."),
];

/// Uses every optional field of the preset, as `Case::Full` of the sandbox suite does.
async fn full(db: &DatabaseContext, code: &str) -> String {
    let [seller, buyer] = companies(db).await;
    let mut fields = vec![
        ("Tax point date", DAY),
        ("Order reference", "PO-1"),
        ("Sales order reference", "SO-1"),
        ("Delivery note", "DN-1"),
        ("Receipt reference", "REC-1"),
        ("Tender reference", "TEN-1"),
        ("Contract reference", "CON-1"),
        ("Project reference", "PRO-1"),
        ("Payment terms", "Splatné dnes"),
        ("Period start", DAY),
        ("Period end", DAY),
        ("Delivery location ID", "LOC-01"),
        ("Delivery name", "Sklad"),
        ("Delivery street", "Skladová 5"),
        ("Delivery city", "Bratislava"),
        ("Delivery postal code", "82101"),
        ("Delivery country", "SK"),
        ("Seller contact", "Predaj"),
        ("Seller telephone", "+421901111222"),
        ("Seller email", "a@example.org"),
        ("Seller legal information", "OR Bratislava, Sro, 12345/B"),
        ("Buyer contact", "Nákup"),
        ("Buyer telephone", "+421902333444"),
        ("Buyer email", "b@example.org"),
    ];
    fields.extend(FACTOR);
    let id = header(db, &seller, &buyer, code, "FULL-1", &fields).await;
    original(db, id, "change").await;
    let account: &[(&str, &str)] = if code == "380" {
        &[
            ("Payment means", "48"),
            ("Payment ID", "CARD"),
            ("Card last 4 to 6 digits", "123456"),
            ("Card network ID", "VISA"),
            ("Card holder", "Ján Novák"),
        ]
    } else {
        &[
            ("Payment means", "30"),
            ("Payment ID", "20270001"),
            ("IBAN", "SK3112000000198742637541"),
            ("Payment provider ID", "TATRSKBX"),
        ]
    };
    add(db, id, "einvoice_accounts", account).await;

    let mut vats = Vec::new();
    let mut lines = Vec::new();
    for (number, rate, quantity, price, item) in [
        ("1", "23", "200", "12.50", "Stolička"),
        ("2", "19", "3", "10.00", "Konzultácia"),
        ("3", "5", "2", "20.00", "Kniha"),
    ] {
        let vat = add(
            db,
            id,
            "einvoice_vat",
            &[("VAT category", "S"), ("VAT rate", rate)],
        )
        .await;
        vats.push(vat.clone());
        let mut fields = vec![
            ("Line ID", number),
            ("Item", item),
            ("VAT row", vat.as_str()),
            ("Quantity", quantity),
            ("Unit", "H87"),
            ("Unit price", price),
        ];
        if number == "1" {
            fields.extend([
                ("Price base quantity", "100"),
                ("Order line reference", "OL-1"),
                ("Period start", DAY),
                ("Period end", DAY),
                ("Line note", "Poznámka"),
                ("Description", "Ergonomická stolička"),
                ("Buyer item ID", "BUY-1"),
                ("Seller item ID", "SKU-1"),
                ("EAN", "4006381333931"),
                ("Origin country", "SK"),
            ]);
        }
        lines.push(add(db, id, "einvoice_lines", &fields).await);
    }
    let line = lines[0].as_str();
    for (charge, reason, percent, amount) in
        [("false", "95", "10", "2.50"), ("true", "PC", "4", "1.00")]
    {
        add(
            db,
            id,
            "einvoice_line_discounts",
            &[
                ("Line", line),
                ("Charge", charge),
                ("Reason code", reason),
                ("Reason", "Balenie"),
                ("Base amount", "25.00"),
                ("Percent", percent),
                ("Amount", amount),
            ],
        )
        .await;
    }
    for (vat, charge, reason, base, amount) in [
        (vats[0].as_str(), "false", "95", "23.50", "2.35"),
        (vats[1].as_str(), "true", "FC", "30.00", "3.00"),
    ] {
        add(
            db,
            id,
            "einvoice_discounts",
            &[
                ("VAT row", vat),
                ("Charge", charge),
                ("Reason code", reason),
                ("Reason", "Doprava"),
                ("Base amount", base),
                ("Percent", "10"),
                ("Amount", amount),
            ],
        )
        .await;
    }
    insert(
        db,
        PROFILE,
        "einvoice_line_codes",
        &[
            ("Line", line),
            ("Code", "39121102"),
            ("Scheme", "STI"),
            ("Scheme version", "1.0"),
        ],
    )
    .await;
    insert(
        db,
        PROFILE,
        "einvoice_line_properties",
        &[("Line", line), ("Name", "Farba"), ("Value", "Modrá")],
    )
    .await;
    add(
        db,
        id,
        "einvoice_attachments",
        &[
            ("Document ID", "PDF"),
            ("Description", "Dodací list"),
            ("File name", "list.pdf"),
            ("MIME type", "application/pdf"),
            ("Content", "JVBERi0xLjQKJSVFT0YK"),
        ],
    )
    .await;
    add(
        db,
        id,
        "einvoice_attachments",
        &[
            ("Document ID", "URI"),
            ("Description", "Podmienky"),
            ("URI", "https://example.org/terms"),
        ],
    )
    .await;
    type_over(
        db,
        "einvoices",
        id,
        &[("Prepaid amount", "10.00"), ("Rounding amount", "0.02")],
    )
    .await;
    assert_eq!(
        values(
            db,
            PROFILE,
            "einvoices",
            id,
            &[
                "Tax exclusive total",
                "Tax total",
                "Tax inclusive total",
                "Payable amount",
            ]
        )
        .await,
        ["94.15", "13.13", "107.28", "97.30"],
        "setup: totals of the full invoice"
    );

    // A field the mapping leaves out would make the proof hollow.
    let document = export(db, id).await;
    for text in [
        "PO-1",
        "SO-1",
        "ORIG-1",
        "DN-1",
        "REC-1",
        "TEN-1",
        "CON-1",
        "PRO-1",
        "LOC-01",
        "Sklad",
        "Faktor s.r.o.",
        "OR Bratislava, Sro, 12345/B",
        "Splatné dnes",
        "OL-1",
        "BUY-1",
        "SKU-1",
        "4006381333931",
        "39121102",
        "Farba",
        "Balenie",
        "Doprava",
        "JVBERi0xLjQKJSVFT0YK",
        "https://example.org/terms",
        account[1].1,
    ] {
        assert!(
            document.contains(&format!(">{text}<")),
            "setup: {text} is missing in {document}"
        );
    }
    document
}

/// An invoice that uses every optional field and a card payment would be refused by the postman.
#[sqlx::test(migrations = false)]
async fn full_invoice_passes_both_peppol_releases(pool: sqlx::PgPool) {
    let db = database(&pool).await;
    let document = full(&db, "380").await;
    assert!(
        document.contains("<cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>"),
        "setup: {document}"
    );
    assert_passes(&pool, "full invoice", &document).await;
}

/// A credit note that uses every optional field and a bank transfer would be refused by the postman.
#[sqlx::test(migrations = false)]
async fn full_credit_note_passes_both_peppol_releases(pool: sqlx::PgPool) {
    let db = database(&pool).await;
    let document = full(&db, "381").await;
    assert!(
        document.contains("<cbc:CreditNoteTypeCode>381</cbc:CreditNoteTypeCode>"),
        "setup: {document}"
    );
    assert_passes(&pool, "full credit note", &document).await;
}

/// An invoice paid by SEPA direct debit would be refused by the postman.
#[sqlx::test(migrations = false)]
async fn sepa_direct_debit_passes_both_peppol_releases(pool: sqlx::PgPool) {
    let db = database(&pool).await;
    let [seller, buyer] = companies(&db).await;
    let id = header(
        &db,
        &seller,
        &buyer,
        "380",
        "SEPA-1",
        &[("SEPA creditor ID", "SK98ZZZ01234567890")],
    )
    .await;
    add(
        &db,
        id,
        "einvoice_accounts",
        &[
            ("Payment means", "59"),
            ("IBAN", "SK6807200002891987426353"),
            ("Mandate reference", "MND-2026-1"),
            ("Debited account", "SK3112000000198742637541"),
        ],
    )
    .await;
    chairs(&db, id, &[("VAT category", "S"), ("VAT rate", "23")]).await;
    let document = export(&db, id).await;
    for text in [
        r#"<cbc:ID schemeID="SEPA">SK98ZZZ01234567890</cbc:ID>"#,
        "<cac:PaymentMandate>",
    ] {
        assert!(
            document.contains(text),
            "setup: {text} is missing in {document}"
        );
    }
    assert_passes(&pool, "SEPA direct debit", &document).await;
}

/// A final invoice that deducts a taxed advance on a negative line would be refused by the postman.
#[sqlx::test(migrations = false)]
async fn deducted_advance_passes_both_peppol_releases(pool: sqlx::PgPool) {
    let db = database(&pool).await;
    let [seller, buyer] = companies(&db).await;
    let id = header(&db, &seller, &buyer, "380", "FINAL-1", &[]).await;
    original(&db, id, "advance").await;
    add(&db, id, "einvoice_accounts", &[("Payment means", "10")]).await;
    let vat = add(
        &db,
        id,
        "einvoice_vat",
        &[("VAT category", "S"), ("VAT rate", "23")],
    )
    .await;
    for (number, item, quantity, price) in [
        ("1", "Service", "1", "200.00"),
        ("2", "Advance", "-1", "50.00"),
    ] {
        add(
            &db,
            id,
            "einvoice_lines",
            &[
                ("Line ID", number),
                ("Item", item),
                ("VAT row", &vat),
                ("Quantity", quantity),
                ("Unit", "H87"),
                ("Unit price", price),
            ],
        )
        .await;
    }
    assert_eq!(
        values(
            &db,
            PROFILE,
            "einvoices",
            id,
            &["Tax exclusive total", "Tax total", "Tax inclusive total"]
        )
        .await,
        ["150.00", "34.50", "184.50"],
        "setup: totals after the advance"
    );
    let document = export(&db, id).await;
    assert!(
        document.contains("<cbc:ID>ORIG-1</cbc:ID>"),
        "setup: the advance is not named in {document}"
    );
    assert_passes(&pool, "invoice with a deducted advance", &document).await;
}

/// Zero rated, exempt, reverse charge, EU supply, export and out of scope invoices would be refused by the postman.
#[sqlx::test(migrations = false)]
async fn every_vat_category_passes_both_peppol_releases(pool: sqlx::PgPool) {
    let db = database(&pool).await;
    let [seller, buyer] = companies(&db).await;
    let austrian = foreign_buyer(&db, "AT", "ATU12345678").await;
    let swiss = foreign_buyer(&db, "CH", "").await;
    // Outside the scope of VAT neither side may state a VAT ID.
    let [plain_seller, plain_buyer] = companies(&db).await;
    for party in [&plain_seller, &plain_buyer] {
        type_over(
            &db,
            "einvoice_adresar",
            party.parse().unwrap(),
            &[("IC DPH", "")],
        )
        .await;
    }
    let mut refused = Vec::new();
    for (category, reason) in [
        ("Z", ""),
        ("E", "VATEX-EU-132"),
        ("AE", "VATEX-EU-AE"),
        ("K", "VATEX-EU-IC"),
        ("G", "VATEX-EU-G"),
        ("O", "VATEX-EU-O"),
    ] {
        let (from, to, country, rate) = match category {
            "K" => (&seller, &austrian, "AT", "0"),
            "G" => (&seller, &swiss, "CH", "0"),
            "O" => (&plain_seller, &plain_buyer, "", ""),
            _ => (&seller, &buyer, "", "0"),
        };
        let number = format!("VAT-{category}");
        let id = header(
            &db,
            from,
            to,
            "380",
            &number,
            &[("Delivery country", country)],
        )
        .await;
        add(&db, id, "einvoice_accounts", &[("Payment means", "10")]).await;
        chairs(
            &db,
            id,
            &[
                ("VAT category", category),
                ("VAT rate", rate),
                ("Exemption reason code", reason),
            ],
        )
        .await;
        let document = export(&db, id).await;
        assert_eq!(
            document
                .matches(&format!("<cbc:ID>{category}</cbc:ID>"))
                .count(),
            2,
            "setup: the VAT row and the line must have category {category} in {document}"
        );
        let found = errors(&pool, &document).await;
        refused.extend(found.iter().map(|error| format!("{category}: {error}")));
    }
    assert!(
        refused.is_empty(),
        "LAYOUTS: Peppol refuses these VAT categories:\n{}",
        refused.join("\n")
    );
}

/// One plain document per type code, all findings together.
async fn types_pass(pool: &sqlx::PgPool, codes: &[&str], tag: &str) {
    let db = database(pool).await;
    let [seller, buyer] = companies(&db).await;
    let mut refused = Vec::new();
    for &code in codes {
        let factor: &[(&str, &str)] = if matches!(code, "393" | "396") {
            &FACTOR
        } else {
            &[]
        };
        let number = format!("TYPE-{code}");
        let id = header(&db, &seller, &buyer, code, &number, factor).await;
        if matches!(code, "381" | "383" | "384" | "396") {
            original(&db, id, "change").await;
        }
        // A credit note often has no payment row.
        if code != "381" {
            add(&db, id, "einvoice_accounts", &[("Payment means", "10")]).await;
        }
        chairs(&db, id, &[("VAT category", "S"), ("VAT rate", "23")]).await;
        let document = export(&db, id).await;
        assert!(
            document.contains(&format!("<cbc:{tag}>{code}</cbc:{tag}>")),
            "setup: {code} in {document}"
        );
        let found = errors(pool, &document).await;
        refused.extend(found.iter().map(|error| format!("{code}: {error}")));
    }
    assert!(
        refused.is_empty(),
        "LAYOUTS: Peppol refuses these document types:\n{}",
        refused.join("\n")
    );
}

/// Debit notes, corrections, advance payment tax invoices and factored invoices would be refused by the postman.
#[sqlx::test(migrations = false)]
async fn every_billing_invoice_type_passes_both_peppol_releases(pool: sqlx::PgPool) {
    types_pass(
        &pool,
        &["383", "384", "388", "393", "80", "84"],
        "InvoiceTypeCode",
    )
    .await;
}

/// A credit note without a payment row and a factored credit note would be refused by the postman.
#[sqlx::test(migrations = false)]
async fn every_billing_credit_note_type_passes_both_peppol_releases(pool: sqlx::PgPool) {
    types_pass(&pool, &["381", "396"], "CreditNoteTypeCode").await;
}
