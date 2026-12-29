use super::*;
use common::proto::kompress::companies::CompanySource;

const IBAN: &str = "SK3112000000198742637541";
const OTHER_ACCOUNT: &str = "GB82WEST12345698765432";

async fn purchase(f: &Fixture, number: &str, registration: &str, extra: &[(&str, Cell)]) -> api::ReviewRequest {
    let mut fields = vec![
        ("Type code", text("380")), ("Number", text(number)), ("Currency code", text("EUR")),
        ("Issue date", Cell::Temporal("2027-01-03".into())),
        ("Due date", Cell::Temporal("2027-01-17".into())),
        ("Payable amount", outgoing::money("120.00")),
        ("Seller name", text("Name on the invoice")),
        ("Seller country", text("SK")), ("Seller registration id", text(registration)),
        ("Seller contact", text("Anna")), ("Seller telephone", text("0912000123")),
        ("Seller email", text("anna@example.test")),
    ];
    fields.retain(|(field, _)| !extra.iter().any(|(key, _)| key == field));
    fields.extend_from_slice(extra);
    let source = f.insert("global", "received_invoices", &fields).await;
    api::ReviewRequest {
        profile: YEAR.into(),
        connection: "Príjem tovaru".into(),
        source,
        ..Default::default()
    }
}

async fn account(f: &Fixture, source: i64, iban: &str, payer: &str) {
    f.insert("global", "received_accounts", &[
        ("Invoice", link(source)), ("IBAN", text(iban)), ("Payment means", text("30")),
        ("Debited account", text(payer)),
    ]).await;
}

async fn vat(f: &Fixture, source: i64, vat: &str) {
    f.insert("global", "received_seller_tax_ids", &[
        ("Invoice", link(source)), ("Tax scheme", text("VAT")), ("Tax ID", text(vat)),
    ]).await;
}

fn account_cell(review: &api::Review) -> &api::Cell {
    target(review, "firm").cells.iter().find(|c| c.column.as_ref().unwrap().name == "Ucet").unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires CONNECT_ERP2 pointing to sklad_a_predaj2.kompress-profile.json"]
#[serial_test::serial]
async fn warehouse_purchase_selects_one_active_local_company_only_after_review(pool: PgPool) {
    let mut f = fixture::warehouse(&pool).await;
    // The test database also serves as the offline data database. Both
    // databases have the same company_search_fold function.
    let mirror = include_str!("../../../../../migrations/data/20261110114837_companies_sk.sql")
        .replace("CREATE FUNCTION company_search_fold", "CREATE OR REPLACE FUNCTION company_search_fold");
    sqlx::raw_sql(sqlx::AssertSqlSafe(mirror)).execute(&pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO sk_sync (feed, full_export_on) VALUES ('rpo', CURRENT_DATE);
         INSERT INTO sk_registry (rpo_id, ico, name, address, street, postal_code, city, legal_form,
                                  terminated_on, registration_authority, exported_on, payload)
         VALUES (71, '00123456', 'Registered', 'Town', 'Main 1', '81101', 'Town', 's.r.o.', NULL, 'Entry', CURRENT_DATE, '{}'),
                (72, '00123456', 'Former', '', '', '', '', '', CURRENT_DATE, '', CURRENT_DATE, '{}');
         INSERT INTO sk_vat VALUES ('00123456', 'SK2021234567');
         INSERT INTO sk_tax VALUES ('00123456', '2021234567')"
    ).execute(&pool).await.unwrap();
    f.api.db.data = Some(pool.clone());
    let doc = purchase(&f, "RPO-1", "00123456", &[]).await;
    account(&f, doc.source, "sk31 1200 0000 1987 4263 7541", "").await;
    account(&f, doc.source, IBAN, "").await;
    let shown = f.preview(&doc).await.unwrap();
    assert!(shown.complete, "{shown:?}");
    assert!(target(&shown, "company").display.contains("Registered"));
    assert_eq!(account_cell(&shown).after, Some(text(IBAN).to_proto()));
    let count = async || sqlx::query_scalar::<_, i64>("SELECT count(*) FROM company_directory")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(count().await, 0);
    sqlx::query("UPDATE sk_registry SET terminated_on = NULL WHERE rpo_id = 72").execute(&pool).await.unwrap();
    assert!(target(&f.preview(&doc).await.unwrap(), "company").needs_choice);
    assert!(f.allow(&doc, &shown).await.is_err());
    sqlx::query("UPDATE sk_registry SET removed_on = CURRENT_DATE WHERE rpo_id = 72").execute(&pool).await.unwrap();
    let conflict = purchase(&f, "RPO-2", "00123456", &[]).await;
    vat(&f, conflict.source, "SK2023333333").await;
    let disputed = f.preview(&conflict).await.unwrap();
    assert!(target(&disputed, "company").needs_choice);
    assert!(target(&disputed, "company").display.contains("SK2021234567"));
    assert_eq!(count().await, 0);

    // Even unprojected register facts participate in the approval digest.
    sqlx::query("UPDATE sk_registry SET registration_authority = 'Changed' WHERE rpo_id = 71")
        .execute(&pool).await.unwrap();
    assert!(f.allow(&doc, &shown).await.is_err());
    let latest = f.preview(&doc).await.unwrap();
    let written = f.allow(&doc, &latest).await.unwrap();
    assert!(f.allow(&doc, &latest).await.is_err());
    let saved: (i64, i32, String, String, String) = sqlx::query_as(
        "SELECT id, source, source_id, name, registration_authority FROM company_directory"
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(saved.1, CompanySource::SlovakRpo as i32);
    assert_eq!((saved.2.as_str(), saved.3.as_str(), saved.4.as_str()), ("71", "Registered", "Changed"));
    let contact = written.rows.iter().find(|w| w.table.as_ref().unwrap().name == "adresar").unwrap();
    let data = preset::stored_row(&f, contact).await;
    assert_eq!(data["Firma"], saved.0.to_string());
    assert_eq!(data["Nazov"], "Registered");
    assert_eq!(data["DIC"], "2021234567");
    assert_eq!(data["Email"], "anna@example.test");
    assert_eq!(data["tel."], "0912000123");
    assert_eq!(data["Kontakt"], "Anna");
    assert_eq!(data["Ucet"], IBAN);
    let next = purchase(&f, "RPO-3", "00123456", &[]).await;
    account(&f, next.source, OTHER_ACCOUNT, "").await;
    let reused = f.preview(&next).await.unwrap();
    assert_eq!(target(&reused, "company").row, saved.0);
    assert_eq!(target(&reused, "firm").row, contact.row);
    assert_eq!(account_cell(&reused).state(), api::CellState::Same);
    f.allow(&next, &reused).await.unwrap();
    assert_eq!(count().await, 1);
    assert_eq!(preset::stored_row(&f, contact).await["Ucet"], IBAN);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires CONNECT_ERP2 pointing to sklad_a_predaj2.kompress-profile.json"]
#[serial_test::serial]
async fn warehouse_purchase_holds_ambiguous_identity_and_risky_accounts(pool: PgPool) {
    let f = fixture::warehouse(&pool).await;
    let company: i64 = sqlx::query_scalar(
        "INSERT INTO company_directory (schema_id, name, registration_number, tax_id, vat_id, country_code)
         SELECT id, 'Supplier', '12345678', '2021234567', 'SK2021234567', 'SK'
         FROM schemas WHERE name = 'global' RETURNING id"
    ).fetch_one(&pool).await.unwrap();
    let firm = f.insert("global", "adresar", &[("Firma", link(company)), ("Kontakt", text("Keep"))]).await;
    let routing = [("Seller electronic address scheme", text("0245")), ("Seller electronic address", text("2021234567"))];
    for (number, ico, endpoint) in [("Route", "", true), ("VAT", "", false), ("Conflict", "87654321", true)] {
        let doc = purchase(&f, number, ico, if endpoint { &routing } else { &[] }).await;
        if !endpoint { vat(&f, doc.source, "SK2021234567").await; }
        let shown = f.preview(&doc).await.unwrap();
        assert!(!shown.complete && target(&shown, "company").needs_choice);
        assert!(target(&shown, "company").candidates.iter().any(|c| c.row == company));
    }
    let many = purchase(&f, "Two VAT", "12345678", &[]).await;
    for id in ["SK2021234567", "SK2021123456"] { vat(&f, many.source, id).await; }
    assert!(target(&f.preview(&many).await.unwrap(), "company").needs_choice);

    for (number, raw, extra) in [
        ("Separate", IBAN, vec![("Payee name", text("Factor"))]),
        ("Payer", "", vec![]),
        ("Self", IBAN, vec![("Business process", text("urn:fdc:peppol.eu:2017:poacc:selfbilling:01:1.0"))]),
        ("Invalid", "SK001", vec![]),
        ("Several", IBAN, vec![]),
        ("Flagged", IBAN, vec![]),
        ("Rejected", IBAN, vec![]),
    ] {
        let doc = purchase(&f, number, "12345678", &extra).await;
        account(&f, doc.source, raw, if number == "Payer" { IBAN } else { "" }).await;
        if number == "Several" { account(&f, doc.source, OTHER_ACCOUNT, "").await; }
        if matches!(number, "Flagged" | "Rejected") {
            let first = f.preview(&doc).await.unwrap();
            assert_eq!(account_cell(&first).after, Some(text(IBAN).to_proto()));
            sqlx::query(
                "WITH receipt AS (
                     INSERT INTO xml_imports (schema_id, table_id, mapping_name, outcome, record_id, xml, imported_by)
                     SELECT schema_id, id, 'Peppol invoice (received)', 'exact', $1, '<Invoice/>', $2
                     FROM active_table_definitions WHERE table_name = 'received_invoices' AND is_global
                     RETURNING id, schema_id
                 )
                 INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, metadata,
                                      xml, xml_sha256, receiver, import_id, received_by, settled_at, provider_approval)
                 SELECT receipt.schema_id, channel.id, $5, $3, '<Invoice/>', $4, '', receipt.id, $2, CURRENT_TIMESTAMP, $6
                 FROM receipt JOIN einvoicing_channels channel ON channel.schema_id = receipt.schema_id"
            ).bind(doc.source).bind(f.actor).bind(serde_json::json!({"senderMismatch": number == "Flagged"}))
                .bind(crate::digest::sha256_hex(b"<Invoice/>")).bind(number)
                .bind((number == "Rejected").then_some(common::proto::kompress::einvoicing::ProviderApproval::Rejected as i32))
                .execute(&pool).await.unwrap();
            assert!(f.allow(&doc, &first).await.is_err());
        }
        let shown = f.preview(&doc).await.unwrap();
        assert!(shown.complete, "{shown:?}");
        assert_eq!(target(&shown, "firm").row, firm);
        assert_eq!(account_cell(&shown).after, Some(Cell::Empty.to_proto()), "{number}");
    }
    let safe = purchase(&f, "Safe", "12345678", &[]).await;
    account(&f, safe.source, IBAN, "").await;
    let shown = f.preview(&safe).await.unwrap();
    let saved = f.allow(&safe, &shown).await.unwrap();
    let changed = saved.rows.iter().find(|w| w.table.as_ref().unwrap().name == "adresar").unwrap();
    assert_eq!(changed.row, firm);
    let data = preset::stored_row(&f, changed).await;
    assert_eq!(data["Ucet"], IBAN);
    assert_eq!(data["Kontakt"], "Keep");
    assert_eq!(data["Email"], "anna@example.test");

    f.insert("global", "adresar", &[("Firma", link(company)), ("Kontakt", text("Other"))]).await;
    let again = purchase(&f, "Ambiguous", "12345678", &[]).await;
    assert!(target(&f.preview(&again).await.unwrap(), "firm").needs_choice);

    // Registration numbers are national. A foreign supplier with the same
    // number can be added manually without relabelling the Slovak company.
    let mut foreign = purchase(&f, "Foreign", "12345678", &[("Seller country", text("CZ"))]).await;
    assert!(target(&f.preview(&foreign).await.unwrap(), "company").needs_choice);
    foreign.answers.push(api::Answer {
        group: "document".into(),
        source_row: foreign.source,
        create: vec!["company".into()],
        ..Default::default()
    });
    let manual = f.preview(&foreign).await.unwrap();
    assert!(manual.complete, "{manual:?}");
    let created = f.allow(&foreign, &manual).await.unwrap();
    let row = created.rows.iter().find(|row| row.table.as_ref().unwrap().name == "company_directory").unwrap();
    assert!(row.created && row.row != company);
    let source: (i32, String) = sqlx::query_as("SELECT source, country_code FROM company_directory WHERE id = $1")
        .bind(row.row).fetch_one(&pool).await.unwrap();
    assert_eq!(source, (CompanySource::Manual as i32, "CZ".into()));
}
