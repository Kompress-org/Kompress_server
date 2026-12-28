//! Missing or wrong content that Check and Send must not pass over in silence.

use super::super::local_gate::fixture_check;
use super::super::{
    CHANNEL, PROFILE, access_point, build_preset, child_ids, fill_invoice, import_blueprint,
    insert, insert_party, outgoing_sapi_channel, sapi_stub, send_current, setup, try_type_over,
    type_over, values,
};
use crate::db::DatabaseContext;
use crate::modules::einvoicing::{
    format::Severity,
    local_validation::{LocalCheck, Report},
    presets, service,
};
use common::proto::kompress::einvoicing as api;
use jiff::civil::{Date, date};

/// The issue date and the delivery date of the invoice from `fill_invoice`.
const ISSUED: Date = date(2027, 1, 5);
/// Check never connects to it.
const OFFLINE: &str = "http://127.0.0.1:8080";

/// The shipped setup with one complete invoice.
async fn complete_invoice(pool: &sqlx::PgPool, endpoint: String) -> (DatabaseContext, i64) {
    let (db, _) = setup(pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    service::put_channel(&db, outgoing_sapi_channel(endpoint))
        .await
        .expect("setup: channel");
    let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
    (db, invoice)
}

/// Check on a chosen day. The local report always refuses, so the invoice
/// stays editable and one test can check it again after a change.
async fn check_on(
    db: &DatabaseContext,
    profile: &str,
    record_id: i64,
    today: Date,
) -> api::CheckDocumentResponse {
    let request = api::CheckDocumentRequest {
        profile_name: profile.into(),
        channel: CHANNEL.into(),
        record_id,
    };
    service::check_with_validator(db, &request, None, today, None, async |_| {
        LocalCheck::Attempted(Some(Report::fixture(Some(Severity::Error))))
    })
    .await
    .expect("setup: check")
}

/// Whether `check` has a finding that the check of the correct invoice has not.
fn says_more(correct: &api::CheckDocumentResponse, check: &api::CheckDocumentResponse) -> bool {
    check
        .issues
        .iter()
        .any(|issue| !correct.issues.contains(issue))
}

fn names_issue_date(issues: &[api::Issue]) -> bool {
    issues.iter().any(|issue| {
        issue.path.contains("IssueDate") || issue.message.to_lowercase().contains("issue date")
    })
}

/// The user checks an invoice whose issue date is not today and is not told.
#[sqlx::test(migrations = false)]
async fn a_check_on_another_day_names_the_issue_date(pool: sqlx::PgPool) {
    let (db, invoice) = complete_invoice(&pool, OFFLINE.into()).await;
    let same_day = check_on(&db, PROFILE, invoice, ISSUED).await;
    assert!(
        !names_issue_date(&same_day.issues),
        "setup: {:?}",
        same_day.issues
    );
    for day in [date(2027, 1, 4), date(2027, 1, 6)] {
        let check = check_on(&db, PROFILE, invoice, day).await;
        assert!(
            names_issue_date(&check.issues),
            "LAW-1: no finding on {day} for an invoice issued on {ISSUED}"
        );
    }
}

/// An invoice checked on its issue date and sent five days later goes out with the old date and no warning.
#[sqlx::test(migrations = false)]
async fn a_send_on_a_later_day_names_the_issue_date(pool: sqlx::PgPool) {
    let (endpoint, _) = sapi_stub(Box::new(access_point)).await;
    let (db, record_id) = complete_invoice(&pool, endpoint).await;
    let checked = fixture_check(
        &db,
        &api::CheckDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id,
        },
        None,
        ISSUED,
    )
    .await
    .expect("setup: check");
    assert!(
        checked.can_send && !names_issue_date(&checked.issues),
        "setup: {:?}",
        checked.issues
    );
    let sent = send_current(
        &db,
        &api::SendDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id,
            ..Default::default()
        },
        None,
        date(2027, 1, 10),
    )
    .await
    .expect("setup: send");
    let issues = sent.check.expect("setup: Send returns its check").issues;
    assert!(
        names_issue_date(&issues),
        "LAW-1: an invoice issued on {ISSUED} was sent on 2027-01-10 with {issues:?}"
    );
}

/// An invoice without the street, city or postal code of a party is not valid, and nobody tells the user.
#[sqlx::test(migrations = false)]
async fn a_missing_part_of_an_address_is_reported(pool: sqlx::PgPool) {
    let (db, invoice) = complete_invoice(&pool, OFFLINE.into()).await;
    let full = check_on(&db, PROFILE, invoice, ISSUED).await;
    assert!(
        full.issues
            .iter()
            .all(|issue| !issue.path.contains("PostalAddress")),
        "setup: {:?}",
        full.issues
    );
    let mut silent = Vec::new();
    for (column, value) in [
        ("Seller street", "Hlavná 1"),
        ("Seller city", "Bratislava"),
        ("Seller postal code", "81101"),
        ("Buyer street", "Dlhá 2"),
        ("Buyer city", "Košice"),
        ("Buyer postal code", "04001"),
    ] {
        let element = format!(">{value}<");
        assert!(full.xml.contains(&element), "setup: {column}");
        type_over(&db, "einvoices", invoice, &[(column, "")]).await;
        let check = check_on(&db, PROFILE, invoice, ISSUED).await;
        assert!(
            !check.xml.contains(&element),
            "setup: {column} is still sent"
        );
        if !says_more(&full, &check) {
            silent.push(column);
        }
        type_over(&db, "einvoices", invoice, &[(column, value)]).await;
    }
    assert!(
        silent.is_empty(),
        "LAW-2: no finding when these are missing: {silent:?}"
    );
}

/// A reverse charge invoice goes out with the code only, without the words that § 74(1)(k) asks for.
#[sqlx::test(migrations = false)]
async fn a_reverse_charge_without_the_words_is_reported(pool: sqlx::PgPool) {
    let words = "Prenesenie daňovej povinnosti";
    let (db, invoice) = complete_invoice(&pool, OFFLINE.into()).await;
    let vat = child_ids(&db, "einvoice_vat", "Invoice", invoice).await[0];
    type_over(
        &db,
        "einvoices",
        invoice,
        &[("Buyer vat id", "SK2020654321")],
    )
    .await;
    type_over(
        &db,
        "einvoice_vat",
        vat,
        &[
            ("VAT category", "AE"),
            ("VAT rate", "0"),
            ("Exemption reason code", "VATEX-EU-AE"),
            ("Exemption reason", words),
        ],
    )
    .await;
    let full = check_on(&db, PROFILE, invoice, ISSUED).await;
    assert!(full.xml.contains(words), "setup: the words are sent");
    type_over(&db, "einvoice_vat", vat, &[("Exemption reason", "")]).await;
    let check = check_on(&db, PROFILE, invoice, ISSUED).await;
    assert!(
        check.xml.contains(">VATEX-EU-AE<"),
        "setup: the code is sent"
    );
    // Adding the words by itself is as good as a finding.
    let has_words = check.xml.to_lowercase().contains(&words.to_lowercase());
    assert!(
        has_words || says_more(&full, &check),
        "LAW-5: a reverse charge without the words has no finding"
    );
}

/// An invoice with a tax point date and no delivery date shows no sending deadline.
#[sqlx::test(migrations = false)]
async fn a_tax_point_date_alone_gives_the_sending_deadline(pool: sqlx::PgPool) {
    let (db, invoice) = complete_invoice(&pool, OFFLINE.into()).await;
    let delivered = check_on(&db, PROFILE, invoice, ISSUED).await;
    assert_eq!(
        delivered.due_date, "2027-01-20",
        "setup: the delivery date gives the deadline"
    );
    type_over(
        &db,
        "einvoices",
        invoice,
        &[("Delivery date", ""), ("Tax point date", "2027-01-05")],
    )
    .await;
    let check = check_on(&db, PROFILE, invoice, ISSUED).await;
    assert!(
        check
            .xml
            .contains("<cbc:TaxPointDate>2027-01-05</cbc:TaxPointDate>"),
        "setup: tax point date"
    );
    assert!(
        !check.xml.contains("ActualDeliveryDate"),
        "setup: no delivery date"
    );
    assert_eq!(
        check.due_date, "2027-01-20",
        "LAW-6: the tax point date gives no deadline"
    );
}

/// The fifteenth day is Sunday 17 January, so Monday is in time, but the user is told it is too late.
#[sqlx::test(migrations = false)]
async fn a_deadline_on_a_sunday_lasts_until_monday(pool: sqlx::PgPool) {
    let (db, invoice) = complete_invoice(&pool, OFFLINE.into()).await;
    type_over(
        &db,
        "einvoices",
        invoice,
        &[("Delivery date", "2027-01-02")],
    )
    .await;
    let late = |check: &api::CheckDocumentResponse| {
        check
            .issues
            .iter()
            .any(|issue| issue.path.contains("ActualDeliveryDate"))
    };
    let tuesday = check_on(&db, PROFILE, invoice, date(2027, 1, 19)).await;
    assert!(late(&tuesday), "setup: a late invoice is reported");
    let monday = check_on(&db, PROFILE, invoice, date(2027, 1, 18)).await;
    assert!(!late(&monday), "LAW-6: {:?}", monday.issues);
}

/// The user types an address for one buyer and then picks another, so the invoice goes to the first company.
#[sqlx::test(migrations = false)]
async fn an_address_typed_for_the_previous_buyer_is_reported(pool: sqlx::PgPool) {
    // Private copies of the tables ask for a review before the buyer changes. The shipped shared ones do not.
    let profile = "global";
    let (db, writer) = setup(&pool, &[]).await;
    import_blueprint(&db, profile, presets::SK_EFAKTURA, writer.actor).await;
    service::put_channel(
        &db,
        api::Channel {
            profile_name: profile.into(),
            ..outgoing_sapi_channel(OFFLINE.into())
        },
    )
    .await
    .expect("setup: channel");
    let invoice = fill_invoice(&db, profile, "2020123456").await;
    let first = values(&db, profile, "einvoices", invoice, &["Buyer"])
        .await
        .remove(0);
    let second = insert_party(
        &db,
        profile,
        [
            "Nový odberateľ s.r.o.",
            "11223344",
            "2020999888",
            "",
            "Krátka 3",
            "Žilina",
            "01001",
            "SK",
            "2020999888",
        ],
    )
    .await
    .to_string();
    let edit = async |column: &str, value: &str| {
        try_type_over(&db, profile, "einvoices", invoice, &[(column, value)])
            .await
            .expect("setup: edit the invoice")
    };
    let address = r#"<cbc:EndpointID schemeID="0245">2020999888</cbc:EndpointID>"#;
    edit("Buyer", &second).await;
    let copied = check_on(&db, profile, invoice, ISSUED).await;
    assert!(
        copied.xml.contains(address),
        "setup: an address that nobody typed follows the buyer"
    );
    edit("Buyer", &first).await;
    edit("Buyer electronic address", "2020777666").await;
    edit("Buyer", &second).await;
    let check = check_on(&db, profile, invoice, ISSUED).await;
    assert!(
        check.xml.contains("Nový odberateľ s.r.o."),
        "setup: the buyer has changed"
    );
    // Dropping the typed address is as good as a finding.
    assert!(
        check.xml.contains(address) || says_more(&copied, &check),
        "PAR-3: the invoice of the new buyer goes to the typed address of the previous one"
    );
}

/// A DIČ with the SK prefix, with spaces or one digit short becomes the buyer's Peppol address.
#[sqlx::test(migrations = false)]
async fn a_malformed_dic_is_not_used_as_an_address(pool: sqlx::PgPool) {
    let (db, invoice) = complete_invoice(&pool, OFFLINE.into()).await;
    let seller = values(&db, PROFILE, "einvoices", invoice, &["Seller"])
        .await
        .remove(0);
    // The check of an invoice for a buyer with this DIČ, or nothing if the DIČ cannot be saved.
    let with_dic = async |number: &str, dic: &str| {
        let buyer = insert_party(
            &db,
            PROFILE,
            [
                "Odberateľ a.s.",
                "87654321",
                "2020999888",
                "",
                "Dlhá 2",
                "Košice",
                "04001",
                "SK",
                "",
            ],
        )
        .await;
        if try_type_over(&db, PROFILE, "einvoice_adresar", buyer, &[("DIC", dic)])
            .await
            .is_err()
        {
            return None;
        }
        let invoice = insert(
            &db,
            PROFILE,
            "einvoices",
            &[
                ("Number", number),
                ("Issue date", "2027-01-05"),
                ("Buyer reference", "PO-77"),
                ("Seller", &seller),
                ("Buyer", &buyer.to_string()),
            ],
        )
        .await;
        Some(check_on(&db, PROFILE, invoice, ISSUED).await)
    };
    let address = r#"<cbc:EndpointID schemeID="0245">2020654321</cbc:EndpointID>"#;
    let correct = with_dic("DIC-0", "2020654321")
        .await
        .expect("setup: a correct DIČ can be saved");
    assert!(
        correct.xml.contains(address),
        "setup: the DIČ gives the address"
    );
    let mut silent = Vec::new();
    for (number, dic) in [
        ("DIC-1", "SK2020654321"),
        ("DIC-2", "2020 654 321"),
        ("DIC-3", "202065432"),
    ] {
        // Refusing to save it or cleaning it up is as good as a finding.
        let Some(check) = with_dic(number, dic).await else {
            continue;
        };
        if !check.xml.contains(address) && !says_more(&correct, &check) {
            silent.push(dic);
        }
    }
    assert!(
        silent.is_empty(),
        "PAR-6: used as a Peppol address without a finding: {silent:?}"
    );
}

/// Two lines typed with the same number are sent, although the number must be unique.
#[sqlx::test(migrations = false)]
async fn two_lines_with_one_number_are_not_sent_in_silence(pool: sqlx::PgPool) {
    let (db, invoice) = complete_invoice(&pool, OFFLINE.into()).await;
    let second = child_ids(&db, "einvoice_lines", "Invoice", invoice).await[1];
    type_over(&db, "einvoice_lines", second, &[("Line ID", "3")]).await;
    let unique = check_on(&db, PROFILE, invoice, ISSUED).await;
    assert!(
        unique.xml.contains("<cbc:ID>3</cbc:ID>"),
        "setup: the line number can be changed"
    );
    let first =
        |check: &api::CheckDocumentResponse| check.xml.matches("<cbc:ID>1</cbc:ID>").count();
    assert_eq!(first(&unique), 1, "setup: only one line has number 1");
    // Refusing to save the number is as good as a finding.
    let _ = try_type_over(&db, PROFILE, "einvoice_lines", second, &[("Line ID", "1")]).await;
    let check = check_on(&db, PROFILE, invoice, ISSUED).await;
    assert!(
        first(&check) == 1 || says_more(&unique, &check),
        "FMT-3: two lines have number 1 and no finding says so"
    );
}

/// An IBAN pasted in groups of four is sent with its spaces.
#[sqlx::test(migrations = false)]
async fn an_iban_is_not_sent_with_spaces_in_silence(pool: sqlx::PgPool) {
    let (db, invoice) = complete_invoice(&pool, OFFLINE.into()).await;
    let account = child_ids(&db, "einvoice_accounts", "Invoice", invoice).await[0];
    type_over(
        &db,
        "einvoice_accounts",
        account,
        &[("Account name", "Predaj")],
    )
    .await;
    let compact = check_on(&db, PROFILE, invoice, ISSUED).await;
    for part in [
        "<cbc:Name>Predaj</cbc:Name>",
        "<cbc:ID>SK3112000000198742637541</cbc:ID>",
    ] {
        assert!(compact.xml.contains(part), "setup: {part} is not sent");
    }
    // Refusing to save the spaces is as good as a finding.
    let _ = try_type_over(
        &db,
        PROFILE,
        "einvoice_accounts",
        account,
        &[("IBAN", "SK31 1200 0000 1987 4263 7541")],
    )
    .await;
    let check = check_on(&db, PROFILE, invoice, ISSUED).await;
    assert!(
        !check.xml.contains("SK31 1200") || says_more(&compact, &check),
        "FMT-6: the IBAN is sent with spaces and no finding says so"
    );
}
