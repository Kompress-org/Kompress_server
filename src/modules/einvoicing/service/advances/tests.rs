use super::*;
use crate::modules::einvoicing::{
    service, storage,
    tests::database::{CHANNEL, EXPECTED, build_preset},
};
use crate::modules::xml::tests::database::{PROFILE, setup};

const REFERENCE: &str = "<cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>ADV-1</cbc:ID><cbc:IssueDate>2027-01-05</cbc:IssueDate></cac:InvoiceDocumentReference></cac:BillingReference>";
const LINE: &str = r#"<cac:InvoiceLine>
    <cbc:ID>3</cbc:ID>
    <cbc:InvoicedQuantity unitCode="C62">-1</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">-150.00</cbc:LineExtensionAmount>
    <cac:Item><cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23.0</cbc:Percent></cac:ClassifiedTaxCategory></cac:Item>
    <cac:Price><cbc:PriceAmount currencyID="EUR">150.00</cbc:PriceAmount></cac:Price>
</cac:InvoiceLine>"#;

fn advance() -> String {
    EXPECTED
        .replace("FA-2027-0001", "ADV-1")
        .replace(">380<", ">388<")
        .replace(
            "<cbc:DocumentCurrencyCode>",
            "<cbc:TaxPointDate>2027-01-03</cbc:TaxPointDate><cbc:DocumentCurrencyCode>",
        )
}

fn final_invoice(references: &str, lines: &str) -> String {
    EXPECTED
        .replace(
            "<cac:AccountingSupplierParty>",
            &format!("{references}<cac:AccountingSupplierParty>"),
        )
        .replace("</Invoice>", &format!("{lines}</Invoice>"))
}

fn first_advance(document: &xml::XmlElement) -> Reference<'_> {
    let seller = "0245:2020123456";
    references(Node(document), seller)
        .ok()
        .unwrap()
        .remove(&key(seller, "ADV-1"))
        .unwrap()
}

#[test]
fn incomplete_references_do_not_hide_identifiable_advances() {
    let seller = "0245:2020123456";
    let incomplete = r#"<cac:BillingReference/><cac:BillingReference>
        <cac:InvoiceDocumentReference/>
        <cac:InvoiceDocumentReference><cbc:ID> </cbc:ID></cac:InvoiceDocumentReference>
    </cac:BillingReference>"#;
    let none = xml::parse(&final_invoice(incomplete, "")).unwrap();
    assert!(references(Node(&none), seller).is_ok_and(|found| found.is_empty()));
    let mixed = format!(r#"{incomplete}{REFERENCE}<cac:BillingReference>
        <cac:InvoiceDocumentReference/>
        <cac:InvoiceDocumentReference><cbc:ID/><cbc:ID>ADV-2</cbc:ID></cac:InvoiceDocumentReference>
    </cac:BillingReference>"#);
    let document = xml::parse(&final_invoice(&mixed, LINE)).unwrap();
    let found = references(Node(&document), seller).ok().unwrap();
    assert_eq!(found.len(), 2);
    for number in ["ADV-1", "ADV-2"] {
        assert_eq!(found[&key(seller, number)].number, number);
    }
    let duplicate = xml::parse(&final_invoice(&mixed.replace("ADV-2", "ADV-1"), LINE)).unwrap();
    assert!(references(Node(&duplicate), seller).is_err());
}

#[test]
fn match_one_line_per_base_including_identical_advances_and_old_rates() {
    let original = xml::parse(&advance().replace(">23<", ">20<")).unwrap();
    let document = xml::parse(&final_invoice(REFERENCE, LINE)).unwrap();
    let reference = first_advance(&document);
    let expected = || {
        bases(Node(&original), &reference, "0245:2020654321", "EUR")
            .ok()
            .unwrap()
    };
    let old_rate = LINE.replace("23.0", "20.00");
    let check = |lines: &str, copies: usize| {
        let document = xml::parse(&final_invoice(REFERENCE, lines)).unwrap();
        let mut issues = Vec::new();
        let requested = deductions(Node(&document), "EUR", &mut issues);
        let originals = (0..copies).map(|id| (id as i64, expected())).collect();
        if let Err(error) = Usage::default().allocate(originals, requested) {
            issues.push(error);
        }
        issues
    };
    assert!(check(&old_rate, 1).is_empty());
    assert!(check(&old_rate.repeat(2), 2).is_empty());
    let partial = old_rate.replace("150.00", "60.00");
    assert!(check(&partial, 1).is_empty());
    assert!(check(&partial.repeat(2), 2).is_empty());
    assert!(!check(&format!("{partial}{old_rate}"), 2).is_empty());
    assert!(!check(&old_rate.replace("150.00", "150.01"), 1).is_empty());
    assert!(!check(&old_rate.repeat(2), 1).is_empty());
    assert!(!check(&old_rate, 2).is_empty());
    assert!(!check(LINE, 1).is_empty());
    let twice = old_rate
        .replace(">-1<", ">-2<")
        .replace(">150.00<", ">75.00<");
    assert!(!check(&twice, 1).is_empty());
    assert!(!check(&format!("{old_rate}{twice}"), 1).is_empty());
    for bad in [
        old_rate.replace(">S<", ">Z<"),
        old_rate.replace(">-150.00<", ">-149.99<"),
        old_rate.replace("EUR", "USD"),
        old_rate.replace(">150.00<", ">-150.00<"),
    ] {
        assert!(!check(&bad, 1).is_empty());
    }
    assert!(bases(Node(&original), &reference, "0245:1111111111", "EUR").is_err());
    assert!(bases(Node(&original), &reference, "0245:2020654321", "USD").is_err());
    for reference in [
        REFERENCE.replace("2027-01-05", "2027-01-04"),
        REFERENCE.replace("</cbc:IssueDate>", "</cbc:IssueDate><cbc:IssueDate>2027-01-04</cbc:IssueDate>"),
    ] {
        let document = xml::parse(&final_invoice(&reference, LINE)).unwrap();
        assert!(bases(Node(&original), &first_advance(&document), "0245:2020654321", "EUR").is_err());
    }
}

#[test]
fn repeated_reference_is_an_error_and_a_separate_prepayment_is_a_warning() {
    let invoice = final_invoice(&REFERENCE.repeat(2), LINE);
    let doc = xml::parse(&invoice).unwrap();
    assert!(references(Node(&doc), "0245:2020123456").is_err());
    let original = xml::parse(&advance()).unwrap();
    let undated = REFERENCE.replace("<cbc:IssueDate>2027-01-05</cbc:IssueDate>", "");
    let document = xml::parse(&final_invoice(&undated, LINE)).unwrap();
    let expected = bases(
        Node(&original),
        &first_advance(&document),
        "0245:2020654321",
        "EUR",
    )
    .ok()
    .unwrap();
    let amount = final_invoice(REFERENCE, LINE)
        .replace(">0.00</cbc:PrepaidAmount>", ">1.50</cbc:PrepaidAmount>");
    let mut issues = Vec::new();
    let requested = deductions(Node(&xml::parse(&amount).unwrap()), "EUR", &mut issues);
    assert!(Usage::default().allocate(vec![(1, expected)], requested).is_ok());
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0].severity, Severity::Warning);
}

async fn pending(
    pool: &sqlx::PgPool,
    schema: i64,
    channel: &Channel,
    record: i64,
    xml: &str,
) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO einvoicing_deliveries (
             schema_id, channel_id, source_table_id, source_table_ids, record_id, xml,
             idempotency_key, document_sha256, request_sha256, status, route
         ) VALUES ($1, $2, $3, ARRAY[$3], $4, $5, $6, $7, $7, 'pending', '{}') RETURNING id",
    )
    .bind(schema)
    .bind(channel.id)
    .bind(channel.table_id)
    .bind(record)
    .bind(xml)
    .bind(uuid::Uuid::new_v4())
    .bind(crate::digest::sha256_hex(xml.as_bytes()))
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn claim(
    pool: &sqlx::PgPool,
    schema: i64,
    plan: &Plan,
    submission: i64,
    sandbox: bool,
) -> bool {
    let mut tx = pool.begin().await.unwrap();
    if plan
        .reserve(&mut tx, schema, submission, sandbox)
        .await
        .unwrap()
        .is_some()
    {
        tx.rollback().await.unwrap();
        return false;
    }
    tx.commit().await.unwrap();
    true
}

async fn status(pool: &sqlx::PgPool, schema: i64, id: i64, status: DeliveryStatus) {
    sqlx::query("UPDATE einvoicing_deliveries SET status = $3 WHERE schema_id = $1 AND id = $2")
        .bind(schema)
        .bind(id)
        .bind(status.as_str())
        .execute(pool)
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
async fn concurrent_finals_retry_refusal_and_sandbox_share_one_production_deduction(
    pool: sqlx::PgPool,
) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let mut connection = db.acquire().await.unwrap();
    let schema = service::require_enabled(&mut connection, PROFILE)
        .await
        .unwrap();
    let channel = storage::load_channel(&mut connection, schema, CHANNEL)
        .await
        .unwrap();
    let mut issues = Vec::new();
    let original = advance();
    let issued = plan(
        &mut connection,
        schema,
        &channel,
        1,
        &xml::parse(&original).unwrap(),
        &mut issues,
    )
    .await
    .unwrap();
    assert!(issued.issued.is_some() && issues.is_empty());
    let receipt = pending(&pool, schema, &channel, 1, &original).await;
    assert!(claim(&pool, schema, &issued, receipt, false).await);
    let invoice = final_invoice(REFERENCE, LINE);
    let doc = xml::parse(&invoice).unwrap();
    plan(&mut connection, schema, &channel, 2, &doc, &mut issues)
        .await
        .unwrap();
    assert_eq!(issues.pop().unwrap().severity, Severity::Error);
    status(&pool, schema, receipt, DeliveryStatus::Accepted).await;
    let external = xml::parse(&final_invoice(&REFERENCE.replace("ADV-1", "EXTERNAL"), "")).unwrap();
    let ordinary = plan(&mut connection, schema, &channel, 2, &external, &mut issues)
        .await
        .unwrap();
    assert!(ordinary.deductions.is_empty() && issues.is_empty());
    let final_plan = plan(&mut connection, schema, &channel, 2, &doc, &mut issues)
        .await
        .unwrap();
    assert_eq!(final_plan.deductions.len(), 1);
    assert_eq!(final_plan.deductions[0].advance, receipt);
    assert!(issues.is_empty());
    drop(connection);
    let duplicate = pending(&pool, schema, &channel, 5, &original).await;
    assert!(!claim(&pool, schema, &issued, duplicate, false).await);
    let test = pending(&pool, schema, &channel, 4, &invoice).await;
    assert!(claim(&pool, schema, &final_plan, test, true).await);
    let first = pending(&pool, schema, &channel, 2, &invoice).await;
    let second = pending(&pool, schema, &channel, 3, &invoice).await;
    let (a, b) = tokio::join!(
        claim(&pool, schema, &final_plan, first, false),
        claim(&pool, schema, &final_plan, second, false),
    );
    assert_ne!(a, b);
    let (winner, other, record) = if a {
        (first, second, 2)
    } else {
        (second, first, 3)
    };
    status(&pool, schema, winner, DeliveryStatus::Failed).await;
    assert!(!claim(&pool, schema, &final_plan, other, false).await);
    let mut connection = db.acquire().await.unwrap();
    plan(&mut connection, schema, &channel, record, &doc, &mut issues)
        .await
        .unwrap();
    assert!(issues.is_empty());
    plan(&mut connection, schema, &channel, 9, &doc, &mut issues)
        .await
        .unwrap();
    assert_eq!(issues.pop().unwrap().severity, Severity::Error);
    drop(connection);
    sqlx::query("UPDATE einvoicing_deliveries SET retried = TRUE WHERE schema_id = $1 AND id = $2")
        .bind(schema)
        .bind(winner)
        .execute(&pool)
        .await
        .unwrap();
    let retry = pending(&pool, schema, &channel, record, &invoice).await;
    assert!(claim(&pool, schema, &final_plan, retry, false).await);
    assert!(!claim(&pool, schema, &final_plan, other, false).await);
    status(&pool, schema, retry, DeliveryStatus::Rejected).await;
    assert!(claim(&pool, schema, &final_plan, other, false).await);
    status(&pool, schema, other, DeliveryStatus::Accepted).await;
    assert!(!claim(&pool, schema, &final_plan, retry, false).await);
}

fn portion(number: &str, amount: &str) -> String {
    final_invoice(REFERENCE, &LINE.replace("150.00", amount)).replace("FA-2027-0001", number)
}

async fn prepare(
    pool: &sqlx::PgPool,
    schema: i64,
    channel: &Channel,
    record: i64,
    document: &str,
) -> Result<Plan, Vec<Issue>> {
    let mut issues = Vec::new();
    let mut connection = pool.acquire().await.unwrap();
    let plan = plan(
        &mut connection, schema, channel, record, &xml::parse(document).unwrap(), &mut issues,
    ).await.unwrap();
    if issues.iter().any(|issue| issue.severity == Severity::Error) {
        return Err(issues);
    }
    Ok(plan)
}

async fn submit(
    pool: &sqlx::PgPool,
    schema: i64,
    channel: &Channel,
    record: i64,
    document: &str,
    result: DeliveryStatus,
) -> i64 {
    let plan = prepare(pool, schema, channel, record, document).await.ok().unwrap();
    let id = pending(pool, schema, channel, record, document).await;
    assert!(claim(pool, schema, &plan, id, false).await);
    status(pool, schema, id, result).await;
    id
}

async fn with_advance(pool: &sqlx::PgPool) -> (i64, Channel) {
    let (db, _) = setup(pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    let mut connection = db.acquire().await.unwrap();
    let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
    let channel = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
    drop(connection);
    submit(pool, schema, &channel, 1, &advance(), DeliveryStatus::Accepted).await;
    (schema, channel)
}

#[sqlx::test(migrations = false)]
async fn partial_finals_reserve_only_their_own_net_amount(pool: sqlx::PgPool) {
    let (schema, channel) = with_advance(&pool).await;
    let over = portion("F3", "90.01");
    let stale = prepare(&pool, schema, &channel, 3, &over).await.ok().unwrap();
    let first = portion("F1", "60.00");
    let id = submit(&pool, schema, &channel, 2, &first, DeliveryStatus::Submitted).await;
    assert!(prepare(&pool, schema, &channel, 3, &over).await.is_err());
    let other = pending(&pool, schema, &channel, 3, &over).await;
    assert!(!claim(&pool, schema, &stale, other, false).await);
    status(&pool, schema, id, DeliveryStatus::Accepted).await;
    let rest = portion("F2", "90.00");
    submit(&pool, schema, &channel, 4, &rest, DeliveryStatus::Accepted).await;
    assert!(prepare(&pool, schema, &channel, 5, &portion("F4", "0.01")).await.is_err());
}
