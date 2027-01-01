//! Create everything missing: what is certain, all at once and only once.

use super::*;

fn tables(created: &[api::ChecklistLink]) -> Vec<&str> {
    created.iter().map(|link| link.table_name.as_str()).collect()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn everything_certain_is_created_and_the_rest_stays_open_with_a_reason(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    // An hour of work, a line with a minus and a chair.
    let work = FULL_INVOICE.replace(
        "unitCode=\"C62\">1</cbc:InvoicedQuantity>",
        "unitCode=\"HUR\">1</cbc:InvoicedQuantity>",
    );
    let (start, end) = work.split_once("</Invoice>").unwrap();
    let back = "<cac:InvoiceLine><cbc:ID>3</cbc:ID><cbc:InvoicedQuantity unitCode=\"H87\">-1</cbc:InvoicedQuantity>
        <cbc:LineExtensionAmount currencyID=\"EUR\">-5.00</cbc:LineExtensionAmount><cac:Item><cbc:Name>Returned</cbc:Name></cac:Item>
        <cac:Price><cbc:PriceAmount currencyID=\"EUR\">5.00</cbc:PriceAmount></cac:Price></cac:InvoiceLine></Invoice>";
    let id = case.receive("1", &format!("{start}{back}{end}")).await;

    let checklist = case.read(id).await;
    assert!(checklist.can_create_missing);
    assert_eq!(progress(&checklist), (0, 6));
    let lines = of(&checklist, Kind::Line);
    assert!(lines[0].not_certain.is_empty());
    assert!(lines[1].not_certain.contains("counted in time"));
    assert!(lines[2].not_certain.contains("minus"));
    // A person who takes the hour anyway gets everything that is known.
    let target = lines[1]
        .targets
        .iter()
        .find(|target| target.table_name == "Goods")
        .unwrap();
    let mut values = target
        .values
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect::<Vec<_>>();
    values.sort_unstable();
    assert_eq!(
        values,
        [
            ("Count", "1"),
            ("Line", text(lines[1].row).as_str()),
            ("Name", "Delivery note")
        ]
    );
    // No connection fills this table, so only the link is certain.
    let other = lines[1]
        .targets
        .iter()
        .find(|target| target.table_name == "Issues")
        .unwrap();
    assert_eq!(other.values.keys().collect::<Vec<_>>(), ["Line"]);
    let amounts = &of(&checklist, Kind::Document)[0].targets[0].values;
    assert_eq!(
        (amounts["Number"].as_str(), amounts["Total"].as_str()),
        ("INV-7", "131.00")
    );

    let created = case.create(case.anna, id).await.unwrap();
    assert_eq!(
        tables(&created.created),
        ["Bills", "Rates", "Rates", "Goods"]
    );
    assert_eq!(
        (
            created.created[0].profile_name.as_str(),
            created.created[0].display.as_str()
        ),
        (YEAR, "INV-7")
    );
    let checklist = created.checklist.unwrap();
    assert_eq!(progress(&checklist), (4, 6));
    assert!(
        checklist
            .items
            .iter()
            .all(|item| item.differences.is_empty())
    );

    // Once more creates nothing, and neither does a document without a connection.
    let again = case.create(case.anna, id).await.unwrap();
    assert!(again.created.is_empty());
    assert_eq!(progress(&again.checklist.unwrap()), (4, 6));
    let credit = case.receive("2", FULL_CREDIT_NOTE).await;
    assert_eq!(
        key(&case.create(case.anna, credit).await.unwrap_err()),
        "server-checklist-connection"
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn what_is_linked_or_not_needed_is_never_created_again(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    let checklist = case.read(id).await;
    let lines = of(&checklist, Kind::Line);
    // By hand in another table than the connection fills, and one left aside.
    case.insert(
        YEAR,
        "Issues",
        &[("Name", "by hand"), ("Line", &text(lines[0].row))],
    )
    .await;
    case.mark(case.anna, id, lines[1], false).await.unwrap();
    let created = case.create(case.anna, id).await.unwrap();
    assert_eq!(tables(&created.created), ["Bills", "Rates", "Rates"]);
    let checklist = created.checklist.unwrap();
    assert_eq!(progress(&checklist), (5, 5));
    // Nothing is missing any more, so there is nothing to create either.
    assert!(!checklist.can_create_missing);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn two_clicks_at_once_write_everything_once(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    // Also a superadmin, who may add records but not change them.
    let (first, second, third) = tokio::join!(
        case.create(case.anna, id),
        case.create(case.root, id),
        case.create(case.anna, id)
    );
    let results = [first.unwrap(), second.unwrap(), third.unwrap()];
    let written = results
        .iter()
        .map(|result| result.created.len())
        .collect::<Vec<_>>();
    assert_eq!(written.iter().sum::<usize>(), 5, "{written:?}");
    assert_eq!(written.iter().filter(|created| **created > 0).count(), 1);
    assert_eq!(
        (
            case.count("Bills").await,
            case.count("Rates").await,
            case.count("Goods").await
        ),
        (1, 2, 2)
    );
    assert_eq!(progress(&case.read(id).await), (5, 5));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_table_the_person_may_not_write_to_stays_open(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    let goods = rbac::table_object(YEAR, "Goods");
    let rights = ["read", "insert", "import"].map(|action| ("data:*", action));
    role(&case.db, "checklist_bookkeeper", &rights).await;
    role(
        &case.db,
        "checklist_bookkeeper",
        &[(&goods, rbac::action::DENY_INSERT)],
    )
    .await;
    let bookkeeper = user(&case.db, "eva", "checklist_bookkeeper").await;
    let checklist = case.read_as(bookkeeper, id).await.unwrap();
    assert!(
        of(&checklist, Kind::Line)
            .iter()
            .all(|line| line.not_certain.contains("Goods"))
    );
    let created = case.create(bookkeeper, id).await.unwrap();
    assert_eq!(tables(&created.created), ["Bills", "Rates", "Rates"]);
    assert_eq!(progress(&created.checklist.unwrap()), (3, 5));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_same_invoice_received_twice_is_left_to_the_person(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let first = case.receive("1", FULL_INVOICE).await;
    let second = case.receive("2", FULL_INVOICE).await;
    for id in [first, second] {
        let checklist = case.read(id).await;
        // Every item names the other document.
        assert!(checklist.items.iter().all(|item| {
            item.not_certain.contains("Another document") && item.not_certain.contains("INV-7")
        }));
        let created = case.create(case.anna, id).await.unwrap();
        assert!(created.created.is_empty());
    }
    // By hand everything stays possible.
    let checklist = case.read(second).await;
    let row = text(of(&checklist, Kind::Document)[0].row);
    case.insert(YEAR, "Bills", &[("Number", "INV-7"), ("Document", &row)])
        .await;
    case.mark(case.anna, second, of(&checklist, Kind::Line)[0], false)
        .await
        .unwrap();
    assert_eq!(progress(&case.read(second).await), (2, 5));

    // The other one was a mistake and is deleted, so this one is certain again.
    case.delete_document(first).await;
    let created = case.create(case.anna, second).await.unwrap();
    assert_eq!(tables(&created.created), ["Rates", "Rates", "Goods"]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_box_stays_open_when_nobody_told_what_is_in_it(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case
        .receive(
            "1",
            &FULL_INVOICE.replace("unitCode=\"H87\">2<", "unitCode=\"XBX\">2<"),
        )
        .await;
    let checklist = case.read(id).await;
    let lines = of(&checklist, Kind::Line);
    assert_eq!(lines[0].unit, "XBX");
    assert!(lines[0].not_certain.contains("nobody has told Pieces"));
    let goods = lines[0]
        .targets
        .iter()
        .find(|target| target.table_name == "Goods")
        .unwrap();
    assert!(goods.values.contains_key("Name") && !goods.values.contains_key("Count"));
    assert!(lines[1].not_certain.is_empty());
    let created = case.create(case.anna, id).await.unwrap();
    assert_eq!(
        tables(&created.created),
        ["Bills", "Rates", "Rates", "Goods"]
    );

    // Whoever entered 24 pieces for the two boxes reads no warning about it.
    let row = text(lines[0].row);
    case.insert(
        YEAR,
        "Goods",
        &[("Name", "Chair"), ("Count", "24"), ("Line", &row)],
    )
    .await;
    let checklist = case.read(id).await;
    assert_eq!(progress(&checklist), (5, 5));
    assert!(of(&checklist, Kind::Line)[0].differences.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_failing_connection_takes_only_the_shortcut_away(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    let checklist = case.read(id).await;
    assert!(checklist.can_create_missing);
    let row = text(of(&checklist, Kind::Document)[0].row);
    case.insert(
        YEAR,
        "Bills",
        &[("Number", "INV-7"), ("Total", "1.00"), ("Document", &row)],
    )
    .await;
    // Nothing can read it any more.
    sqlx::query("UPDATE table_connections SET definition = '{\"groups\": 5}'")
        .execute(&pool)
        .await
        .unwrap();
    let checklist = case.read(id).await;
    assert!(!checklist.can_create_missing);
    assert_eq!(progress(&checklist), (1, 5));
    assert_eq!(checklist.items[0].links[0].display, "INV-7");
    assert!(
        checklist
            .items
            .iter()
            .all(|item| item.differences.is_empty())
    );
    let line = of(&checklist, Kind::Line)[0].clone();
    assert_eq!(
        progress(&case.mark(case.anna, id, &line, false).await.unwrap()),
        (2, 5)
    );
    let decided = case
        .decide(case.decision(id, Approval::Approved))
        .await
        .unwrap();
    assert!(summary(&decided).decision.is_some());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_rejected_double_does_not_hold_up_the_right_one(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let wrong = case.receive("1", FULL_INVOICE).await;
    let right = case.receive("2", FULL_INVOICE).await;
    assert!(
        case.create(case.anna, right)
            .await
            .unwrap()
            .created
            .is_empty()
    );
    // Somebody took the wrong one into the tables before.
    let checklist = case.read(wrong).await;
    let row = |kind| text(of(&checklist, kind)[0].row);
    let (document, line) = (row(Kind::Document), row(Kind::Line));
    let cells = [("Number", "INV-7"), ("Document", document.as_str())];
    let bill = case.insert(YEAR, "Bills", &cells).await;
    let cells = [("Name", "Chair"), ("Line", line.as_str())];
    let goods = case.insert(YEAR, "Goods", &cells).await;
    case.decide(case.decision(wrong, Approval::Rejected))
        .await
        .unwrap();
    // Rejecting deletes neither of them, so the right one would be there twice.
    for (table, record, name) in [("Bills", bill, "INV-7 in Bills"), ("Goods", goods, "Chair in Goods")] {
        let checklist = case.read(right).await;
        assert!(checklist.items.iter().all(|item| {
            item.not_certain.contains("was rejected") && item.not_certain.contains(name)
        }));
        let created = case.create(case.anna, right).await.unwrap();
        assert!(created.created.is_empty());
        case.delete(table, record).await;
    }
    let checklist = case.read(right).await;
    assert!(
        checklist
            .items
            .iter()
            .all(|item| item.not_certain.is_empty())
    );
    let created = case.create(case.anna, right).await.unwrap();
    assert_eq!(
        tables(&created.created),
        ["Bills", "Rates", "Rates", "Goods", "Goods"]
    );
    // The rejected one still waits for a person, because the other one is right.
    assert!(
        case.create(case.anna, wrong)
            .await
            .unwrap()
            .created
            .is_empty()
    );
}

/// Bills and deliveries of a supplier, each with a link to the supplier.
async fn with_partners(case: &Case) {
    case.table(YEAR, "Partners", &[("Tax", "text")]).await;
    let bills = [
        ("Number", "text"),
        ("Partner", "link(Partners)"),
        ("Total", "money"),
        ("Day", "date"),
        ("Document", "link(received_invoices)"),
    ];
    case.table(YEAR, "Papers", &bills).await;
    case.table(
        YEAR,
        "Stock",
        &[
            ("Count", "numeric"),
            ("Partner", "link(Partners)"),
            ("Line", "link(received_lines)"),
        ],
    )
    .await;
    let table = |name: &str| json!({"name": name, "global": true});
    let read =
        |from: &str, name: &str| json!({"kind": {"Source": {"table": table(from), "name": name}}});
    let partner = json!({"kind": {"Row": "partner"}});
    let tax = json!({"column": {"name": "Tax"}, "value": read("received_invoices", "Seller electronic address")});
    let definition = json!({
        "profile_name": YEAR, "name": "papers", "source": table("received_invoices"),
        "groups": [
            {
                "key": "partner", "main": "partner",
                "targets": [{
                    "key": "partner", "table": {"name": "Partners"}, "can_create": true, "find": [{"pairs": [tax]}], "pairs": [tax]
                }]
            },
            {
                "key": "document", "main": "paper", "link_back": {"name": "Document"},
                "targets": [{
                    "key": "paper", "table": {"name": "Papers"}, "can_create": true,
                    "pairs": [
                        {"column": {"name": "Number"}, "value": read("received_invoices", "Number")},
                        {"column": {"name": "Partner"}, "value": partner},
                        {"column": {"name": "Total"}, "value": read("received_invoices", "Payable amount")},
                        {"column": {"name": "Day"}, "value": read("received_invoices", "Issue date")}
                    ]
                }]
            },
            {
                "key": "goods", "main": "delivery", "link_back": {"name": "Line"},
                "each": {"table": table("received_lines"), "name": "Invoice"},
                "targets": [{
                    "key": "delivery", "table": {"name": "Stock"}, "can_create": true,
                    "pairs": [
                        {"column": {"name": "Partner"}, "value": partner},
                        {"column": {"name": "Count"}, "value": read("received_lines", "Quantity")}
                    ]
                }]
            }
        ]
    });
    case.put(serde_json::from_value(definition).unwrap()).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_record_without_a_link_waits_only_when_it_could_be_the_same(pool: PgPool) {
    let case = Case::new(&pool).await;
    with_partners(&case).await;
    let partner = text(
        case.insert(YEAR, "Partners", &[("Tax", "2020123456")])
            .await,
    );
    let id = case.receive("1", FULL_INVOICE).await;
    let same = "Papers has no link and may be the same";
    for (cells, waits) in [
        // Another number is another bill, whatever it costs.
        (vec![("Number", "INV-6"), ("Total", "131.00")], None),
        // The same number is the same bill, however somebody wrote it.
        (
            vec![("Number", "inv 7"), ("Total", "99.00")],
            Some("inv 7 in Papers has no link"),
        ),
        // Without a number the amount and the date decide.
        (vec![("Total", "131.00")], Some(same)),
        (vec![("Total", "131.00"), ("Day", "2027-01-10")], Some(same)),
        (vec![("Total", "99.00")], None),
        (vec![("Total", "131.00"), ("Day", "2026-06-01")], None),
    ] {
        let cells = cells
            .into_iter()
            .chain([("Partner", partner.as_str())])
            .collect::<Vec<_>>();
        let old = case.insert(YEAR, "Papers", &cells).await;
        let checklist = case.read(id).await;
        let reason = &of(&checklist, Kind::Document)[0].not_certain;
        match waits {
            Some(waits) => assert!(reason.contains(waits), "{cells:?}: {reason}"),
            None => assert!(reason.is_empty(), "{cells:?}: {reason}"),
        }
        // What is not in question does not wait with it.
        assert!(
            of(&checklist, Kind::Line)
                .iter()
                .all(|line| line.not_certain.is_empty())
        );
        case.delete("Papers", old).await;
    }

    // Goods have no number of their own, so the count decides.
    case.insert(
        YEAR,
        "Papers",
        &[("Number", "INV-6"), ("Partner", &partner)],
    )
    .await;
    for count in ["10", "2"] {
        case.insert(YEAR, "Stock", &[("Count", count), ("Partner", &partner)])
            .await;
    }
    let checklist = case.read(id).await;
    let lines = of(&checklist, Kind::Line);
    assert!(lines[0].not_certain.contains("2 in Stock has no link"));
    assert!(lines[1].not_certain.is_empty());
    let created = case.create(case.anna, id).await.unwrap();
    assert_eq!(tables(&created.created), ["Papers", "Stock"]);
}

/// VAT rows and deliveries that hang on their bill. The bill of the document is
/// linked already, everything else is still open.
async fn with_a_linked_bill(case: &Case) -> (i64, String) {
    let bill = [("Number", "text"), ("Document", "link(received_invoices)")];
    case.table(YEAR, "Bills", &bill).await;
    let taxes = [
        ("Rate", "numeric"),
        ("Base", "money"),
        ("Tax", "money"),
        ("Bill", "link(Bills)"),
        ("Row", "link(received_vat)"),
    ];
    case.table(YEAR, "Taxes", &taxes).await;
    let stock = [
        ("Count", "numeric"),
        ("Bill", "link(Bills)"),
        ("Line", "link(received_lines)"),
    ];
    case.table(YEAR, "Stock", &stock).await;
    let table = |name: &str| json!({"name": name, "global": true});
    let pair = |column: &str, from: &str, name: &str| {
        json!({"column": {"name": column}, "value": {"kind": {"Source": {"table": table(from), "name": name}}}})
    };
    let bill = json!({"column": {"name": "Bill"}, "value": {"kind": {"Row": "bill"}}});
    let definition = json!({
        "profile_name": YEAR, "name": "bills", "source": table("received_invoices"),
        "groups": [
            {
                "key": "document", "main": "bill", "link_back": {"name": "Document"},
                "targets": [{
                    "key": "bill", "table": {"name": "Bills"}, "can_create": true,
                    "pairs": [pair("Number", "received_invoices", "Number")]
                }]
            },
            {
                "key": "taxes", "main": "tax", "link_back": {"name": "Row"},
                "each": {"table": table("received_vat"), "name": "VAT total"},
                "through": [{"table": table("received_vat_totals"), "name": "Invoice"}],
                "targets": [{
                    "key": "tax", "table": {"name": "Taxes"}, "can_create": true,
                    "pairs": [
                        bill,
                        pair("Rate", "received_vat", "VAT rate"),
                        pair("Base", "received_vat", "Taxable amount"),
                        pair("Tax", "received_vat", "Tax amount")
                    ]
                }]
            },
            {
                "key": "goods", "main": "delivery", "link_back": {"name": "Line"},
                "each": {"table": table("received_lines"), "name": "Invoice"},
                "targets": [{
                    "key": "delivery", "table": {"name": "Stock"}, "can_create": true,
                    "pairs": [bill, pair("Count", "received_lines", "Quantity")]
                }]
            }
        ]
    });
    case.put(serde_json::from_value(definition).unwrap()).await;
    let amount = |tag: &str, amount: &str| format!("<cbc:{tag} currencyID=\"EUR\">{amount}</cbc:{tag}>");
    let xml = FULL_INVOICE
        .replace(&amount("TaxableAmount", "110.00"), &amount("TaxableAmount", "151.48"))
        .replace(&amount("TaxAmount", "25.30"), &amount("TaxAmount", "34.84"));
    let id = case.receive("1", &xml).await;
    let document = text(case.read(id).await.document.unwrap().record_id.unwrap());
    let cells = [("Number", "INV-7"), ("Document", document.as_str())];
    let bill = case.insert(YEAR, "Bills", &cells).await;
    (id, text(bill))
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn another_amount_on_the_linked_bill_is_still_the_same_tax(pool: PgPool) {
    let case = Case::new(&pool).await;
    let (id, bill) = with_a_linked_bill(&case).await;
    // Entered by hand and rounded another way. Only the bill got its link.
    let tax = [("Rate", "23"), ("Base", "151.50"), ("Tax", "34.85"), ("Bill", bill.as_str())];
    case.insert(YEAR, "Taxes", &tax).await;
    case.insert(YEAR, "Stock", &[("Count", "5"), ("Bill", &bill)])
        .await;
    let checklist = case.read(id).await;
    let taxes = of(&checklist, Kind::Vat);
    assert_eq!(taxes.len(), 2);
    assert!(
        taxes[0]
            .not_certain
            .contains("23 in Taxes has no link and may be the same")
    );
    // The other rate of the document is nowhere yet.
    assert!(taxes[1].not_certain.is_empty());
    for line in of(&checklist, Kind::Line) {
        assert!(line.not_certain.contains("5 in Stock has no link"));
    }
    let created = case.create(case.anna, id).await.unwrap();
    assert_eq!(tables(&created.created), ["Taxes"]);
    assert_eq!(case.numbers("Taxes", "Tax").await, ["34.85", "0"]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn another_rate_on_the_linked_bill_is_another_tax(pool: PgPool) {
    let case = Case::new(&pool).await;
    let (id, bill) = with_a_linked_bill(&case).await;
    // The very same amounts, but the rate says that it is something else.
    let tax = [("Rate", "19"), ("Base", "151.48"), ("Tax", "34.84"), ("Bill", bill.as_str())];
    case.insert(YEAR, "Taxes", &tax).await;
    let checklist = case.read(id).await;
    assert!(
        of(&checklist, Kind::Vat)
            .iter()
            .all(|tax| tax.not_certain.is_empty())
    );
    let created = case.create(case.anna, id).await.unwrap();
    assert_eq!(
        tables(&created.created),
        ["Taxes", "Taxes", "Stock", "Stock"]
    );
    assert_eq!(case.numbers("Taxes", "Rate").await, ["19", "23", "0"]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_review_suggests_no_pieces_for_a_box_and_remembers_only_a_typed_number(pool: PgPool) {
    use crate::modules::connect_tables::ReviewService;
    use connected::connect_tables_review_server::ConnectTablesReview;
    let case = Case::new(&pool).await;
    case.table(YEAR, "Items", &[("Label", "text")]).await;
    case.table(
        YEAR,
        "Stock",
        &[
            ("Count", "numeric"),
            ("Item", "link(Items)"),
            ("Line", "link(received_lines)"),
        ],
    )
    .await;
    let lines = json!({"name": "received_lines", "global": true});
    let read = |name: &str| json!({"kind": {"Source": {"table": lines, "name": name}}});
    let pieces = json!({"kind": {"Ask": {"key": "pieces", "label": "Pieces", "initial": {"kind": {"Fixed": {"kind": {"Decimal": "1"}}}}}}});
    let definition = json!({
        "profile_name": YEAR, "name": "goods", "source": {"name": "received_invoices", "global": true},
        "groups": [{
            "key": "goods", "main": "delivery", "link_back": {"name": "Line"}, "each": {"table": lines, "name": "Invoice"},
            "targets": [
                {
                    "key": "item", "table": {"name": "Items"}, "can_create": true,
                    "pairs": [{"column": {"name": "Label"}, "value": read("Item")}],
                    "remember": {
                        "table": {"name": "Choices"}, "row": {"name": "Item"},
                        "keys": [{"column": {"name": "Name"}, "value": read("Item")}],
                        "inputs": [{"ask": "pieces", "column": {"name": "Pieces"}}]
                    }
                },
                {
                    "key": "delivery", "table": {"name": "Stock"}, "can_create": true,
                    "pairs": [
                        {"column": {"name": "Item"}, "value": {"kind": {"Row": "item"}}},
                        {"column": {"name": "Count"}, "value": {"kind": {"Multiply": {
                            "left": read("Quantity"),
                            "right": pieces
                        }}}}
                    ]
                }
            ]
        }]
    });
    case.put(serde_json::from_value(definition).unwrap()).await;
    let id = case
        .receive(
            "1",
            &FULL_INVOICE.replace("unitCode=\"H87\">2<", "unitCode=\"XBX\">2<"),
        )
        .await;
    let checklist = case.read(id).await;
    let review = ReviewService {
        db: case.db.clone(),
        indexer: case.server.indexer_tx.clone(),
    };
    let answers = of(&checklist, Kind::Line)
        .into_iter()
        .map(|line| connected::Answer {
            group: "goods".into(),
            source_row: line.row,
            create: vec!["item".into()],
            ..Default::default()
        });
    let mut input = connected::ReviewRequest {
        profile_name: YEAR.into(),
        connection: "goods".into(),
        source: checklist.document.as_ref().unwrap().record_id.unwrap(),
        answers: answers.collect(),
        ..Default::default()
    };
    let preview = async |input: &connected::ReviewRequest| {
        review
            .preview_review(request(case.anna, input.clone()))
            .await
            .unwrap()
            .into_inner()
    };
    let allow = async |input: &connected::ReviewRequest, shown: &connected::Review| {
        let allowed = connected::AllowRequest {
            review: Some(input.clone()),
            digest: shown.digest.clone(),
        };
        review.allow_review(request(case.anna, allowed)).await
    };
    let one = crate::catalog::shared::cell::Cell::Decimal(rust_decimal::Decimal::ONE).to_proto();
    // The box waits for a number. A single piece needs none.
    let shown = preview(&input).await;
    let questions = shown
        .rows
        .iter()
        .map(|row| &row.questions[0])
        .collect::<Vec<_>>();
    assert!(questions[0].missing && questions[0].value != Some(one.clone()));
    assert!(!questions[1].missing && questions[1].value == Some(one));
    assert!(!shown.complete);
    assert!(allow(&input, &shown).await.is_err());

    let dozen = crate::catalog::shared::cell::Cell::Decimal(12.into()).to_proto();
    input.answers[0].inputs = [("pieces".into(), dozen)].into();
    let shown = preview(&input).await;
    assert!(shown.complete);
    allow(&input, &shown).await.unwrap();
    assert_eq!(case.numbers("Stock", "Count").await, ["24", "1"]);
    // The next box is known, and nobody chose one piece for the other goods.
    assert_eq!(case.numbers("Choices", "Pieces").await, ["12", ""]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_rejected_document_creates_nothing_until_it_is_approved(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    case.decide(case.decision(id, Approval::Rejected))
        .await
        .unwrap();
    // Somebody still has the page open and clicks.
    let created = case.create(case.anna, id).await.unwrap();
    assert!(created.created.is_empty());
    let checklist = created.checklist.unwrap();
    assert_eq!(progress(&checklist), (0, 5));
    assert!(
        checklist
            .items
            .iter()
            .all(|item| item.not_certain.contains("is rejected"))
    );
    // By hand everything stays possible.
    let row = text(of(&checklist, Kind::Document)[0].row);
    let bill = [("Number", "INV-7"), ("Document", row.as_str())];
    case.insert(YEAR, "Bills", &bill).await;
    assert_eq!(progress(&case.read(id).await), (1, 5));

    case.decide(case.decision(id, Approval::Approved))
        .await
        .unwrap();
    let created = case.create(case.anna, id).await.unwrap();
    assert_eq!(
        tables(&created.created),
        ["Rates", "Rates", "Goods", "Goods"]
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn amounts_that_contradict_each_other_wait_for_the_person(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    // 135.30 with an advance of 5.00 and 0.70 for rounding leaves 131.00.
    let wrong = FULL_INVOICE.replace(
        ">131.00</cbc:PayableAmount>",
        ">999.99</cbc:PayableAmount>",
    );
    let id = case.receive("1", &wrong).await;
    let checklist = case.read(id).await;
    assert_eq!(progress(&checklist), (0, 5));
    for item in &checklist.items {
        for amount in ["135.30 EUR", "999.99 EUR"] {
            assert!(item.not_certain.contains(amount), "{}", item.not_certain);
        }
    }
    let created = case.create(case.anna, id).await.unwrap();
    assert!(created.created.is_empty());

    // The person says which amount is right, and the rest follows.
    let row = text(of(&checklist, Kind::Document)[0].row);
    let bill = [("Total", "131.00"), ("Document", row.as_str())];
    case.insert(YEAR, "Bills", &bill).await;
    let created = case.create(case.anna, id).await.unwrap();
    assert_eq!(
        tables(&created.created),
        ["Rates", "Rates", "Goods", "Goods"]
    );

    // With the right amount nothing waits.
    let right = case
        .receive("2", &FULL_INVOICE.replace("INV-7", "INV-8"))
        .await;
    let created = case.create(case.anna, right).await.unwrap();
    assert_eq!(
        tables(&created.created),
        ["Bills", "Rates", "Rates", "Goods", "Goods"]
    );
}

const ACCOUNT: &str = "SK3112000000198742637541";

/// Suppliers with their account, and bills that name it too.
async fn with_accounts(case: &Case) {
    let table = |name: &str| json!({"name": name, "global": true});
    let pair = |column: &str, name: &str| {
        json!({"column": {"name": column}, "value": {"kind": {"Source": {"table": table("received_invoices"), "name": name}}}})
    };
    let account = |column: &str| {
        json!({"column": {"name": column}, "value": {"kind": {"Child": {
            "via": {"table": table("received_accounts"), "name": "Invoice"}, "column": {"name": "IBAN"}
        }}}})
    };
    let tax = pair("Tax", "Seller electronic address");
    let partner = json!({"column": {"name": "Partner"}, "value": {"kind": {"Row": "partner"}}});
    let definition = json!({
        "profile_name": YEAR, "name": "accounts", "source": table("received_invoices"),
        "groups": [{
            "key": "document", "main": "paper", "link_back": {"name": "Document"},
            "targets": [
                {
                    "key": "partner", "table": {"name": "Partners"}, "can_create": true,
                    "find": [{"pairs": [tax]}], "pairs": [tax, account("Account")]
                },
                {
                    "key": "paper", "table": {"name": "Papers"}, "can_create": true,
                    "pairs": [pair("Number", "Number"), partner, account("Pay to")]
                }
            ]
        }]
    });
    case.put(serde_json::from_value(definition).unwrap()).await;
}

async fn account_tables(case: &Case) {
    case.table(YEAR, "Partners", &[("Tax", "text"), ("Account", "text")])
        .await;
    let papers = [
        ("Number", "text"),
        ("Partner", "link(Partners)"),
        ("Pay to", "text"),
        ("Document", "link(received_invoices)"),
    ];
    case.table(YEAR, "Papers", &papers).await;
}

/// iPoštár says that the account of this document is not the one from before.
async fn warned(case: &Case, id: i64) {
    let warnings = json!({"invoiceWarnings": [{"code": "iban_changed", "message": "Another account"}]});
    sqlx::query("UPDATE e_inbox SET metadata = metadata || $2 WHERE id = $1")
        .bind(id)
        .bind(warnings)
        .execute(case.db.pool())
        .await
        .unwrap();
}

/// A person approves the document and confirms its account.
async fn confirmed(case: &Case, id: i64) {
    let input = api::DecideReceivedInvoiceRequest {
        verified_ibans: vec!["sk31 1200 0000 1987 4263 7541".into()],
        ..case.decision(id, Approval::Approved)
    };
    case.decide(input).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_account_nobody_confirmed_is_left_out_of_every_new_record(pool: PgPool) {
    let case = Case::new(&pool).await;
    account_tables(&case).await;
    with_accounts(&case).await;
    let first = case.receive("1", FULL_INVOICE).await;
    let second = case
        .receive("2", &FULL_INVOICE.replace("INV-7", "INV-8"))
        .await;
    sqlx::query("UPDATE e_inbox SET metadata = metadata || $1")
        .bind(json!({"senderParticipantId": "0245:2020123456"}))
        .execute(&pool)
        .await
        .unwrap();
    // It warns only about the first invoice with the new account.
    warned(&case, first).await;
    for id in [first, second] {
        let checklist = case.read(id).await;
        let item = of(&checklist, Kind::Document)[0];
        for table in ["Partners", "Papers"] {
            let left = format!("{ACCOUNT} is not written to {table}");
            assert!(item.not_certain.contains(&left), "{}", item.not_certain);
        }
        // The page of a new record does not fill it in either.
        assert_eq!(item.targets[0].values["Number"], ["INV-7", "INV-8"][usize::from(id == second)]);
        assert!(!item.targets[0].values.contains_key("Pay to"));
    }
    let created = case.create(case.anna, second).await.unwrap().created;
    assert_eq!(tables(&created), ["Partners", "Papers"]);
    assert_eq!(case.texts("Partners", "Tax").await, ["2020123456"]);
    assert_eq!(case.texts("Partners", "Account").await, [""]);
    assert_eq!(case.texts("Papers", "Pay to").await, [""]);
    case.delete("Papers", created[1].record).await;
    case.delete("Partners", created[0].record).await;

    // Confirmed with one invoice, it counts for all of the supplier.
    confirmed(&case, first).await;
    let checklist = case.read(second).await;
    let item = of(&checklist, Kind::Document)[0];
    assert!(item.not_certain.is_empty(), "{}", item.not_certain);
    assert_eq!(item.targets[0].values["Pay to"], ACCOUNT);
    let created = case.create(case.anna, second).await.unwrap().created;
    assert_eq!(tables(&created), ["Partners", "Papers"]);
    assert_eq!(case.texts("Partners", "Account").await, [ACCOUNT]);
    assert_eq!(case.texts("Papers", "Pay to").await, [ACCOUNT]);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_record_that_needs_an_unconfirmed_account_waits(pool: PgPool) {
    let case = Case::new(&pool).await;
    account_tables(&case).await;
    case.require("Partners", "Account").await;
    with_accounts(&case).await;
    let id = case.receive("1", FULL_INVOICE).await;
    warned(&case, id).await;
    let checklist = case.read(id).await;
    let reason = &of(&checklist, Kind::Document)[0].not_certain;
    assert!(reason.contains("Partners needs an account"), "{reason}");
    assert!(reason.contains(ACCOUNT), "{reason}");
    let created = case.create(case.anna, id).await.unwrap().created;
    assert!(created.is_empty());

    confirmed(&case, id).await;
    let created = case.create(case.anna, id).await.unwrap().created;
    assert_eq!(tables(&created), ["Partners", "Papers"]);
    assert_eq!(case.texts("Partners", "Account").await, [ACCOUNT]);
}
