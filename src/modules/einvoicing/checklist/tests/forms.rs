//! What the form of a new record starts with. The person creates every record.

use super::*;

/// The values the form of a new record in this table starts with.
fn form<'a>(item: &'a api::ChecklistItem, table: &str) -> Vec<(&'a str, &'a str)> {
    let mut targets = item.targets.iter();
    let target = targets.find(|target| target.table == table).unwrap();
    let values = target.values.iter();
    let mut values = values
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect::<Vec<_>>();
    values.sort_unstable();
    values
}

/// Every form knows the item it is for, and nothing else.
fn only_links(checklist: &api::InvoiceChecklist) -> bool {
    let mut targets = checklist.items.iter().flat_map(|item| &item.targets);
    targets.all(|target| target.values.len() == 1)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn only_a_connection_for_this_type_fills_the_forms(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let invoice = case.receive("1", FULL_INVOICE).await;
    let credit = case.receive("2", FULL_CREDIT_NOTE).await;

    let checklist = case.read(invoice).await;
    let document = of(&checklist, Kind::Document)[0];
    let row = text(document.row);
    assert_eq!(
        form(document, "Bills"),
        [("Document", row.as_str()), ("Number", "INV-7"), ("Total", "131.00")]
    );
    let line = of(&checklist, Kind::Line)[1];
    let row = text(line.row);
    assert_eq!(
        form(line, "Goods"),
        [("Count", "1"), ("Line", row.as_str()), ("Name", "Delivery note")]
    );
    // No connection fills this table, so only the link is known.
    assert_eq!(form(line, "Issues"), [("Line", row.as_str())]);

    // A connection for invoices says nothing about a credit note.
    assert!(only_links(&case.read(credit).await));

    // One for credit notes tells its counts and amounts like any other value.
    case.connect("381").await;
    let checklist = case.read(credit).await;
    let document = of(&checklist, Kind::Document)[0];
    let row = text(document.row);
    assert_eq!(
        form(document, "Bills"),
        [("Document", row.as_str()), ("Number", "CN-7"), ("Total", "12.30")]
    );
    let line = of(&checklist, Kind::Line)[0];
    let row = text(line.row);
    assert_eq!(
        form(line, "Goods"),
        [("Count", "1"), ("Line", row.as_str()), ("Name", "Returned chair")]
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_person_creates_every_record(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    // The same number twice, a line with a minus, and a bill nobody linked.
    let minus = FULL_INVOICE.replace("unitCode=\"H87\">2<", "unitCode=\"H87\">-2<");
    let first = case.receive("1", &minus).await;
    let second = case.receive("2", FULL_INVOICE).await;
    case.insert(YEAR, "Bills", &[("Number", "INV-7"), ("Total", "131.00")])
        .await;
    for id in [first, second] {
        let checklist = case.read(id).await;
        assert!(!checklist.can_create_missing);
        // The program names no doubt and no record of its own, and the forms are filled all the same.
        for item in &checklist.items {
            assert!(item.not_certain.is_empty() && item.may_be.is_none(), "{item:?}");
        }
        let document = of(&checklist, Kind::Document)[0];
        assert!(form(document, "Bills").contains(&("Number", "INV-7")));
        // An older desktop may still ask for all of them.
        let refused = case.create(case.anna, id).await.unwrap_err();
        assert_eq!(key(&refused), "server-checklist-off");
        assert_eq!(progress(&case.read(id).await), (0, 5));
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn what_two_connections_tell_in_two_ways_stays_empty(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let source = json!({"name": "received_invoices", "global": true});
    let pair = |column: &str, name: &str| {
        json!({"column": {"name": column}, "value": {"kind": {"Source": {"table": source, "name": name}}}})
    };
    // The other one takes the whole total and not what is left to pay.
    let definition = json!({
        "profile": YEAR, "name": "totals", "source": source,
        "groups": [{
            "key": "document", "main": "bill", "link_back": {"name": "Document"},
            "targets": [{
                "key": "bill", "table": {"name": "Bills"}, "can_create": true,
                "pairs": [pair("Number", "Number"), pair("Total", "Tax inclusive total")]
            }]
        }]
    });
    case.put(serde_json::from_value(definition).unwrap()).await;
    let id = case.receive("1", FULL_INVOICE).await;
    let checklist = case.read(id).await;
    let document = of(&checklist, Kind::Document)[0];
    let row = text(document.row);
    assert_eq!(
        form(document, "Bills"),
        [("Document", row.as_str()), ("Number", "INV-7")]
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_form_does_not_guess_what_is_in_a_box(pool: PgPool) {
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
    let line = of(&checklist, Kind::Line)[0];
    assert_eq!(line.unit, "XBX");
    let row = text(line.row);
    assert_eq!(
        form(line, "Goods"),
        [("Line", row.as_str()), ("Name", "Chair")]
    );

    // Whoever entered 24 pieces for the two boxes reads no warning about it.
    case.insert(
        YEAR,
        "Goods",
        &[("Name", "Chair"), ("Count", "24"), ("Line", &row)],
    )
    .await;
    let checklist = case.read(id).await;
    assert_eq!(progress(&checklist), (1, 5));
    assert!(of(&checklist, Kind::Line)[0].differences.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_failing_connection_only_leaves_the_forms_empty(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    let checklist = case.read(id).await;
    assert!(!only_links(&checklist));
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
    assert!(only_links(&checklist));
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
        "profile": YEAR, "name": "goods", "source": {"name": "received_invoices", "global": true},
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
        profile: YEAR.into(),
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
        "profile": YEAR, "name": "accounts", "source": table("received_invoices"),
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
async fn no_form_starts_with_an_account_nobody_confirmed(pool: PgPool) {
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
    for (id, number) in [(first, "INV-7"), (second, "INV-8")] {
        let checklist = case.read(id).await;
        let document = of(&checklist, Kind::Document)[0];
        let row = text(document.row);
        assert_eq!(
            form(document, "Papers"),
            [("Document", row.as_str()), ("Number", number)]
        );
    }

    // Confirmed with one invoice, it counts for all of the supplier.
    confirmed(&case, first).await;
    let checklist = case.read(second).await;
    let document = of(&checklist, Kind::Document)[0];
    assert!(form(document, "Papers").contains(&("Pay to", ACCOUNT)));
}
