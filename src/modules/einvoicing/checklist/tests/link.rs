//! What counts as linked, and what is only told.

use super::*;

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_link_counts_because_of_what_it_points_to(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.table(
        YEAR,
        "Bills",
        &[("Number", "text"), ("Document", "link(received_invoices)")],
    )
    .await;
    let id = case.receive("73", FULL_INVOICE).await;
    let checklist = case.read(id).await;
    // No table of the year can link a VAT row or a line, so they are no items.
    assert_eq!(progress(&checklist), (0, 1));
    let row = checklist.items[0].row;
    assert_eq!(
        (checklist.items[0].kind(), checklist.items[0].title.as_str()),
        (Kind::Document, "INV-7")
    );
    let target = &checklist.items[0].targets[0];
    assert_eq!(
        (
            target.profile_name.as_str(),
            target.table_name.as_str(),
            target.column.as_str()
        ),
        (YEAR, "Bills", "Document")
    );
    assert_eq!(
        (target.values.len(), &target.values["Document"]),
        (1, &text(row))
    );

    // Linked by hand on the record page, and the column gets another name.
    let bill = case
        .insert(
            YEAR,
            "Bills",
            &[("Number", "2026/1"), ("Document", &text(row))],
        )
        .await;
    xml::tests::database::rename(&case.db, "Bills", "Document", "eInvoice").await;
    let checklist = case.read(id).await;
    assert_eq!(progress(&checklist), (1, 1));
    let link = &checklist.items[0].links[0];
    assert_eq!(
        (link.table_name.as_str(), link.record, link.display.as_str()),
        ("Bills", bill, "2026/1")
    );
    assert_eq!(checklist.items[0].targets[0].column, "eInvoice");

    // A table made later brings its kind of items at once.
    case.table(
        YEAR,
        "Boxes",
        &[("Name", "text"), ("From", "link(received_lines)")],
    )
    .await;
    let checklist = case.read(id).await;
    assert_eq!(progress(&checklist), (1, 3));
    let lines = of(&checklist, Kind::Line);
    assert_eq!(
        lines
            .iter()
            .map(|line| line.title.as_str())
            .collect::<Vec<_>>(),
        ["Chair", "Delivery note"]
    );
    assert_eq!(
        (lines[0].quantity.as_str(), lines[0].unit.as_str()),
        ("2", "H87")
    );
    assert_eq!(lines[0].amount.as_ref().unwrap().amount, "100.00");
    case.insert(
        YEAR,
        "Boxes",
        &[("Name", "A"), ("From", &text(lines[0].row))],
    )
    .await;
    assert_eq!(progress(&case.read(id).await), (2, 3));

    // A deleted record links nothing any more.
    case.delete("Bills", bill).await;
    assert_eq!(progress(&case.read(id).await), (1, 3));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_shared_table_never_counts_and_another_year_does(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.table(
        SHARED,
        "Ledger",
        &[("Name", "text"), ("Document", "link(received_invoices)")],
    )
    .await;
    let id = case.receive("73", FULL_INVOICE).await;
    // Without a table in a year there is nothing to tick, and nobody is stuck.
    let checklist = case.read(id).await;
    assert!(
        checklist.items.is_empty()
            && checklist.unavailable.is_empty()
            && !checklist.can_create_missing
    );

    case.table(
        YEAR,
        "Bills",
        &[("Number", "text"), ("Document", "link(received_invoices)")],
    )
    .await;
    let row = case.read(id).await.items[0].row;
    case.insert(
        SHARED,
        "Ledger",
        &[("Name", "shared"), ("Document", &text(row))],
    )
    .await;
    let checklist = case.read(id).await;
    assert_eq!(progress(&checklist), (0, 1));
    assert_eq!(
        checklist.items[0]
            .targets
            .iter()
            .map(|target| target.table_name.as_str())
            .collect::<Vec<_>>(),
        ["Bills"]
    );

    case.table(
        LATER,
        "Papers",
        &[("Number", "text"), ("Document", "link(received_invoices)")],
    )
    .await;
    let paper = case
        .insert(
            LATER,
            "Papers",
            &[("Number", "P1"), ("Document", &text(row))],
        )
        .await;
    let checklist = case.read(id).await;
    assert_eq!(progress(&checklist), (1, 1));
    let link = &checklist.items[0].links[0];
    assert_eq!(
        (link.profile_name.as_str(), link.table_name.as_str(), link.record),
        (LATER, "Papers", paper)
    );
    // Only tables of the chosen year are offered.
    assert!(
        checklist.items[0]
            .targets
            .iter()
            .all(|target| target.profile_name == YEAR)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_document_of_any_type_is_linked_marked_and_approved_by_hand(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    let credit = case.receive("1", FULL_CREDIT_NOTE).await;
    let invoice = case.receive("2", FULL_INVOICE).await;
    let unknown = case
        .receive("3", &FULL_INVOICE.replace("TypeCode>380<", "TypeCode>999<"))
        .await;
    // Which table is the right one is the person's business, for every type.
    for (id, table) in [(credit, "Issues"), (invoice, "Goods"), (unknown, "Issues")] {
        let checklist = case.read(id).await;
        assert!(!checklist.can_create_missing && checklist.unavailable.is_empty());
        for line in of(&checklist, Kind::Line) {
            assert!(line.not_certain.is_empty());
            case.insert(
                YEAR,
                table,
                &[("Name", "by hand"), ("Line", &text(line.row))],
            )
            .await;
        }
        let checklist = case.read(id).await;
        assert!(
            of(&checklist, Kind::Line)
                .iter()
                .all(|line| line.links[0].table_name == table)
        );
        for item in checklist.items.iter().filter(|item| item.links.is_empty()) {
            case.mark(case.anna, id, item, false).await.unwrap();
        }
        let checklist = case.read(id).await;
        assert_eq!(summary(&checklist).done, summary(&checklist).total);
        let input = api::DecideReceivedInvoiceRequest {
            with_open_items: false,
            ..case.decision(id, Approval::Approved)
        };
        let decided = case.decide(input).await.unwrap();
        assert_eq!(
            summary(&decided).decision.as_ref().unwrap().approval(),
            Approval::Approved
        );
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn counts_of_several_records_are_added_up_without_the_sign(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let ten = |xml: &str| xml.replace(">2</cbc:InvoicedQuantity>", ">10</cbc:InvoicedQuantity>");
    let id = case.receive("1", &ten(FULL_INVOICE)).await;
    let line = async || of(&case.read(id).await, Kind::Line)[0].clone();
    let row = text(line().await.row);
    let link = async |table: &str, count: &str| {
        case.insert(
            YEAR,
            table,
            &[("Name", "part"), ("Count", count), ("Line", &row)],
        )
        .await
    };

    link("Goods", "6").await;
    let partly = line().await;
    assert_eq!(partly.links[0].quantity, "6");
    assert_eq!(
        partly.differences,
        [api::ChecklistDifference {
            field: ChecklistField::Quantity.into(),
            on_document: "10".into(),
            in_tables: "6".into(),
            ..Default::default()
        }]
    );
    let rest = link("Goods", "4").await;
    let whole = line().await;
    assert!(whole.differences.is_empty());
    assert_eq!(
        whole
            .links
            .iter()
            .map(|link| link.quantity.as_str())
            .collect::<Vec<_>>(),
        ["6", "4"]
    );
    // One record without a known count, and nothing is claimed about the line.
    link("Issues", "3").await;
    let unknown = line().await;
    assert!(
        unknown.links.len() == 3
            && unknown.differences.is_empty()
            && unknown.links[0].quantity.is_empty()
    );
    case.delete("Goods", rest).await;
    assert!(line().await.differences.is_empty());

    // The columns are known from the connection of the invoices. A credit note
    // that somebody took with a minus is the same count.
    let credit = case.receive("2", FULL_CREDIT_NOTE).await;
    let lines = case.read(credit).await;
    let first = of(&lines, Kind::Line)[0];
    let count = format!("-{}", first.quantity.trim_start_matches('-'));
    case.insert(
        YEAR,
        "Goods",
        &[
            ("Name", "back"),
            ("Count", &count),
            ("Line", &text(first.row)),
        ],
    )
    .await;
    let lines = case.read(credit).await;
    let first = of(&lines, Kind::Line)[0];
    assert!(first.differences.is_empty());
    assert_eq!(
        first.links[0].quantity,
        first.quantity.trim_start_matches('-')
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_amount_and_a_tax_row_tell_only_what_a_connection_knows(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    let checklist = case.read(id).await;
    let document = of(&checklist, Kind::Document)[0];
    let rates = of(&checklist, Kind::Vat);
    assert_eq!(document.amount.as_ref().unwrap().amount, "135.30");
    assert_eq!(
        rates
            .iter()
            .map(|rate| rate.title.as_str())
            .collect::<Vec<_>>(),
        ["23", "0"]
    );
    assert_eq!(
        (
            rates[0].amount.as_ref().unwrap().amount.as_str(),
            rates[0].tax.as_ref().unwrap().amount.as_str()
        ),
        ("110.00", "25.30")
    );
    assert!(document.tax.is_none());

    // The connection fills the total with what is left to pay, so that is compared.
    case.insert(
        YEAR,
        "Bills",
        &[
            ("Number", "INV-7"),
            ("Total", "130.00"),
            ("Document", &text(document.row)),
        ],
    )
    .await;
    case.insert(
        YEAR,
        "Rates",
        &[
            ("Rate", "20"),
            ("Base", "110.00"),
            ("Row", &text(rates[0].row)),
        ],
    )
    .await;
    let checklist = case.read(id).await;
    let money = |amount: &str, currency: &str| {
        Some(common::proto::kompress::common::Money {
            amount: amount.into(),
            currency: currency.into(),
        })
    };
    let different = |on_document, in_tables| api::ChecklistDifference {
        field: ChecklistField::Amount.into(),
        amount_on_document: on_document,
        amount_in_tables: in_tables,
        ..Default::default()
    };
    // An amount always has its currency, and the texts are only for a count.
    assert_eq!(
        of(&checklist, Kind::Document)[0].differences,
        [different(money("131.00", "EUR"), money("130.00", "EUR"))]
    );
    // No connection says which column holds the tax, and the base is the same.
    assert!(of(&checklist, Kind::Vat)[0].differences.is_empty());

    // The same number in another currency is another amount.
    let dollars = FULL_INVOICE.replace("EUR", "USD").replace("INV-7", "INV-8");
    let id = case.receive("2", &dollars).await;
    let row = text(of(&case.read(id).await, Kind::Document)[0].row);
    let bill = [("Number", "INV-8"), ("Total", "131.00"), ("Document", &row)];
    case.insert(YEAR, "Bills", &bill).await;
    assert_eq!(
        of(&case.read(id).await, Kind::Document)[0].differences,
        [different(money("131.00", "USD"), money("131.00", "EUR"))]
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_link_out_of_sight_counts_without_a_name(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    case.connect("380").await;
    let id = case.receive("1", FULL_INVOICE).await;
    let checklist = case.read(id).await;
    let (document, line) = (
        of(&checklist, Kind::Document)[0].row,
        of(&checklist, Kind::Line)[0].row,
    );
    case.insert(
        YEAR,
        "Bills",
        &[("Number", "1"), ("Document", &text(document))],
    )
    .await;
    case.insert(
        YEAR,
        "Goods",
        &[("Name", "1"), ("Count", "1"), ("Line", &text(line))],
    )
    .await;

    let (inbox, bills) = (
        rbac::table_object(SHARED, "e_inbox"),
        rbac::table_object(YEAR, "Bills"),
    );
    role(
        &case.db,
        "checklist_reader",
        &[(&inbox, "read"), (&bills, "read")],
    )
    .await;
    let reader = user(&case.db, "reader", "checklist_reader").await;
    let checklist = case.read_as(reader, id).await.unwrap();
    // As many as Anna sees, so the list and its counts are the same for both.
    assert_eq!(progress(&checklist), progress(&case.read(id).await));
    let line = of(&checklist, Kind::Line)[0];
    assert!(
        line.linked_elsewhere
            && line.links.is_empty()
            && line.differences.is_empty()
            && line.targets.is_empty()
    );
    assert_eq!(of(&checklist, Kind::Document)[0].links[0].table_name, "Bills");
    assert!(!checklist.can_create_missing);
    // Reading alone changes nothing.
    let item = of(&checklist, Kind::Document)[0];
    assert_eq!(
        case.mark(reader, id, item, false).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    assert_eq!(
        case.create(reader, id).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let input = case.decision(id, Approval::Approved);
    let refused = case
        .server
        .decide_received_invoice(request(reader, input))
        .await;
    assert_eq!(refused.unwrap_err().code(), Code::PermissionDenied);

    // Without the inbox there is nothing to see at all.
    role(&case.db, "checklist_stranger", &[(&bills, "read")]).await;
    let stranger = user(&case.db, "stranger", "checklist_stranger").await;
    assert_eq!(
        case.read_as(stranger, id).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn not_needed_is_remembered_with_its_person_and_can_be_taken_back(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.tables().await;
    let id = case.receive("1", FULL_INVOICE).await;
    let checklist = case.read(id).await;
    let line = of(&checklist, Kind::Line)[1].clone();
    let open = progress(&checklist);
    // A superadmin may not change records, but this changes none.
    let marked = case.mark(case.root, id, &line, false).await.unwrap();
    assert_eq!(progress(&marked), (open.0 + 1, open.1));
    // Somebody else sees it too, and a second click changes nothing.
    let again = case.mark(case.anna, id, &line, false).await.unwrap();
    let mark = of(&again, Kind::Line)[1].not_needed.clone().unwrap();
    assert_eq!(mark.marked_by, "root");
    assert!(mark.marked_at.parse::<jiff::Timestamp>().is_ok());
    assert_eq!(
        progress(&case.mark(case.anna, id, &line, true).await.unwrap()),
        open
    );

    // Left out in the review of Connect tables is the same, and can be taken back here.
    sqlx::query(
        "INSERT INTO connect_tables_left_out (source_table_id, source_row_id, schema_id)
         SELECT t.id, $1, s.id FROM table_definitions t CROSS JOIN schemas s WHERE t.table_name = 'received_lines' AND s.name = $2",
    )
    .bind(line.row)
    .bind(YEAR)
    .execute(&pool)
    .await
    .unwrap();
    let left_out = case.read(id).await;
    assert_eq!(progress(&left_out), (open.0 + 1, open.1));
    assert!(
        of(&left_out, Kind::Line)[1]
            .not_needed
            .as_ref()
            .unwrap()
            .marked_by
            .is_empty()
    );
    assert_eq!(
        progress(&case.mark(case.anna, id, &line, true).await.unwrap()),
        open
    );

    // A row of another document is refused.
    let other = case
        .receive("2", &FULL_INVOICE.replace("INV-7", "INV-8"))
        .await;
    let error = case.mark(case.anna, other, &line, false).await.unwrap_err();
    assert_eq!(key(&error), "server-checklist-item");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_record_is_called_by_one_value(pool: PgPool) {
    let case = Case::new(&pool).await;
    case.called(
        YEAR,
        "Firms",
        &[("Since", "date"), ("Name", "text"), ("Town", "text")],
        &["Since", "Name", "Town"],
    )
    .await;
    let columns = [
        ("Day", "date"),
        ("Paid", "boolean"),
        ("Firm", "link(Firms)"),
        ("Number", "text"),
        ("Total", "money"),
        ("Document", "link(received_invoices)"),
    ];
    case.called(
        YEAR,
        "Bills",
        &columns,
        &["Day", "Paid", "Firm", "Number", "Total"],
    )
    .await;
    let id = case.receive("1", FULL_INVOICE).await;
    let row = text(case.read(id).await.items[0].row);
    let firm = case
        .insert(
            YEAR,
            "Firms",
            &[
                ("Since", "2020-01-01"),
                ("Name", "Elektro Šťastný"),
                ("Town", "Nitra"),
            ],
        )
        .await;
    let nameless = case.insert(YEAR, "Firms", &[("Name", "")]).await;
    let day = ("Day", "2026-12-28");
    let (firm, nameless) = (text(firm), text(nameless));
    for (cells, name) in [
        // Neither a date nor yes or no is a name, and a link gives one name too.
        (
            vec![
                day,
                ("Paid", "true"),
                ("Firm", firm.as_str()),
                ("Number", "E-554"),
                ("Total", "365.56"),
            ],
            "Elektro Šťastný",
        ),
        (vec![day, ("Number", "E-554"), ("Total", "365.56")], "E-554"),
        (
            vec![("Firm", nameless.as_str()), ("Total", "365.56")],
            "365.56",
        ),
        // Better a date than nothing, and better nothing than the number of a row.
        (vec![day, ("Paid", "true")], "2026-12-28"),
        (vec![("Paid", "true")], ""),
    ] {
        let cells = cells
            .into_iter()
            .chain([("Document", row.as_str())])
            .collect::<Vec<_>>();
        let bill = case.insert(YEAR, "Bills", &cells).await;
        let checklist = case.read(id).await;
        let link = checklist.items[0]
            .links
            .iter()
            .find(|link| link.record == bill)
            .unwrap();
        assert_eq!(link.display, name);
    }
}
