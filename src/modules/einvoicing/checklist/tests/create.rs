//! Create everything missing: what is certain, all at once and only once.

use super::*;

fn tables(created: &[api::ChecklistLink]) -> Vec<&str> {
    created.iter().map(|link| link.table.as_str()).collect()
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
        .find(|target| target.table == "Goods")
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
        .find(|target| target.table == "Issues")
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
            created.created[0].profile.as_str(),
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
