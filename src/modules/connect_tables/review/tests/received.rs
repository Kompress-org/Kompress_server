use super::*;
use crate::{auth::rbac, modules::connect_tables::setup};
use common::proto::kompress::table_definition as td;
use serde_json::json;

async fn receiving(pool: PgPool) -> (Fixture, api::Connection) {
    let f = Fixture::new(pool).await;
    let db = &f.api.db;
    fixture::table(
        db,
        "global",
        "review_vat",
        &[("Rate", "text"), ("Document", "link(review_documents)")],
    )
    .await;
    fixture::table(
        db,
        YEAR,
        "review_bills",
        &[("Number", "text"), ("Firm", "link(review_firms)")],
    )
    .await;
    crate::table_definition::post_table_definition(
        db,
        td::PostTableDefinitionRequest {
            profile_name: YEAR.into(),
            table_name: "review_rates".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "Rate".into(),
                    field_type: "text".into(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Bill".into(),
                    field_type: "link(review_bills)".into(),
                    required: true,
                    ..Default::default()
                },
            ],
            row_display_columns: vec!["Rate".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let mut tx = db.begin().await.unwrap();
    let schema = crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, YEAR)
        .await
        .unwrap();
    let mut def = setup::load(&mut tx, schema, "receive").await.unwrap();
    let header = &mut def.groups[0];
    header.key = "document".into();
    header.main = "bill".into();
    header.link_back = Some(api::Column {
        name: "Invoice".into(),
        ..Default::default()
    });
    header.targets[0].reached_by = Some(
        serde_json::from_value(json!({
            "table": {"name": "review_bills"}, "name": "Firm"
        }))
        .unwrap(),
    );
    header.targets.push(
        serde_json::from_value(json!({
            "key": "bill", "table": {"name": "review_bills"}, "can_create": true,
            "pairs": [{"column": {"name": "Firm"}, "value": {"kind": {"Row": "firm"}}}]
        }))
        .unwrap(),
    );
    def.groups.insert(1, serde_json::from_value(json!({
        "key": "vat", "main": "rate", "link_back": {"name": "Breakdown"},
        "each": {"table": {"name": "review_vat", "global": true}, "name": "Document"},
        "targets": [{
            "key": "rate", "table": {"name": "review_rates"}, "can_create": true,
            "pairs": [
                {"column": {"name": "Bill"}, "value": {"kind": {"Row": "bill"}}},
                {"column": {"name": "Rate"}, "value": {"kind": {"Source": {"table": {"name": "review_vat", "global": true}, "name": "Rate"}}}}
            ]
        }]
    })).unwrap());
    let saved = setup::put(&mut tx, def, "").await.unwrap();
    tx.commit().await.unwrap();
    (f, saved)
}

async fn sources(f: &Fixture, ids: Vec<i64>) -> Result<api::Sources> {
    let input = api::SourcesRequest {
        profile_name: YEAR.into(),
        connection: "receive".into(),
        waiting_only: true,
        before: 1,
        limit: 1,
        ids,
    };
    Ok(f.api
        .list_sources(request(f.actor, input))
        .await?
        .into_inner())
}

async fn vat(f: &Fixture, source: i64) -> i64 {
    f.insert(
        "global",
        "review_vat",
        &[("Document", link(source)), ("Rate", text("23"))],
    )
    .await
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn remembered_product_matches_blank_pack_only_with_blank(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let db = &f.api.db;
    let field = |name: &str, ty: &str, required| td::ColumnDefinition {
        name: name.into(), field_type: ty.into(), required, ..Default::default()
    };
    crate::table_definition::post_table_definition(db, td::PostTableDefinitionRequest {
        profile_name: YEAR.into(),
        table_name: "pack_choices".into(),
        columns: vec![
            field("Firm", "link(review_firms)", true),
            field("Code", "text", true),
            field("Pieces", "int", false),
            field("Item", "link(review_items)", false),
        ],
        unique_groups: vec![td::UniqueGroup {
            columns: vec!["Firm".into(), "Code".into(), "Pieces".into()],
        }],
        ..Default::default()
    }).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    let schema = crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, YEAR).await.unwrap();
    let table: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = 'pack_choices'",
    ).bind(schema).fetch_one(&mut *tx).await.unwrap();
    let mut def = setup::load(&mut tx, schema, "receive").await.unwrap();
    let targets = &mut def.groups[1].targets;
    let lines = json!({"name": "review_lines", "global": true});
    targets[0].remember = Some(serde_json::from_value(json!({
        "table": {"id": table, "name": "pack_choices"},
        "keys": [
            {"column": {"name": "Firm"}, "value": {"kind": {"Row": "firm"}}},
            {"column": {"name": "Code"}, "value": {"kind": {"Source": {"table": lines, "name": "Code"}}}},
            {"column": {"name": "Pieces"}, "value": {"kind": {"Ask": {"key": "size", "label": "Pack size"}}}}
        ],
        "row": {"name": "Item"}
    })).unwrap());
    targets[2].pairs[1].value = Some(serde_json::from_value(json!({
        "kind": {"Source": {"table": lines, "name": "Quantity"}}
    })).unwrap());
    setup::put(&mut tx, def, "").await.unwrap();
    tx.commit().await.unwrap();

    let loose = f.insert(YEAR, "review_items", &[("Label", text("Loose"))]).await;
    let boxed = f.insert(YEAR, "review_items", &[("Label", text("Box"))]).await;
    let invoice = async |size: Option<i64>| {
        let mut doc = f.invoice("380", "A").await;
        if let Some(size) = size {
            doc.answers[0].inputs.insert("size".into(), Cell::Integer(size).to_proto());
        }
        doc
    };
    for (size, item) in [(Some(50), boxed), (None, loose)] {
        let mut doc = invoice(size).await;
        let open = f.preview(&doc).await.unwrap();
        assert!(target(&open, "item").needs_choice);
        doc.answers[0].rows.insert("item".into(), item);
        let chosen = f.preview(&doc).await.unwrap();
        assert!(chosen.complete);
        f.allow(&doc, &chosen).await.unwrap();
    }
    for (size, item) in [(None, loose), (Some(50), boxed)] {
        let doc = invoice(size).await;
        let shown = f.preview(&doc).await.unwrap();
        assert!(shown.complete);
        assert_eq!(target(&shown, "item").row, item);
        assert_eq!(target(&shown, "card").cells[0].after, Some(link(item).to_proto()));
        assert_eq!(quantity(target(&shown, "receipt")).after, Some(Cell::Decimal(dec!(5)).to_proto()));
        f.allow(&doc, &shown).await.unwrap();
    }
    let different = invoice(Some(100)).await;
    assert!(target(&f.preview(&different).await.unwrap(), "item").needs_choice);
    assert_eq!(f.records(table, 10).await.len(), 2);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn finish_a_bill_and_one_delivery_linked_by_hand(pool: PgPool) {
    let (f, def) = receiving(pool).await;
    let mut doc = f.invoice("380", "A").await;
    let first = doc.answers[0].source_row;
    let second = f
        .insert(
            "global",
            "review_lines",
            &[
                ("Document", link(doc.source)),
                ("Code", text("B")),
                ("Quantity", Cell::Decimal(dec!(2))),
            ],
        )
        .await;
    let breakdown = vat(&f, doc.source).await;
    let firm = f
        .insert(YEAR, "review_firms", &[("Tax", text("typed"))])
        .await;
    let bill = f
        .insert(
            YEAR,
            "review_bills",
            &[
                ("Number", text("2026-015")),
                ("Invoice", link(doc.source)),
                ("Firm", link(firm)),
            ],
        )
        .await;
    let old = f
        .insert(
            YEAR,
            "review_receipts",
            &[("Line", link(first)), ("Quantity", Cell::Decimal(dec!(5)))],
        )
        .await;
    let source = doc.source;
    let state = async || sources(&f, vec![source]).await.unwrap().sources.remove(0);
    let partial = state().await;
    assert_eq!((partial.linked, partial.left_out, partial.rows), (2, 0, 4));
    let bills = def.groups[0].link_back.as_ref().unwrap().table.clone();
    assert_eq!(
        partial.records,
        [api::LinkedRecord {
            table: bills.clone(),
            row: bill,
            display: "2026-015".into()
        }]
    );

    doc.answers = vec![api::Answer {
        group: "goods".into(),
        source_row: second,
        choice: api::Choice::Create.into(),
        create: vec!["item".into()],
        ..Default::default()
    }];
    let shown = f.preview(&doc).await.unwrap();
    assert!(shown.complete);
    assert_eq!(
        shown
            .rows
            .iter()
            .filter(|r| r.state() == api::RowState::Waiting)
            .map(|r| (r.group.as_str(), r.source_row))
            .collect::<Vec<_>>(),
        [("vat", breakdown), ("goods", second)]
    );
    assert_eq!(
        target(&shown, "rate").cells[0].after,
        Some(link(bill).to_proto())
    );
    assert_eq!(
        target(&shown, "card").cells[1].after,
        Some(link(firm).to_proto())
    );
    assert_eq!(state().await, partial);

    let written = f.allow(&doc, &shown).await.unwrap();
    let row = |name| {
        written
            .rows
            .iter()
            .find(|r| r.table.as_ref().unwrap().name == name)
            .unwrap()
    };
    let rate = row("review_rates");
    let values = preset::stored_row(&f, rate).await;
    assert_eq!(values["Bill"], bill.to_string());
    assert_eq!(values["Breakdown"], breakdown.to_string());
    assert_eq!(f.records(bills.unwrap().id, 10).await.len(), 1);
    let new = row("review_receipts");
    assert_eq!(f.records(new.table.as_ref().unwrap().id, 10).await.len(), 2);
    assert_eq!(f.receipt(old).await.data["Line"], first.to_string());
    assert_eq!(f.receipt(new.row).await.data["Line"], second.to_string());
    let done = state().await;
    assert_eq!((done.linked, done.rows), (4, 4));
    assert_eq!(done.records, partial.records);
    assert!(f.allow(&doc, &shown).await.is_err());

    for (table, id) in [
        ("review_rates", rate.row),
        ("review_receipts", old),
        ("review_receipts", new.row),
        ("review_bills", bill),
    ] {
        outgoing::delete(&f, table, id).await.unwrap();
    }
    let waiting = state().await;
    assert_eq!((waiting.linked, waiting.left_out, waiting.rows), (0, 0, 4));
    assert!(waiting.records.is_empty());
    assert!(
        f.preview(&doc)
            .await
            .unwrap()
            .rows
            .iter()
            .all(|r| r.state() == api::RowState::Waiting)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn requested_sources_show_only_readable_bills_and_offer_unlinked_vat(pool: PgPool) {
    let (f, def) = receiving(pool).await;
    let bill = async |source, number: &str| {
        f.insert(
            YEAR,
            "review_bills",
            &[("Number", text(number)), ("Invoice", link(source))],
        )
        .await
    };
    let empty = f.invoice("380", "empty").await;
    let partial = f.invoice("380", "partial").await;
    let one = bill(partial.source, "first").await;
    let two = bill(partial.source, "second").await;
    vat(&f, partial.source).await;
    let ambiguous = f.preview(&partial).await.unwrap();
    assert!(target(&ambiguous, "rate").cells[0].missing);

    let mut done = f.invoice("380", "done").await;
    let id = bill(done.source, "typed").await;
    let breakdown = vat(&f, done.source).await;
    let rate = f
        .insert(
            YEAR,
            "review_rates",
            &[("Bill", link(id)), ("Rate", text("23"))],
        )
        .await;
    f.insert(
        YEAR,
        "review_rates",
        &[("Bill", link(one)), ("Rate", text("23"))],
    )
    .await;
    done.answers[0].choice = api::Choice::LeaveOut.into();
    let preview = f.preview(&done).await.unwrap();
    let offer = target(&preview, "rate");
    assert!(!preview.complete && offer.needs_choice);
    assert_eq!(
        offer.candidates.iter().map(|r| r.row).collect::<Vec<_>>(),
        [rate]
    );
    assert!(f.allow(&done, &preview).await.is_err());
    done.answers.push(api::Answer {
        group: "vat".into(),
        source_row: breakdown,
        choice: api::Choice::Link.into(),
        main_rows: vec![rate],
        ..Default::default()
    });
    let selected = f.preview(&done).await.unwrap();
    assert_eq!(
        sources(&f, vec![done.source]).await.unwrap().sources[0].linked,
        1
    );
    let allowed = f.allow(&done, &selected).await.unwrap();
    assert_eq!(allowed.rows.len(), 1);
    assert_eq!(allowed.rows[0].row, rate);
    assert!(!allowed.rows[0].created);

    let other = f.invoice("380", "other").await;
    f.insert(
        OTHER,
        "review_receipts",
        &[("Line", link(other.answers[0].source_row))],
    )
    .await;
    let credit = f.invoice("381", "credit").await;
    let deleted = f
        .insert("global", "review_documents", &[("Type", text("380"))])
        .await;
    outgoing::delete(&f, "review_documents", deleted)
        .await
        .unwrap();
    f.invoice("380", "unrequested").await;
    let list = sources(
        &f,
        vec![
            empty.source,
            partial.source,
            done.source,
            credit.source,
            other.source,
            deleted,
            i64::MAX,
            done.source,
        ],
    )
    .await
    .unwrap();
    assert_eq!(list.next_before, 0);
    let [away, finished, some, nothing] = list.sources.as_slice() else {
        panic!()
    };
    assert_eq!(
        [away.id, finished.id, some.id, nothing.id],
        [other.source, done.source, partial.source, empty.source]
    );
    assert_eq!(away.taken_by, OTHER);
    assert!(away.records.is_empty());
    assert_eq!(
        (finished.linked, finished.left_out, finished.rows),
        (2, 1, 3)
    );
    assert_eq!(finished.records.len(), 1);
    assert_eq!(finished.records[0].row, id);
    assert_eq!(some.linked, 1);
    assert_eq!(
        some.records.iter().map(|r| r.row).collect::<Vec<_>>(),
        [one, two]
    );
    assert_eq!((nothing.linked, nothing.left_out, nothing.rows), (0, 0, 2));
    assert!(nothing.records.is_empty());
    assert_eq!(
        sources(&f, vec![done.source; 500])
            .await
            .unwrap()
            .sources
            .len(),
        1
    );
    assert_eq!(
        sources(&f, vec![done.source; 501])
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    let page = f
        .api
        .list_sources(request(
            f.actor,
            api::SourcesRequest {
                profile_name: YEAR.into(),
                connection: "receive".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(page.sources.iter().all(|s| s.records.is_empty()));
    let db = &f.api.db;
    let bills = def.groups[0]
        .link_back
        .as_ref()
        .unwrap()
        .table
        .as_ref()
        .unwrap()
        .id;
    let revision = write::revision(&mut db.acquire().await.unwrap(), bills, two)
        .await
        .unwrap()
        .unwrap();
    tables_data::retire_row(
        db,
        YEAR,
        "review_bills",
        two,
        revision,
        Some(f.actor),
        "Retire",
        &f.api.indexer,
    )
    .await
    .unwrap();
    let active = sources(&f, vec![partial.source]).await.unwrap();
    assert_eq!(active.sources[0].records, [some.records[0].clone()]);
    let continued = f.preview(&partial).await.unwrap();
    assert!(target(&continued, "rate").needs_choice);

    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND object = 'data:*'")
        .execute(db)
        .await
        .unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read') ON CONFLICT DO NOTHING")
        .bind(rbac::profile_object("global")).execute(db).await.unwrap();
    rbac::reload(db).await.unwrap();
    let hidden = sources(&f, vec![done.source]).await;
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:*', 'read') ON CONFLICT DO NOTHING")
        .execute(db).await.unwrap();
    rbac::reload(db).await.unwrap();
    let hidden = hidden.unwrap();
    assert_eq!(hidden.sources[0].linked, 2);
    assert!(hidden.sources[0].records.is_empty());
}
