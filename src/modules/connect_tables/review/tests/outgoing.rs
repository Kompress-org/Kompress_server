use super::*;
use crate::{
    capabilities::contracts::RecordEvent,
    modules::{connect_tables::setup, xml},
};
use common::proto::kompress::{common::CellWrite, tables_data as rows};
use std::collections::HashMap;

fn money(amount: &str) -> Cell {
    Cell::Money(common::iso_money::money_from_strings("EUR", amount).unwrap())
}

async fn get(f: &Fixture, table: &str, id: i64) -> rows::GetTableDataResponse {
    tables_data::get_table_data(
        &f.api.db,
        rows::GetTableDataRequest {
            profile_name: YEAR.into(),
            table_name: table.into(),
            id,
        },
    )
    .await
    .unwrap()
}

async fn edit(f: &Fixture, table: &str, id: i64, fields: &[(&str, CellWrite)]) {
    let old = get(f, table, id).await;
    tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
        &f.api.db,
        rows::PutTableDataRequest {
            profile_name: YEAR.into(),
            table_name: table.into(),
            id,
            expected_revision: old.data["row_revision"].parse().unwrap(),
            data: fields
                .iter()
                .map(|(key, value)| ((*key).into(), value.clone()))
                .collect(),
        },
        f.actor,
        &f.api.indexer,
        "UTC",
        None,
    )
    .await
    .unwrap();
}

async fn delete(f: &Fixture, table: &str, id: i64) -> Result<()> {
    let old = get(f, table, id).await;
    tables_data::operations::delete_table_data::delete_table_data(
        &f.api.db,
        rows::DeleteTableDataRequest {
            profile_name: YEAR.into(),
            table_name: table.into(),
            record_id: id,
            expected_revision: old.data["row_revision"].parse().unwrap(),
        },
        &f.api.indexer,
        Some(f.actor),
    )
    .await?;
    Ok(())
}

async fn warning(
    f: &Fixture,
    invoice: &api::Written,
) -> common::proto::kompress::einvoicing::CheckDocumentResponse {
    use common::proto::kompress::einvoicing::{
        CheckDocumentRequest, einvoicing_server::Einvoicing,
    };
    crate::modules::einvoicing::grpc::EinvoicingService {
        db_pool: f.api.db.clone(),
        indexer_tx: f.api.indexer.clone(),
    }
    .check_document(request(
        f.actor,
        CheckDocumentRequest {
            profile_name: "global".into(),
            channel: "eFaktúra".into(),
            record_id: invoice.row,
        },
    ))
    .await
    .unwrap()
    .into_inner()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires CONNECT_ERP"]
#[serial_test::serial]
async fn outgoing_review(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), exercise(pool))
        .await
        .unwrap();
}

async fn exercise(pool: PgPool) {
    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    let fields: HashMap<&str, &str> = serde_json::from_str(include_str!("outgoing.json")).unwrap();
    // Keep the invoice header for CheckDocument and the real line, VAT and total scripts.
    let mut global = setup::tests::invoice_preset("Peppol invoice");
    let profile = &mut global["profile"];
    profile["einvoicing"]["channels"][0]["layouts"] = serde_json::json!([]);
    profile["einvoicing"]["formats"].as_array_mut().unwrap().truncate(1);
    profile["xml_mappings"][0]["nodes"].as_array_mut().unwrap().retain(|n| {
        matches!(n["path"].as_str(), Some("cbc:CustomizationID" | "cbc:ProfileID" | "cbc:ID" | "cbc:IssueDate"
            | "cbc:DueDate" | "cbc:InvoiceTypeCode" | "cbc:DocumentCurrencyCode" | "cac:Delivery/cbc:ActualDeliveryDate"))
    });
    global["tables"].as_array_mut().unwrap().retain_mut(|t| {
        let keep: &[&str] = match t["name"].as_str().unwrap() {
            "einvoice_adresar" => &[fields["company"], fields["account"], "Currency code"],
            "einvoice_accounts" => &["Invoice", "IBAN"],
            "einvoices" => &["Number", "Issue date", "Due date", "Delivery date", "Type code", "Seller", "Buyer",
                "Tax exclusive total", "Tax total", "Tax inclusive total"],
            "einvoice_lines" => &["Invoice", "Line ID", "Item", "Quantity", "Unit", "Unit price", "Line amount", "VAT row", "Price base quantity"],
            "einvoice_discounts" => &["Invoice", "VAT row", "Charge", "Amount", "Discount", "Surcharge"],
            "einvoice_line_discounts" => &["Invoice", "Line", "Charge", "Amount", "Net change"],
            "einvoice_vat" => return true,
            _ => return false,
        };
        for (key, name) in [("columns", "name"), ("scripts", "column"), ("validations", "column")] {
            if let Some(items) = t.get_mut(key).and_then(serde_json::Value::as_array_mut) {
                items.retain(|item| keep.contains(&item[name].as_str().unwrap()));
            }
        }
        true
    });
    setup::tests::import(&db, "global", global.to_string(), writer.actor).await;
    let mut year = setup::tests::year_file();
    let mut connections = year["profile"]["table_connections"].take();
    connections.as_array_mut().unwrap().retain(|c| c["compare_taken"] == true);
    let name = connections[0]["name"].as_str().unwrap().to_owned();
    // The complete year is imported by the receipt tests.
    let tables: std::collections::HashSet<_> = ["address", "order", "item_table", "card", "line", "posting"].map(|t| fields[t]).into();
    setup::tests::only_tables(&mut year, &tables);
    year["profile"]["table_connections"] = connections;
    for table in year["tables"].as_array_mut().unwrap() {
        if table["name"] == fields["posting"] { continue; }
        let table = table.as_object_mut().unwrap();
        for key in ["carry", "ui_helper", "indexes", "scripts", "row_display_columns"] {
            table.remove(key);
        }
        if table["name"] == fields["card"] {
            table.remove("lifecycle_policy");
        }
        table.get_mut("columns").unwrap().as_array_mut().unwrap()
            .retain(|c| fields.values().any(|name| c["name"] == *name));
    }
    setup::tests::import(&db, YEAR, year.to_string(), writer.actor).await;
    let actor = fixture::reviewer(&db).await;
    let mut tx = db.begin().await.unwrap();
    let schema = crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, YEAR)
        .await
        .unwrap();
    let saved = setup::load(&mut tx, schema, &name).await.unwrap();
    tx.commit().await.unwrap();
    let (indexer, _rx) = tokio::sync::mpsc::channel(128);
    let f = Fixture {
        api: ReviewService { db, indexer },
        actor,
    };
    let party = async |name: &str| -> i64 {
        sqlx::query_scalar("INSERT INTO company_directory (schema_id, name, country_code) SELECT id, $1, 'SK' FROM schemas WHERE name = 'global' RETURNING id")
        .bind(name).fetch_one(&f.api.db).await.unwrap()
    };
    let customer = party("Buyer").await;
    let address = f
        .insert(
            "global",
            fields["address"],
            &[(fields["company"], link(customer))],
        )
        .await;
    let seller = f
        .insert(
            "global",
            "einvoice_adresar",
            &[
                (fields["company"], link(party("Seller").await)),
                (fields["account"], text("SK3112000000198742637541")),
                ("Currency code", text("EUR")),
            ],
        )
        .await;
    let date = Cell::Temporal("2026-12-01".into());
    let order = async |order: &str, number: &str| {
        f.insert(
            YEAR,
            fields["order"],
            &[
                (fields["order_number"], text(order)),
                (fields["number"], text(number)),
                (fields["buyer"], link(address)),
                (fields["date"], date.clone()),
            ],
        )
        .await
    };
    let source = order("1508", "2601").await;
    let add = async |source: i64, name: &str, rate: i64| {
        let item = f
            .insert(YEAR, fields["item_table"], &[(fields["item"], text(name))])
            .await;
        let card = f
            .insert(
                YEAR,
                fields["card"],
                &[
                    (fields["item_link"], link(item)),
                    (fields["card_link"], text(name)),
                    (fields["price"], money("2.00")),
                    (fields["rate"], Cell::Decimal(rate.into())),
                ],
            )
            .await;
        f.insert(
            YEAR,
            fields["line"],
            &[
                (fields["order_number"], link(source)),
                (fields["card_link"], link(card)),
                (fields["quantity"], Cell::Decimal(dec!(1))),
            ],
        )
        .await
    };
    let first = add(source, "Pero", 23).await;
    let second = add(source, "Papier", 23).await;
    let third = add(source, "Kniha", 5).await;
    let mut request = api::ReviewRequest {
        profile: YEAR.into(),
        connection: saved.name,
        source,
        ..Default::default()
    };
    let missing = f.preview(&request).await.unwrap();
    assert!(target(&missing, "buyer").needs_choice);
    assert_eq!(target(&missing, "seller").row, seller);
    let buyer = f
        .insert(
            "global",
            "einvoice_adresar",
            &[(fields["company"], link(customer))],
        )
        .await;
    let multiple = f.preview(&request).await.unwrap();
    assert!(target(&multiple, "seller").needs_choice);
    assert!(target(&multiple, "seller").candidates.is_empty());
    request.answers.push(api::Answer {
        group: "document".into(),
        source_row: source,
        rows: [("seller".into(), seller)].into(),
        inputs: [("due".into(), Cell::Temporal("2027-01-02".into()).to_proto())].into(),
        ..Default::default()
    });
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(target(&preview, "buyer").row, buyer);
    assert!(preview.complete, "{preview:?}");
    let result = f.allow(&request, &preview).await.unwrap();
    let made = |table: &str| {
        result
            .rows
            .iter()
            .filter(|w| w.table.as_ref().unwrap().name == table)
            .collect::<Vec<_>>()
    };
    assert_eq!(made("einvoice_vat").len(), 2);
    assert_eq!(made("einvoice_lines").len(), 3);
    assert_eq!(made("einvoices").len(), 1);
    let invoice = made("einvoices")[0];
    let row = made("einvoice_lines")[0];
    let data = preset::stored_row(&f, invoice).await;
    assert_eq!(data["Number"], "2601");
    assert_eq!(data["Delivery date"], "2026-12-01");
    assert_eq!(data["Due date"], "2027-01-02");
    assert_eq!(
        data["Issue date"],
        jiff::Timestamp::now()
            .in_tz("Europe/Bratislava")
            .unwrap()
            .date()
            .to_string()
    );
    assert_eq!(data["Tax inclusive total"], "7.02");
    for (i, row) in made("einvoice_lines").into_iter().enumerate() {
        assert_eq!(preset::stored_row(&f, row).await["Line ID"], (i + 1).to_string());
    }
    let line = preset::stored_row(&f, row).await;
    assert_eq!(line["Item"], "Pero");
    assert_eq!(line["Unit"], "ks");
    assert_eq!(line["Unit price"], "2.00");
    for id in [first, second, third] {
        assert_eq!(get(&f, fields["line"], id).await.data[fields["state"]], "k");
    }
    assert!(f.allow(&request, &preview).await.is_err());
    let original = request.clone();
    request.answers.clear();
    assert!(f.preview(&request).await.unwrap().rows.is_empty());
    edit(
        &f,
        "einvoice_lines",
        row.row,
        &[("Unit price", money("2.50").to_proto().into())],
    )
    .await;
    let corrected = f.preview(&request).await.unwrap();
    assert!(
        target(&corrected, "line")
            .cells
            .iter()
            .any(|c| c.state() == api::CellState::Different && !c.accepted)
    );
    f.allow(&request, &corrected).await.unwrap();
    assert_eq!(preset::stored_row(&f, row).await["Unit price"], "2.50");
    assert!(warning(&f, invoice).await.source_changes.is_empty());
    edit(
        &f,
        fields["line"],
        first,
        &[
            (fields["unit_price"], CellWrite::manual(money("3.00").to_proto())),
            (fields["quantity"], Cell::Decimal(dec!(2)).to_proto().into()),
        ],
    )
    .await;
    let changed = f.preview(&request).await.unwrap();
    assert_eq!(
        target(&changed, "line")
            .cells
            .iter()
            .filter(|c| c.accepted)
            .count(),
        2
    );
    let changes = warning(&f, invoice).await;
    assert_eq!(changes.source_record.unwrap().row, source);
    assert!(!changes.source_changes_sha256.is_empty());
    let price = changes
        .source_changes
        .iter()
        .find(|v| v.what == "Pero, Unit price")
        .unwrap_or_else(|| panic!("{:?}", changes.source_changes));
    assert_eq!(price.before, Some(money("2.50").to_proto()));
    assert_eq!(price.after, Some(money("3.00").to_proto()));
    f.allow(&request, &changed).await.unwrap();
    assert_eq!(
        preset::stored_row(&f, invoice).await["Tax inclusive total"],
        "11.94"
    );
    edit(
        &f,
        fields["line"],
        third,
        &[(fields["rate"], CellWrite::manual(Cell::Decimal(dec!(23)).to_proto()))],
    )
    .await;
    let moved = f.preview(&request).await.unwrap();
    f.allow(&request, &moved).await.unwrap();
    assert_eq!(
        preset::stored_row(&f, invoice).await["Tax inclusive total"],
        "12.30"
    );
    let unused = made("einvoice_vat")[1];
    let mut conn = f.api.db.acquire().await.unwrap();
    assert!(
        write::revision(&mut conn, unused.table.as_ref().unwrap().id, unused.row)
            .await
            .unwrap()
            .is_none()
    );
    drop(conn);
    let extra = add(source, "Zošit", 19).await;
    let added = f.preview(&request).await.unwrap();
    assert_eq!(added.rows[0].state(), api::RowState::Waiting);
    f.allow(&request, &added).await.unwrap();
    assert_eq!(
        get(&f, fields["line"], extra).await.data[fields["state"]],
        "k"
    );
    delete(&f, fields["line"], extra).await.unwrap();
    let removed = f.preview(&request).await.unwrap();
    assert!(removed.rows[0].remove);
    assert!(!warning(&f, invoice).await.source_changes.is_empty());
    f.allow(&request, &removed).await.unwrap();
    let replacement = f.insert("global", "einvoice_adresar", &[
        (fields["company"], link(party("Replacement").await)),
    ]).await;
    edit(&f, "einvoices", invoice.row, &[("Buyer", link(replacement).to_proto().into())]).await;
    delete(&f, "einvoice_adresar", buyer).await.unwrap();
    assert!(f.preview(&request).await.unwrap().rows.is_empty());
    assert!(warning(&f, invoice).await.source_changes.is_empty());
    delete(&f, "einvoices", invoice.row).await.unwrap();
    let buyer = f.insert("global", "einvoice_adresar", &[(fields["company"], link(customer))]).await;
    assert_eq!(
        get(&f, fields["line"], first).await.data[fields["state"]],
        "e"
    );
    assert!(target(&f.preview(&request).await.unwrap(), "invoice").row == 0);
    let draft = f.preview(&original).await.unwrap();
    let again = f.allow(&original, &draft).await.unwrap();
    let recreated = again
        .rows
        .iter()
        .find(|r| r.table == invoice.table)
        .unwrap();
    let revision = get(&f, "einvoices", recreated.row).await.data["row_revision"].parse().unwrap();
    tables_data::operations::freeze_row(
        &f.api.db,
        "global",
        "einvoices",
        recreated.row,
        revision,
        Some(f.actor),
        "",
    )
    .await
    .unwrap();
    assert!(f.preview(&request).await.is_err());
    let mut tx = tables_data::write_transaction::begin(&f.api.db)
        .await
        .unwrap();
    let at = "2026-12-27T12:00:00Z".parse().unwrap();
    crate::capabilities::registry()
        .record_event(
            &mut tx,
            recreated.table.as_ref().unwrap().id,
            recreated.row,
            RecordEvent::Sealed {
                pool: f.api.db.pool(),
                at,
            },
        )
        .await
        .unwrap();
    tables_data::write_transaction::commit(tx, None)
        .await
        .unwrap();
    for id in [first, second, third] {
        assert_eq!(
            get(&f, fields["line"], id).await.data[fields["state"]],
            "fs"
        );
    }
    let posting = saved.groups[1].targets.last().unwrap();
    for written in again.rows.iter().filter(|w| w.table == posting.table) {
        let data = preset::stored_row(&f, written).await;
        assert_eq!(
            data[&posting.seal_date.as_ref().unwrap().name],
            "2026-12-27"
        );
    }
    assert!(delete(&f, fields["line"], first).await.is_err());

    // Another invoice numbers its lines from one, and a deleted source is reported.
    let source = order("1509", "2602").await;
    let only = add(source, "Guma", 23).await;
    request.source = source;
    request.answers = original.answers.clone();
    request.answers[0].source_row = source;
    request.answers[0].rows.clear();
    let preview = f.preview(&request).await.unwrap();
    assert_eq!(target(&preview, "seller").row, seller);
    let made = f.allow(&request, &preview).await.unwrap().rows;
    let row = |table: &str| made.iter().find(|w| w.table.as_ref().unwrap().name == table).unwrap();
    assert_eq!(preset::stored_row(&f, row("einvoice_lines")).await["Line ID"], "1");
    request.answers.clear();
    delete(&f, "einvoice_accounts", row("einvoice_accounts").row).await.unwrap();
    assert!(f.preview(&request).await.unwrap().rows.is_empty());
    delete(&f, "einvoice_lines", row("einvoice_lines").row).await.unwrap();
    assert!(!warning(&f, row("einvoices")).await.source_changes.is_empty());
    let preview = f.preview(&request).await.unwrap();
    let again = f.allow(&request, &preview).await.unwrap().rows;
    assert_eq!(again.iter().filter(|w| w.created).count(), 1);
    assert!(warning(&f, row("einvoices")).await.source_changes.is_empty());

    edit(&f, fields["order"], source, &[(fields["number"], Cell::Empty.to_proto().into())]).await;
    edit(&f, fields["line"], only, &[(fields["rate"], CellWrite::manual(Cell::Decimal(dec!(0)).to_proto()))]).await;
    let offered = f.preview(&request).await.unwrap();
    for (group, source_row, key) in [("document", source, "invoice"), ("items", only, "line")] {
        let target = target(&offered, key);
        let cell = target.cells.iter().find(|c| c.accepted).unwrap();
        request.answers.push(api::Answer {
            group: group.into(),
            source_row,
            declined: vec![api::Accepted {
                target: key.into(),
                row: target.row,
                column: cell.column.as_ref().unwrap().id,
                after: cell.after.clone(),
            }],
            ..Default::default()
        });
    }
    let declined = f.preview(&request).await.unwrap();
    assert!(declined.complete, "{declined:?}");
    assert!(declined.rows.iter().all(|r| r.questions.is_empty() && r.targets.iter().all(|t| t.key != "vat")));
    assert!(f.allow(&request, &declined).await.unwrap().rows.is_empty());
    request.answers.clear();
    // The draft keeps its buyer after the address is retired.
    let revision = get(&f, "einvoice_adresar", buyer).await.data["row_revision"].parse().unwrap();
    tables_data::operations::retire_row(
        &f.api.db, "global", "einvoice_adresar", buyer, revision, Some(f.actor), "", &f.api.indexer,
    )
    .await
    .unwrap();
    assert!(f.preview(&request).await.unwrap().rows.is_empty());

    let new_address = f.insert("global", fields["address"], &[
        (fields["company"], link(party("New customer").await)),
    ]).await;
    let change_buyer = rows::PutTableDataRequest {
        profile_name: YEAR.into(),
        table_name: fields["order"].into(),
        id: source,
        expected_revision: get(&f, fields["order"], source).await.data["row_revision"].parse().unwrap(),
        data: [(fields["buyer"].into(), link(new_address).to_proto().into())].into(),
    };
    let mut review = rows::OwnerMoveReview::default();
    for apply in [false, true] {
        let (_, preview) = tables_data::operations::owner_move::run(
            &f.api.db, &f.api.indexer, change_buyer.clone(), f.actor, "UTC", None,
            false, &[], None, review.clone(), apply,
        ).await.unwrap();
        review.preview_token = preview.preview_token;
    }
    let changes = warning(&f, row("einvoices")).await;
    assert!(changes.source_changes.iter().any(|c| c.after_display.contains("New customer")), "{changes:?}");
    delete(&f, fields["line"], only).await.unwrap();
    delete(&f, fields["order"], source).await.unwrap();
    let changes = warning(&f, row("einvoices")).await;
    assert_eq!(changes.source_record.unwrap().row, source);
    assert!(changes.source_changes.iter().all(|c| c.after.is_none()));
}
