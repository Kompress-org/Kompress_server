use super::*;
use crate::{
    catalog::shared::table_data_state::table_has_rows,
    modules::{
        connect_tables::{SetupService, setup},
        xml::{self, service},
    },
};
use api::connect_tables_setup_server::ConnectTablesSetup;
use common::proto::kompress::tables_data::GetTableDataRequest;
use std::collections::HashMap;
use uuid::Uuid;

fn question<'a>(preview: &'a api::Review, key: &str) -> &'a api::Question {
    preview
        .rows
        .iter()
        .flat_map(|row| &row.questions)
        .find(|q| q.key == key)
        .unwrap()
}

fn column(target: &api::Target, index: usize) -> &str {
    &target.pairs[index].column.as_ref().unwrap().name
}

async fn data(f: &Fixture, result: &api::Allowed, target: &api::Target) -> HashMap<String, String> {
    let written = result
        .rows
        .iter()
        .find(|row| row.table == target.table)
        .unwrap();
    stored_row(f, written).await
}

pub(super) async fn stored_row(f: &Fixture, written: &api::Written) -> HashMap<String, String> {
    tables_data::get_table_data(
        &f.api.db,
        GetTableDataRequest {
            profile_name: YEAR.into(),
            table_name: written.table.as_ref().unwrap().name.clone(),
            id: written.row,
        },
    )
    .await
    .unwrap()
    .data
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn source_warnings_follow_the_global_record_without_blocking_allow(pool: PgPool) {
    let (db, writer) = xml::tests::database::setup(&pool, &["connect_tables"]).await;
    let year = xml::tests::database::PROFILE;
    setup::tests::import(&db, "global", include_str!("../../../einvoicing/presets/sk_efaktura_peppol_bis3.json").into(), writer.actor).await;
    fixture::table(&db, year, "receipts", &[("Number", "text")]).await;
    let actor = fixture::reviewer(&db).await;
    let source = serde_json::json!({"name": "received_invoices", "global": true});
    let definition = serde_json::from_value(serde_json::json!({
        "profile_name": year, "name": "receive", "source": source,
        "groups": [{
            "key": "document", "main": "receipt", "link_back": {"name": "Original"},
            "targets": [{
                "key": "receipt", "table": {"name": "receipts"}, "can_create": true,
                "pairs": [{"column": {"name": "Number"}, "value": {"kind": {"Source": {"table": source, "name": "Number"}}}}]
            }]
        }]
    })).unwrap();
    let mut tx = db.begin().await.unwrap();
    setup::put(&mut tx, definition, "").await.unwrap();
    tx.commit().await.unwrap();
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let f = Fixture { api: ReviewService { db, indexer }, actor };
    let invoice = async |number: &str, seller: &str, scheme: &str| {
        f.insert("global", "received_invoices", &[
            ("Specification ID", text("urn:specification")), ("Business process", text("urn:process")),
            ("Number", text(number)), ("Seller name", text("Northwind")), ("Seller electronic address", text(seller)),
            ("Seller electronic address scheme", text(scheme)), ("Currency code", text("EUR")),
            ("Type code", text("380")), ("Tax inclusive total", outgoing::money("10.50")),
        ]).await
    };
    let review = api::ReviewRequest {
        profile_name: year.into(), connection: "receive".into(), source: invoice("Ab-7", "SK2020123456", "VAT").await,
        ..Default::default()
    };
    invoice("Ab-7", "SK2020123456", "0088").await;
    let first = f.preview(&review).await.unwrap();
    assert!(first.complete && first.warnings.is_empty());
    assert_eq!(first.display, "Ab-7 Northwind");
    let table = service::template(&f.api.db, "global", "Peppol invoice (received)").await.unwrap().scopes[0].table_id;
    sqlx::query("UPDATE table_definitions SET row_display_columns = ARRAY['Seller name'] WHERE id = $1")
        .bind(table).execute(&pool).await.unwrap();
    assert_eq!(f.preview(&review).await.unwrap().display, "Northwind");
    // Simulate an existing profile without configured labels and a renamed supplier column.
    sqlx::query("UPDATE table_definitions SET row_display_columns = '{}' WHERE id = $1")
        .bind(table).execute(&pool).await.unwrap();
    sqlx::query("UPDATE table_definition_columns SET display_name = 'Company' WHERE table_definition_id = $1 AND display_name = 'Seller name'")
        .bind(table).execute(&pool).await.unwrap();
    let existing = f.preview(&review).await.unwrap();
    assert_eq!(existing.display, first.display);
    assert_eq!(existing.rows[0].source.iter().filter(|field| field.in_display)
        .map(|field| field.name.as_str()).collect::<Vec<_>>(), ["Number", "Company"]);
    sqlx::query("UPDATE table_definition_columns SET display_name = 'Seller name' WHERE table_definition_id = $1 AND display_name = 'Company'")
        .bind(table).execute(&pool).await.unwrap();
    let other = invoice("  aB-7  ", " sk2020123456 ", " vat ").await;
    let next = f.preview(&review).await.unwrap();
    assert!(next.complete);
    assert_eq!(next.digest, first.digest);
    assert_eq!(next.warnings.len(), 1);
    let common::proto::kompress::common::record_warning::Kind::SimilarDocument(doc) =
        next.warnings[0].kind.as_ref().unwrap() else { panic!() };
    assert_eq!(doc.record_id, other);
    assert!(doc.received_at.is_none());
    assert_eq!(doc.total.as_ref().unwrap().amount, "10.50");
    for (seller, scheme) in [("   ", "VAT"), ("SK2020123456", "   ")] {
        let source = invoice("Ab-7", seller, scheme).await;
        invoice("Ab-7", seller, scheme).await;
        let blank = api::ReviewRequest { source, ..review.clone() };
        assert!(f.preview(&blank).await.unwrap().warnings.is_empty());
    }
    sqlx::query(
        "WITH receipt AS (
             INSERT INTO xml_imports (schema_id, table_id, mapping_name, outcome, record_id, xml, imported_by)
             SELECT id, $1, 'Peppol invoice (received)', 'exact', $2, '<Invoice/>', $3 FROM schemas WHERE name = 'global'
             RETURNING id, schema_id
         )
         INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, provider_approval, metadata,
                              xml, xml_sha256, receiver, import_id, received_by, settled_at)
         SELECT receipt.schema_id, channel.id, '73', $4, $6, '<Invoice/>', $5, '', receipt.id, $3, CURRENT_TIMESTAMP
         FROM receipt JOIN einvoicing_channels channel ON channel.schema_id = receipt.schema_id",
    ).bind(table).bind(review.source).bind(actor)
        .bind(common::proto::kompress::einvoicing::ProviderApproval::Rejected as i32)
        .bind(crate::digest::sha256_hex(b"<Invoice/>"))
        .bind(serde_json::json!({"invoiceWarnings": [{"code": "iban_changed", "message": "…5671"}]}))
        .execute(&pool).await.unwrap();
    let rejected = f.preview(&review).await.unwrap();
    assert!(rejected.warnings.iter().any(|w| matches!(
        &w.kind, Some(common::proto::kompress::common::record_warning::Kind::RejectedDocument(_))
    )));
    assert!(rejected.complete);
    assert_eq!(rejected.digest, next.digest);
    let check_saved = async || {
        use common::proto::kompress::common::{provider_warning::Code, record_warning::Kind};
        let preview = f.preview(&review).await.unwrap();
        assert!(preview.complete);
        assert!(preview.warnings.iter().any(|w| matches!(&w.kind,
            Some(Kind::ProviderWarning(warning)) if warning.code() == Code::IbanChanged && warning.message == "…5671"
        )));
        assert!(preview.warnings.iter().any(|w| matches!(&w.kind, Some(Kind::RejectedDocument(_)))));
        assert!(!preview.warnings.iter().any(|w| matches!(&w.kind, Some(Kind::SimilarDocument(_)))));
        preview
    };
    let change_path = async |from: &str, to: &str| {
        let changed = sqlx::query(
            "UPDATE xml_mapping_nodes node SET path = $3 FROM xml_mappings mapping
             WHERE mapping.id = node.mapping_id AND mapping.table_id = $1
               AND mapping.name = 'Peppol invoice (received)' AND node.path = $2",
        ).bind(table).bind(from).bind(to).execute(&pool).await.unwrap();
        assert!(changed.rows_affected() > 0);
    };
    for path in ["cbc:ID", "cac:AccountingSupplierParty/cac:Party/cbc:EndpointID",
        "cac:AccountingSupplierParty/cac:Party/cbc:EndpointID/@schemeID"] {
        change_path(path, "cbc:OtherID").await;
        check_saved().await;
        change_path("cbc:OtherID", path).await;
    }
    sqlx::query("UPDATE xml_mappings SET name = 'Incoming UBL' WHERE table_id = $1 AND name = 'Peppol invoice (received)'")
        .bind(table).execute(&pool).await.unwrap();
    check_saved().await;
    service::delete_mapping(&f.api.db, "global", "Incoming UBL").await.unwrap();
    let saved = check_saved().await;
    // Its postman can not be asked right before Allow. The person sees that and can still go on.
    use common::proto::kompress::common::{provider_warning::Code, record_warning::Kind};
    sqlx::query("UPDATE einvoicing_channels SET protocol = 'ipostar'").execute(&pool).await.unwrap();
    let recheck = api::ReviewRequest { recheck_warnings: true, ..review.clone() };
    let final_review = digital_postman::IPOSTAR_TRANSPORT.scope(
        |_, _| panic!("The connection has no key"), f.preview(&recheck),
    ).await.unwrap();
    let unchecked = |shown: &api::Review| shown.warnings.iter().any(|w| matches!(&w.kind, Some(Kind::UncheckedWarnings(_))));
    assert!(unchecked(&final_review) && !unchecked(&saved));
    assert_eq!((final_review.complete, &final_review.digest), (true, &saved.digest));
    assert_eq!(f.allow(&review, &final_review).await.unwrap().rows.len(), 1);
    // The postman finds something only after the document was taken over.
    sqlx::query("UPDATE e_inbox SET metadata = $1")
        .bind(serde_json::json!({"invoiceWarnings": [{"code": "new_supplier", "message": "New"}]}))
        .execute(&pool).await.unwrap();
    assert!(f.preview(&review).await.unwrap().warnings.iter().any(|w| matches!(&w.kind,
        Some(Kind::ProviderWarning(warning)) if warning.code() == Code::NewSupplier
    )));
}

#[sqlx::test(migrations = false)]
#[ignore = "requires the private fiscal blueprint supplied by CONNECT_ERP"]
#[serial_test::serial]
async fn receipt_connection_from_import_to_allow(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), receive_preset(pool))
        .await
        .unwrap();
}

async fn installed(pool: PgPool) -> (Fixture, xml::Writer, api::Connection) {
    let (db, writer) = xml::tests::database::setup(&pool, &[]).await;
    setup::tests::import_year(&db, writer.actor, YEAR, None).await;
    let admin: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'admin'")
        .fetch_one(&db)
        .await
        .unwrap();
    let actor = fixture::reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let setup = SetupService { db: db.clone() };
    let saved = setup
        .list_connections(request(
            admin,
            api::ConnectionsRequest {
                profile_name: YEAR.into(),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .connections
        .pop()
        .unwrap();
    assert!(!saved.follow);
    let put = api::PutConnectionRequest {
        connection: Some(saved.clone()),
        ..Default::default()
    };
    assert_eq!(
        setup
            .put_connection(request(actor, put))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let f = Fixture {
        api: ReviewService { db, indexer },
        actor,
    };
    (f, writer, saved)
}

async fn receive_preset(pool: PgPool) {
    let (f, writer, saved) = installed(pool).await;
    let db = &f.api.db;
    assert_eq!(
        saved.year_dates.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(),
        ["Delivery date", "Tax point date", "Issue date"]
    );
    assert!(saved.year_dates.iter().all(|column| column.id > 0 && column.table == saved.source));
    let group = &saved.groups[1];
    let firm = &saved.groups[0].targets[0];
    let [item, card, receipt] = group.targets.as_slice() else {
        panic!()
    };
    let template = service::template(db, "global", "Peppol invoice (received)")
        .await
        .unwrap();
    let invoice = async |xml: String| {
        let imported = service::import(db, &f.api.indexer, &writer, "global", &template, &xml)
            .await
            .unwrap();
        api::ReviewRequest {
            profile_name: YEAR.into(),
            connection: saved.name.clone(),
            source: imported.record.expect("imported invoice").record_id,
            ..Default::default()
        }
    };
    let xml = include_str!("../../../einvoicing/tests/database/ipostar/fixtures/foreign.xml")
        .replace("{DIC}", "2020000001")
        .replace(">AT<", ">CZ<")
        .replace("ATU12345678", "CZ12345678")
        .replacen("</a:PartyLegalEntity>", "<b:CompanyID>12345678</b:CompanyID></a:PartyLegalEntity>", 1)
        .replace("<a:TaxTotal>", "<a:Delivery><b:ActualDeliveryDate>2026-11-29</b:ActualDeliveryDate></a:Delivery><a:TaxTotal>")
        .replace("</b:Name>", "</b:Name><a:SellersItemIdentification><b:ID>A1</b:ID></a:SellersItemIdentification>")
        .replace("H87\">2", "XBX\">1")
        .replace(">20.00<", ">10.00<")
        .replace(">24.00<", ">12.30<")
        .replace(">4.00<", ">2.30<")
        .replace(">20</b:Percent>", ">23</b:Percent>");

    // The same eight digits identify a different Slovak firm in both tables.
    let slovak: i64 = sqlx::query_scalar(
        "INSERT INTO company_directory (schema_id, name, country_code, registration_number, tax_id)
         SELECT id, 'Slovak company', 'SK', '12345678', '2021234567' FROM schemas WHERE name = 'global' RETURNING id",
    ).fetch_one(db).await.unwrap();
    let sk_address = f
        .insert(
            "global",
            &firm.table.as_ref().unwrap().name,
            &[(column(firm, 0), link(slovak))],
        )
        .await;
    let sk = xml.replace(">CZ<", ">SK<").replace("CZ12345678", "");
    let ico = invoice(sk.replace("{NUMBER}", "SK-1")).await;
    let dic = invoice(
        sk.replace("{NUMBER}", "SK-2")
            .replace(
                "schemeID=\"0088\">9501101530003",
                "schemeID=\"0245\">2021234567",
            )
            .replace(">12345678<", ">98765432<"),
    )
    .await;
    for doc in [ico, dic] {
        let preview = f.preview(&doc).await.unwrap();
        let picked = target(&preview, "firm");
        assert_eq!(picked.row, sk_address);
        assert_eq!(picked.cells[0].after, Some(link(slovak).to_proto()));
    }

    let mut review = invoice(xml.replace("{NUMBER}", "Receipt-1")).await;
    let missing = f.preview(&review).await.unwrap();
    assert_eq!(target(&missing, "firm").row, 0);
    assert!(target(&missing, "firm").cells[0].missing);
    assert!(!missing.complete);
    sqlx::query(
        "INSERT INTO company_directory (schema_id, name, country_code, vat_id)
         SELECT id, 'Supplier', 'CZ', 'CZ12345678' FROM schemas WHERE name = 'global'",
    )
    .execute(db)
    .await
    .unwrap();

    let initial = f.preview(&review).await.unwrap();
    assert!(!initial.complete);
    assert!(target(&initial, "item").needs_choice);
    assert!(
        !initial.rows[1]
            .questions
            .iter()
            .any(|q| q.key.starts_with("item_"))
    );
    assert!(!target(&initial, "firm").cells[0].missing);
    review.answers.push(api::Answer {
        group: group.key.clone(),
        source_row: initial.rows[1].source_row,
        create: vec![item.key.clone()],
        inputs: [("pieces".into(), Cell::Decimal(dec!(96)).to_proto())].into(),
        ..Default::default()
    });
    let mut changed = review.clone();
    changed.answers[0].inputs.clear();
    changed.answers[0].typed.push(api::Typed {
        target: receipt.key.clone(),
        column: receipt.pairs[1].column.as_ref().unwrap().id,
        value: Some(Cell::Decimal(dec!(96)).to_proto()),
    });
    let overridden = f.preview(&changed).await.unwrap();
    assert!(!overridden.complete && question(&overridden, "pieces").missing);
    assert_eq!(target(&overridden, "receipt").cells[2].after, Some(Cell::Empty.to_proto()));
    let mut zero = review.clone();
    zero.answers[0].inputs.insert("pieces".into(), Cell::Decimal(dec!(0)).to_proto());
    let blocked = f.preview(&zero).await.unwrap();
    let price = &target(&blocked, "receipt").cells[2];
    assert!(!blocked.complete && price.missing && price.after == Some(Cell::Empty.to_proto()));
    let shown = f.preview(&review).await.unwrap();
    assert!(shown.complete, "{shown:?}");
    assert_eq!(
        question(&shown, "item_number").value,
        Some(Cell::Integer(1).to_proto())
    );
    assert_eq!(
        question(&shown, "item_name").value,
        Some(text("Stuhl").to_proto())
    );
    assert!(
        !table_has_rows(db.pool(), YEAR, &item.table.as_ref().unwrap().name)
            .await
            .unwrap()
    );
    let result = f.allow(&review, &shown).await.unwrap();
    assert_eq!(result.rows.len(), 5);
    let item_id = result
        .rows
        .iter()
        .find(|r| r.table == item.table && r.created)
        .unwrap()
        .row;
    let goods = data(&f, &result, item).await;
    assert_eq!(goods[column(item, 0)], "1");
    assert_eq!(goods[column(item, 1)], "Stuhl");
    let stored_card = data(&f, &result, card).await;
    assert_eq!(stored_card[column(card, 2)], "23");
    assert_eq!(stored_card[column(card, 4)], "2026-11-29");
    let stored = data(&f, &result, receipt).await;
    assert_eq!(
        stored[&group.link_back.as_ref().unwrap().name],
        initial.rows[1].source_row.to_string()
    );
    assert_eq!(stored[column(receipt, 1)], "96");
    let full = common::iso_money::money_from_decimal(dec!(10.00) / dec!(96), "EUR").unwrap();
    let unit_price = common::iso_money::money_text(&full);
    assert_eq!(stored[column(receipt, 2)], unit_price);
    assert!(target(&shown, "receipt").cells[2].unrounded.is_none());
    let price = money_column(&f, card, true).await;
    assert_eq!(stored_card[&price], unit_price);
    let value = money_column(&f, card, false).await;
    assert_eq!(stored_card[&value], "10.00");
    assert_eq!(stored[column(receipt, 3)], "2026-11-29");
    // The other money column is the total computed by the blueprint's script.
    let total = money_column(&f, receipt, false).await;
    assert_eq!(stored[&total], "10.00");

    let foreign = invoice(xml.replace("{NUMBER}", "USD-1").replace("EUR", "USD")).await;
    let foreign = f.preview(&foreign).await.unwrap();
    let unavailable = &target(&foreign, &receipt.key).cells[2];
    assert!(!foreign.complete && unavailable.missing && unavailable.after == Some(Cell::Empty.to_proto()));

    let same_unit = invoice(xml.replace("{NUMBER}", "Receipt-2")).await;
    let remembered = f.preview(&same_unit).await.unwrap();
    assert_eq!(target(&remembered, "item").row, item_id);
    assert_eq!(
        question(&remembered, "pieces").value,
        Some(Cell::Decimal(dec!(96)).to_proto())
    );

    let mut pieces = invoice(
        xml.replace("{NUMBER}", "Receipt-3")
            .replace("XBX\">1", "H87\">96")
            .replace("Stuhl", "Chair")
            .replace(">S<", ">AE<")
            .replace(">23</b:Percent>", ">0</b:Percent>")
            .replace(">12.30<", ">10.00<")
            .replace(">2.30<", ">0.00<"),
    )
    .await;
    let other = f.preview(&pieces).await.unwrap();
    assert!(target(&other, "item").needs_choice);
    assert_eq!(
        question(&other, "pieces").value,
        Some(Cell::Decimal(dec!(1)).to_proto())
    );
    pieces.answers.push(api::Answer {
        group: group.key.clone(),
        source_row: other.rows[1].source_row,
        rows: [(item.key.clone(), item_id)].into(),
        ..Default::default()
    });
    let no_rate = f.preview(&pieces).await.unwrap();
    assert!(target(&no_rate, "item").cells.is_empty());
    assert!(
        !no_rate.rows[1]
            .questions
            .iter()
            .any(|q| q.key.starts_with("item_"))
    );
    assert!(question(&no_rate, "vat").missing);
    assert!(!no_rate.complete);
    assert_eq!(
        f.allow(&pieces, &no_rate).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    pieces.answers[0]
        .inputs
        .insert("vat".into(), Cell::Decimal(dec!(19)).to_proto());
    let answered = f.preview(&pieces).await.unwrap();
    assert!(answered.complete);
    assert_eq!(
        question(&answered, "vat").value,
        Some(Cell::Decimal(dec!(19)).to_proto())
    );
    for column in [
        receipt.pairs[0].column.as_ref().unwrap(),
        group.link_back.as_ref().unwrap(),
    ] {
        let mut bad = pieces.clone();
        bad.answers[0].typed.push(api::Typed {
            target: receipt.key.clone(),
            column: column.id,
            value: Some(link(item_id).to_proto()),
        });
        assert_eq!(
            f.preview(&bad).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    let mut blank = pieces.clone();
    blank.answers[0].typed.push(api::Typed {
        target: receipt.key.clone(),
        column: receipt.pairs[2].column.as_ref().unwrap().id,
        value: Some(Cell::Empty.to_proto()),
    });
    assert_eq!(f.preview(&blank).await.unwrap(), answered);
    let price = Cell::Money(common::iso_money::money_from_strings("EUR", "1.10").unwrap());
    pieces.answers[0].typed.push(api::Typed {
        target: receipt.key.clone(),
        column: receipt.pairs[2].column.as_ref().unwrap().id,
        value: Some(price.to_proto()),
    });
    assert!(question(&f.preview(&pieces).await.unwrap(), "pieces").missing);
    pieces.answers[0].inputs.insert("pieces".into(), Cell::Decimal(dec!(1)).to_proto());
    let typed = f.preview(&pieces).await.unwrap();
    assert_ne!(typed.digest, answered.digest);
    assert_eq!(
        target(&typed, &receipt.key).cells[2].after,
        Some(price.to_proto())
    );
    let result = f.allow(&pieces, &typed).await.unwrap();
    assert_eq!(data(&f, &result, receipt).await[column(receipt, 2)], "1.10");
    assert!(result.rows.iter().all(|r| r.table != item.table));

    // Goods entered by hand before the invoice came, on a card with another VAT rate.
    let name = |target: &api::Target, i: usize| target.pairs[i].column.as_ref().unwrap().name.clone();
    let stock = &group.targets[1];
    let firm = target(&remembered, "firm").row;
    let by_hand = f.insert(YEAR, "Skladova_karta", &[
        (&name(stock, 0), link(item_id)), (&name(stock, 1), link(firm)), (&name(stock, 2), Cell::Decimal(dec!(19))),
    ]).await;
    let by_hand = f.insert(YEAR, "Prijem", &[
        (&name(receipt, 0), link(by_hand)), (&name(receipt, 1), Cell::Decimal(dec!(96))),
    ]).await;
    let mut same_unit = same_unit;
    let asked = f.preview(&same_unit).await.unwrap();
    assert!(!asked.complete && target(&asked, "receipt").needs_choice);
    assert_eq!(target(&asked, "receipt").candidates[0].row, by_hand);
    same_unit.answers.push(api::Answer {
        group: group.key.clone(),
        source_row: asked.rows[1].source_row,
        choice: api::Choice::Link.into(),
        main_rows: vec![by_hand],
        ..Default::default()
    });
    let linked = f.preview(&same_unit).await.unwrap();
    assert!(linked.complete);
    let rate = &target(&linked, "card").cells[2];
    assert_eq!(rate.state(), api::CellState::Different);
    assert!(!rate.accepted);
    assert_eq!(rate.before, Some(Cell::Decimal(dec!(19)).to_proto()));
    assert_eq!(rate.after, Some(Cell::Decimal(dec!(23)).to_proto()));

    let admin: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'admin'")
        .fetch_one(db).await.unwrap();
    let setup = SetupService { db: db.clone() };
    let mut changed = saved.clone();
    changed.groups[1].link_back = None;
    let put = api::PutConnectionRequest { connection: Some(changed), ..Default::default() };
    assert_eq!(setup.put_connection(request(admin, put)).await.unwrap_err().code(), Code::FailedPrecondition);
    let remove = api::DeleteConnectionRequest {
        profile_name: YEAR.into(),
        name: saved.name.clone(),
        revision: saved.revision,
    };
    assert_eq!(setup.delete_connection(request(admin, remove)).await.unwrap_err().code(), Code::FailedPrecondition);
}

async fn money_column(f: &Fixture, target: &api::Target, ledger: bool) -> String {
    use crate::table_definition::models::ColumnDeclaration;
    use common::money::MoneyRounding;
    let columns: sqlx::types::Json<Vec<ColumnDeclaration>> =
        sqlx::query_scalar("SELECT columns FROM active_table_definitions WHERE id = $1")
            .bind(target.table.as_ref().unwrap().id)
            .fetch_one(&f.api.db)
            .await
            .unwrap();
    columns
        .0
        .into_iter()
        .find(|c| {
            c.field_type.is_money()
                && c.quantity_ledger == ledger
                && (ledger || MoneyRounding::try_from(c.rounding).unwrap() == MoneyRounding::HalfUp)
        })
        .unwrap()
        .name
}

#[sqlx::test(migrations = false)]
#[ignore = "requires the private fiscal blueprint supplied by CONNECT_ERP"]
#[serial_test::serial]
async fn whole_invoice_discount_reaches_the_receipts(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), discounts(pool))
        .await
        .unwrap();
}

async fn discounts(pool: PgPool) {
    let (f, writer, saved) = installed(pool).await;
    let db = &f.api.db;
    let group = &saved.groups[1];
    let item = &group.targets[0];
    let receipt = &group.targets[2];
    let total = money_column(&f, receipt, false).await;
    let item_id = f
        .insert(
            YEAR,
            &item.table.as_ref().unwrap().name,
            &[(column(item, 1), text("Chair"))],
        )
        .await;
    sqlx::query(
        "INSERT INTO company_directory (schema_id, name, country_code, vat_id)
         SELECT id, 'Supplier', 'AT', 'ATU12345678' FROM schemas WHERE name = 'global'",
    )
    .execute(db)
    .await
    .unwrap();
    let template = service::template(db, "global", "Peppol invoice (received)")
        .await
        .unwrap();

    let original = include_str!("../../../einvoicing/tests/database/ipostar/fixtures/foreign.xml");
    let (header, _) = original.split_once("<a:InvoiceLine>").unwrap();
    for (number, rate, amounts, expected) in [
        (
            "Discount",
            "<b:Percent>23</b:Percent>",
            [(60, 23), (40, 23), (10, 5)],
            ["54.00", "36.00", "10.00"],
        ),
        ("Thirds", "", [(10, 23); 3], ["6.67", "6.66", "6.67"]),
    ] {
        let changes = format!(
            r#"
          <a:AllowanceCharge>
            <b:ChargeIndicator>false</b:ChargeIndicator><b:Amount currencyID="EUR">10.00</b:Amount>
            <a:TaxCategory><b:ID>S</b:ID>{rate}<a:TaxScheme><b:ID>VAT</b:ID></a:TaxScheme></a:TaxCategory>
          </a:AllowanceCharge>
          <a:AllowanceCharge>
            <b:ChargeIndicator>true</b:ChargeIndicator><b:Amount currencyID="EUR">5.00</b:Amount>
            <a:TaxCategory><b:ID>S</b:ID><b:Percent>23</b:Percent><a:TaxScheme><b:ID>VAT</b:ID></a:TaxScheme></a:TaxCategory>
          </a:AllowanceCharge>
          <a:TaxTotal>"#
        );
        let mut xml = header
            .replace("{DIC}", "2020000001")
            .replace("{NUMBER}", number)
            .replace("<a:TaxTotal>", &changes);
        for (i, (amount, rate)) in amounts.into_iter().enumerate() {
            xml.push_str(&format!(r#"
              <a:InvoiceLine><b:ID>L{i}</b:ID><b:InvoicedQuantity unitCode="H87">1</b:InvoicedQuantity>
                <b:LineExtensionAmount currencyID="EUR">{amount}.00</b:LineExtensionAmount>
                <a:Item><b:Name>Chair {i}</b:Name>
                  <a:SellersItemIdentification><b:ID>Chair</b:ID></a:SellersItemIdentification>
                  <a:ClassifiedTaxCategory><b:ID>S</b:ID><b:Percent>{rate}</b:Percent><a:TaxScheme><b:ID>VAT</b:ID></a:TaxScheme></a:ClassifiedTaxCategory>
                </a:Item>
              </a:InvoiceLine>"#));
        }
        xml.push_str("</Invoice>");
        let imported = service::import(db, &f.api.indexer, &writer, "global", &template, &xml)
            .await
            .unwrap();
        let mut request = api::ReviewRequest {
            profile_name: YEAR.into(),
            connection: saved.name.clone(),
            source: imported.record.unwrap().record_id,
            ..Default::default()
        };
        let preview = f.preview(&request).await.unwrap();
        for row in preview.rows.iter().filter(|row| row.group == group.key) {
            let mut answer = api::Answer {
                group: group.key.clone(),
                source_row: row.source_row,
                ..Default::default()
            };
            if !rate.is_empty() && request.answers.len() < 2 {
                answer.create.push(item.key.clone());
            } else if rate.is_empty() && request.answers.is_empty() {
                answer.rows.insert(item.key.clone(), item_id);
            }
            request.answers.push(answer);
        }
        let shown = f.preview(&request).await.unwrap();
        assert!(shown.complete);
        if !rate.is_empty() {
            let part = api::Field {
                in_display: false,
                name: "Zľava z celej faktúry".into(),
                value: Some(
                    Cell::Money(common::iso_money::money_from_strings("EUR", "-6.00").unwrap())
                        .to_proto(),
                ),
            };
            assert!(shown.rows[1].source.contains(&part));
            assert!(
                !shown.rows[3]
                    .source
                    .iter()
                    .any(|field| field.name == part.name)
            );
            let mut boxes = request.clone();
            boxes.answers[0].inputs.insert("pieces".into(), Cell::Decimal(dec!(96)).to_proto());
            let boxes = f.preview(&boxes).await.unwrap();
            assert_eq!(boxes.rows[2].questions.iter().find(|q| q.key == "pieces").unwrap().value,
                Some(Cell::Decimal(dec!(96)).to_proto()));
            let mut skipped = request.clone();
            skipped.answers[1].choice = api::Choice::LeaveOut.into();
            let skipped = f.preview(&skipped).await.unwrap();
            assert!(skipped.rows[1].source.contains(&part));
            assert!(
                skipped.rows[2].source.contains(&api::Field {
                    in_display: false,
                    name: part.name,
                    value: Some(
                        Cell::Money(common::iso_money::money_from_strings("EUR", "-4.00").unwrap())
                            .to_proto()
                    ),
                })
            );
        }
        let allowed = f.allow(&request, &shown).await.unwrap();
        let created = |table: &Option<api::Table>| {
            allowed.rows.iter().filter(|w| w.created && &w.table == table).count()
        };
        if !rate.is_empty() {
            assert_eq!(created(&item.table), 1);
            assert_eq!(created(&item.remember.as_ref().unwrap().table), 1);
        } else {
            assert_eq!(created(&item.table), 0);
            assert!(shown.rows.iter().flat_map(|r| &r.targets)
                .filter(|t| t.key == item.key).all(|t| t.row == item_id));
        }
        let mut totals = vec![];
        for written in &allowed.rows {
            if written.table == receipt.table {
                totals.push(stored_row(&f, written).await[&total].clone());
            }
        }
        assert_eq!(totals, expected);
    }
}
