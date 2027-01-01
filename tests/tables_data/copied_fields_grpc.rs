use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::{
    CopiedFieldAction, CopiedFieldSelection, CopiedFieldsRequest, tables_data_server::TablesData,
};
use server::auth::rbac;
use server::tables_data::grpc::TablesDataService;
use tonic::Code;

use super::{actor, assert_code, authenticated, reload_permissions};
use super::super::lifecycle_policy_test::{Fixture, column, copied, integer, ledger_goods, projected, text};
use crate::common::{automatic_cell, decimal_cell, link_cell, manual_cell, money_cell, temporal_cell};

fn choose(column: &str, action: CopiedFieldAction) -> CopiedFieldSelection {
    CopiedFieldSelection { column: column.into(), action: action as i32 }
}

async fn review(f: &Fixture, id: i64, column: &str, action: CopiedFieldAction) -> CopiedFieldsRequest {
    CopiedFieldsRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id,
        expected_revision: f.revision("lines", id).await,
        selections: vec![choose(column, action)], preview_token: String::new(),
    }
}

async fn prod10_card() -> (Fixture, i64) {
    stock_card("rok_2017_prod10.kompress-profile.json", vec![]).await
}

async fn prod11_card() -> (Fixture, i64) {
    use common::proto::kompress::common::{CellValue, cell_value::Kind};
    // Both ledger inputs are absent until the new card has been inserted.
    let empty = CellValue { kind: Some(Kind::Empty(Default::default())) };
    stock_card("rok_2017_prod11.kompress-profile.json", vec![("Hodnota", empty)]).await
}

async fn stock_card(file: &str, mut fields: Vec<(&str, common::proto::kompress::common::CellValue)>) -> (Fixture, i64) {
    use crate::table_definition::portable_profile_blueprint_test::import_rok2017_profile;
    let mut f = Fixture::new().await;
    let (profile, suggestions) = import_rok2017_profile(&f.pool, file).await;
    assert!(suggestions.is_empty(), "{file} already uses copied values: {suggestions:?}");
    f.profile = profile;
    let product = f.post("Sk_Osnova", vec![("C.Tovaru", integer(1)), ("Tovar", text("Bolt"))]).await.unwrap();
    fields.extend([
        ("C.Karty", text("A")), ("C.Tovaru", link_cell(product)), ("Sarza", text("B1")),
        ("Balenie", text("12")), ("PC", money_cell("10.00", "EUR")), ("DPH %", decimal_cell("20")),
    ]);
    let card = f.post("Skladova_karta", fields).await.unwrap();
    (f, card)
}

async fn stock_receipt(f: &Fixture, card: i64) -> i64 {
    f.post("Prijem", vec![
        ("Karta", link_cell(card)), ("Pocet_MJ", decimal_cell("10")),
        ("Cena", money_cell("8.00", "EUR")), ("Spolu", money_cell("80.00", "EUR")),
    ]).await.unwrap()
}

async fn refresh_copy(
    f: &Fixture, table: &str, id: i64, column: &str,
) -> common::proto::kompress::tables_data::CopiedField {
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = CopiedFieldsRequest {
        profile_name: f.profile.clone(), table_name: table.into(), id,
        expected_revision: f.revision(table, id).await,
        selections: vec![choose(column, CopiedFieldAction::Refresh)], preview_token: String::new(),
    };
    let preview = service.preview_copied_fields(authenticated(writer, request.clone())).await.unwrap().into_inner();
    request.preview_token = preview.preview_token;
    service.apply_copied_fields(authenticated(writer, request)).await.unwrap();
    preview.fields.into_iter().find(|field| field.column == column).unwrap()
}

#[tokio::test]
#[serial_test::serial(db)]
async fn duplicate_and_refresh_show_the_register_name_and_keep_the_stored_choice() {
    use common::proto::kompress::tables_data::RecordDuplicateRequest;
    let f = Fixture::new().await;
    crate::common::enable_profile_modules(&f.pool, &f.profile, &["company_directory", "companies_sk", "companies_cz"]).await;
    f.define("adresar", vec![column("Firma", "link(company_directory)")]).await;
    f.define("lines", vec![
        column("Buyer", "link(adresar)"),
        projected("Firma", "Buyer", "Firma", LinkMode::Copied),
    ]).await;
    let sk = text("Slovakia (RPO)");
    let cz = text("Czechia (ARES)");
    let buyer = f.post("adresar", vec![("Firma source", sk.clone())]).await.unwrap();
    let line = f.post("lines", vec![("Buyer", link_cell(buyer))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let duplicate = service.preview_record_duplicate(authenticated(writer, RecordDuplicateRequest {
        profile_name: f.profile.clone(), table_name: "adresar".into(),
        id: buyer, expected_revision: f.revision("adresar", buyer).await,
        data: common::cell_input::value_writes([("Firma source".into(), cz.clone())]),
        ..Default::default()
    })).await.unwrap().into_inner();
    // The person chose the register by its name. The preview lists only what the program changes.
    assert_eq!(duplicate.rows.len(), 1);
    assert!(duplicate.rows[0].changes.iter().all(|c| c.column != "Firma source"));

    f.put("adresar", buyer, vec![("Firma source", cz.clone())]).await.unwrap();
    let mut request = review(&f, line, "Firma", CopiedFieldAction::Refresh).await;
    let preview = service.preview_copied_fields(authenticated(writer, request.clone())).await.unwrap().into_inner();
    let change = preview.changes.iter().find(|c| c.column == "Firma source").unwrap();
    assert_eq!(change.before, Some(sk));
    assert_eq!(change.after, Some(cz));
    assert_eq!(f.read("lines", line, "Firma source").await, "Slovakia (RPO)");
    request.preview_token = preview.preview_token;
    service.apply_copied_fields(authenticated(writer, request)).await.unwrap();
    assert_eq!(f.read("lines", line, "Firma source").await, "Czechia (ARES)");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn prod10_issue_keeps_price_and_batch_independent_and_reposts_the_effective_total() {
    use common::proto::kompress::table_definition::GetProfileDetailsRequest;
    let (f, card) = prod10_card().await;
    let tables = server::table_definition::get_profile_details(&f.pool, crate::common::superadmin_request(
        GetProfileDetailsRequest { profile_name: f.profile.clone() },
    )).await.unwrap().into_inner().tables;
    let issue = tables.iter().find(|table| table.name == "Vydaj").unwrap();
    let field = |name: &str| issue.columns.iter().find(|column| column.name == name).unwrap();
    assert_eq!(field("Karta").link_mode, LinkMode::Copied as i32);
    assert_eq!(field("C.Tovaru").linked_value.as_ref().unwrap().mode, LinkMode::Copied as i32);
    let description = field("Tovar").linked_value.as_ref().unwrap();
    assert_eq!(description.link_column, "C.Tovaru");
    assert_eq!(description.mode, LinkMode::Lookup as i32);
    for (column, source) in [("Sarza", "Sarza"), ("Cena", "PC")] {
        let copy = field(column).linked_value.as_ref().unwrap();
        assert_eq!(copy.link_column, "Karta");
        assert_eq!(copy.source_column, source);
        assert_eq!(copy.mode, LinkMode::Copied as i32);
        assert!(copy.overridable);
    }

    stock_receipt(&f, card).await;
    let id = f.post("Vydaj", vec![
        ("Karta", link_cell(card).into()), ("Pocet_MJ", decimal_cell("2").into()), ("Cena", manual_cell(money_cell("10.00", "EUR"))),
        ("Spolu", money_cell("20.00", "EUR").into()),
    ]).await.unwrap();
    f.put("Skladova_karta", card, vec![("PC", money_cell("12.00", "EUR")), ("Sarza", text("B2"))]).await.unwrap();
    let revision = f.revision("Vydaj", id).await;
    let disagreement = f.put("Vydaj", id, vec![
        ("Cena", automatic_cell()), ("Pocet_MJ", decimal_cell("3").into()),
        ("Spolu", money_cell("36.00", "EUR").into()),
    ]).await.unwrap_err();
    assert_eq!(disagreement.code(), Code::FailedPrecondition);
    assert_eq!(
        disagreement.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
        common::grpc_error::COMPUTED_VALUE_MISMATCH_REASON,
    );
    assert_eq!(f.revision("Vydaj", id).await, revision);
    assert_eq!(f.read("Skladova_karta", card, "Pocet_MJ").await, "8");
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "60.00");
    let price = refresh_copy(&f, "Vydaj", id, "Cena").await;
    assert_eq!(price.copied, Some(money_cell("10.00", "EUR")));
    assert_eq!(price.manual, price.copied);
    assert_eq!(price.latest, Some(money_cell("12.00", "EUR")));
    assert_eq!(f.read("Vydaj", id, "Sarza").await, "B1");
    assert_eq!(f.read("Vydaj", id, "Spolu").await, "20.00");
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "60.00");
    f.put("Vydaj", id, vec![("Cena", automatic_cell()), ("Spolu", money_cell("24.00", "EUR").into())]).await.unwrap();
    assert_eq!(f.read("Vydaj", id, "Cena").await, "12.00");
    assert_eq!(f.read("Vydaj", id, "Spolu").await, "24.00");
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "56.00");
    assert_eq!(f.read("Skladova_karta", card, "Pocet_MJ").await, "8");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn prod10_order_keeps_transaction_terms_while_descriptions_follow_the_catalog() {
    use common::proto::kompress::table_definition::GetProfileDetailsRequest;
    let (f, card) = prod10_card().await;
    let tables = server::table_definition::get_profile_details(&f.pool, crate::common::superadmin_request(
        GetProfileDetailsRequest { profile_name: f.profile.clone() },
    )).await.unwrap().into_inner().tables;
    let item = tables.iter().find(|table| table.name == "Tovar").unwrap();
    assert_eq!(item.owner_link_column.as_deref(), Some("C.Zakazky"));
    let field = |name: &str| item.columns.iter().find(|column| column.name == name).unwrap();
    for link in ["C.Zakazky", "C.Karty"] {
        assert_eq!(field(link).link_mode, LinkMode::Lookup as i32);
    }
    for column in ["C.Tovaru", "Tovar", "Dodavatel", "Odberatel"] {
        assert_eq!(field(column).linked_value.as_ref().unwrap().mode, LinkMode::Lookup as i32);
    }
    for column in ["JNC", "JPC", "DPH %", "Sarza", "Ks v Kart"] {
        let copy = field(column).linked_value.as_ref().unwrap();
        assert_eq!(copy.mode, LinkMode::Copied as i32);
        assert_eq!(copy.overridable, matches!(column, "JPC" | "DPH %"));
    }

    stock_receipt(&f, card).await;
    let order = f.post("Zakazka", vec![("C.Zakazky", text("Z2"))]).await.unwrap();
    let line = f.post("Tovar", vec![
        ("C.Zakazky", link_cell(order).into()), ("C.Karty", link_cell(card).into()),
        ("PocetMJ", decimal_cell("1").into()), ("NC", money_cell("8.00", "EUR").into()),
        ("JPC", manual_cell(money_cell("9.00", "EUR"))), ("DPH %", manual_cell(decimal_cell("15"))),
    ]).await.unwrap();
    let product = f.read("Skladova_karta", card, "C.Tovaru").await.parse::<i64>().unwrap();
    f.put("Sk_Osnova", product, vec![("Tovar", text("Steel bolt"))]).await.unwrap();
    f.put("Skladova_karta", card, vec![
        ("Sarza", text("B2")), ("Balenie", text("24")),
        ("PC", money_cell("11.00", "EUR")), ("DPH %", decimal_cell("23")),
    ]).await.unwrap();
    assert_eq!(f.read("Tovar", line, "Tovar").await, "Steel bolt");
    assert_eq!(f.read("Tovar", line, "Sarza").await, "B1");
    assert_eq!(f.read("Tovar", line, "Ks v Kart").await, "12");
    use super::super::lifecycle_policy_test::{field as captured, linked, save_named};
    let revision = f.revision("Tovar", line).await;
    let version = save_named(&f.pool, &f.profile, "Tovar", line, revision).await.unwrap();
    let snapshot = f.graph("Tovar", line, version).await;
    let root = &snapshot.members[0];
    assert_eq!(captured(root, "JPC"), money_cell("9.00", "EUR"));
    assert_eq!(captured(root, "Sarza"), text("B1"));
    assert_eq!(captured(linked(&snapshot, root, "C.Karty", true), "PC"), money_cell("11.00", "EUR"));
    assert_eq!(captured(linked(&snapshot, root, "JPC", true), "PC"), money_cell("10.00", "EUR"));
    assert_eq!(f.revision("Tovar", line).await, revision);
    assert_eq!(f.read("Tovar", line, "Sarza").await, "B1");
    assert_eq!(f.read("Tovar", line, "Ks v Kart").await, "12");
    let price = refresh_copy(&f, "Tovar", line, "JPC").await;
    assert_eq!(price.copied, Some(money_cell("10.00", "EUR")));
    assert_eq!(price.latest, Some(money_cell("11.00", "EUR")));
    assert_eq!(price.after, Some(money_cell("9.00", "EUR")));
    // Refreshing one copied field points to the exact state that supplied
    // the snapshot's live card. The manual price hides that new copy.
    let live_card = root.relations.iter().find(|r| {
        !r.incoming && !r.baseline && r.column == "C.Karty"
    }).unwrap().member_index;
    let (reviewed, accepted): (i64, i64) = sqlx::query_as(
        "SELECT member.state_id, (COALESCE(
                    p.positions -> ('$field:' || link.version_column_name || ':' || output.physical_name),
                    p.positions -> link.version_column_name) ->> 'state')::bigint
         FROM record_versions v JOIN record_version_members member ON member.snapshot_id = v.id
         JOIN table_row_link_positions p ON p.table_definition_id = v.table_id AND p.row_id = v.row_id
         JOIN table_definition_columns output ON output.table_definition_id = v.table_id AND output.display_name = 'JPC'
         JOIN table_definition_link_projections term ON term.output_column_id = output.id
         JOIN table_definition_links link ON link.column_id = term.link_column_id
         WHERE v.table_id = $1 AND v.row_id = $2 AND v.number = $3 AND member.ordinal = $4",
    ).bind(root.table_id).bind(line).bind(version).bind(live_card as i32)
        .fetch_one(&*f.pool).await.unwrap();
    assert_eq!(accepted, reviewed);
    assert_eq!(f.read("Tovar", line, "JPC").await, "9.00");
    let tax = refresh_copy(&f, "Tovar", line, "DPH %").await;
    assert_eq!(tax.copied, Some(decimal_cell("20")));
    assert_eq!(tax.after, Some(decimal_cell("15")));
    refresh_copy(&f, "Tovar", line, "Sarza").await;
    assert_eq!(f.read("Tovar", line, "Sarza").await, "B2");
    assert_eq!(f.read("Tovar", line, "Ks v Kart").await, "12");
    assert_eq!(f.graph("Tovar", line, version).await, snapshot);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn prod10_receipt_correction_keeps_the_order_cost_at_its_copied_movement_until_refresh() {
    let (f, card) = prod10_card().await;
    assert_eq!(f.read("Skladova_karta", card, "Nakupna_cena").await, "0.00");
    let receipt = stock_receipt(&f, card).await;
    assert_code(f.post("Prijem", vec![
        ("Karta", link_cell(card)), ("Pocet_MJ", decimal_cell("1")),
        ("Cena", money_cell("7.00", "EUR")), ("Spolu", money_cell("7.00", "EUR")),
    ]).await, Code::AlreadyExists);
    assert_eq!(f.read("Skladova_karta", card, "Nakupna_cena").await, "8.00");
    let order = f.post("Zakazka", vec![("C.Zakazky", text("Z1"))]).await.unwrap();
    let line = f.post("Tovar", vec![
        ("C.Zakazky", link_cell(order)), ("C.Karty", link_cell(card)),
        ("PocetMJ", decimal_cell("3")), ("NC", money_cell("24.00", "EUR")),
    ]).await.unwrap();
    f.put("Prijem", receipt, vec![
        ("Cena", money_cell("9.00", "EUR")), ("Spolu", money_cell("90.00", "EUR")),
    ]).await.unwrap();
    assert_eq!(f.read("Skladova_karta", card, "Nakupna_cena").await, "9.00");
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "90.00");
    assert_eq!(f.read("Tovar", line, "JNC").await, "8.00");
    assert_eq!(f.read("Tovar", line, "NC").await, "24.00");

    let cost = refresh_copy(&f, "Tovar", line, "JNC").await;
    assert!(cost.source_entry_id.is_some());
    assert!(cost.latest_entry_id.is_some());
    assert_ne!(cost.source_entry_id, cost.latest_entry_id);
    assert_eq!(cost.copied, Some(money_cell("8.00", "EUR")));
    assert_eq!(cost.after, Some(money_cell("9.00", "EUR")));
    assert_eq!(f.read("Tovar", line, "JNC").await, "9.00");
    assert_eq!(f.read("Tovar", line, "NC").await, "27.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn prod11_allows_advance_orders_and_rejects_physical_overdraws_atomically() {
    let (f, card) = prod11_card().await;
    let order = f.post("Zakazka", vec![("C.Zakazky", text("Z1"))]).await.unwrap();
    f.post("Tovar", vec![
        ("C.Zakazky", link_cell(order)), ("C.Karty", link_cell(card)),
        ("PocetMJ", decimal_cell("12")), ("NC", money_cell("0.00", "EUR")),
    ]).await.unwrap();
    assert_eq!(f.read("Skladova_karta", card, "Pocet_MJ").await, "0");

    let issue = |qty, total| vec![
        ("Karta", link_cell(card)), ("Pocet_MJ", decimal_cell(qty)), ("Spolu", money_cell(total, "EUR")),
    ];
    let overdraw = |error: tonic::Status| {
        assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-ledger-negative-balance");
    };
    overdraw(f.post("Vydaj", issue("1", "10.00")).await.unwrap_err());
    let receipt = stock_receipt(&f, card).await;
    let id = f.post("Vydaj", issue("10", "100.00")).await.unwrap();
    overdraw(f.put("Vydaj", id, vec![
        ("Pocet_MJ", decimal_cell("11")), ("Spolu", money_cell("110.00", "EUR")),
    ]).await.unwrap_err());
    overdraw(f.put("Prijem", receipt, vec![
        ("Pocet_MJ", decimal_cell("9")), ("Spolu", money_cell("72.00", "EUR")),
    ]).await.unwrap_err());
    overdraw(f.delete("Prijem", receipt).await.unwrap_err());
    assert_eq!(f.read("Vydaj", id, "Pocet_MJ").await, "10");
    assert_eq!(f.read("Prijem", receipt, "Pocet_MJ").await, "10");
    assert_eq!(f.read("Skladova_karta", card, "Pocet_MJ").await, "0");
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "0.00");
    f.delete("Vydaj", id).await.unwrap();
    assert_eq!(f.read("Skladova_karta", card, "Pocet_MJ").await, "10");
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "80.00");

    let (first, second) = tokio::join!(
        f.post("Vydaj", issue("6", "60.00")),
        f.post("Vydaj", issue("6", "60.00")),
    );
    match (first, second) {
        (Ok(_), Err(error)) | (Err(error), Ok(_)) => overdraw(error),
        results => panic!("only one issue should fit the available stock: {results:?}"),
    }
    assert_eq!(f.read("Skladova_karta", card, "Pocet_MJ").await, "4");
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "32.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn prod11_values_remaining_units_at_receipt_cost_independently_of_sale_price() {
    let (f, card) = prod11_card().await;
    let receipt = stock_receipt(&f, card).await;
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "80.00");
    let id = f.post("Vydaj", vec![
        ("Karta", link_cell(card).into()), ("Pocet_MJ", decimal_cell("3").into()),
        ("Cena", manual_cell(money_cell("12.00", "EUR"))), ("Spolu", money_cell("36.00", "EUR").into()),
    ]).await.unwrap();
    assert_eq!(f.read("Skladova_karta", card, "Pocet_MJ").await, "7");
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "56.00");
    f.put("Vydaj", id, vec![
        ("Cena", automatic_cell()), ("Spolu", money_cell("30.00", "EUR").into()),
    ]).await.unwrap();
    assert_eq!(f.read("Vydaj", id, "Spolu").await, "30.00");
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "56.00");

    f.put("Prijem", receipt, vec![
        ("Cena", money_cell("9.00", "EUR")), ("Spolu", money_cell("90.00", "EUR")),
    ]).await.unwrap();
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "63.00");
    assert_eq!(f.read("Vydaj", id, "Spolu").await, "30.00");
    f.put("Vydaj", id, vec![
        ("Pocet_MJ", decimal_cell("9.5")), ("Spolu", money_cell("95.00", "EUR")),
    ]).await.unwrap();
    assert_eq!(f.read("Skladova_karta", card, "Hodnota").await, "4.50");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_price_entered_the_same_as_its_copy_is_not_an_override_and_follows_a_refresh() {
    use common::proto::kompress::common::{CellValue, Empty, cell_value::Kind};
    let empty = || CellValue { kind: Some(Kind::Empty(Empty {})) };
    let price = || money_cell("100.00", "EUR");
    let f = Fixture::new().await;
    let mut amount = column("amount", "money");
    amount.currency = "EUR".into();
    f.define("products", vec![amount]).await;
    let mut purchase = projected("purchase", "product", "amount", LinkMode::Copied);
    purchase.linked_value.as_mut().unwrap().overridable = true;
    f.define("lines", vec![copied("product", "products"), purchase]).await;
    let product = f.post("products", vec![("amount", price())]).await.unwrap();
    let line = |value: common::proto::kompress::common::CellWrite| vec![("product", link_cell(product).into()), ("PURCHASE", value)];
    let same = f.post("lines", line(manual_cell(price()))).await.unwrap();
    let automatic = f.post("lines", line(automatic_cell())).await.unwrap();
    let edited = f.post("lines", vec![("product", link_cell(product))]).await.unwrap();
    // Entered as another price first and then back as the copied one.
    f.put("lines", edited, vec![("purchase", manual_cell(money_cell("99.00", "EUR")))]).await.unwrap();
    let revision = f.revision("lines", edited).await;
    f.put("lines", edited, vec![("purchase", manual_cell(money_cell("100", "EUR")))]).await.unwrap();
    assert!(f.revision("lines", edited).await > revision);
    let overrides = async |id| server::tables_data::get_table_data(&f.pool, common::proto::kompress::tables_data::GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id,
    }).await.unwrap().value_overrides;
    for id in [same, edited, automatic] {
        assert!(overrides(id).await.is_empty());
        assert_eq!(f.read("lines", id, "purchase").await, "100.00");
    }
    for invalid in [price().into(), money_cell("99.00", "EUR").into(), empty().into(), common::proto::kompress::common::CellWrite::default()] {
        assert_code(f.post("lines", line(invalid.clone())).await, Code::InvalidArgument);
        assert_code(f.put("lines", edited, vec![("purchase", invalid)]).await, Code::InvalidArgument);
    }

    f.put("products", product, vec![("amount", money_cell("120.00", "EUR"))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    for id in [same, edited, automatic] {
        let mut request = review(&f, id, "purchase", CopiedFieldAction::Refresh).await;
        let preview = service.preview_copied_fields(authenticated(writer, request.clone())).await.unwrap().into_inner();
        let field = &preview.fields[0];
        assert_eq!(field.copied, Some(price()));
        assert_eq!(field.manual, None);
        assert_eq!(field.latest, Some(money_cell("120.00", "EUR")));
        request.preview_token = preview.preview_token;
        service.apply_copied_fields(authenticated(writer, request)).await.unwrap();
        assert_eq!(f.read("lines", id, "purchase").await, "120.00");
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_changed_source_offers_a_refresh_or_keeping_the_old_price_as_manual() {
    use common::proto::kompress::tables_data::{GetTableDataRequest, RecordValueMode};
    let price = |amount: &str| money_cell(amount, "EUR");
    let f = Fixture::new().await;
    let mut amount = column("amount", "money");
    amount.currency = "EUR".into();
    f.define("products", vec![amount]).await;
    let mut purchase = projected("purchase", "product", "amount", LinkMode::Copied);
    purchase.linked_value.as_mut().unwrap().overridable = true;
    f.define("lines", vec![
        copied("product", "products"), purchase, projected("strict", "product", "amount", LinkMode::Copied),
    ]).await;
    let product = f.post("products", vec![("amount", price("12.00"))]).await.unwrap();
    let kept = f.post("lines", vec![("product", link_cell(product))]).await.unwrap();
    let refreshed = f.post("lines", vec![("product", link_cell(product))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let overrides = async |id| server::tables_data::get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id,
    }).await.unwrap().value_overrides;

    // The copy equals its source, so there is nothing to keep.
    let equal = review(&f, kept, "purchase", CopiedFieldAction::KeepAsManual).await;
    assert_code(service.preview_copied_fields(authenticated(writer, equal)).await, Code::FailedPrecondition);
    f.put("products", product, vec![("amount", price("15.00"))]).await.unwrap();
    // A strict copy can only be refreshed.
    let strict = review(&f, kept, "strict", CopiedFieldAction::KeepAsManual).await;
    assert_code(service.preview_copied_fields(authenticated(writer, strict)).await, Code::FailedPrecondition);

    let mut request = review(&f, kept, "PURCHASE", CopiedFieldAction::KeepAsManual).await;
    let preview = service.preview_copied_fields(authenticated(writer, request.clone())).await.unwrap().into_inner();
    let field = |name: &str| preview.fields.iter().find(|field| field.column == name).unwrap();
    let purchase = field("purchase");
    assert_eq!((purchase.copied.clone(), purchase.manual.clone()), (Some(price("12.00")), None));
    assert_eq!((purchase.latest.clone(), purchase.after.clone()), (Some(price("15.00")), Some(price("12.00"))));
    assert!(purchase.overridable && !field("strict").overridable);
    let change = preview.changes.iter().find(|change| change.column == "purchase").unwrap();
    assert_eq!((change.before.clone(), change.after.clone()), (Some(price("12.00")), Some(price("12.00"))));
    assert_eq!((change.mode_before(), change.mode_after()), (RecordValueMode::Copied, RecordValueMode::Manual));
    // The preview saved nothing, and a source that moves on needs another one.
    assert!(overrides(kept).await.is_empty());
    f.put("products", product, vec![("amount", price("16.00"))]).await.unwrap();
    request.preview_token = preview.preview_token.clone();
    assert_code(service.apply_copied_fields(authenticated(writer, request.clone())).await, Code::FailedPrecondition);
    f.put("products", product, vec![("amount", price("15.00"))]).await.unwrap();
    request.preview_token.clear();
    let fresh = service.preview_copied_fields(authenticated(writer, request.clone())).await.unwrap().into_inner();
    request.preview_token = fresh.preview_token;
    service.apply_copied_fields(authenticated(writer, request.clone())).await.unwrap();
    assert!(f.revision("lines", kept).await > request.expected_revision);
    assert_eq!(f.read("lines", kept, "purchase").await, "12.00");
    let entries = overrides(kept).await;
    assert_eq!(entries.len(), 1);
    assert_eq!((entries[0].actual_value.as_str(), entries[0].expected_value.as_str()), ("12.00", "15.00"));
    assert_eq!(entries[0].overridden_by, Some(writer.to_string()));

    // The field accepted the latest source, the other copy of the same row did not.
    let mut inspect = review(&f, kept, "purchase", CopiedFieldAction::Refresh).await;
    inspect.selections.clear();
    let saved = service.preview_copied_fields(authenticated(writer, inspect)).await.unwrap().into_inner();
    let field = |name: &str| saved.fields.iter().find(|field| field.column == name).unwrap();
    assert_eq!(field("purchase").source_revision, field("purchase").latest_revision);
    assert_eq!((field("purchase").copied.clone(), field("purchase").manual.clone()), (Some(price("15.00")), Some(price("12.00"))));
    assert_eq!(field("strict").copied, Some(price("12.00")));
    // A field that is manual already keeps its value through a refresh instead.
    f.put("products", product, vec![("amount", price("18.00"))]).await.unwrap();
    let again = review(&f, kept, "purchase", CopiedFieldAction::KeepAsManual).await;
    assert_code(service.preview_copied_fields(authenticated(writer, again)).await, Code::FailedPrecondition);
    f.put("lines", kept, vec![("purchase", automatic_cell())]).await.unwrap();
    assert_eq!(f.read("lines", kept, "purchase").await, "15.00");
    assert!(overrides(kept).await.is_empty());

    let taken = refresh_copy(&f, "lines", refreshed, "purchase").await;
    assert_eq!((taken.copied, taken.after), (Some(price("12.00")), Some(price("18.00"))));
    assert_eq!(f.read("lines", refreshed, "purchase").await, "18.00");
    assert!(overrides(refreshed).await.is_empty());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn keeping_an_empty_text_or_an_ambiguous_instant_as_manual_stores_exactly_the_old_copy() {
    let f = Fixture::new().await;
    f.define("products", vec![column("batch", "text"), column("moment", "instant(3)")]).await;
    let mut fields = vec![copied("product", "products")];
    for name in ["batch", "moment"] {
        let mut copy = projected(name, "product", name, LinkMode::Copied);
        copy.linked_value.as_mut().unwrap().overridable = true;
        fields.push(copy);
    }
    f.define("lines", fields).await;
    // 00:30 UTC is 02:30 in Bratislava, the hour that comes twice that night.
    let product = f.post("products", vec![("moment", temporal_cell("2026-10-25T00:30:00"))]).await.unwrap();
    let line = f.post("lines", vec![("product", link_cell(product))]).await.unwrap();
    let old = f.read("lines", line, "moment").await;
    f.put("products", product, vec![("batch", text("B1")), ("moment", temporal_cell("2026-11-01T08:00:00"))]).await.unwrap();
    let latest = f.read("products", product, "moment").await;
    assert_ne!(old, latest);

    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = review(&f, line, "moment", CopiedFieldAction::KeepAsManual).await;
    request.selections.push(choose("batch", CopiedFieldAction::KeepAsManual));
    let preview = service.preview_copied_fields(authenticated(writer, request.clone())).await.unwrap().into_inner();
    request.preview_token = preview.preview_token;
    service.apply_copied_fields(authenticated(writer, request)).await.unwrap();
    assert_eq!(f.read("lines", line, "moment").await, old);
    assert_eq!(f.read("lines", line, "batch").await, "");
    f.put("lines", line, vec![("moment", automatic_cell()), ("batch", automatic_cell())]).await.unwrap();
    assert_eq!(f.read("lines", line, "moment").await, latest);
    assert_eq!(f.read("lines", line, "batch").await, "B1");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn cleared_copy_survives_refresh_and_clearing_an_empty_copy_overrides_nothing() {
    use common::proto::kompress::tables_data::{GetTableDataRequest, PutTableDataRequest};
    let f = Fixture::new().await;
    f.define("products", vec![column("name", "text"), column("batch", "text")]).await;
    let mut batch = projected("batch", "product", "batch", LinkMode::Copied);
    batch.linked_value.as_mut().unwrap().overridable = true;
    f.define("lines", vec![copied("product", "products"), batch, column("note", "text")]).await;
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let empty = server::catalog::shared::cell::Cell::Empty.to_proto();
    let unnamed = f.post("products", vec![("name", text("Lamp"))]).await.unwrap();
    let blank = f.post("lines", vec![("product", link_cell(unnamed).into()), ("batch", manual_cell(empty.clone()))]).await.unwrap();
    let blank = server::tables_data::get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id: blank,
    }).await.unwrap();
    assert!(blank.value_overrides.is_empty());

    let product = f.post("products", vec![("name", text("Lamp")), ("batch", text("B1"))]).await.unwrap();
    let id = f.post("lines", vec![("product", link_cell(product))]).await.unwrap();
    let revision = f.revision("lines", id).await;
    let cleared = server::tables_data::put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id,
        expected_revision: revision, data: [("batch".into(), manual_cell(empty.clone()))].into(),
    }, writer, &f.indexer, "UTC", None).await.unwrap();
    assert!(cleared.row_revision > revision);
    let entry = &cleared.value_overrides[0];
    assert_eq!(entry.overridden_by, Some(writer.to_string()));
    assert!(!entry.overridden_at.is_empty());
    assert_eq!(entry.actual_value, "");
    assert_eq!(entry.expected_value, "B1");

    f.put("products", product, vec![("batch", text("B2"))]).await.unwrap();
    let preview = refresh_copy(&f, "lines", id, "batch").await;
    assert_eq!(preview.manual, Some(empty.clone()));
    assert_eq!(preview.latest, Some(text("B2")));
    assert_eq!(preview.after, Some(empty));
    f.put("lines", id, vec![("note", text("Keep blank"))]).await.unwrap();
    let current = server::tables_data::get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id,
    }).await.unwrap();
    assert_eq!(current.data["batch"], "");
    let retained = &current.value_overrides[0];
    assert_eq!(retained.overridden_at, entry.overridden_at);
    assert_eq!(retained.overridden_by, entry.overridden_by);
    assert_eq!(retained.expected_value, "B2");

    f.put("lines", id, vec![("batch", automatic_cell())]).await.unwrap();
    assert_eq!(f.read("lines", id, "batch").await, "B2");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn switching_products_distinguishes_an_explicit_old_price_from_an_omitted_price() {
    let f = Fixture::new().await;
    let mut price = column("price", "money");
    price.currency = "EUR".into();
    f.define("products", vec![price]).await;
    let mut purchase = projected("purchase", "product", "price", LinkMode::Copied);
    purchase.linked_value.as_mut().unwrap().overridable = true;
    f.define("lines", vec![column("product", "link(products)"), purchase]).await;
    let first = f.post("products", vec![("price", money_cell("100.00", "EUR"))]).await.unwrap();
    let second = f.post("products", vec![("price", money_cell("150.00", "EUR"))]).await.unwrap();
    let negotiated = f.post("lines", vec![("product", link_cell(first))]).await.unwrap();
    let automatic = f.post("lines", vec![("product", link_cell(first))]).await.unwrap();

    use common::proto::kompress::tables_data::{GetTableDataRequest, PutTableDataConfirmedRequest, PutTableDataRequest};
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let status = service.get_record_status(authenticated(writer, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id: negotiated,
    })).await.unwrap().into_inner();
    assert!(status.owner_link_column.is_none());
    for id in [negotiated, automatic] {
        let mut data = std::collections::HashMap::from([("PRODUCT".to_owned(), link_cell(second).into())]);
        if id == negotiated { data.insert("purchase".into(), manual_cell(money_cell("100.00", "EUR"))); }
        let update = PutTableDataRequest {
            profile_name: f.profile.clone(), table_name: "lines".into(), id, data,
            expected_revision: f.revision("lines", id).await,
        };
        assert_code(service.put_table_data(authenticated(writer, update.clone())).await, Code::FailedPrecondition);
        let mut request = PutTableDataConfirmedRequest {
            update: Some(update), owner_move: Some(Default::default()), ..Default::default()
        };
        let preview = service.preview_owner_move(authenticated(writer, request.clone())).await.unwrap().into_inner();
        assert_eq!(f.read("lines", id, "product").await, first.to_string());
        assert_eq!(f.read("lines", id, "purchase").await, "100.00");
        if id == negotiated {
            let copy = preview.underlying_copies.iter().find(|field| field.column == "purchase").unwrap();
            assert_eq!(copy.after, Some(money_cell("150.00", "EUR")));
            assert_eq!(copy.retained_manual, Some(money_cell("100.00", "EUR")));
        } else {
            assert!(preview.changes.iter().any(|change| change.column == "purchase"
                && change.after == Some(money_cell("150.00", "EUR"))));
        }
        request.owner_move.as_mut().unwrap().preview_token = preview.preview_token;
        service.put_table_data_confirmed(authenticated(writer, request)).await.unwrap();
    }
    assert_eq!(f.read("lines", negotiated, "purchase").await, "100.00");
    assert_eq!(f.read("lines", automatic, "purchase").await, "150.00");

    // Resetting the manual price must reveal the second product's copy.
    let mut reset = review(&f, negotiated, "purchase", CopiedFieldAction::ResetOverride).await;
    let preview = service.preview_copied_fields(authenticated(writer, reset.clone())).await.unwrap().into_inner();
    let field = preview.fields.iter().find(|field| field.column == "purchase").unwrap();
    assert_eq!(field.manual, Some(money_cell("100.00", "EUR")));
    assert_eq!(field.copied, Some(money_cell("150.00", "EUR")));
    assert_eq!(field.after, Some(money_cell("150.00", "EUR")));
    reset.preview_token = preview.preview_token;
    service.apply_copied_fields(authenticated(writer, reset)).await.unwrap();
    assert_eq!(f.read("lines", negotiated, "purchase").await, "150.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_reference_preview_is_bound_to_the_new_product_even_when_its_price_stays_the_same() {
    use common::proto::kompress::tables_data::{PutTableDataConfirmedRequest, PutTableDataRequest};
    let f = Fixture::new().await;
    f.define("products", vec![column("price", "int"), column("name", "text")]).await;
    f.define("lines", vec![
        column("product", "link(products)"), projected("amount", "product", "price", LinkMode::Copied),
    ]).await;
    let first = f.post("products", vec![("price", integer(100))]).await.unwrap();
    let second = f.post("products", vec![("price", integer(150))]).await.unwrap();
    let id = f.post("lines", vec![("product", link_cell(first))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = PutTableDataConfirmedRequest {
        update: Some(PutTableDataRequest {
            profile_name: f.profile.clone(), table_name: "lines".into(), id,
            data: common::cell_input::value_writes([("product".into(), link_cell(second))]), expected_revision: f.revision("lines", id).await,
        }),
        owner_move: Some(Default::default()), ..Default::default()
    };
    let preview = service.preview_owner_move(authenticated(writer, request.clone())).await.unwrap().into_inner();
    f.put("products", second, vec![("name", text("Renamed"))]).await.unwrap();
    request.owner_move.as_mut().unwrap().preview_token = preview.preview_token;
    assert_code(service.put_table_data_confirmed(authenticated(writer, request)).await, Code::Aborted);
    assert_eq!(f.read("lines", id, "amount").await, "100");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn refresh_one_copy_keeps_its_source_revision_and_manual_price() {
    let f = Fixture::new().await;
    f.define("products", vec![column("buy", "int"), column("sell", "int")]).await;
    let mut buy = projected("purchase", "product", "buy", LinkMode::Copied);
    buy.linked_value.as_mut().unwrap().overridable = true;
    f.define("lines", vec![
        copied("product", "products"), buy, projected("sale", "product", "sell", LinkMode::Copied),
        column("note", "text"),
    ]).await;
    let prices = |buy, sell| vec![("buy", integer(buy)), ("sell", integer(sell))];
    let product = f.post("products", prices(150, 300)).await.unwrap();
    let line = f.post("lines", vec![("product", link_cell(product).into()), ("purchase", manual_cell(integer(130)))]).await.unwrap();
    f.put("products", product, prices(200, 400)).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = review(&f, line, "PURCHASE", CopiedFieldAction::Refresh).await;
    let first = service.preview_copied_fields(authenticated(writer, request.clone())).await.unwrap().into_inner();
    let term = first.fields.iter().find(|field| field.column == "purchase").unwrap();
    assert_eq!((term.source_revision, term.latest_revision), (1, 2));
    assert_eq!(term.copied, Some(integer(150)));
    assert_eq!(term.latest, Some(integer(200)));
    assert_eq!(term.manual, Some(integer(130)));
    assert_eq!(term.after, Some(integer(130)));
    assert_eq!(f.revision("lines", line).await, request.expected_revision);
    assert!(!first.preview_token.is_empty());
    // Changing the source without editing the line invalidates the preview.
    f.put("products", product, prices(250, 450)).await.unwrap();
    request.preview_token = first.preview_token;
    assert_code(service.apply_copied_fields(authenticated(writer, request.clone())).await, Code::FailedPrecondition);
    request.preview_token.clear();
    let fresh = service.preview_copied_fields(authenticated(writer, request.clone())).await.unwrap().into_inner();
    request.preview_token = fresh.preview_token;
    service.apply_copied_fields(authenticated(writer, request.clone())).await.unwrap();
    assert!(f.revision("lines", line).await > request.expected_revision);
    assert_eq!(f.read("lines", line, "purchase").await, "130");
    assert_eq!(f.read("lines", line, "sale").await, "300");
    // Saving ordinary inputs with the original product leaves field pins alone.
    f.put("lines", line, vec![("product", link_cell(product)), ("note", text("retained"))]).await.unwrap();
    // A refreshed field has its own acceptance revision. Ordinary saves
    // of the line leave that revision and the other fields alone.
    let accepted = f.revision("products", product).await;
    f.put("products", product, prices(260, 460)).await.unwrap();
    let mut reset = review(&f, line, "purchase", CopiedFieldAction::ResetOverride).await;
    let result = service.preview_copied_fields(authenticated(writer, reset.clone())).await.unwrap().into_inner();
    let term = result.fields.iter().find(|field| field.column == "purchase").unwrap();
    assert_eq!((term.source_revision, term.latest_revision), (accepted, f.revision("products", product).await));
    assert_eq!(term.after, Some(integer(250)));
    assert_eq!(result.fields.iter().find(|field| field.column == "sale").unwrap().source_revision, 1);
    reset.preview_token = result.preview_token;
    service.apply_copied_fields(authenticated(writer, reset)).await.unwrap();
    assert_eq!(f.read("lines", line, "purchase").await, "250");
    assert_eq!(f.read("lines", line, "sale").await, "300");
    f.put("lines", line, vec![("purchase", manual_cell(integer(140)))]).await.unwrap();
    let mut replace = review(&f, line, "purchase", CopiedFieldAction::RefreshReplaceOverride).await;
    let review_replace = service.preview_copied_fields(authenticated(writer, replace.clone())).await.unwrap().into_inner();
    replace.preview_token = review_replace.preview_token;
    service.apply_copied_fields(authenticated(writer, replace)).await.unwrap();
    assert_eq!(f.read("lines", line, "purchase").await, "260");
    let no_change = review(&f, line, "purchase", CopiedFieldAction::Refresh).await;
    let unchanged = service.preview_copied_fields(authenticated(writer, no_change)).await.unwrap().into_inner();
    assert!(unchanged.preview_token.is_empty());
    assert!(unchanged.fields.iter().find(|field| field.column == "purchase").unwrap().manual.is_none());
    let mut duplicate = review(&f, line, "purchase", CopiedFieldAction::Refresh).await;
    duplicate.selections.push(choose("PURCHASE", CopiedFieldAction::RefreshReplaceOverride));
    assert!(service.preview_copied_fields(authenticated(writer, duplicate)).await.is_err());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn accepting_one_reference_at_the_same_revision_keeps_other_baselines() {
    use common::proto::kompress::tables_data::GetTableDataRequest;

    let f = Fixture::new().await;
    f.define("rates", vec![column("price", "int")]).await;
    f.define("products", vec![
        column("rate", "link(rates)"),
        projected("amount", "rate", "price", LinkMode::Lookup),
    ]).await;
    f.define("lines", vec![
        column("live", "link(products)"), copied("frozen", "products"), copied("sibling", "products"),
    ]).await;
    let rate = f.post("rates", vec![("price", integer(10))]).await.unwrap();
    let product = f.post("products", vec![("rate", link_cell(rate))]).await.unwrap();
    let line = f.post("lines", vec![
        ("live", link_cell(product)), ("frozen", link_cell(product)), ("sibling", link_cell(product)),
    ]).await.unwrap();
    let read = || server::tables_data::get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id: line,
    });
    let original = read().await.unwrap();
    let version = original.resolved_links["live"].baseline.as_ref().unwrap().revision;
    assert!(original.resolved_links["live"].saved.as_ref().unwrap().links["rate"].live);
    assert!(!original.resolved_links["live"].baseline.as_ref().unwrap().links["rate"].live);
    assert!(!original.resolved_links["frozen"].saved.as_ref().unwrap().links["rate"].live);
    // Only the rate changes. The product's amount is a virtual LOOKUP.
    f.put("rates", rate, vec![("price", integer(15))]).await.unwrap();
    let offered = read().await.unwrap();
    for name in ["live", "frozen", "sibling"] {
        let proposal = offered.resolved_links[name].newer.as_ref().unwrap();
        assert_eq!(proposal.revision, version);
        assert_eq!(proposal.data["amount"], "15");
    }
    f.refresh_link("lines", line, "live", product, version).await;
    let accepted = read().await.unwrap();
    assert_eq!(accepted.resolved_links["live"].baseline.as_ref().unwrap().data["amount"], "15");
    for name in ["frozen", "sibling"] {
        assert_eq!(accepted.resolved_links[name].baseline, original.resolved_links[name].baseline);
    }
    f.refresh_link("lines", line, "frozen", product, version).await;
    let accepted = read().await.unwrap();
    assert_eq!(accepted.resolved_links["frozen"].saved.as_ref().unwrap().data["amount"], "15");
    assert_eq!(accepted.resolved_links["sibling"].baseline, original.resolved_links["sibling"].baseline);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn refreshed_stock_keeps_the_selected_movement_after_later_postings() {
    let f = Fixture::new().await;
    let (goods, moves, product) = ledger_goods(&f).await;
    let post = |n| vec![("goods", link_cell(product)), ("count", integer(n))];
    f.post(&moves, post(100)).await.unwrap();
    f.define("lines", vec![
        column("product", &format!("link({})", goods.table_name)),
        projected("quantity", "product", "stock", LinkMode::Copied),
        projected("name", "product", "name", LinkMode::Copied),
    ]).await;
    let line = f.post("lines", vec![("product", link_cell(product))]).await.unwrap();
    f.post(&moves, post(-10)).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = review(&f, line, "quantity", CopiedFieldAction::Refresh).await;
    let result = service.preview_copied_fields(authenticated(writer, request.clone())).await.unwrap().into_inner();
    let stock = result.fields.iter().find(|field| field.column == "quantity").unwrap();
    assert_eq!(stock.latest_revision, f.revision(&goods.table_name, product).await);
    assert_ne!(stock.source_entry_id, stock.latest_entry_id);
    assert_eq!(stock.copied, Some(integer(100)));
    assert_eq!(stock.after, Some(integer(90)));
    assert_eq!(f.read("lines", line, "quantity").await, "100");
    request.preview_token = result.preview_token;
    service.apply_copied_fields(authenticated(writer, request)).await.unwrap();
    f.post(&moves, post(-5)).await.unwrap();
    assert_eq!(f.read("lines", line, "quantity").await, "90");
    let request = review(&f, line, "quantity", CopiedFieldAction::Refresh).await;
    let next = service.preview_copied_fields(authenticated(writer, request)).await.unwrap().into_inner();
    let new = next.fields.iter().find(|field| field.column == "quantity").unwrap();
    assert_eq!(new.source_entry_id, stock.latest_entry_id);
    assert_ne!(new.latest_entry_id, new.source_entry_id);
    assert_eq!(new.after, Some(integer(85)));
    assert_eq!(new.source_revision, stock.latest_revision);
    assert_eq!(new.copied, Some(integer(90)));

    use super::super::lifecycle_policy_test::{field, linked};
    f.define("document", vec![copied("line", "lines")]).await;
    let document = f.post("document", vec![("line", link_cell(line))]).await.unwrap();
    for (table, old, new) in [("lines", "quantity", "reserved"), (goods.table_name.as_str(), "stock", "balance")] {
        crate::common::set_single_column_alias(&f.pool, crate::common::SingleColumnAliasChange {
            profile_name: f.profile.clone(), table_name: table.into(),
            old_column_name: old.into(), new_column_name: new.into(),
        }).await.unwrap();
    }
    f.snapshot("document", document).await.unwrap();
    let graph = f.graph("document", document, 1).await;
    let saved = linked(&graph, &graph.members[0], "line", false);
    let refreshed = linked(&graph, saved, "quantity", true);
    assert_eq!(field(refreshed, "stock"), integer(90));
    let movement = refreshed.movements.iter().find(|pos| pos.column == "stock").unwrap();
    assert_eq!(movement.entry_id, stock.latest_entry_id);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn inspecting_a_locked_copy_requires_read_on_both_tables_but_never_allows_refresh() {
    let f = Fixture::new().await;
    f.define("products", vec![column("price", "int")]).await;
    f.define("lines", vec![
        copied("product", "products"), projected("amount", "product", "price", LinkMode::Copied),
    ]).await;
    let product = f.post("products", vec![("price", integer(100))]).await.unwrap();
    let line = f.post("lines", vec![("product", link_cell(product))]).await.unwrap();
    f.freeze("lines", line).await.unwrap();
    f.put("products", product, vec![("price", integer(150))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let reader = actor(&f, "copy_reader", rbac::GUEST).await;
    super::grant(&f, rbac::GUEST, &rbac::table_object(&f.profile, "lines"), rbac::action::READ).await;
    reload_permissions(&f).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let refresh = review(&f, line, "amount", CopiedFieldAction::Refresh).await;
    let inspect = CopiedFieldsRequest { selections: vec![], ..refresh.clone() };
    assert_code(service.preview_copied_fields(authenticated(reader, inspect.clone())).await, Code::PermissionDenied);
    super::grant(&f, rbac::GUEST, &rbac::table_object(&f.profile, "products"), rbac::action::READ).await;
    reload_permissions(&f).await;
    let view = service.preview_copied_fields(authenticated(reader, inspect.clone())).await.unwrap().into_inner();
    assert!(view.preview_token.is_empty());
    assert_eq!(view.fields[0].copied, Some(integer(100)));
    assert_eq!(view.fields[0].latest, Some(integer(150)));
    assert_eq!(view.fields[0].source_id, product);
    assert_code(service.preview_copied_fields(authenticated(reader, refresh.clone())).await, Code::PermissionDenied);
    assert_code(service.preview_copied_fields(authenticated(writer, refresh)).await, Code::FailedPrecondition);
    let illegal = CopiedFieldsRequest { preview_token: "unused".into(), ..inspect.clone() };
    assert!(service.apply_copied_fields(authenticated(writer, illegal)).await.is_err());
    assert_eq!(f.revision("lines", line).await, inspect.expected_revision);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn accepting_the_same_product_reviews_even_equal_balances_at_different_movements() {
    use common::proto::kompress::common::{CellValue, LinkValue, cell_value::Kind};
    use common::proto::kompress::tables_data::{PutTableDataConfirmedRequest, PutTableDataRequest};

    let f = Fixture::new().await;
    let (goods, moves, product) = ledger_goods(&f).await;
    let post = |n| vec![("goods", link_cell(product)), ("count", integer(n))];
    f.post(&moves, post(100)).await.unwrap();
    f.define("lines", vec![
        copied("product", &goods.table_name),
        projected("quantity", "product", "stock", LinkMode::Copied),
    ]).await;
    let line = f.post("lines", vec![("product", link_cell(product))]).await.unwrap();
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let inspect = |revision| CopiedFieldsRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(), id: line,
        expected_revision: revision, ..Default::default()
    };
    let revision = f.revision("lines", line).await;
    let original = service.preview_copied_fields(authenticated(writer, inspect(revision))).await.unwrap().into_inner();
    let stock = &original.fields[0];
    f.post(&moves, post(-10)).await.unwrap();
    let select = |revision| CellValue { kind: Some(Kind::Link(LinkValue { id: product, revision: Some(revision) })) };
    let selected = select(f.revision(&goods.table_name, product).await);
    assert_code(f.put("lines", line, vec![("product", selected.clone())]).await, Code::FailedPrecondition);
    let mut request = PutTableDataConfirmedRequest {
        update: Some(PutTableDataRequest {
            profile_name: f.profile.clone(), table_name: "lines".into(), id: line,
            data: common::cell_input::value_writes([("product".into(), selected)]), expected_revision: revision,
        }),
        owner_move: Some(Default::default()), ..Default::default()
    };
    let first = service.preview_owner_move(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(first.changes.iter().any(|change| change.column == "quantity" && change.after == Some(integer(90))));
    assert_eq!(f.read("lines", line, "quantity").await, "100");
    f.post(&moves, post(10)).await.unwrap();
    let revision = f.revision(&goods.table_name, product).await;
    request.update.as_mut().unwrap().data = common::cell_input::value_writes([("product".into(), select(revision))]);
    request.owner_move.as_mut().unwrap().preview_token = first.preview_token;
    assert_code(service.put_table_data_confirmed(authenticated(writer, request.clone())).await, Code::Aborted);
    request.owner_move.as_mut().unwrap().preview_token.clear();
    let fresh = service.preview_owner_move(authenticated(writer, request.clone())).await.unwrap().into_inner();
    let source = fresh.refreshed_sources.iter().find(|source| source.column == "quantity").unwrap();
    assert_eq!((source.before_revision, source.after_revision), (stock.source_revision, revision));
    assert_eq!(source.before_entry_id, stock.source_entry_id);
    assert_ne!(source.before_entry_id, source.after_entry_id);
    request.owner_move.as_mut().unwrap().preview_token = fresh.preview_token;
    service.put_table_data_confirmed(authenticated(writer, request)).await.unwrap();
    let saved = service.preview_copied_fields(authenticated(writer, inspect(f.revision("lines", line).await)))
        .await.unwrap().into_inner();
    assert_eq!(saved.fields[0].source_entry_id, source.after_entry_id);
    assert_eq!(saved.fields[0].copied, Some(integer(100)));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn lookup_and_copied_share_acceptance_timing_without_automatic_history() {
    use common::proto::kompress::tables_data::GetTableDataRequest;
    let f = Fixture::new().await;
    f.define("products", vec![column("price", "int")]).await;
    f.define("lines", vec![
        column("live", "link(products)"), copied("frozen", "products"), column("note", "text"),
    ]).await;
    let product = f.post("products", vec![("price", integer(10))]).await.unwrap();
    let line = f.post("lines", vec![("live", link_cell(product)), ("frozen", link_cell(product))]).await.unwrap();
    let request = GetTableDataRequest { profile_name: f.profile.clone(), table_name: "lines".into(), id: line };
    let expect = async |copied: &str, lookup: &str, accepted: &str| {
        let row = server::tables_data::get_table_data(&f.pool, request.clone()).await.unwrap();
        for (name, value) in [("live", lookup), ("frozen", copied)] {
            let link = &row.resolved_links[name];
            assert_eq!(link.saved.as_ref().unwrap().data["price"], value);
            let pin = link.baseline.as_ref().unwrap();
            assert_eq!(pin.data["price"], accepted);
            assert!(!pin.live);
        }
    };
    expect("10", "10", "10").await;
    f.put("products", product, vec![("price", integer(15))]).await.unwrap();
    expect("10", "15", "10").await;
    f.put("lines", line, vec![("note", text("Ordinary save"))]).await.unwrap();
    expect("10", "15", "10").await;
    let revision = f.revision("products", product).await;
    for name in ["live", "frozen"] {
        f.refresh_link("lines", line, name, product, revision).await;
    }
    expect("15", "15", "15").await;
    f.put("products", product, vec![("price", integer(20))]).await.unwrap();
    expect("15", "20", "15").await;
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let history = service.list_record_versions(authenticated(writer, request.clone())).await.unwrap().into_inner();
    assert!(history.versions.is_empty());
    assert!(f.delete("products", product).await.is_err());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn owned_lookup_shares_its_initial_header_and_keeps_copied_terms() {
    use super::super::lifecycle_policy_test::owned_by;
    let f = Fixture::new().await;
    f.define("orders", vec![column("name", "text"), column("price", "int")]).await;
    f.define("lines", vec![
        column("order", "link(orders)"),
        projected("buyer", "order", "name", LinkMode::Lookup),
        projected("price", "order", "price", LinkMode::Copied),
    ]).await;
    f.set_policy("lines", owned_by("order")).await.unwrap();
    let order = f.post("orders", vec![("name", text("Original buyer")), ("price", integer(10))]).await.unwrap();
    let line = f.post("lines", vec![("order", link_cell(order))]).await.unwrap();
    let sibling = f.post("lines", vec![("order", link_cell(order))]).await.unwrap();
    let positions: serde_json::Value = sqlx::query_scalar(
        "SELECT p.positions FROM table_row_link_positions p
         JOIN table_definitions t ON t.id = p.table_definition_id JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = 'lines' AND p.row_id = $2",
    ).bind(&f.profile).bind(line).fetch_one(&*f.pool).await.unwrap();
    let pin = positions.as_object().unwrap().values().next().unwrap();
    let sibling_state: i64 = sqlx::query_scalar(
        "SELECT (pin.value ->> 'state')::bigint FROM table_row_link_positions p
         JOIN table_definitions t ON t.id = p.table_definition_id JOIN schemas s ON s.id = t.schema_id
         CROSS JOIN LATERAL jsonb_each(p.positions) pin
         WHERE s.name = $1 AND t.table_name = 'lines' AND p.row_id = $2",
    ).bind(&f.profile).bind(sibling).fetch_one(&*f.pool).await.unwrap();
    assert_eq!(pin["state"].as_i64(), Some(sibling_state));
    assert!(pin.get("cells").is_none());
    assert!(pin.get("links").is_none());
    let saved: serde_json::Value = sqlx::query_scalar(
        "SELECT content FROM record_states WHERE id = $1",
    ).bind(pin["state"].as_i64().unwrap()).fetch_one(&*f.pool).await.unwrap();
    assert!(saved["cells"].as_object().unwrap().values().any(|cell| cell["value"]["kind"]["Text"] == "Original buyer"));
    f.put("orders", order, vec![("name", text("New buyer")), ("price", integer(20))]).await.unwrap();
    assert_eq!(f.read("lines", line, "buyer").await, "New buyer");
    assert_eq!(f.read("lines", line, "price").await, "10");
    let change = refresh_copy(&f, "lines", line, "price").await;
    assert_eq!(change.after, Some(integer(20)));
    assert_eq!(f.read("lines", line, "price").await, "20");
}
