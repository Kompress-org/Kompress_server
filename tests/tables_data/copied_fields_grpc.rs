use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::{
    CopiedFieldAction, CopiedFieldSelection, CopiedFieldsRequest, tables_data_server::TablesData,
};
use server::auth::rbac;
use server::tables_data::grpc::TablesDataService;
use tonic::Code;

use super::{actor, assert_code, authenticated, reload_permissions};
use super::super::lifecycle_policy_test::{Fixture, column, copied, integer, ledger_goods, projected, text};
use crate::common::{link_cell, money_cell};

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

    f.put("lines", negotiated, vec![
        ("product", link_cell(second)), ("purchase", money_cell("100.00", "EUR")),
    ]).await.unwrap();
    f.put("lines", automatic, vec![("product", link_cell(second))]).await.unwrap();
    assert_eq!(f.read("lines", negotiated, "purchase").await, "100.00");
    assert_eq!(f.read("lines", automatic, "purchase").await, "150.00");

    // Resetting the manual price must reveal the second product's copy.
    let admin = actor(&f, "negotiated_price", rbac::ADMIN).await;
    reload_permissions(&f).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut reset = review(&f, negotiated, "purchase", CopiedFieldAction::ResetOverride).await;
    let preview = service.preview_copied_fields(authenticated(admin, reset.clone())).await.unwrap().into_inner();
    let field = preview.fields.iter().find(|field| field.column == "purchase").unwrap();
    assert_eq!(field.manual.as_deref(), Some("100.00 EUR"));
    assert_eq!(field.copied.as_deref(), Some("150.00 EUR"));
    assert_eq!(field.after.as_deref(), Some("150.00 EUR"));
    reset.preview_token = preview.preview_token;
    service.apply_copied_fields(authenticated(admin, reset)).await.unwrap();
    assert_eq!(f.read("lines", negotiated, "purchase").await, "150.00");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn refresh_one_copy_protects_its_generation_and_keeps_the_manual_price() {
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
    let line = f.post("lines", vec![("product", link_cell(product)), ("purchase", integer(130))]).await.unwrap();
    f.put("products", product, prices(200, 400)).await.unwrap();
    let admin = actor(&f, "selective_refresh", rbac::ADMIN).await;
    reload_permissions(&f).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = review(&f, line, "PURCHASE", CopiedFieldAction::Refresh).await;
    let first = service.preview_copied_fields(authenticated(admin, request.clone())).await.unwrap().into_inner();
    let term = first.fields.iter().find(|field| field.column == "purchase").unwrap();
    assert_eq!((term.source_version, term.latest_version), (1, 2));
    assert_eq!(term.copied.as_deref(), Some("150"));
    assert_eq!(term.latest.as_deref(), Some("200"));
    assert_eq!(term.manual.as_deref(), Some("130"));
    assert_eq!(term.after.as_deref(), Some("130"));
    assert_eq!(f.revision("lines", line).await, request.expected_revision);
    assert!(!first.preview_token.is_empty());
    // Changing the source without editing the line invalidates the preview.
    f.put("products", product, prices(250, 450)).await.unwrap();
    request.preview_token = first.preview_token;
    assert_code(service.apply_copied_fields(authenticated(admin, request.clone())).await, Code::FailedPrecondition);
    request.preview_token.clear();
    let fresh = service.preview_copied_fields(authenticated(admin, request.clone())).await.unwrap().into_inner();
    request.preview_token = fresh.preview_token;
    service.apply_copied_fields(authenticated(admin, request.clone())).await.unwrap();
    assert!(f.revision("lines", line).await > request.expected_revision);
    assert_eq!(f.read("lines", line, "purchase").await, "130");
    assert_eq!(f.read("lines", line, "sale").await, "300");
    // Saving ordinary inputs with the original product leaves field pins alone.
    f.put("lines", line, vec![("product", link_cell(product)), ("note", text("retained"))]).await.unwrap();
    // Root still names v1. The refreshed purchase price must pin v2 itself.
    f.put("products", product, prices(260, 460)).await.unwrap();
    let mut reset = review(&f, line, "purchase", CopiedFieldAction::ResetOverride).await;
    let result = service.preview_copied_fields(authenticated(admin, reset.clone())).await.unwrap().into_inner();
    let term = result.fields.iter().find(|field| field.column == "purchase").unwrap();
    assert_eq!((term.source_version, term.latest_version), (2, 3));
    assert_eq!(term.after.as_deref(), Some("250"));
    assert_eq!(result.fields.iter().find(|field| field.column == "sale").unwrap().source_version, 1);
    reset.preview_token = result.preview_token;
    service.apply_copied_fields(authenticated(admin, reset)).await.unwrap();
    assert_eq!(f.read("lines", line, "purchase").await, "250");
    assert_eq!(f.read("lines", line, "sale").await, "300");
    f.put("lines", line, vec![("purchase", integer(140))]).await.unwrap();
    let mut replace = review(&f, line, "purchase", CopiedFieldAction::RefreshReplaceOverride).await;
    let review_replace = service.preview_copied_fields(authenticated(admin, replace.clone())).await.unwrap().into_inner();
    replace.preview_token = review_replace.preview_token;
    service.apply_copied_fields(authenticated(admin, replace)).await.unwrap();
    assert_eq!(f.read("lines", line, "purchase").await, "260");
    let no_change = review(&f, line, "purchase", CopiedFieldAction::Refresh).await;
    let unchanged = service.preview_copied_fields(authenticated(admin, no_change)).await.unwrap().into_inner();
    assert!(unchanged.preview_token.is_empty());
    assert!(unchanged.fields.iter().find(|field| field.column == "purchase").unwrap().manual.is_none());
    let mut duplicate = review(&f, line, "purchase", CopiedFieldAction::Refresh).await;
    duplicate.selections.push(choose("PURCHASE", CopiedFieldAction::RefreshReplaceOverride));
    assert!(service.preview_copied_fields(authenticated(admin, duplicate)).await.is_err());
}

#[tokio::test]
#[serial_test::serial(db)]
async fn refreshed_stock_moves_just_its_own_pointer_even_at_the_same_generation() {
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
    let admin = actor(&f, "movement_refresh", rbac::ADMIN).await;
    reload_permissions(&f).await;
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let mut request = review(&f, line, "quantity", CopiedFieldAction::Refresh).await;
    let result = service.preview_copied_fields(authenticated(admin, request.clone())).await.unwrap().into_inner();
    let stock = result.fields.iter().find(|field| field.column == "quantity").unwrap();
    assert_eq!(stock.source_version, stock.latest_version);
    assert_ne!(stock.source_entry_id, stock.latest_entry_id);
    assert_eq!(stock.copied.as_deref(), Some("100"));
    assert_eq!(stock.after.as_deref(), Some("90"));
    assert_eq!(f.read("lines", line, "quantity").await, "100");
    request.preview_token = result.preview_token;
    service.apply_copied_fields(authenticated(admin, request)).await.unwrap();
    f.post(&moves, post(-5)).await.unwrap();
    assert_eq!(f.read("lines", line, "quantity").await, "90");
    let request = review(&f, line, "quantity", CopiedFieldAction::Refresh).await;
    let next = service.preview_copied_fields(authenticated(admin, request)).await.unwrap().into_inner();
    let new = next.fields.iter().find(|field| field.column == "quantity").unwrap();
    assert_eq!(new.source_entry_id, stock.latest_entry_id);
    assert_ne!(new.latest_entry_id, new.source_entry_id);
    assert_eq!(new.after.as_deref(), Some("85"));
}
