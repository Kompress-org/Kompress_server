use std::collections::HashMap;

use common::proto::komp_ac::{
    inventory_valuation as wire, table_definition as td, tables_data as data,
};
use prost_types::{Value, value::Kind};
use sqlx::PgPool;
use tonic::Status;
use uuid::Uuid;

use super::configuration_tests::save;

fn text(value: impl ToString) -> Value {
    Value {
        kind: Some(Kind::StringValue(value.to_string())),
    }
}

fn flag(value: bool) -> Value {
    Value {
        kind: Some(Kind::BoolValue(value)),
    }
}

#[sqlx::test(migrations = false)]
async fn document_review_rolls_back_preview_and_saves_invoice_and_stock_together(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let document = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let source_line = line(&pool, actor.actor_id, "receipts", document, &item, "100", "500").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", document, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let position_request = wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, ..Default::default() };
    let original = super::api::position(&pool, &actor, position_request.clone()).await.unwrap();
    let edits = HashMap::from([("quantity".into(), text("10")), ("accepted_cost".into(), text("50"))]);
    let (_, preview) = reviewed_update(&pool, actor.actor_id, "receipts", source_line, edits.clone(), "").await.unwrap();
    let preview = preview.unwrap();
    assert_eq!(preview.pools[0].corrections[0].before.as_ref().unwrap().portions[0].quantity, "100");
    assert_eq!(preview.pools[0].corrections[0].after.as_ref().unwrap().portions[0].quantity, "10");
    let before = super::api::position(&pool, &actor, position_request.clone()).await.unwrap();
    assert_eq!(before.physical[0].quantity, "100");
    let (_, repeated) = reviewed_update(&pool, actor.actor_id, "receipts", source_line, edits.clone(), "").await.unwrap();
    assert_eq!(repeated.unwrap().fingerprint, preview.fingerprint);
    let (saved, preview_again) = reviewed_update(&pool, actor.actor_id, "receipts", source_line, edits, &preview.fingerprint).await.unwrap();
    assert!(saved.success);
    assert!(preview_again.is_none());
    let corrected = super::api::position(&pool, &actor, position_request.clone()).await.unwrap();
    assert_eq!(corrected.physical[0].quantity, "10");
    assert_eq!(corrected.remaining.unwrap().carrying, "50");
    assert_eq!(corrected.movements[0].evidence, original.movements[0].evidence);
    assert_eq!(count_events(&pool).await, 1);
    // A harmless edit must use the newly accepted source snapshot.
    let (saved, review) = reviewed_update(&pool, actor.actor_id, "receipts", source_line, HashMap::from([("note".into(), text("corrected"))]), "").await.unwrap();
    assert!(saved.success);
    assert!(review.is_none());
    let second = HashMap::from([("quantity".into(), text("11")), ("accepted_cost".into(), text("55"))]);
    let (_, next) = reviewed_update(&pool, actor.actor_id, "receipts", source_line, second.clone(), "").await.unwrap();
    let next = next.unwrap();
    assert_eq!(next.pools[0].corrections[0].before.as_ref().unwrap().portions[0].quantity, "10");
    reviewed_update(&pool, actor.actor_id, "receipts", source_line, second, &next.fingerprint).await.unwrap();
    let corrected = super::api::position(&pool, &actor, position_request).await.unwrap();
    assert_eq!(corrected.physical[0].quantity, "11");
    assert_eq!(corrected.corrections.len(), 2);
}

#[sqlx::test(migrations = false)]
async fn document_review_rejects_changed_input_and_header_reviews_all_lines(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let document = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let first = line(&pool, actor.actor_id, "receipts", document, &item, "100", "500").await.unwrap();
    line(&pool, actor.actor_id, "receipts", document, &item, "20", "100").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", document, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let edits = HashMap::from([("quantity".into(), text("10")), ("accepted_cost".into(), text("50"))]);
    let (_, preview) = reviewed_update(&pool, actor.actor_id, "receipts", first, edits, "").await.unwrap();
    let changed = HashMap::from([("quantity".into(), text("12")), ("accepted_cost".into(), text("60"))]);
    assert!(reviewed_update(&pool, actor.actor_id, "receipts", first, changed, &preview.unwrap().fingerprint).await.is_err());
    let edits = HashMap::from([("business_date".into(), text("2026-01-04"))]);
    let (_, preview) = reviewed_update(&pool, actor.actor_id, "receipts_headers", document, edits.clone(), "").await.unwrap();
    let preview = preview.unwrap();
    assert_eq!(preview.pools[0].corrections.len(), 2);
    reviewed_update(&pool, actor.actor_id, "receipts_headers", document, edits, &preview.fingerprint).await.unwrap();
    let position = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, ..Default::default() }).await.unwrap();
    assert_eq!(position.physical[0].quantity, "120");
    assert!(position.movements.iter().all(|movement| movement.effective.as_ref().unwrap().value == "2026-01-04"));
}

#[sqlx::test(migrations = false)]
async fn document_review_rejects_historical_shortages_without_changing_the_invoice(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let source = line(&pool, actor.actor_id, "receipts", receipt, &item, "100", "500").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", receipt, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let delivery = header(&pool, actor.actor_id, "deliveries", "2026-01-03").await;
    line(&pool, actor.actor_id, "deliveries", delivery, &item, "80", "").await.unwrap();
    update(&pool, actor.actor_id, "deliveries_headers", delivery, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let edits = HashMap::from([("quantity".into(), text("10")), ("accepted_cost".into(), text("50"))]);
    let error = reviewed_update(&pool, actor.actor_id, "receipts", source, edits, "").await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let position = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, ..Default::default() }).await.unwrap();
    assert_eq!(position.physical[0].quantity, "20");
    assert!(position.corrections.is_empty());
    // If the failed preview had changed the invoice, this ordinary write would fail its source guard.
    update(&pool, actor.actor_id, "receipts", source, HashMap::from([("note".into(), text("still original"))])).await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn document_review_rejects_inventory_that_changed_during_confirmation(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let first = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let source = line(&pool, actor.actor_id, "receipts", first, &item, "100", "500").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", first, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let edits = HashMap::from([("quantity".into(), text("10")), ("accepted_cost".into(), text("50"))]);
    let (_, preview) = reviewed_update(&pool, actor.actor_id, "receipts", source, edits.clone(), "").await.unwrap();
    let second = header(&pool, actor.actor_id, "receipts", "2026-01-03").await;
    line(&pool, actor.actor_id, "receipts", second, &item, "5", "25").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", second, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    assert!(reviewed_update(&pool, actor.actor_id, "receipts", source, edits, &preview.unwrap().fingerprint).await.is_err());
    let position = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, ..Default::default() }).await.unwrap();
    assert_eq!(position.physical[0].quantity, "105");
    assert!(position.corrections.is_empty());
}

#[sqlx::test(migrations = false)]
async fn receipt_date_edits_preserve_accepted_costs_until_cost_fields_are_explicitly_changed(pool: PgPool) {
    use super::model::{CorrectionMode, CostFinality, CostPortion, EventId};
    use super::operation_model::{CostDraft, ManualRequest, OperationKind, PoolChange};
    use rust_decimal_macros::dec;

    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let document = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let source = line(&pool, actor.actor_id, "receipts", document, &item, "100", "500").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", document, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let position_request = wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id.clone(), ..Default::default() };
    let original = super::api::position(&pool, &actor, position_request.clone()).await.unwrap();
    let costs = super::operations::prepare(&pool, &actor, Uuid::new_v4(), ManualRequest {
        kind: OperationKind::AcceptCosts, reason: "Accept supplier cost of EUR 550".into(), accounting: None,
        pools: vec![PoolChange {
            pool_id: stock.id.parse().unwrap(), events: vec![], corrections: vec![],
            costs: vec![CostDraft {
                receipt: EventId(original.movements[0].event_id.parse().unwrap()), previous_revision: None,
                portions: vec![
                    CostPortion { quantity: dec!(40), total: crate::column_types::money::money_from_decimal(dec!(220), "EUR").unwrap(), finality: CostFinality::Final },
                    CostPortion { quantity: dec!(60), total: crate::column_types::money::money_from_decimal(dec!(330), "EUR").unwrap(), finality: CostFinality::Provisional { reason: "Freight estimate".into(), estimated_on: "2026-01-02".parse().unwrap() } },
                ], reason: "Supplier cost and freight estimate".into(), mode: CorrectionMode::RestateHistory,
            }],
        }],
    }).await.unwrap();
    super::operations::apply(&pool, &actor, costs.operation_id, &costs.fingerprint).await.unwrap();
    let accepted = super::api::position(&pool, &actor, position_request.clone()).await.unwrap();
    assert_eq!(accepted.remaining.as_ref().unwrap().carrying, "550");
    let accepted_portions = &accepted.movements[0].entry.as_ref().unwrap().portions;
    let revision = &accepted.movements[0].accepted_cost_revision_id;
    assert!(!revision.is_empty());
    let ordinary = update(&pool, actor.actor_id, "receipts", source, HashMap::from([
        ("quantity".into(), text("100.00")), ("accepted_cost".into(), text("500.00")), ("note".into(), text("full form submitted")),
    ])).await.unwrap();
    assert!(ordinary.success);
    assert!(ordinary.inventory_preview.is_none());

    for date in ["2026-01-03", "2026-01-04"] {
        let edits = HashMap::from([("business_date".into(), text(date))]);
        let (_, preview) = reviewed_update(&pool, actor.actor_id, "receipts_headers", document, edits.clone(), "").await.unwrap();
        let preview = preview.unwrap();
        assert_eq!(&preview.pools[0].corrections[0].after.as_ref().unwrap().portions, accepted_portions);
        assert_eq!(preview.pools[0].after.as_ref().unwrap().carrying, "550");
        let unchanged = super::api::position(&pool, &actor, position_request.clone()).await.unwrap();
        assert_eq!(&unchanged.movements[0].accepted_cost_revision_id, revision);
        reviewed_update(&pool, actor.actor_id, "receipts_headers", document, edits, &preview.fingerprint).await.unwrap();
        let saved = super::api::position(&pool, &actor, position_request.clone()).await.unwrap();
        assert_eq!(saved.remaining.as_ref().unwrap().carrying, "550");
        assert_eq!(&saved.movements[0].entry.as_ref().unwrap().portions, accepted_portions);
        assert_eq!(&saved.movements[0].accepted_cost_revision_id, revision);
        assert_eq!(saved.movements[0].effective.as_ref().unwrap().value, date);
    }

    let edits = HashMap::from([("accepted_cost".into(), text("600"))]);
    let (_, preview) = reviewed_update(&pool, actor.actor_id, "receipts", source, edits.clone(), "").await.unwrap();
    let preview = preview.unwrap();
    assert_eq!(preview.pools[0].after.as_ref().unwrap().carrying, "600");
    reviewed_update(&pool, actor.actor_id, "receipts", source, edits, &preview.fingerprint).await.unwrap();
    let saved = super::api::position(&pool, &actor, position_request).await.unwrap();
    assert_eq!(saved.remaining.unwrap().carrying, "600");
    assert!(saved.movements[0].accepted_cost_revision_id.is_empty());
}

async fn reviewed_update(
    pool: &PgPool, actor: Uuid, table: &str, id: i64, fields: HashMap<String, Value>, accepted: &str,
) -> Result<(data::PutTableDataResponse, Option<wire::OperationPreview>), Status> {
    let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT row_revision FROM inventory_first.{} WHERE id = $1", crate::catalog::shared::table_source::quote(table))))
        .bind(id).fetch_one(pool).await.unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    let response = crate::tables_data::operations::put_table_data::put_table_data_confirmed_for_actor_timezone(
        pool, data::PutTableDataRequest {
            profile_name: "inventory_first".into(), table_name: table.into(), id, data: fields, expected_revision: revision,
            inventory_review: (!accepted.is_empty()).then(|| wire::DocumentChangeReview { fingerprint: accepted.into(), accounting: None }),
        },
        actor, &sender, "UTC", None, vec!["inventory_first".into()],
    ).await?;
    let preview = response.inventory_preview.clone();
    Ok((response, preview))
}

fn column(name: &str, kind: &str) -> td::ColumnDefinition {
    td::ColumnDefinition {
        name: name.into(),
        field_type: kind.into(),
        ..Default::default()
    }
}

async fn table(pool: &PgPool, name: &str, columns: Vec<td::ColumnDefinition>) -> i64 {
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    crate::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "inventory_first".into(),
            table_name: name.into(),
            columns,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    sqlx::query_scalar("SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = 'inventory_first' AND definition.table_name = $1")
        .bind(name).fetch_one(pool).await.unwrap()
}

async fn mapping(pool: &PgPool, table: i64, name: &str) -> i64 {
    sqlx::query_scalar("SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2")
        .bind(table).bind(name).fetch_one(pool).await.unwrap()
}

async fn setup_binding(pool: &PgPool, actor: Uuid, name: &str, effect: &str) -> i64 {
    setup_binding_at(pool, actor, name, effect, false).await
}

async fn setup_binding_at(pool: &PgPool, actor: Uuid, name: &str, effect: &str, located: bool) -> i64 {
    setup_binding_with_posting(pool, actor, name, effect, located, td::BooleanLedgerOperator::Unspecified).await
}

async fn setup_binding_with_posting(pool: &PgPool, actor: Uuid, name: &str, effect: &str, located: bool, operator: td::BooleanLedgerOperator) -> i64 {
    setup_binding_with_ledgers(pool, actor, name, effect, located, operator, false).await
}

async fn setup_binding_with_ledgers(pool: &PgPool, actor: Uuid, name: &str, effect: &str, located: bool, operator: td::BooleanLedgerOperator, quantity_ledger: bool) -> i64 {
    let mut posting = column("posted", "BOOLEAN");
    posting.boolean_ledger = operator as i32;
    let header_name = format!("{name}_headers");
    let header = table(
        pool,
        &header_name,
        vec![
            column("business_date", "DATE"),
            posting,
            column("note", "TEXT"),
            column("provisional", "BOOLEAN"),
            column("estimate_reason", "TEXT"),
            column("estimate_date", "DATE"),
        ],
    )
    .await;
    let mut amount = column("accepted_cost", "MONEY");
    amount.currency = "EUR".into();
    let mut quantity = column("quantity", "NUMERIC");
    quantity.quantity_ledger = quantity_ledger;
    let mut columns = vec![
            column("document", &format!("LINK({header_name})")),
            column("item", "LINK(items)"),
            quantity,
            column("processed", "NUMERIC"),
            amount,
            column("note", "TEXT"),
        ];
    if located && effect != "arrival" { columns.push(column("stock_location", "LINK(locations)")); }
    if located && matches!(effect, "transfer" | "dispatch") { columns.push(column("destination", "LINK(locations)")); }
    if effect == "arrival" { columns.push(column("original", "LINK(dispatches)")); }
    let source = table(pool, name, columns).await;
    let mut fields = HashMap::from([
        ("name".into(), text(name)),
        ("source_table_id".into(), text(source)),
        ("header_table_id".into(), text(header)),
        ("effect".into(), text(effect)),
        ("posting_trigger".into(), text("boolean_transition")),
        ("amount_semantics".into(), text("line_total")),
        ("ownership".into(), text("profile_owned")),
        ("base_unit".into(), text("kg")),
        ("input_unit".into(), text("kg")),
        ("unit_numerator".into(), text("1")),
        ("unit_denominator".into(), text("1")),
        ("enabled".into(), flag(true)),
    ]);
    for (role, table, column) in [
        ("header_link_column_id", source, "document"),
        ("item_column_id", source, "item"),
        ("quantity_column_id", source, "quantity"),
        ("amount_column_id", source, "accepted_cost"),
        ("date_column_id", header, "business_date"),
        ("posting_column_id", header, "posted"),
    ] {
        fields.insert(role.into(), text(mapping(pool, table, column).await));
    }
    if located && effect != "arrival" { fields.insert("location_column_id".into(), text(mapping(pool, source, "stock_location").await)); }
    if located && matches!(effect, "transfer" | "dispatch") { fields.insert("destination_column_id".into(), text(mapping(pool, source, "destination").await)); }
    if effect == "arrival" { fields.insert("original_column_id".into(), text(mapping(pool, source, "original").await)); }
    let saved = save(
        pool,
        actor,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "inventory_bindings".into(),
            data: fields,
            inventory_review: None,
        },
    )
    .await
    .unwrap();
    let revision: i64 = sqlx::query_scalar("SELECT row_revision FROM inventory_bindings WHERE id = $1")
        .bind(saved.inserted_id).fetch_one(pool).await.unwrap();
    assert_eq!(saved.row_revision, revision);
    saved.inserted_id
}

async fn header(pool: &PgPool, actor: Uuid, name: &str, day: &str) -> i64 {
    save(
        pool,
        actor,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: format!("{name}_headers"),
            data: HashMap::from([
                ("business_date".into(), text(day)),
                ("posted".into(), flag(false)),
                ("note".into(), text("draft")),
            ]),
            inventory_review: None,
        },
    )
    .await
    .unwrap()
    .inserted_id
}

async fn line(
    pool: &PgPool,
    actor: Uuid,
    name: &str,
    document: i64,
    item: &str,
    quantity: &str,
    cost: &str,
) -> Result<i64, Status> {
    let mut fields = HashMap::from([
        ("document".into(), text(document)),
        ("item".into(), text(item)),
        ("quantity".into(), text(quantity)),
        ("note".into(), text("line")),
    ]);
    if !cost.is_empty() { fields.insert("accepted_cost".into(), text(cost)); }
    let mut request = data::PostTableDataRequest {
        profile_name: "inventory_first".into(), table_name: name.into(), data: fields, inventory_review: None,
    };
    let response = save(pool, actor, request.clone()).await?;
    if let Some(preview) = response.inventory_preview {
        request.inventory_review = Some(wire::DocumentChangeReview { fingerprint: preview.fingerprint, accounting: None });
        let saved = save(pool, actor, request).await?;
        assert!(saved.success);
        Ok(saved.inserted_id)
    } else { Ok(response.inserted_id) }
}

async fn update(
    pool: &PgPool,
    actor: Uuid,
    table: &str,
    id: i64,
    fields: HashMap<String, Value>,
) -> Result<data::PutTableDataResponse, Status> {
    let (response, preview) = reviewed_update(pool, actor, table, id, fields.clone(), "").await?;
    match preview {
        Some(preview) => reviewed_update(pool, actor, table, id, fields, &preview.fingerprint).await.map(|(saved, _)| saved),
        None => Ok(response),
    }
}

async fn count_events(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM inventory_events")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
async fn ordinary_document_posting_updates_stock_once_and_protects_source_facts(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    let binding = setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let receipt_line = line(
        &pool,
        actor.actor_id,
        "receipts",
        receipt,
        &item,
        "10",
        "50",
    )
    .await
    .unwrap();
    assert_eq!(count_events(&pool).await, 0);
    update(
        &pool,
        actor.actor_id,
        "receipts_headers",
        receipt,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    update(
        &pool,
        actor.actor_id,
        "receipts_headers",
        receipt,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    assert_eq!(count_events(&pool).await, 1);
    let evidence: serde_json::Value =
        sqlx::query_scalar("SELECT source_snapshot FROM inventory_events")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(evidence["source"]["line"]["source"]["row_id"], receipt_line);
    assert_eq!(evidence["source"]["header"]["source"]["row_id"], receipt);

    let delivery = header(&pool, actor.actor_id, "deliveries", "2026-01-03").await;
    line(
        &pool,
        actor.actor_id,
        "deliveries",
        delivery,
        &item,
        "6",
        "0",
    )
    .await
    .unwrap();
    update(
        &pool,
        actor.actor_id,
        "deliveries_headers",
        delivery,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    let position = super::api::position(
        &pool,
        &actor,
        wire::PositionRequest {
            profile_name: actor.profile_name.into(),
            pool_id: stock.id,
            calculation_id: String::new(),
            cutoff: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(position.remaining.unwrap().carrying, "20");
    assert_eq!(position.physical[0].quantity, "4");
    let receipt_movement = position.movements.iter().find(|movement| movement.kind == wire::MovementKind::Receipt as i32).unwrap();
    let source = receipt_movement.evidence.as_ref().unwrap();
    assert_eq!(source.line.as_ref().unwrap().row_id, receipt_line.to_string());
    assert_eq!(source.line.as_ref().unwrap().table.as_ref().unwrap().name, "receipts");
    assert_eq!(source.header.as_ref().unwrap().row_id, receipt.to_string());
    assert_eq!(source.line.as_ref().unwrap().accepted_revision, evidence["source"]["line"]["revision"].as_i64().unwrap().to_string());
    let delivery_movement = position.movements.iter().find(|movement| movement.kind == wire::MovementKind::Delivery as i32).unwrap();
    assert_eq!(delivery_movement.allocations[0].receipt_event_id, receipt_movement.event_id);
    assert_eq!(position.layers[0].receipt_event_id, receipt_movement.event_id);

    update(
        &pool,
        actor.actor_id,
        "receipts",
        receipt_line,
        HashMap::from([("note".into(), text("additional reference"))]),
    )
    .await
    .unwrap();
    let after_note = super::api::position(&pool, &actor, wire::PositionRequest {
        profile_name: actor.profile_name.into(), pool_id: position.pool.as_ref().unwrap().id.clone(),
        calculation_id: String::new(), cutoff: None,
    }).await.unwrap();
    assert_eq!(after_note.movements[0].evidence, receipt_movement.evidence);
    assert!(
        reviewed_update(
            &pool, actor.actor_id, "receipts", receipt_line,
            HashMap::from([("quantity".into(), text("11"))]), "",
        ).await.unwrap().1.is_some()
    );
    assert!(
        update(
            &pool,
            actor.actor_id,
            "receipts_headers",
            receipt,
            HashMap::from([("posted".into(), flag(false))])
        )
        .await
        .is_err()
    );
    assert!(
        update(
            &pool,
            actor.actor_id,
            "receipts",
            receipt_line,
            HashMap::from([("deleted".into(), flag(true))])
        )
        .await
        .is_err()
    );
    assert!(
        line(&pool, actor.actor_id, "receipts", receipt, &item, "1", "5")
            .await
            .is_ok()
    );
    // Disabling future posting must not release already-posted document facts.
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    let revision: i64 =
        sqlx::query_scalar("SELECT row_revision FROM inventory_bindings WHERE id = $1")
            .bind(binding)
            .fetch_one(&pool)
            .await
            .unwrap();
    crate::tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
        &pool,
        data::PutTableDataRequest {
            inventory_review: None,
            profile_name: actor.profile_name.into(),
            table_name: "inventory_bindings".into(),
            id: binding,
            data: HashMap::from([("enabled".into(), flag(false))]),
            expected_revision: revision,
        },
        actor.actor_id,
        &sender,
        "UTC",
        None,
    )
    .await
    .unwrap();
    assert!(
        line(&pool, actor.actor_id, "receipts", receipt, &item, "1", "5")
            .await
            .is_ok()
    );
    assert_eq!(count_events(&pool).await, 3);
}

#[sqlx::test(migrations = false)]
async fn a_shortage_rolls_back_the_entire_document_and_its_posting_flag(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    line(
        &pool,
        actor.actor_id,
        "receipts",
        receipt,
        &item,
        "10",
        "50",
    )
    .await
    .unwrap();
    update(
        &pool,
        actor.actor_id,
        "receipts_headers",
        receipt,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    let delivery = header(&pool, actor.actor_id, "deliveries", "2026-01-03").await;
    line(
        &pool,
        actor.actor_id,
        "deliveries",
        delivery,
        &item,
        "7",
        "0",
    )
    .await
    .unwrap();
    line(
        &pool,
        actor.actor_id,
        "deliveries",
        delivery,
        &item,
        "5",
        "0",
    )
    .await
    .unwrap();
    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM inventory_operations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        update(
            &pool,
            actor.actor_id,
            "deliveries_headers",
            delivery,
            HashMap::from([("posted".into(), flag(true))])
        )
        .await
        .is_err()
    );
    assert_eq!(count_events(&pool).await, 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM inventory_operations")
            .fetch_one(&pool)
            .await
            .unwrap(),
        before
    );
    let physical: String = sqlx::query_scalar("SELECT column_meta.physical_name FROM table_definition_columns column_meta JOIN table_definitions definition ON definition.id = column_meta.table_definition_id WHERE definition.table_name = 'deliveries_headers' AND column_meta.display_name = 'posted'").fetch_one(&pool).await.unwrap();
    let posted: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM inventory_first.deliveries_headers WHERE id = $1",
        crate::catalog::shared::table_source::quote(&physical)
    )))
    .bind(delivery)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!posted);
}

#[sqlx::test(migrations = false)]
async fn competing_documents_cannot_both_consume_the_same_available_stock(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    line(&pool, actor.actor_id, "receipts", receipt, &item, "8", "40")
        .await
        .unwrap();
    update(
        &pool,
        actor.actor_id,
        "receipts_headers",
        receipt,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    let first = header(&pool, actor.actor_id, "deliveries", "2026-01-03").await;
    let second = header(&pool, actor.actor_id, "deliveries", "2026-01-03").await;
    for document in [first, second] {
        line(
            &pool,
            actor.actor_id,
            "deliveries",
            document,
            &item,
            "6",
            "0",
        )
        .await
        .unwrap();
    }
    let (first, second) = tokio::join!(
        update(
            &pool,
            actor.actor_id,
            "deliveries_headers",
            first,
            HashMap::from([("posted".into(), flag(true))])
        ),
        update(
            &pool,
            actor.actor_id,
            "deliveries_headers",
            second,
            HashMap::from([("posted".into(), flag(true))])
        ),
    );
    assert_ne!(first.is_ok(), second.is_ok());
    assert_eq!(count_events(&pool).await, 2);
    let position = super::api::position(
        &pool,
        &actor,
        wire::PositionRequest {
            profile_name: actor.profile_name.into(),
            pool_id: stock.id,
            calculation_id: String::new(),
            cutoff: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(position.physical[0].quantity, "2");
    assert_eq!(position.remaining.unwrap().carrying, "10");
}

#[sqlx::test(migrations = false)]
async fn mapped_provisional_receipts_require_estimate_evidence_and_keep_it_in_history(pool: PgPool) {
    let (actor, mut setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    setup.ledger_name.clear();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    assert!(stock.ledger_name.starts_with("inventory:"));
    let binding_id = setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let workspace = super::api::workspace(&pool, &actor).await.unwrap();
    let mut binding = workspace.bindings.into_iter().find(|binding| binding.id == binding_id.to_string()).unwrap();
    let header_table = binding.header_table_id.parse::<i64>().unwrap();
    binding.provisional_column_id = mapping(&pool, header_table, "provisional").await.to_string();
    binding.estimate_reason_column_id = mapping(&pool, header_table, "estimate_reason").await.to_string();
    binding.estimate_date_column_id = mapping(&pool, header_table, "estimate_date").await.to_string();
    let request = wire::SaveBindingRequest { profile_name: actor.profile_name.into(), binding: Some(binding), request_key: Uuid::new_v4().to_string() };
    let saved = super::binding_api::save(&pool, &actor, request.clone()).await.unwrap();
    let repeated = super::binding_api::save(&pool, &actor, request).await.unwrap();
    assert_eq!(saved, repeated);
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM inventory_binding_revisions WHERE binding_id = $1").bind(binding_id).fetch_one(&pool).await.unwrap(), 2);
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    line(&pool, actor.actor_id, "receipts", receipt, &item, "10", "50").await.unwrap();
    let missing = update(&pool, actor.actor_id, "receipts_headers", receipt, HashMap::from([("posted".into(), flag(true)), ("provisional".into(), flag(true))])).await;
    assert!(missing.is_err());
    assert_eq!(count_events(&pool).await, 0);
    update(&pool, actor.actor_id, "receipts_headers", receipt, HashMap::from([
        ("posted".into(), flag(true)), ("provisional".into(), flag(true)),
        ("estimate_reason".into(), text("Supplier quotation pending final invoice")), ("estimate_date".into(), text("2026-01-02")),
    ])).await.unwrap();
    let position = super::api::position(&pool, &actor, wire::PositionRequest {
        profile_name: actor.profile_name.into(), pool_id: stock.id.clone(), calculation_id: String::new(), cutoff: None,
    }).await.unwrap();
    assert!(position.remaining.as_ref().unwrap().provisional);
    assert_eq!(position.remaining.as_ref().unwrap().carrying, "50");
    let snapshot: serde_json::Value = sqlx::query_scalar("SELECT payload FROM inventory_events").fetch_one(&pool).await.unwrap();
    assert_eq!(snapshot["movement"]["value"]["portions"][0]["finality"]["value"]["reason"], "Supplier quotation pending final invoice");
    let (review, _) = reviewed_update(&pool, actor.actor_id, "receipts_headers", receipt, HashMap::from([("provisional".into(), flag(false))]), "").await.unwrap();
    assert!(!review.success);
    assert!(review.inventory_preview.is_some());
    let historical = position.calculation_id;
    let source = position.movements[0].evidence.clone();
    let receipt_id = position.movements[0].event_id.parse::<i64>().unwrap();
    let corrected = super::operations::prepare(&pool, &actor, Uuid::new_v4(), super::operation_model::ManualRequest {
        kind: super::operation_model::OperationKind::AcceptCosts, reason: "Accept final supplier cost".into(),
        pools: vec![super::operation_model::PoolChange { corrections: vec![], pool_id: stock.id.parse().unwrap(), events: vec![], costs: vec![super::operation_model::CostDraft {
            receipt: super::model::EventId(receipt_id), previous_revision: None,
            portions: vec![super::model::CostPortion { quantity: rust_decimal_macros::dec!(10), total: crate::column_types::money::money_from_decimal(rust_decimal_macros::dec!(60), "EUR").unwrap(), finality: super::model::CostFinality::Final }],
            reason: "Accepted supplier invoice".into(), mode: super::model::CorrectionMode::RestateHistory,
        }] }], accounting: None,
    }).await.unwrap();
    super::operations::apply(&pool, &actor, corrected.operation_id, &corrected.fingerprint).await.unwrap();
    let original = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id.clone(), calculation_id: historical, cutoff: None }).await.unwrap();
    assert!(original.remaining.unwrap().provisional);
    assert_eq!(original.movements[0].evidence, source);
    assert!(original.movements[0].cost_revision_reason.is_empty());
    let latest = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, calculation_id: String::new(), cutoff: None }).await.unwrap();
    assert!(!latest.remaining.as_ref().unwrap().provisional);
    assert_eq!(latest.remaining.as_ref().unwrap().carrying, "60");
    assert_eq!(latest.physical[0].quantity, "10");
    assert_eq!(latest.movements[0].evidence, source);
    assert_eq!(latest.movements[0].cost_revision_reason, "Accepted supplier invoice");
}

#[sqlx::test(migrations = false)]
async fn typed_workflow_save_checks_revisions_and_retries_without_creating_duplicate_bindings(pool: PgPool) {
    let (actor, _) = super::api_tests::setup(&pool).await;
    let binding = setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let disabled = update(&pool, actor.actor_id, "inventory_bindings", binding, HashMap::from([("enabled".into(), flag(false))])).await.unwrap();
    let revision: i64 = sqlx::query_scalar("SELECT row_revision FROM inventory_bindings WHERE id = $1")
        .bind(binding).fetch_one(&pool).await.unwrap();
    assert_eq!(disabled.row_revision, revision);
    let workspace = super::api::workspace(&pool, &actor).await.unwrap();
    assert!(workspace.document_tables.iter().flat_map(|table| &table.fields).any(|field| field.kind == wire::FieldKind::Money as i32 && field.currency == "EUR"));
    let mut draft = workspace.bindings[0].clone();
    draft.id.clear(); draft.revision.clear(); draft.enabled = false; draft.name = "Alternative receipt workflow".into();
    let request = wire::SaveBindingRequest { profile_name: actor.profile_name.into(), binding: Some(draft), request_key: Uuid::new_v4().to_string() };
    let saved = super::binding_api::save(&pool, &actor, request.clone()).await.unwrap();
    assert_eq!(super::binding_api::save(&pool, &actor, request).await.unwrap(), saved);
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM inventory_bindings").fetch_one(&pool).await.unwrap(), 2);
    let mut invalid = saved.clone(); invalid.effect = 9999;
    let error = super::binding_api::save(&pool, &actor, wire::SaveBindingRequest { profile_name: actor.profile_name.into(), binding: Some(invalid), request_key: Uuid::new_v4().to_string() }).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    let mut changed = saved.clone(); changed.name = "Renamed draft".into();
    let result = super::binding_api::save(&pool, &actor, wire::SaveBindingRequest { profile_name: actor.profile_name.into(), binding: Some(changed), request_key: Uuid::new_v4().to_string() }).await.unwrap();
    assert_ne!(result.revision, saved.revision);
    let error = super::binding_api::save(&pool, &actor, wire::SaveBindingRequest { profile_name: actor.profile_name.into(), binding: Some(saved), request_key: Uuid::new_v4().to_string() }).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Aborted);
}

#[sqlx::test(migrations = false)]
async fn explanations_and_cost_previews_require_access_to_retained_source_lines_and_headers(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    line(&pool, actor.actor_id, "receipts", receipt, &item, "10", "50").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", receipt, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let request = wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id.clone(), calculation_id: String::new(), cutoff: None };
    let original = super::api::position(&pool, &actor, request.clone()).await.unwrap();
    let correction = super::operation_model::ManualRequest {
        kind: super::operation_model::OperationKind::AcceptCosts, reason: "Final supplier cost".into(),
        pools: vec![super::operation_model::PoolChange { corrections: vec![], pool_id: stock.id.parse().unwrap(), events: vec![], costs: vec![super::operation_model::CostDraft {
            receipt: super::model::EventId(original.movements[0].event_id.parse().unwrap()), previous_revision: None,
            portions: vec![super::model::CostPortion { quantity: rust_decimal_macros::dec!(10), total: crate::column_types::money::money_from_decimal(rust_decimal_macros::dec!(60), "EUR").unwrap(), finality: super::model::CostFinality::Final }],
            reason: "Accepted invoice".into(), mode: super::model::CorrectionMode::RestateHistory,
        }] }], accounting: None,
    };
    let preview = super::operations::prepare(&pool, &actor, Uuid::new_v4(), correction.clone()).await.unwrap();
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND action = 'read' AND object = 'data:inventory_first/*'").execute(&pool).await.unwrap();
    for table in ["items", "inventory_calculations"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')")
            .bind(format!("data:inventory_first/{table}")).execute(&pool).await.unwrap();
    }
    crate::auth::rbac::reload(&pool).await.unwrap();
    assert_eq!(super::api::position(&pool, &actor, request.clone()).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    let mut historical_request = request.clone();
    historical_request.calculation_id = original.calculation_id.clone();
    assert_eq!(super::api::position(&pool, &actor, historical_request).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(super::operations::get_preview(&pool, &actor, preview.operation_id).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(super::operations::apply(&pool, &actor, preview.operation_id, &preview.fingerprint).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    let operations: i64 = sqlx::query_scalar("SELECT count(*) FROM inventory_operations").fetch_one(&pool).await.unwrap();
    assert_eq!(super::operations::prepare(&pool, &actor, Uuid::new_v4(), correction).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM inventory_operations").fetch_one(&pool).await.unwrap(), operations);
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:inventory_first/receipts', 'read')").execute(&pool).await.unwrap();
    crate::auth::rbac::reload(&pool).await.unwrap();
    assert_eq!(super::api::position(&pool, &actor, request.clone()).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:inventory_first/receipts_headers', 'read')").execute(&pool).await.unwrap();
    crate::auth::rbac::reload(&pool).await.unwrap();
    let restored = super::api::position(&pool, &actor, request).await.unwrap();
    assert_eq!(restored.movements[0].evidence, original.movements[0].evidence);
    let historical = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, calculation_id: original.calculation_id, cutoff: None }).await.unwrap();
    assert_eq!(historical.movements[0].evidence, restored.movements[0].evidence);
}

#[sqlx::test(migrations = false)]
async fn count_documents_use_effective_stock_and_cost_only_the_converted_surplus(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let binding_id = setup_binding(&pool, actor.actor_id, "counts", "stock_count").await;
    let mut binding = super::api::workspace(&pool, &actor).await.unwrap().bindings.into_iter()
        .find(|binding| binding.id == binding_id.to_string()).unwrap();
    binding.input_unit = "box".into(); binding.unit_numerator = "2".into(); binding.cost_basis = wire::CostBasis::UnitCost as i32;
    super::binding_api::save(&pool, &actor, wire::SaveBindingRequest { profile_name: actor.profile_name.into(), binding: Some(binding), request_key: Uuid::new_v4().to_string() }).await.unwrap();
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    line(&pool, actor.actor_id, "receipts", receipt, &item, "10", "50").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", receipt, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let delivery = header(&pool, actor.actor_id, "deliveries", "2026-01-10").await;
    line(&pool, actor.actor_id, "deliveries", delivery, &item, "4", "0").await.unwrap();
    update(&pool, actor.actor_id, "deliveries_headers", delivery, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let count = header(&pool, actor.actor_id, "counts", "2026-01-05").await;
    line(&pool, actor.actor_id, "counts", count, &item, "4", "").await.unwrap();
    update(&pool, actor.actor_id, "counts_headers", count, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let request = wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, calculation_id: String::new(), cutoff: None };
    let shortage = super::api::position(&pool, &actor, request.clone()).await.unwrap();
    assert_eq!(shortage.physical[0].quantity, "4");
    assert_eq!(shortage.remaining.as_ref().unwrap().carrying, "20");
    let count_movement = shortage.movements.iter().find(|movement| movement.kind == wire::MovementKind::StockCount as i32).unwrap();
    assert_eq!(count_movement.allocations[0].quantity, "2");
    assert_eq!(count_movement.allocations[0].amounts.as_ref().unwrap().carrying, "10");
    assert_eq!(count_movement.evidence.as_ref().unwrap().header.as_ref().unwrap().row_id, count.to_string());
    update(&pool, actor.actor_id, "counts_headers", count, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    assert_eq!(count_events(&pool).await, 3);
    let surplus = header(&pool, actor.actor_id, "counts", "2026-01-06").await;
    let surplus_line = line(&pool, actor.actor_id, "counts", surplus, &item, "6", "").await.unwrap();
    assert!(update(&pool, actor.actor_id, "counts_headers", surplus, HashMap::from([("posted".into(), flag(true))])).await.is_err());
    assert_eq!(count_events(&pool).await, 3);
    update(&pool, actor.actor_id, "counts", surplus_line, HashMap::from([("accepted_cost".into(), text("7"))])).await.unwrap();
    update(&pool, actor.actor_id, "counts_headers", surplus, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let valued = super::api::position(&pool, &actor, request.clone()).await.unwrap();
    assert_eq!(valued.physical[0].quantity, "8");
    assert_eq!(valued.remaining.as_ref().unwrap().carrying, "34");
    let surplus_movement = valued.movements.iter().find(|movement| movement.evidence.as_ref().unwrap().header.as_ref().unwrap().row_id == surplus.to_string() && movement.kind == wire::MovementKind::StockCount as i32).unwrap();
    assert_eq!(surplus_movement.effect.as_ref().unwrap().carrying, "14");
    assert_eq!(surplus_movement.physical[0].quantity, "4");
    let zero_cost = header(&pool, actor.actor_id, "counts", "2026-01-07").await;
    line(&pool, actor.actor_id, "counts", zero_cost, &item, "7", "0").await.unwrap();
    update(&pool, actor.actor_id, "counts_headers", zero_cost, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let latest = super::api::position(&pool, &actor, request.clone()).await.unwrap();
    assert_eq!(latest.physical[0].quantity, "10");
    assert_eq!(latest.remaining.as_ref().unwrap().carrying, "34");
    let historical = super::api::position(&pool, &actor, wire::PositionRequest { calculation_id: shortage.calculation_id, ..request }).await.unwrap();
    assert_eq!(historical.physical[0].quantity, "4");
    assert_eq!(historical.remaining.as_ref().unwrap().carrying, "20");
}

#[sqlx::test(migrations = false)]
async fn count_documents_reject_duplicate_item_locations_and_unused_costs(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "counts", "stock_count").await;
    let duplicate = header(&pool, actor.actor_id, "counts", "2026-01-02").await;
    for _ in 0..2 { line(&pool, actor.actor_id, "counts", duplicate, &item, "1", "5").await.unwrap(); }
    let error = update(&pool, actor.actor_id, "counts_headers", duplicate, HashMap::from([("posted".into(), flag(true))])).await.unwrap_err();
    assert!(error.message().contains("one count"));
    assert_eq!(count_events(&pool).await, 0);
    let count = header(&pool, actor.actor_id, "counts", "2026-01-03").await;
    let source = line(&pool, actor.actor_id, "counts", count, &item, "0", "5").await.unwrap();
    let error = update(&pool, actor.actor_id, "counts_headers", count, HashMap::from([("posted".into(), flag(true))])).await.unwrap_err();
    assert!(error.message().contains("no surplus"));
    assert_eq!(count_events(&pool).await, 0);
    update(&pool, actor.actor_id, "counts", source, HashMap::from([("accepted_cost".into(), Value { kind: Some(Kind::NullValue(0)) })])).await.unwrap();
    update(&pool, actor.actor_id, "counts_headers", count, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    assert_eq!(count_events(&pool).await, 1);
    let request = wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, calculation_id: String::new(), cutoff: None };
    let position = super::api::position(&pool, &actor, request.clone()).await.unwrap();
    assert_eq!(position.remaining.as_ref().unwrap().carrying, "0");
    assert!(position.movements[0].physical.is_empty());
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM quantity_ledger WHERE name = 'public_stock'").fetch_one(&pool).await.unwrap(), 0);
    let surplus = header(&pool, actor.actor_id, "counts", "2026-01-04").await;
    line(&pool, actor.actor_id, "counts", surplus, &item, "2", "5").await.unwrap();
    update(&pool, actor.actor_id, "counts_headers", surplus, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let valued = super::api::position(&pool, &actor, request.clone()).await.unwrap();
    assert_eq!(valued.physical[0].quantity, "2");
    assert_eq!(valued.remaining.as_ref().unwrap().carrying, "5");
    let empty = header(&pool, actor.actor_id, "counts", "2026-01-05").await;
    line(&pool, actor.actor_id, "counts", empty, &item, "0", "").await.unwrap();
    update(&pool, actor.actor_id, "counts_headers", empty, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let depleted = super::api::position(&pool, &actor, request).await.unwrap();
    assert_eq!(depleted.physical[0].quantity, "0");
    assert_eq!(depleted.remaining.as_ref().unwrap().carrying, "0");
    assert_eq!(count_events(&pool).await, 3);
}

#[sqlx::test(migrations = false)]
async fn count_documents_respect_same_date_line_order(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    setup_binding(&pool, actor.actor_id, "counts", "stock_count").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let first = line(&pool, actor.actor_id, "receipts", receipt, &item, "10", "50").await.unwrap();
    let later = line(&pool, actor.actor_id, "receipts", receipt, &item, "1", "5").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", receipt, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let count = header(&pool, actor.actor_id, "counts", "2026-01-02").await;
    let counted = line(&pool, actor.actor_id, "counts", count, &item, "8", "").await.unwrap();
    assert_eq!(counted, first);
    assert!(counted < later);
    update(&pool, actor.actor_id, "counts_headers", count, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let position = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, calculation_id: String::new(), cutoff: None }).await.unwrap();
    assert_eq!(position.physical[0].quantity, "9");
    assert_eq!(position.remaining.as_ref().unwrap().carrying, "45");
    let movement = position.movements.iter().find(|movement| movement.kind == wire::MovementKind::StockCount as i32).unwrap();
    assert_eq!(movement.allocations[0].quantity, "2");
}

#[sqlx::test(migrations = false)]
async fn location_setup_and_dispatch_arrivals_conserve_stock_and_value(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    let locations = table(&pool, "locations", vec![column("name", "TEXT")]).await;
    let mut sites = Vec::new();
    for name in ["Main warehouse", "Shop"] {
        let row = save(&pool, actor.actor_id, data::PostTableDataRequest { profile_name: actor.profile_name.into(), table_name: "locations".into(), data: HashMap::from([("name".into(), text(name))]) , inventory_review: None }).await.unwrap();
        let request = wire::AdoptLocationRequest { profile_name: actor.profile_name.into(), request_key: Uuid::new_v4().to_string(), pool_id: stock.id.clone(),
            location: Some(wire::RecordReference { table_id: locations.to_string(), row_id: row.inserted_id.to_string() }), opening_mode: wire::OpeningMode::CreateQuantity as i32,
            ledger_name: String::new(), existing_quantity: "0".into(), quantity_type: wire::StockQuantityType::Decimal as i32, reason: "Set up stock location".into(),
            column_target: None, };
        let result = super::location_api::adopt(&pool, &actor, request.clone()).await.unwrap();
        assert_eq!(super::location_api::adopt(&pool, &actor, request.clone()).await.unwrap(), result);
        let mut changed = request;
        changed.reason = "Different setup inputs".into();
        assert_eq!(super::location_api::adopt(&pool, &actor, changed).await.unwrap_err().code(), tonic::Code::AlreadyExists);
        sites.push(row.inserted_id);
    }
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM inventory_quantity_targets").fetch_one(&pool).await.unwrap(), 3);
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    let deletion = crate::tables_data::operations::delete_table_data::delete_table_data(&pool,
        data::DeleteTableDataRequest { profile_name: actor.profile_name.into(), table_name: "locations".into(), record_id: sites[0], expected_revision: 1 , inventory_review: None }, &sender, None).await.unwrap_err();
    assert!(deletion.message().contains("stock location"));
    let opening_time = wire::EffectiveTime { kind: wire::TimeKind::Date as i32, value: "2026-01-01".into() };
    let opening = super::api_contract::request(wire::PreviewRequest {
        profile_name: actor.profile_name.into(), request_key: Uuid::new_v4().to_string(), kind: wire::OperationKind::Opening as i32, reason: "Opening stock at the main warehouse".into(),
        pools: vec![wire::PoolChange { corrections: vec![], pool_id: stock.id.clone(), costs: vec![], entries: vec![wire::Entry {
            kind: wire::EntryKind::Opening as i32, location: Some(wire::StockLocation { kind: wire::LocationKind::Site as i32, record: Some(wire::RecordReference { table_id: locations.to_string(), row_id: sites[0].to_string() }), dispatch_event_id: String::new() }),
            effective: Some(opening_time.clone()), sequence: "1".into(), acquisition_time: Some(opening_time), acquisition_sequence: "1".into(), opening_mode: wire::OpeningMode::CreateQuantity as i32,
            portions: vec![wire::CostPortion { quantity: "2".into(), amount: "10".into(), currency: "EUR".into(), finality: wire::Finality::Final as i32, ..Default::default() }], ..Default::default()
        }] }], accounting: None,
    }).unwrap();
    let opening = super::operations::prepare(&pool, &actor, Uuid::new_v4(), opening).await.unwrap();
    super::operations::apply(&pool, &actor, opening.operation_id, &opening.fingerprint).await.unwrap();
    for (name, effect) in [("receipts", "receipt"), ("dispatches", "dispatch"), ("arrivals", "arrival"), ("transfers", "transfer")] {
        setup_binding_at(&pool, actor.actor_id, name, effect, true).await;
    }
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let source = line(&pool, actor.actor_id, "receipts", receipt, &item, "8", "40").await.unwrap();
    update(&pool, actor.actor_id, "receipts", source, HashMap::from([("stock_location".into(), text(sites[0]))])).await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", receipt, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let dispatch = header(&pool, actor.actor_id, "dispatches", "2026-01-03").await;
    let dispatch_line = line(&pool, actor.actor_id, "dispatches", dispatch, &item, "6", "0").await.unwrap();
    update(&pool, actor.actor_id, "dispatches", dispatch_line, HashMap::from([("stock_location".into(), text(sites[0])), ("destination".into(), text(sites[1]))])).await.unwrap();
    update(&pool, actor.actor_id, "dispatches_headers", dispatch, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let request = wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id.clone(), calculation_id: String::new(), cutoff: None };
    let dispatched = super::api::position(&pool, &actor, request.clone()).await.unwrap();
    assert_eq!(dispatched.remaining.as_ref().unwrap().carrying, "50");
    assert_eq!(dispatched.physical.iter().find(|value| value.location.as_ref().unwrap().kind == wire::LocationKind::InTransit as i32).unwrap().quantity, "6");
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM inventory_quantity_targets").fetch_one(&pool).await.unwrap(), 4);
    for (day, quantity) in [("2026-01-04", "2"), ("2026-01-05", "4")] {
        let arrival = header(&pool, actor.actor_id, "arrivals", day).await;
        let source = line(&pool, actor.actor_id, "arrivals", arrival, &item, quantity, "0").await.unwrap();
        update(&pool, actor.actor_id, "arrivals", source, HashMap::from([("original".into(), text(dispatch_line))])).await.unwrap();
        update(&pool, actor.actor_id, "arrivals_headers", arrival, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
        update(&pool, actor.actor_id, "arrivals_headers", arrival, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
        let position = super::api::position(&pool, &actor, request.clone()).await.unwrap();
        assert_eq!(position.remaining.as_ref().unwrap().carrying, "50");
        let transit = position.physical.iter().find(|value| value.location.as_ref().unwrap().kind == wire::LocationKind::InTransit as i32).unwrap();
        assert_eq!(transit.quantity, if quantity == "2" { "4" } else { "0" });
    }
    let excess = header(&pool, actor.actor_id, "arrivals", "2026-01-06").await;
    let source = line(&pool, actor.actor_id, "arrivals", excess, &item, "1", "0").await.unwrap();
    update(&pool, actor.actor_id, "arrivals", source, HashMap::from([("original".into(), text(dispatch_line))])).await.unwrap();
    assert!(update(&pool, actor.actor_id, "arrivals_headers", excess, HashMap::from([("posted".into(), flag(true))])).await.is_err());
    assert_eq!(count_events(&pool).await, 5);
    let transfer = header(&pool, actor.actor_id, "transfers", "2026-01-07").await;
    let source = line(&pool, actor.actor_id, "transfers", transfer, &item, "2", "0").await.unwrap();
    update(&pool, actor.actor_id, "transfers", source, HashMap::from([("stock_location".into(), text(sites[1])), ("destination".into(), text(sites[0]))])).await.unwrap();
    update(&pool, actor.actor_id, "transfers_headers", transfer, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let position = super::api::position(&pool, &actor, request).await.unwrap();
    assert_eq!(position.remaining.as_ref().unwrap().carrying, "50");
    for (site, quantity) in [(sites[0], "6"), (sites[1], "4")] {
        assert_eq!(position.physical.iter().find(|value| value.location.as_ref().unwrap().record.as_ref().is_some_and(|record| record.row_id == site.to_string())).unwrap().quantity, quantity);
    }
}

#[sqlx::test(migrations = false)]
async fn quantity_contribution_documents_preview_and_reconcile_without_double_posting(pool: PgPool) {
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    let (actor, mut setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.clone().unwrap();
    setup.ledger_name.clear();
    setup.column_target = Some(wire::QuantityColumnTarget {
        record: Some(item.clone()), column_id: mapping(&pool, item.table_id.parse().unwrap(), "stock").await.to_string(),
    });
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    let binding = setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    let revision = sqlx::query_scalar("SELECT row_revision FROM inventory_bindings WHERE id = $1").bind(binding).fetch_one(&pool).await.unwrap();
    crate::tables_data::operations::put_table_data::put_table_data_for_actor_timezone(&pool, data::PutTableDataRequest {
        profile_name: actor.profile_name.into(), table_name: "inventory_bindings".into(), id: binding, expected_revision: revision,
        data: HashMap::from([("posting_trigger".into(), text("quantity_contribution")), ("posting_column_id".into(), Value { kind: Some(Kind::NullValue(0)) })]),
        inventory_review: None,
    }, actor.actor_id, &sender, "UTC", None).await.unwrap();
    let source: i64 = sqlx::query_scalar("SELECT source_table_id FROM inventory_bindings WHERE id = $1").bind(binding).fetch_one(&pool).await.unwrap();
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    crate::table_script::post_table_script(&db, common::proto::komp_ac::table_script::PostTableScriptRequest {
        table_definition_id: source, target_column: "processed".into(),
        script: r#"(quantity-add "item" "stock" (steel_get_column "receipts" "quantity"))"#.into(), description: String::new(),
    }).await.unwrap();
    let document = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let mut request = data::PostTableDataRequest {
        profile_name: actor.profile_name.into(), table_name: "receipts".into(), inventory_review: None,
        data: HashMap::from([("document".into(), text(document)), ("item".into(), text(&item.row_id)), ("quantity".into(), text("100")), ("accepted_cost".into(), text("500"))]),
    };
    let preview = save(&pool, actor.actor_id, request.clone()).await.unwrap();
    assert!(!preview.success);
    let fingerprint = preview.inventory_preview.unwrap().fingerprint;
    assert_eq!(save(&pool, actor.actor_id, request.clone()).await.unwrap().inventory_preview.unwrap().fingerprint, fingerprint);
    assert_eq!(count_events(&pool).await, 0);
    let balance = || async {
        sqlx::query_scalar::<_, Decimal>("SELECT stock FROM inventory_first.items WHERE id = $1")
            .bind(item.row_id.parse::<i64>().unwrap()).fetch_one(&pool).await.unwrap()
    };
    assert_eq!(balance().await, dec!(0));
    request.inventory_review = Some(wire::DocumentChangeReview { fingerprint, accounting: None });
    let saved = save(&pool, actor.actor_id, request).await.unwrap();
    assert!(saved.success);
    assert_eq!(balance().await, dec!(100));
    let edits = HashMap::from([("quantity".into(), text("10")), ("accepted_cost".into(), text("50"))]);
    let (_, preview) = reviewed_update(&pool, actor.actor_id, "receipts", saved.inserted_id, edits.clone(), "").await.unwrap();
    assert_eq!(balance().await, dec!(100));
    reviewed_update(&pool, actor.actor_id, "receipts", saved.inserted_id, edits, &preview.unwrap().fingerprint).await.unwrap();
    assert_eq!(balance().await, dec!(10));
    let position = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id.clone(), ..Default::default() }).await.unwrap();
    assert_eq!(position.physical[0].quantity, "10");
    assert_eq!(position.remaining.unwrap().carrying, "50");
    let revision = sqlx::query_scalar("SELECT row_revision FROM inventory_first.receipts WHERE id = $1").bind(saved.inserted_id).fetch_one(&pool).await.unwrap();
    let mut delete = data::DeleteTableDataRequest { profile_name: actor.profile_name.into(), table_name: "receipts".into(), record_id: saved.inserted_id, expected_revision: revision, inventory_review: None };
    let preview = crate::tables_data::operations::delete_table_data::delete_table_data(&pool, delete.clone(), &sender, Some(actor.actor_id)).await.unwrap();
    assert!(!preview.success);
    assert_eq!(balance().await, dec!(10));
    delete.inventory_review = Some(wire::DocumentChangeReview { fingerprint: preview.inventory_preview.unwrap().fingerprint, accounting: None });
    assert!(crate::tables_data::operations::delete_table_data::delete_table_data(&pool, delete, &sender, Some(actor.actor_id)).await.unwrap().success);
    assert_eq!(balance().await, dec!(0));
    assert_eq!(count_events(&pool).await, 1);
    let entries: i64 = sqlx::query_scalar("SELECT count(*) FROM inventory_quantity_contributions WHERE signed_quantity <> 0").fetch_one(&pool).await.unwrap();
    assert_eq!(entries, 3);

    let import = crate::tables_data::import::begin(&pool, actor.actor_id, actor.profile_name).await.unwrap();
    let revision = sqlx::query_scalar("SELECT import_revision FROM table_definitions WHERE id = $1").bind(source).fetch_one(&pool).await.unwrap();
    crate::tables_data::import::stage(&pool, import, actor.actor_id, "receipts", revision, vec![
        data::TableDataImportRow { data: HashMap::from([("document".into(), text(document)), ("item".into(), text(&item.row_id)), ("quantity".into(), text("2")), ("accepted_cost".into(), text("10"))]), ..Default::default() },
        data::TableDataImportRow { data: HashMap::from([("document".into(), text(document)), ("item".into(), text(&item.row_id)), ("quantity".into(), text("3")), ("accepted_cost".into(), text("15"))]), ..Default::default() },
    ]).await.unwrap();
    let tables = vec!["receipts".into()];
    let preview = crate::tables_data::import::commit(&pool, import, actor.actor_id, &tables, &sender, "UTC", None, Default::default()).await.unwrap();
    assert!(!preview.success);
    assert_eq!(balance().await, dec!(0));
    assert_eq!(count_events(&pool).await, 1);
    let repeated = crate::tables_data::import::commit(&pool, import, actor.actor_id, &tables, &sender, "UTC", None, Default::default()).await.unwrap();
    let fingerprint = preview.inventory_preview.unwrap().fingerprint;
    assert_eq!(repeated.inventory_preview.unwrap().fingerprint, fingerprint);
    let confirmed = crate::tables_data::import::commit(&pool, import, actor.actor_id, &tables, &sender, "UTC", None,
        wire::DocumentChangeReview { fingerprint, accounting: None }).await.unwrap();
    assert!(confirmed.success);
    assert_eq!(confirmed.inserted_rows, 2);
    assert_eq!(balance().await, dec!(5));
    assert_eq!(count_events(&pool).await, 3);
    assert!(crate::tables_data::import::commit(&pool, import, actor.actor_id, &tables, &sender, "UTC", None, Default::default()).await.unwrap().success);
    assert_eq!(balance().await, dec!(5));
}

#[sqlx::test(migrations = false)]
async fn import_counts_include_receipts_from_the_same_uncommitted_batch(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    let receipt_binding = setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let count_binding = setup_binding(&pool, actor.actor_id, "counts", "stock_count").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let count = header(&pool, actor.actor_id, "counts", "2026-01-03").await;
    update(&pool, actor.actor_id, "receipts_headers", receipt, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    update(&pool, actor.actor_id, "counts_headers", count, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let import = crate::tables_data::import::begin(&pool, actor.actor_id, actor.profile_name).await.unwrap();
    for (name, binding, document, quantity, cost) in [("receipts", receipt_binding, receipt, "10", Some("50")), ("counts", count_binding, count, "8", None)] {
        let revision = sqlx::query_scalar("SELECT definition.import_revision FROM table_definitions definition JOIN inventory_bindings binding ON binding.source_table_id = definition.id WHERE binding.id = $1")
            .bind(binding).fetch_one(&pool).await.unwrap();
        let mut fields = HashMap::from([("document".into(), text(document)), ("item".into(), text(&item)), ("quantity".into(), text(quantity))]);
        if let Some(cost) = cost { fields.insert("accepted_cost".into(), text(cost)); }
        crate::tables_data::import::stage(&pool, import, actor.actor_id, name, revision, vec![data::TableDataImportRow { data: fields, ..Default::default() }]).await.unwrap();
    }
    let tables = vec!["receipts".into(), "counts".into()];
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    let preview = crate::tables_data::import::commit(&pool, import, actor.actor_id, &tables, &sender, "UTC", None, Default::default()).await.unwrap();
    assert!(!preview.success);
    assert_eq!(count_events(&pool).await, 0);
    let preview = preview.inventory_preview.unwrap();
    assert_eq!(preview.pools[0].physical_after[0].quantity, "8");
    assert_eq!(preview.pools[0].after.as_ref().unwrap().carrying, "40");
    let saved = crate::tables_data::import::commit(&pool, import, actor.actor_id, &tables, &sender, "UTC", None,
        wire::DocumentChangeReview { fingerprint: preview.fingerprint, accounting: None }).await.unwrap();
    assert!(saved.success);
    assert_eq!(saved.inserted_rows, 2);
    let position = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, ..Default::default() }).await.unwrap();
    assert_eq!(position.physical[0].quantity, "8");
    assert_eq!(position.remaining.unwrap().carrying, "40");
}

#[sqlx::test(migrations = false)]
async fn changing_a_receipt_item_reviews_both_pools_and_preserves_accepted_cost(pool: PgPool) {
    use rust_decimal_macros::dec;
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let first_item = setup.item.as_ref().unwrap().row_id.clone();
    let first = super::api::create_pool(&pool, &actor, setup.clone()).await.unwrap();
    let item = save(&pool, actor.actor_id, data::PostTableDataRequest {
        profile_name: actor.profile_name.into(), table_name: "items".into(), inventory_review: None,
        data: HashMap::from([("Label".into(), text("Correct item"))]),
    }).await.unwrap();
    let mut second_setup = setup;
    second_setup.request_key = Uuid::new_v4().to_string();
    second_setup.item.as_mut().unwrap().row_id = item.inserted_id.to_string();
    second_setup.ledger_name.clear();
    let second = super::api::create_pool(&pool, &actor, second_setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let document = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let source = line(&pool, actor.actor_id, "receipts", document, &first_item, "100", "500").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", document, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let event = sqlx::query_scalar("SELECT id FROM inventory_events WHERE source_row_id = $1").bind(source).fetch_one(&pool).await.unwrap();
    let accepted = super::operations::prepare(&pool, &actor, Uuid::new_v4(), super::operation_model::ManualRequest {
        kind: super::operation_model::OperationKind::AcceptCosts, reason: "Accepted supplier cost".into(), accounting: None,
        pools: vec![super::operation_model::PoolChange { pool_id: first.id.parse().unwrap(), events: vec![], corrections: vec![],
            costs: vec![super::operation_model::CostDraft { receipt: super::model::EventId(event), previous_revision: None,
                portions: vec![super::model::CostPortion { quantity: dec!(100), total: crate::column_types::money::money_from_decimal(dec!(550), "EUR").unwrap(), finality: super::model::CostFinality::Final }],
                reason: "Accepted supplier cost".into(), mode: super::model::CorrectionMode::RestateHistory }],
        }],
    }).await.unwrap();
    super::operations::apply(&pool, &actor, accepted.operation_id, &accepted.fingerprint).await.unwrap();
    let edits = HashMap::from([("item".into(), text(item.inserted_id))]);
    let (_, preview) = reviewed_update(&pool, actor.actor_id, "receipts", source, edits.clone(), "").await.unwrap();
    let preview = preview.unwrap();
    assert_eq!(preview.pools.len(), 2);
    assert_eq!(count_events(&pool).await, 1);
    let saved = reviewed_update(&pool, actor.actor_id, "receipts", source, edits, &preview.fingerprint).await.unwrap().0;
    assert!(saved.success);
    for (stock, expected) in [(first, "0"), (second, "550")] {
        let position = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, ..Default::default() }).await.unwrap();
        assert_eq!(position.remaining.unwrap().carrying, expected);
    }
}

#[sqlx::test(migrations = false)]
async fn documents_before_inventory_cutover_do_not_block_binding_preflight(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    super::api::create_pool(&pool, &actor, setup).await.unwrap();
    let binding = setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let document = header(&pool, actor.actor_id, "receipts", "2025-12-31").await;
    line(&pool, actor.actor_id, "receipts", document, &item, "10", "50").await.unwrap();
    update(&pool, actor.actor_id, "receipts_headers", document, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    assert_eq!(count_events(&pool).await, 0);
    let schema = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1").bind(actor.profile_name).fetch_one(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let binding = super::binding::Binding::load(&mut tx, schema, binding).await.unwrap();
    super::documents::preflight(&mut tx, &binding).await.unwrap();
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn boolean_ledger_projection_reviews_the_invoice_changed_by_another_table(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding_with_posting(&pool, actor.actor_id, "receipts", "receipt", false, td::BooleanLedgerOperator::Any).await;
    let document = save(&pool, actor.actor_id, data::PostTableDataRequest {
        profile_name: actor.profile_name.into(), table_name: "receipts_headers".into(), inventory_review: None,
        data: HashMap::from([("business_date".into(), text("2026-01-02"))]),
    }).await.unwrap().inserted_id;
    line(&pool, actor.actor_id, "receipts", document, &item, "10", "50").await.unwrap();
    line(&pool, actor.actor_id, "receipts", document, &item, "20", "100").await.unwrap();
    let approvals = table(&pool, "approvals", vec![column("document", "LINK(receipts_headers)"), column("approved", "BOOLEAN"), column("processed", "BOOLEAN")]).await;
    crate::table_script::post_table_script(&pool, common::proto::komp_ac::table_script::PostTableScriptRequest {
        table_definition_id: approvals, target_column: "processed".into(),
        script: r#"(boolean-contribute "document" "posted" (steel_get_column "approvals" "approved"))"#.into(), description: String::new(),
    }).await.unwrap();
    let mut request = data::PostTableDataRequest {
        profile_name: actor.profile_name.into(), table_name: "approvals".into(), inventory_review: None,
        data: HashMap::from([("document".into(), text(document)), ("approved".into(), flag(true))]),
    };
    let preview = save(&pool, actor.actor_id, request.clone()).await.unwrap().inventory_preview.unwrap();
    assert_eq!(preview.pools[0].physical_after[0].quantity, "30");
    assert_eq!(count_events(&pool).await, 0);
    assert!(!sqlx::query_scalar::<_, bool>("SELECT posted FROM inventory_first.receipts_headers WHERE id = $1").bind(document).fetch_one(&pool).await.unwrap());
    request.inventory_review = Some(wire::DocumentChangeReview { fingerprint: preview.fingerprint, accounting: None });
    let saved = save(&pool, actor.actor_id, request).await.unwrap();
    assert!(saved.success);
    assert_eq!(count_events(&pool).await, 2);
    let edits = HashMap::from([("approved".into(), flag(false))]);
    let (_, preview) = reviewed_update(&pool, actor.actor_id, "approvals", saved.inserted_id, edits.clone(), "").await.unwrap();
    let preview = preview.unwrap();
    assert_eq!(preview.pools[0].corrections.len(), 2);
    assert!(sqlx::query_scalar::<_, bool>("SELECT posted FROM inventory_first.receipts_headers WHERE id = $1").bind(document).fetch_one(&pool).await.unwrap());
    reviewed_update(&pool, actor.actor_id, "approvals", saved.inserted_id, edits, &preview.fingerprint).await.unwrap();
    let position = super::api::position(&pool, &actor, wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, ..Default::default() }).await.unwrap();
    assert!(position.movements.is_empty());
    assert_eq!(position.remaining.unwrap().carrying, "0");

    update(&pool, actor.actor_id, "approvals", saved.inserted_id, HashMap::from([("approved".into(), flag(true))])).await.unwrap();
    let revision = sqlx::query_scalar("SELECT row_revision FROM inventory_first.approvals WHERE id = $1").bind(saved.inserted_id).fetch_one(&pool).await.unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    let mut delete = data::DeleteTableDataRequest { profile_name: actor.profile_name.into(), table_name: "approvals".into(), record_id: saved.inserted_id, expected_revision: revision, inventory_review: None };
    let preview = crate::tables_data::operations::delete_table_data::delete_table_data(&pool, delete.clone(), &sender, Some(actor.actor_id)).await.unwrap().inventory_preview.unwrap();
    assert_eq!(preview.pools[0].corrections.len(), 2);
    assert!(sqlx::query_scalar::<_, bool>("SELECT posted FROM inventory_first.receipts_headers WHERE id = $1").bind(document).fetch_one(&pool).await.unwrap());
    delete.inventory_review = Some(wire::DocumentChangeReview { fingerprint: preview.fingerprint, accounting: None });
    assert!(crate::tables_data::operations::delete_table_data::delete_table_data(&pool, delete, &sender, Some(actor.actor_id)).await.unwrap().success);
    assert!(!sqlx::query_scalar::<_, bool>("SELECT posted FROM inventory_first.receipts_headers WHERE id = $1").bind(document).fetch_one(&pool).await.unwrap());
}

#[sqlx::test(migrations = false)]
async fn quantity_ledger_projection_reviews_the_invoice_changed_by_another_table(pool: PgPool) {
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding_with_ledgers(&pool, actor.actor_id, "receipts", "receipt", false, td::BooleanLedgerOperator::Unspecified, true).await;
    let document = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let receipt = save(&pool, actor.actor_id, data::PostTableDataRequest {
        profile_name: actor.profile_name.into(), table_name: "receipts".into(), inventory_review: None,
        data: HashMap::from([("document".into(), text(document)), ("item".into(), text(item)), ("accepted_cost".into(), text("50"))]),
    }).await.unwrap().inserted_id;
    let deliveries = table(&pool, "receipt_quantities", vec![column("receipt", "LINK(receipts)"), column("quantity", "NUMERIC"), column("processed", "NUMERIC")]).await;
    crate::table_script::post_table_script(&pool, common::proto::komp_ac::table_script::PostTableScriptRequest {
        table_definition_id: deliveries, target_column: "processed".into(),
        script: r#"(quantity-add "receipt" "quantity" (steel_get_column "receipt_quantities" "quantity"))"#.into(), description: String::new(),
    }).await.unwrap();
    let contribution = save(&pool, actor.actor_id, data::PostTableDataRequest {
        profile_name: actor.profile_name.into(), table_name: "receipt_quantities".into(), inventory_review: None,
        data: HashMap::from([("receipt".into(), text(receipt)), ("quantity".into(), text("10"))]),
    }).await.unwrap().inserted_id;
    update(&pool, actor.actor_id, "receipts_headers", document, HashMap::from([("posted".into(), flag(true))])).await.unwrap();
    let edits = HashMap::from([("quantity".into(), text("20"))]);
    let (_, preview) = reviewed_update(&pool, actor.actor_id, "receipt_quantities", contribution, edits.clone(), "").await.unwrap();
    let preview = preview.unwrap();
    assert_eq!(preview.pools[0].physical_after[0].quantity, "20");
    assert_eq!(sqlx::query_scalar::<_, Decimal>("SELECT quantity FROM inventory_first.receipts WHERE id = $1").bind(receipt).fetch_one(&pool).await.unwrap(), dec!(10));
    let position_request = wire::PositionRequest { profile_name: actor.profile_name.into(), pool_id: stock.id, ..Default::default() };
    assert_eq!(super::api::position(&pool, &actor, position_request.clone()).await.unwrap().physical[0].quantity, "10");
    let (_, repeated) = reviewed_update(&pool, actor.actor_id, "receipt_quantities", contribution, edits.clone(), "").await.unwrap();
    assert_eq!(repeated.unwrap().fingerprint, preview.fingerprint);
    reviewed_update(&pool, actor.actor_id, "receipt_quantities", contribution, edits, &preview.fingerprint).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_, Decimal>("SELECT quantity FROM inventory_first.receipts WHERE id = $1").bind(receipt).fetch_one(&pool).await.unwrap(), dec!(20));
    let position = super::api::position(&pool, &actor, position_request).await.unwrap();
    assert_eq!(position.physical[0].quantity, "20");
    assert_eq!(position.remaining.unwrap().carrying, "50");
    assert_eq!(count_events(&pool).await, 1);
}
