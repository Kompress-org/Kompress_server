use std::collections::HashMap;

use common::proto::kompress::{
    inventory_valuation as wire, table_definition as td, tables_data as data,
};
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use sqlx::PgPool;
use tonic::Status;
use uuid::Uuid;

use super::configuration_tests::save;

fn text(value: impl ToString) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn integer(value: i64) -> Value {
    Value { kind: Some(Kind::Integer(value)) }
}

fn decimal(value: &str) -> Value {
    Value { kind: Some(Kind::Decimal(value.into())) }
}

fn money(value: &str) -> Value {
    crate::catalog::shared::cell::Cell::parse(value, &common::field_type::FieldType::Money, Some("EUR"), "accepted_cost").unwrap().to_proto()
}

fn temporal(value: &str) -> Value {
    Value { kind: Some(Kind::Temporal(value.into())) }
}

fn flag(value: bool) -> Value {
    Value {
        kind: Some(Kind::Boolean(value)),
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn opening_documents_value_existing_erp_stock_without_writing_quantities(pool: PgPool) {
    use crate::ledgers::numeric::{QuantityChange, QuantityEntry, QuantityKind};
    use rust_decimal::Decimal;

    let (actor, mut setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let quantity = crate::ledgers::numeric::post_quantity_entry(
        &pool,
        QuantityEntry {
            source: None,
            corrects_entry_id: None,
            profile_name: actor.profile_name.into(),
            name: setup.ledger_name.clone(),
            kind: QuantityKind::Decimal,
            unit: "kg".into(),
            change: QuantityChange::Add(Decimal::from(7)),
        },
    )
    .await
    .unwrap();
    setup.existing_quantity = "7".into();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    assert_eq!(stock.opening_mode, wire::OpeningMode::AttachExisting as i32);
    setup_binding(&pool, actor.actor_id, "opening_stock", "opening").await;
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let delivery = header(&pool, actor.actor_id, "deliveries", "2026-01-01").await;
    line(
        &pool,
        actor.actor_id,
        "deliveries",
        delivery,
        &item,
        "3",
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
    let opening = header(&pool, actor.actor_id, "opening_stock", "2025-12-15").await;
    let source = line(
        &pool,
        actor.actor_id,
        "opening_stock",
        opening,
        &item,
        "10",
        "100",
    )
    .await
    .unwrap();
    update(
        &pool,
        actor.actor_id,
        "opening_stock_headers",
        opening,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();

    let refreshed = super::api::refresh(&pool, &actor).await.unwrap();
    assert_eq!(
        refreshed.refresh_state,
        wire::RefreshState::Current as i32,
        "{:?}",
        refreshed.warnings
    );
    assert!(
        refreshed
            .bindings
            .iter()
            .any(|binding| binding.effect == wire::DocumentEffect::Opening as i32)
    );
    let request = wire::PositionRequest {
        profile_name: actor.profile_name.into(),
        pool_id: stock.id.clone(),
        ..Default::default()
    };
    let position = super::api::position(&pool, &actor, request.clone())
        .await
        .unwrap();
    assert_eq!(position.physical[0].quantity, "7");
    assert_eq!(
        position
            .remaining
            .as_ref()
            .unwrap()
            .carrying
            .parse::<Decimal>()
            .unwrap(),
        Decimal::from(70)
    );
    assert_eq!(count_events(&pool).await, 2);
    let mut tx = pool.begin().await.unwrap();
    let schema = super::operations::scope(&mut tx, actor.profile_name)
        .await
        .unwrap();
    let calculation = super::calculation::load(
        &mut *tx,
        schema,
        stock.id.parse().unwrap(),
        position.calculation_id.parse().unwrap(),
    )
    .await
    .unwrap();
    let opening_event = calculation
        .snapshot
        .inputs()
        .events()
        .iter()
        .find(|event| matches!(event.movement, super::model::Movement::Opening { .. }))
        .unwrap();
    let super::model::Movement::Opening {
        acquisition_order,
        mode,
        ..
    } = &opening_event.movement
    else {
        unreachable!()
    };
    assert_eq!(
        acquisition_order.time,
        super::model::EffectiveTime::Date("2025-12-15".parse().unwrap())
    );
    assert_eq!(
        opening_event.order.time,
        super::model::EffectiveTime::Date("2026-01-01".parse().unwrap())
    );
    assert_eq!(*mode, super::model::OpeningMode::AttachExistingQuantity);
    tx.rollback().await.unwrap();

    update(
        &pool,
        actor.actor_id,
        "opening_stock",
        source,
        HashMap::from([("accepted_cost".into(), money("200"))]),
    )
    .await
    .unwrap();
    let refreshed = super::api::refresh(&pool, &actor).await.unwrap();
    assert!(refreshed.warnings.is_empty(), "{:?}", refreshed.warnings);
    let corrected = super::api::position(&pool, &actor, request.clone())
        .await
        .unwrap();
    assert_eq!(
        corrected
            .remaining
            .as_ref()
            .unwrap()
            .carrying
            .parse::<Decimal>()
            .unwrap(),
        Decimal::from(140)
    );
    assert_eq!(count_events(&pool).await, 2);

    update(
        &pool,
        actor.actor_id,
        "opening_stock_headers",
        opening,
        HashMap::from([("business_date".into(), temporal("2026-01-02"))]),
    )
    .await
    .unwrap();
    let invalid = super::api::refresh(&pool, &actor).await.unwrap();
    assert_eq!(invalid.refresh_state, wire::RefreshState::Stale as i32);
    assert!(
        invalid
            .warnings
            .iter()
            .any(|warning| warning.problem.contains("Opening stock acquisition"))
    );
    let targets = &invalid.warnings[0].records;
    assert_eq!(targets.len(), 2);
    assert_eq!(
        targets[0].role,
        wire::WarningTargetRole::FailedDocument as i32
    );
    assert_eq!(
        targets[0].record.as_ref().unwrap().row_id,
        source.to_string()
    );
    assert_eq!(
        targets[0]
            .record
            .as_ref()
            .unwrap()
            .table
            .as_ref()
            .unwrap()
            .name,
        "opening_stock"
    );
    assert_eq!(
        targets[1].role,
        wire::WarningTargetRole::SupportingEvidence as i32
    );
    assert_eq!(
        targets[1].record.as_ref().unwrap().row_id,
        opening.to_string()
    );
    assert_eq!(
        targets[1]
            .record
            .as_ref()
            .unwrap()
            .table
            .as_ref()
            .unwrap()
            .name,
        "opening_stock_headers"
    );
    assert!(targets.iter().all(|target| {
        !target
            .record
            .as_ref()
            .unwrap()
            .table
            .as_ref()
            .unwrap()
            .name
            .starts_with("deliveries")
    }));
    let retained = super::api::position(&pool, &actor, request).await.unwrap();
    assert_eq!(retained.calculation_id, corrected.calculation_id);
    update(
        &pool,
        actor.actor_id,
        "opening_stock_headers",
        opening,
        HashMap::from([("business_date".into(), temporal("2025-12-15"))]),
    )
    .await
    .unwrap();
    assert!(
        super::api::refresh(&pool, &actor)
            .await
            .unwrap()
            .warnings
            .is_empty()
    );
    let unchanged =
        crate::ledgers::numeric::get_current_quantity(&pool, actor.profile_name, &stock.ledger_name)
            .await
            .unwrap();
    assert_eq!(unchanged.id, quantity.id);
    assert_eq!(unchanged.balance, quantity.balance);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn erp_saves_survive_invalid_inventory_and_refresh_retains_warnings(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let document = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let source = line(
        &pool,
        actor.actor_id,
        "receipts",
        document,
        &item,
        "100",
        "500",
    )
    .await
    .unwrap();
    assert!(
        update(
            &pool,
            actor.actor_id,
            "receipts_headers",
            document,
            HashMap::from([("posted".into(), flag(true))])
        )
        .await
        .unwrap()
        .success
    );
    assert_eq!(count_events(&pool).await, 0);
    let failed = super::api::refresh(&pool, &actor).await.unwrap();
    assert_ne!(failed.refresh_state, wire::RefreshState::Current as i32);
    assert!(!failed.warnings.is_empty());
    assert!(
        update(
            &pool,
            actor.actor_id,
            "receipts",
            source,
            HashMap::from([("note".into(), text("ERP remains editable"))])
        )
        .await
        .unwrap()
        .success
    );
    assert!(
        !super::api::workspace(&pool, &actor)
            .await
            .unwrap()
            .warnings
            .is_empty()
    );
    crate::ledgers::numeric::post_quantity_entry(
        &pool,
        crate::ledgers::numeric::QuantityEntry {
            source: None,
            corrects_entry_id: None,
            profile_name: actor.profile_name.into(),
            name: failed.pools[0].ledger_name.clone(),
            kind: crate::ledgers::numeric::QuantityKind::Decimal,
            unit: "kg".into(),
            change: crate::ledgers::numeric::QuantityChange::Add(rust_decimal::Decimal::from(100)),
        },
    )
    .await
    .unwrap();
    let refreshed = super::api::refresh(&pool, &actor).await.unwrap();
    assert_eq!(refreshed.refresh_state, wire::RefreshState::Current as i32);
    assert!(refreshed.warnings.is_empty());
    assert_eq!(count_events(&pool).await, 1);
    let quantity = crate::ledgers::numeric::get_current_quantity(
        &pool,
        actor.profile_name,
        &refreshed.pools[0].ledger_name,
    )
    .await
    .unwrap();
    assert_eq!(quantity.balance, rust_decimal::Decimal::from(100));
    super::api::refresh(&pool, &actor).await.unwrap();
    assert_eq!(
        crate::ledgers::numeric::get_current_quantity(
            &pool,
            actor.profile_name,
            &refreshed.pools[0].ledger_name
        )
        .await
        .unwrap()
        .id,
        quantity.id
    );
    assert!(
        update(
            &pool,
            actor.actor_id,
            "receipts",
            source,
            HashMap::from([
                ("quantity".into(), decimal("10")),
                ("accepted_cost".into(), money("50"))
            ])
        )
        .await
        .unwrap()
        .success
    );
    let failed = super::api::refresh(&pool, &actor).await.unwrap();
    assert_eq!(failed.refresh_state, wire::RefreshState::Stale as i32);
    assert!(!failed.warnings.is_empty());
    let targets = &failed.warnings[0].records;
    assert_eq!(targets.len(), 3);
    assert_eq!(
        targets[0].role,
        wire::WarningTargetRole::QuantityRecord as i32
    );
    assert_eq!(
        targets[0].record.as_ref().unwrap().row_id,
        quantity.id.to_string()
    );
    assert!(
        targets[1..]
            .iter()
            .all(|target| target.role == wire::WarningTargetRole::SupportingEvidence as i32)
    );
    assert_eq!(
        targets[1].record.as_ref().unwrap().row_id,
        source.to_string()
    );
    assert_eq!(
        targets[2].record.as_ref().unwrap().row_id,
        document.to_string()
    );
    let position = super::api::position(
        &pool,
        &actor,
        wire::PositionRequest {
            profile_name: actor.profile_name.into(),
            pool_id: refreshed.pools[0].id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(position.refresh_state, wire::RefreshState::Stale as i32);
    assert_eq!(position.physical[0].quantity, "100");
    update(
        &pool,
        actor.actor_id,
        "receipts",
        source,
        HashMap::from([
            ("quantity".into(), decimal("100")),
            ("accepted_cost".into(), money("500")),
        ]),
    )
    .await
    .unwrap();
    assert!(
        !super::api::workspace(&pool, &actor)
            .await
            .unwrap()
            .warnings
            .is_empty()
    );
    assert!(
        super::api::refresh(&pool, &actor)
            .await
            .unwrap()
            .warnings
            .is_empty()
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn erp_saves_do_not_read_inventory_storage(pool: PgPool) {
    let (actor, _) = super::api_tests::setup(&pool).await;
    sqlx::query("ALTER TABLE stock_inputs RENAME TO unavailable_inventory_bindings")
        .execute(&pool)
        .await
        .unwrap();
    let saved = save(
        &pool,
        actor.actor_id,
        data::PostTableDataRequest {
            profile_name: actor.profile_name.into(),
            table_name: "items".into(),
            data: common::cell_input::value_writes([("Label".into(), text("ERP works"))]),
        },
    )
    .await
    .unwrap();
    assert!(saved.success);
    let updated = update(
        &pool,
        actor.actor_id,
        "items",
        saved.inserted_id,
        HashMap::from([("Label".into(), text("Updated"))]),
    )
    .await
    .unwrap();
    assert!(updated.success);
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    assert!(
        crate::tables_data::delete_table_data(
            &pool,
            data::DeleteTableDataRequest {
                profile_name: actor.profile_name.into(),
                table_name: "items".into(),
                record_id: saved.inserted_id,
                expected_revision: updated.record_revision,
            },
            &sender,
            Some(actor.actor_id)
        )
        .await
        .unwrap()
        .success
    );
    let (table_id, revision): (i64, i64) = sqlx::query_as("SELECT id, import_revision FROM active_table_definitions WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND table_name = 'items'")
        .bind(actor.profile_name).fetch_one(&pool).await.unwrap();
    let contract = common::domain::ImportContractRef {
        table_id: table_id.try_into().unwrap(), revision: revision.try_into().unwrap(),
    };
    let import = crate::tables_data::import::begin(&pool, actor.actor_id, actor.profile_name)
        .await
        .unwrap();
    crate::tables_data::import::stage(
        &pool,
        import,
        actor.actor_id,
        "items",
        contract,
        vec![data::TableDataImportRow {
            data: common::cell_input::value_writes([("Label".into(), text("Imported without inventory"))]),
            ..Default::default()
        }],
    )
    .await
    .unwrap();
    let imported = crate::tables_data::import::commit(
        &pool,
        import,
        actor.actor_id,
        &["items".into()],
        &std::collections::HashSet::new(),
        &sender,
        "UTC",
        None,
    )
    .await
    .unwrap();
    assert!(imported.success);
    assert_eq!(imported.inserted_rows, 1);
    sqlx::query(
        "DELETE FROM profile_modules WHERE scope_name = $1 AND module_id = 'inventory_valuation'",
    )
    .bind(actor.profile_name)
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        save(
            &pool,
            actor.actor_id,
            data::PostTableDataRequest {
                profile_name: actor.profile_name.into(),
                table_name: "items".into(),
                data: common::cell_input::value_writes([("Label".into(), text("Inventory disabled"))]),
            }
        )
        .await
        .unwrap()
        .success
    );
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
    sqlx::query_scalar("SELECT definition.id FROM active_table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = 'inventory_first' AND definition.table_name = $1")
        .bind(name).fetch_one(pool).await.unwrap()
}

async fn mapping(pool: &PgPool, table: i64, name: &str) -> i64 {
    sqlx::query_scalar("SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2")
        .bind(table).bind(name).fetch_one(pool).await.unwrap()
}

async fn setup_binding(pool: &PgPool, actor: Uuid, name: &str, effect: &str) -> i64 {
    setup_binding_at(pool, actor, name, effect, false).await
}

async fn setup_binding_at(
    pool: &PgPool,
    actor: Uuid,
    name: &str,
    effect: &str,
    located: bool,
) -> i64 {
    setup_binding_with_posting(
        pool,
        actor,
        name,
        effect,
        located,
        td::BooleanLedgerOperator::Unspecified,
    )
    .await
}

async fn setup_binding_with_posting(
    pool: &PgPool,
    actor: Uuid,
    name: &str,
    effect: &str,
    located: bool,
    operator: td::BooleanLedgerOperator,
) -> i64 {
    setup_binding_with_ledgers(pool, actor, name, effect, located, operator, false).await
}

async fn setup_binding_with_ledgers(
    pool: &PgPool,
    actor: Uuid,
    name: &str,
    effect: &str,
    located: bool,
    operator: td::BooleanLedgerOperator,
    quantity_ledger: bool,
) -> i64 {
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
    if located && effect != "arrival" {
        columns.push(column("stock_location", "LINK(locations)"));
    }
    if located && matches!(effect, "transfer" | "dispatch") {
        columns.push(column("destination", "LINK(locations)"));
    }
    if effect == "arrival" {
        columns.push(column("original", "LINK(dispatches)"));
    }
    let source = table(pool, name, columns).await;
    let mut fields = HashMap::from([
        ("name".into(), text(name)),
        ("source_table_id".into(), integer(source)),
        ("header_table_id".into(), integer(header)),
        ("effect".into(), text(effect)),
        ("posting_trigger".into(), text("boolean_transition")),
        ("amount_semantics".into(), text("line_total")),
        ("ownership".into(), text("profile_owned")),
        ("base_unit".into(), text("kg")),
        ("input_unit".into(), text("kg")),
        ("unit_numerator".into(), decimal("1")),
        ("unit_denominator".into(), decimal("1")),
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
        fields.insert(role.into(), integer(mapping(pool, table, column).await));
    }
    if located && effect != "arrival" {
        fields.insert(
            "location_column_id".into(),
            integer(mapping(pool, source, "stock_location").await),
        );
    }
    if located && matches!(effect, "transfer" | "dispatch") {
        fields.insert(
            "destination_column_id".into(),
            integer(mapping(pool, source, "destination").await),
        );
    }
    if effect == "arrival" {
        fields.insert(
            "original_column_id".into(),
            integer(mapping(pool, source, "original").await),
        );
    }
    let saved = save(
        pool,
        actor,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "stock_inputs".into(),
            data: common::cell_input::value_writes(fields),
        },
    )
    .await
    .unwrap();
    let revision: i64 =
        sqlx::query_scalar("SELECT row_revision FROM stock_inputs WHERE id = $1")
            .bind(saved.inserted_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(saved.record_revision, revision);
    saved.inserted_id
}

async fn header(pool: &PgPool, actor: Uuid, name: &str, day: &str) -> i64 {
    save(
        pool,
        actor,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: format!("{name}_headers"),
            data: common::cell_input::value_writes([
                ("business_date".into(), temporal(day)),
                ("posted".into(), flag(false)),
                ("note".into(), text("draft")),
            ]),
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
        ("document".into(), Value { kind: Some(Kind::Link(common::proto::kompress::common::LinkValue { id: document })) }),
        ("item".into(), Value { kind: Some(Kind::Link(common::proto::kompress::common::LinkValue { id: item.parse().unwrap() })) }),
        ("quantity".into(), decimal(quantity)),
        ("note".into(), text("line")),
    ]);
    if !cost.is_empty() {
        fields.insert("accepted_cost".into(), money(cost));
    }
    let request = data::PostTableDataRequest {
        profile_name: "inventory_first".into(),
        table_name: name.into(),
        data: common::cell_input::value_writes(fields),
    };
    let response = save(pool, actor, request.clone()).await?;
    Ok(response.inserted_id)
}

async fn update(
    pool: &PgPool,
    actor: Uuid,
    table: &str,
    id: i64,
    fields: HashMap<String, Value>,
) -> Result<data::PutTableDataResponse, Status> {
    let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM inventory_first.{} WHERE id = $1",
        crate::catalog::shared::table_source::quote(table)
    )))
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    crate::tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
        pool,
        data::PutTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: table.into(),
            id,
            data: common::cell_input::value_writes(fields),
            expected_revision: revision,
        },
        actor,
        &sender,
        "UTC",
        None,
    )
    .await
}

async fn count_events(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM stock_moves")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[test]
fn warning_text_hides_restricted_details_and_recordless_failures_have_actions() {
    use super::documents::WarningReason;
    for availability in [
        wire::WarningTargetAvailability::Inaccessible,
        wire::WarningTargetAvailability::Unavailable,
    ] {
        let warning = super::api::visible_warning(
            WarningReason::InvalidDocument,
            vec![wire::WarningTarget {
                role: wire::WarningTargetRole::FailedDocument as i32,
                availability: availability as i32,
                record: None,
            }],
        );
        assert!(!warning.problem.contains("secret"));
        assert!(!warning.problem.contains("937"));
        assert!(warning.records[0].record.is_none());
        assert!(warning.correction.contains("refresh"));
    }
    for reason in [
        WarningReason::InvalidSettings,
        WarningReason::RefreshUnavailable,
    ] {
        let warning = super::api::visible_warning(reason, vec![]);
        assert!(!warning.problem.contains("private"));
        assert!(warning.records.is_empty());
        assert!(!warning.correction.is_empty());
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn saved_warning_targets_recheck_access_and_record_availability(pool: PgPool) {
    use super::documents::{WarningReason, WarningRole, WarningTarget};
    use super::model::RecordIdentity;
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.unwrap();
    let identity = RecordIdentity {
        table_id: item.table_id.parse().unwrap(),
        row_id: item.row_id.parse().unwrap(),
    };
    let saved = vec![WarningTarget {
        record: Some(identity),
        role: WarningRole::FailedDocument,
    }];
    let mut tx = pool.begin().await.unwrap();
    let available = super::api::warning_targets(&mut tx, actor.role, &saved)
        .await
        .unwrap();
    assert_eq!(
        available[0].availability,
        wire::WarningTargetAvailability::Available as i32
    );
    assert_eq!(
        available[0]
            .record
            .as_ref()
            .unwrap()
            .table
            .as_ref()
            .unwrap()
            .profile_name,
        actor.profile_name
    );
    let relation = crate::catalog::shared::table_source::load(&mut *tx, identity.table_id)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET deleted = TRUE WHERE id = $1 AND {}",
        relation.physical_relation(),
        relation.scope_predicate()
    )))
    .bind(identity.row_id)
    .execute(&mut *tx)
    .await
    .unwrap();
    let deleted = super::api::warning_targets(&mut tx, actor.role, &saved)
        .await
        .unwrap();
    assert_eq!(
        deleted[0].availability,
        wire::WarningTargetAvailability::Deleted as i32
    );
    tx.rollback().await.unwrap();

    sqlx::query("DELETE FROM role_permissions WHERE role = $1 AND action = 'read'")
        .bind(actor.role)
        .execute(&pool)
        .await
        .unwrap();
    crate::auth::rbac::reload(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let restricted = super::api::warning_targets(&mut tx, actor.role, &saved)
        .await
        .unwrap();
    assert_eq!(
        restricted[0].availability,
        wire::WarningTargetAvailability::Inaccessible as i32
    );
    assert!(restricted[0].record.is_none());
    let warning = super::api::visible_warning(WarningReason::InvalidDocument, restricted);
    assert!(!warning.problem.contains("secret"));
    tx.rollback().await.unwrap();

    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, 'data:inventory_first/*', 'read')")
        .bind(actor.role).execute(&pool).await.unwrap();
    crate::auth::rbac::reload(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let missing = vec![WarningTarget {
        record: Some(RecordIdentity {
            row_id: i64::MAX,
            ..identity
        }),
        role: WarningRole::FailedDocument,
    }];
    let unavailable = super::api::warning_targets(&mut tx, actor.role, &missing)
        .await
        .unwrap();
    assert_eq!(
        unavailable[0].availability,
        wire::WarningTargetAvailability::Unavailable as i32
    );
    assert!(unavailable[0].record.is_none());
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn pool_warning_targets_resolve_existing_records_and_recheck_access(pool: PgPool) {
    use super::documents::{WarningRole, WarningTarget};
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    let schema: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(actor.profile_name)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let targets = super::documents::configuration_targets(
        &mut tx,
        schema,
        super::tables::POOLS,
        &[stock.id.parse().unwrap()],
    )
    .await
    .unwrap();
    let available = super::api::warning_targets(&mut tx, actor.role, &targets)
        .await
        .unwrap();
    assert_eq!(
        available[0].role,
        wire::WarningTargetRole::Configuration as i32
    );
    assert_eq!(
        available[0].availability,
        wire::WarningTargetAvailability::Available as i32
    );
    let record = available[0].record.as_ref().unwrap();
    assert_eq!(record.row_id, stock.id);
    assert_eq!(record.table.as_ref().unwrap().name, super::tables::POOLS);
    assert_eq!(
        record.table.as_ref().unwrap().profile_name,
        actor.profile_name
    );
    let missing = vec![WarningTarget {
        record: Some(super::model::RecordIdentity {
            row_id: i64::MAX,
            ..targets[0].record.unwrap()
        }),
        role: WarningRole::Configuration,
    }];
    let unavailable = super::api::warning_targets(&mut tx, actor.role, &missing)
        .await
        .unwrap();
    assert_eq!(
        unavailable[0].availability,
        wire::WarningTargetAvailability::Unavailable as i32
    );
    assert!(unavailable[0].record.is_none());
    tx.rollback().await.unwrap();

    sqlx::query("DELETE FROM role_permissions WHERE role = $1 AND action = 'read'")
        .bind(actor.role)
        .execute(&pool)
        .await
        .unwrap();
    crate::auth::rbac::reload(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let restricted = super::api::warning_targets(&mut tx, actor.role, &targets)
        .await
        .unwrap();
    assert_eq!(
        restricted[0].availability,
        wire::WarningTargetAvailability::Inaccessible as i32
    );
    assert!(restricted[0].record.is_none());
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn changed_mapping_warning_keeps_reason_and_checks_configuration_access(pool: PgPool) {
    use super::documents::WarningReason;
    let (actor, _) = super::api_tests::setup(&pool).await;
    let binding = setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    let fingerprint: String =
        sqlx::query_scalar("SELECT preflight_fingerprint FROM stock_inputs WHERE id = $1")
            .bind(binding)
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("UPDATE stock_inputs SET preflight_fingerprint = NULL WHERE id = $1")
        .bind(binding)
        .execute(&pool)
        .await
        .unwrap();

    let failed = super::api::refresh(&pool, &actor).await.unwrap();
    let warning = &failed.warnings[0];
    assert_eq!(warning.problem, WarningReason::MappingChanged.description());
    assert!(warning.correction.contains("validate"));
    assert_eq!(warning.records.len(), 1);
    assert_eq!(
        warning.records[0].role,
        wire::WarningTargetRole::Configuration as i32
    );
    let record = warning.records[0].record.as_ref().unwrap();
    assert_eq!(record.table.as_ref().unwrap().name, "stock_inputs");
    assert_eq!(record.row_id, binding.to_string());
    let saved: WarningReason =
        sqlx::query_scalar("SELECT refresh_reason FROM stock_settings WHERE deleted = FALSE")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(saved, WarningReason::MappingChanged);

    sqlx::query("DELETE FROM role_permissions WHERE role = $1 AND action = 'read'")
        .bind(actor.role)
        .execute(&pool)
        .await
        .unwrap();
    for table in [
        "stock_calcs",
        "stock_settings",
        "receipts",
        "receipts_headers",
    ] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, 'read')")
            .bind(actor.role)
            .bind(format!("data:inventory_first/{table}"))
            .execute(&pool)
            .await
            .unwrap();
    }
    crate::auth::rbac::reload(&pool).await.unwrap();
    let restricted = super::api::workspace(&pool, &actor).await.unwrap();
    let warning = &restricted.warnings[0];
    assert_eq!(warning.problem, WarningReason::MappingChanged.description());
    assert!(warning.correction.contains("validate"));
    assert_eq!(
        warning.records[0].availability,
        wire::WarningTargetAvailability::Inaccessible as i32
    );
    assert!(warning.records[0].record.is_none());

    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, 'data:inventory_first/*', 'read')")
        .bind(actor.role).execute(&pool).await.unwrap();
    crate::auth::rbac::reload(&pool).await.unwrap();
    sqlx::query("UPDATE stock_inputs SET preflight_fingerprint = $1 WHERE id = $2")
        .bind(fingerprint)
        .bind(binding)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        !super::api::workspace(&pool, &actor)
            .await
            .unwrap()
            .warnings
            .is_empty()
    );
    assert!(
        super::api::refresh(&pool, &actor)
            .await
            .unwrap()
            .warnings
            .is_empty()
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn invalid_start_date_warning_identifies_settings_without_raw_diagnostics(pool: PgPool) {
    use super::documents::WarningReason;
    let (actor, _) = super::api_tests::setup(&pool).await;
    let settings: i64 = sqlx::query_scalar(
        "UPDATE stock_settings SET cutover_date = NULL WHERE deleted = FALSE RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let failed = super::api::refresh(&pool, &actor).await.unwrap();
    assert_eq!(failed.refresh_state, wire::RefreshState::Incomplete as i32);
    let warning = &failed.warnings[0];
    assert_eq!(
        warning.problem,
        WarningReason::InvalidStartDate.description()
    );
    assert_eq!(warning.records.len(), 1);
    assert_eq!(
        warning.records[0].role,
        wire::WarningTargetRole::Configuration as i32
    );
    let record = warning.records[0].record.as_ref().unwrap();
    assert_eq!(record.table.as_ref().unwrap().name, "stock_settings");
    assert_eq!(record.row_id, settings.to_string());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn readable_document_warning_never_exposes_revoked_item_details(pool: PgPool) {
    use super::documents::WarningReason;
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().clone();
    super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let document = header(&pool, actor.actor_id, "deliveries", "2026-01-02").await;
    let source = line(
        &pool,
        actor.actor_id,
        "deliveries",
        document,
        &item.row_id,
        "7",
        "0",
    )
    .await
    .unwrap();
    update(
        &pool,
        actor.actor_id,
        "deliveries_headers",
        document,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    let failed = super::api::refresh(&pool, &actor).await.unwrap();
    assert_eq!(
        failed.warnings[0].problem,
        WarningReason::InsufficientStock.description()
    );

    sqlx::query("DELETE FROM role_permissions WHERE role = $1 AND action = 'read'")
        .bind(actor.role)
        .execute(&pool)
        .await
        .unwrap();
    for table in [
        "stock_calcs",
        "stock_settings",
        "deliveries",
        "deliveries_headers",
    ] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, 'read')")
            .bind(actor.role)
            .bind(format!("data:inventory_first/{table}"))
            .execute(&pool)
            .await
            .unwrap();
    }
    crate::auth::rbac::reload(&pool).await.unwrap();
    let mut connection = pool.acquire().await.unwrap();
    assert!(
        crate::auth::rbac::authorize_catalogue_read_on(
            &mut connection,
            actor.role,
            item.table_id.parse().unwrap()
        )
        .await
        .is_err()
    );
    drop(connection);
    let restricted = super::api::workspace(&pool, &actor).await.unwrap();
    let warning = &restricted.warnings[0];
    assert_eq!(
        warning.problem,
        "This movement exceeds the available stock with eligible costs."
    );
    assert_eq!(warning.records.len(), 2);
    assert!(
        warning
            .records
            .iter()
            .all(|target| target.availability == wire::WarningTargetAvailability::Available as i32)
    );
    assert_eq!(
        warning.records[0].record.as_ref().unwrap().row_id,
        source.to_string()
    );
    assert_eq!(
        warning.records[1].record.as_ref().unwrap().row_id,
        document.to_string()
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn binding_writes_require_read_access_to_mapped_tables(pool: PgPool) {
    let (actor, _) = super::api_tests::setup(&pool).await;
    let binding = setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;

    sqlx::query("DELETE FROM role_permissions WHERE role = $1 AND action = 'read'")
        .bind(actor.role)
        .execute(&pool)
        .await
        .unwrap();
    for table in ["stock_inputs", "receipts", "receipts_headers"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, 'read')")
            .bind(actor.role)
            .bind(format!("data:inventory_first/{table}"))
            .execute(&pool)
            .await
            .unwrap();
    }
    crate::auth::rbac::reload(&pool).await.unwrap();
    let denied = rename_binding(&pool, actor.actor_id, binding)
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);

    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, 'data:inventory_first/items', 'read')")
        .bind(actor.role).execute(&pool).await.unwrap();
    crate::auth::rbac::reload(&pool).await.unwrap();
    rename_binding(&pool, actor.actor_id, binding)
        .await
        .unwrap();
}

async fn rename_binding(
    pool: &PgPool,
    actor: Uuid,
    id: i64,
) -> Result<data::PutTableDataResponse, Status> {
    let revision: i64 =
        sqlx::query_scalar("SELECT row_revision FROM stock_inputs WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    crate::tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
        pool,
        data::PutTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "stock_inputs".into(),
            id,
            data: common::cell_input::value_writes([("name".into(), text("Renamed receipts"))]),
            expected_revision: revision,
        },
        actor,
        &sender,
        "UTC",
        None,
    )
    .await
}
