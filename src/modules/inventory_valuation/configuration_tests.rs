use std::collections::HashMap;

use common::field_type::{FieldType, InventoryField};
use common::proto::kompress::{table_definition as td, tables_data as data};
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

use super::binding::{Binding, Column, ColumnKind, UnitConversion};
use super::configuration_model::*;

fn column(id: i64, kind: ColumnKind) -> Column {
    Column {
        id,
        table_id: 10,
        physical: format!("column_{id}"),
        kind,
        currency: if kind == ColumnKind::Money {
            Some("EUR".into())
        } else {
            None
        },
        target_table_id: if kind == ColumnKind::Link {
            Some(20)
        } else {
            None
        },
    }
}

fn binding() -> Binding {
    Binding {
        id: 1,
        schema_id: 1,
        source_table_id: 10,
        header_table_id: None,
        header_link: None,
        item: column(1, ColumnKind::Link),
        quantity: column(2, ColumnKind::Decimal),
        date: column(3, ColumnKind::Date),
        location: None,
        destination: None,
        amount: Some(column(4, ColumnKind::Money)),
        original: None,
        posting: None,
        owned: None,
        provisional: None,
        estimate_reason: None,
        estimate_date: None,
        accounting_date: None,
        effect: BindingEffect::Receipt,
        trigger: PostingTrigger::RowWrite,
        amount_semantics: AmountSemantics::LineTotal,
        ownership: Ownership::ProfileOwned,
        units: UnitConversion {
            base: "kg".into(),
            input: "g".into(),
            numerator: dec!(1),
            denominator: dec!(1000),
        },
        enabled: false,
        preflight_fingerprint: None,
    }
}

#[test]
fn binding_roles_reject_missing_links_wrong_types_and_conflicting_columns() {
    let valid = binding();
    valid.validate().unwrap();
    let mut invalid = valid.clone();
    invalid.item.kind = ColumnKind::Integer;
    assert!(invalid.validate().is_err());
    invalid = valid.clone();
    invalid.amount = None;
    assert!(invalid.validate().is_err());
    invalid = valid.clone();
    invalid.quantity.id = invalid.item.id;
    assert!(invalid.validate().is_err());
    invalid = valid;
    invalid.effect = BindingEffect::CustomerReturn;
    assert!(invalid.validate().is_err());
}

#[test]
fn header_posting_cannot_be_bound_to_an_individual_line() {
    let mut configured = binding();
    configured.header_table_id = Some(30);
    configured.header_link = Some(Column {
        target_table_id: Some(30),
        ..column(5, ColumnKind::Link)
    });
    configured.trigger = PostingTrigger::BooleanTransition;
    configured.posting = Some(column(6, ColumnKind::Boolean));
    assert!(configured.validate().is_err());
    configured.posting.as_mut().unwrap().table_id = 30;
    configured.validate().unwrap();
    configured.ownership = Ownership::RequireOwnedFlag;
    assert!(configured.validate().is_err());
    configured.owned = Some(column(7, ColumnKind::Boolean));
    configured.validate().unwrap();
}

#[test]
fn binding_fingerprint_tracks_semantics_and_is_independent_of_enabled_state() {
    let mut configured = binding();
    let initial = configured.fingerprint().unwrap();
    configured.enabled = true;
    configured.preflight_fingerprint = Some(initial.clone());
    assert_eq!(configured.fingerprint().unwrap(), initial);
    configured.amount_semantics = AmountSemantics::UnitCost;
    assert_ne!(configured.fingerprint().unwrap(), initial);
    assert!(PostingTrigger::parse("BooleanTransition").is_err());
    assert!(Ownership::parse("anything").is_err());
    assert!(BindingEffect::parse("label describing receipts").is_err());
}

#[test]
fn stock_unit_conversion_is_explicit_exact_and_overflow_checked() {
    let mut units = binding().units;
    assert_eq!(units.convert(dec!(1250)).unwrap(), dec!(1.25));
    units.denominator = dec!(3);
    assert!(units.convert(dec!(1)).is_err());
    assert_eq!(units.convert(dec!(3)).unwrap(), dec!(1));
    units.denominator = Decimal::ZERO;
    assert!(units.validate().is_err());
    units.denominator = Decimal::ONE;
    units.numerator = dec!(2);
    assert!(units.convert(Decimal::MAX).is_err());
    // Checking this result multiplies numbers beyond 128 bits.
    units.numerator = Decimal::from_i128_with_scale(1, 28);
    units.denominator = units.numerator;
    assert_eq!(units.convert(Decimal::MAX).unwrap(), Decimal::MAX);
    units.numerator = dec!(2);
    units.input = units.base.clone();
    assert!(units.validate().is_err());
}

#[test]
fn inventory_registration_has_no_mandatory_pricing_or_accounting_dependency() {
    let selected = crate::capabilities::registry()
        .selected(&["inventory_valuation".into()])
        .unwrap();
    selected.validate().unwrap();
    selected.validate_dependencies().unwrap();
    assert_eq!(selected.ids(), vec!["inventory_valuation"]);
    assert!(
        selected
            .column_types()
            .any(|column| column.describes(&InventoryField::BindingEffect.into()))
    );
    assert!(
        selected
            .intrinsic_options(&FieldType::Inventory(InventoryField::BindingEffect))
            .unwrap()
            .values
            .contains(&"receipt")
    );
    assert!(super::schema::options(&InventoryField::TableRef.into()).is_none());
}

#[sqlx::test(migrations = false)]
async fn concurrent_settings_creation_accepts_only_one_profile_configuration(pool: PgPool) {
    let (_db, actor) = setup(&pool).await;
    let (first, second) = tokio::join!(
        save(&pool, actor, settings_request("inventory_first", "EUR")),
        save(&pool, actor, settings_request("inventory_first", "USD")),
    );
    assert_ne!(first.is_ok(), second.is_ok());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM stock_settings")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM stock_policy_versions")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

pub(super) async fn setup(pool: &PgPool) -> (crate::db::DatabaseContext, Uuid) {
    crate::db::migrate(pool).await.unwrap();
    sqlx::query("INSERT INTO schemas (name) VALUES ('inventory_first'), ('inventory_second')")
        .execute(pool)
        .await
        .unwrap();
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    for profile in ["inventory_first", "inventory_second"] {
        crate::capabilities::runtime::configuration::set_configuration(
            &db,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName(profile.into())),
                }),
                enabled_modules: vec!["inventory_valuation".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(pool)
        .await
        .unwrap();
    (db, actor)
}

fn string(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.into())),
    }
}

pub(super) fn settings_request(profile: &str, currency: &str) -> data::PostTableDataRequest {
    let mut values = HashMap::from([
        ("name".into(), string("Stock valuation")),
        ("currency".into(), string(currency)),
        ("costing_policy".into(), string("fifo")),
        ("temporal_precision".into(), string("date")),
        ("cutover_date".into(), Value { kind: Some(Kind::Temporal("2026-01-01".into())) }),
        ("provisional_closure".into(), string("block")),
        ("closed_period_treatment".into(), string("require_choice")),
    ]);
    for name in ["sales_enabled", "accounting_enabled"] {
        values.insert(
            name.into(),
            Value {
                kind: Some(Kind::Boolean(false)),
            },
        );
    }
    data::PostTableDataRequest {
        profile_name: profile.into(),
        table_name: super::tables::SETTINGS.into(),
        data: common::cell_input::value_writes(values),
        ..Default::default()
    }
}

pub(super) async fn save(
    pool: &PgPool,
    actor: Uuid,
    request: data::PostTableDataRequest,
) -> Result<data::PostTableDataResponse, tonic::Status> {
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    crate::tables_data::operations::post_table_data::post_table_data_idempotent_for_timezone(
        pool,
        request,
        actor,
        Uuid::new_v4(),
        &sender,
        "UTC",
        None,
    )
    .await
}

#[sqlx::test(migrations = false)]
async fn settings_save_is_profile_scoped_validated_and_records_accepted_policy(pool: PgPool) {
    let (_db, actor) = setup(&pool).await;
    save(&pool, actor, settings_request("inventory_first", "EUR"))
        .await
        .unwrap();
    save(&pool, actor, settings_request("inventory_second", "USD"))
        .await
        .unwrap();
    let first: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'inventory_first'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let settings = super::configuration::Settings::load(&mut connection, first)
        .await
        .unwrap();
    assert_eq!(settings.currency, "EUR");
    let versions: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM stock_policy_versions WHERE schema_id = $1")
            .bind(first)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(versions, 1);
    assert!(
        save(&pool, actor, settings_request("inventory_first", "EUR"))
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM stock_settings WHERE schema_id = $1"
        )
        .bind(first)
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM stock_policy_versions WHERE schema_id = $1"
        )
        .bind(first)
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
}

#[sqlx::test(migrations = false)]
async fn invalid_currency_rolls_back_source_and_policy_evidence(pool: PgPool) {
    let (_db, actor) = setup(&pool).await;
    assert!(
        save(
            &pool,
            actor,
            settings_request("inventory_first", "not_a_currency")
        )
        .await
        .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM stock_settings")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM stock_policy_versions")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

#[sqlx::test(migrations = false)]
async fn evidence_catalog_rejects_generic_writes_and_filters_other_profiles(pool: PgPool) {
    let (_db, actor) = setup(&pool).await;
    let mut request = settings_request("inventory_first", "EUR");
    request.table_name = super::tables::EVENTS.into();
    request.data.clear();
    assert!(save(&pool, actor, request).await.is_err());
    let id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM active_table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = 'inventory_first' AND definition.table_name = 'stock_policy_versions'",
    ).fetch_one(&pool).await.unwrap();
    save(&pool, actor, settings_request("inventory_second", "EUR"))
        .await
        .unwrap();
    let source = crate::catalog::shared::table_source::load(&pool, id)
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {} AS revisions",
        source.read_sql()
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 0);
    assert!(!source.read_sql().contains("snapshot"));
}

#[sqlx::test(migrations = false)]
async fn enabling_inventory_does_not_require_settings_for_unrelated_document_writes(pool: PgPool) {
    let (db, actor) = setup(&pool).await;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS inventory_first")
        .execute(&pool)
        .await
        .unwrap();
    crate::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "inventory_first".into(),
            table_name: "notes".into(),
            columns: vec![td::ColumnDefinition {
                name: "text".into(),
                field_type: "TEXT".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let saved = save(
        &pool,
        actor,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "notes".into(),
            data: common::cell_input::value_writes([(
                "text".into(),
                Value {
                    kind: Some(Kind::Text("Unrelated document".into())),
                },
            )]),
        },
    )
    .await
    .unwrap();
    assert!(saved.success);
}

#[test]
fn configuration_choices_offer_exactly_the_names_they_parse() {
    assert_eq!(
        BindingEffect::VALUES,
        [
            "opening", "receipt", "delivery", "customer_return", "supplier_return", "transfer",
            "dispatch", "arrival", "stock_count", "scrap",
        ]
    );
    for name in BindingEffect::VALUES {
        let effect = BindingEffect::parse(name).unwrap();
        assert_eq!(serde_json::to_value(effect).unwrap(), *name);
    }
    let refused = BindingEffect::parse("Receipt").unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert!(refused.message().contains("BindingEffect"), "{refused}");
}
