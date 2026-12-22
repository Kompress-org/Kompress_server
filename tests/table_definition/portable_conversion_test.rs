//! Conversion metadata survives profile blueprints and copies.

use common::proto::kompress::common::{CellValue, cell_value::Kind};
use common::proto::kompress::table_definition::{
    ColumnDefinition, ConversionDefinition, ExchangeRateDefinition, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::tables_data_server::TablesData;
use common::proto::kompress::tables_data::{
    GetTableDataRequest, PostTableDataRequest,
};
use server::db::DatabaseContext;
use server::table_definition::post_table_definition;
use server::tables_data::grpc::TablesDataService;
use sqlx::Row;
use tonic::Request;
use uuid::Uuid;

use crate::common::{
    configure_rate_sources_fixture, load_display_to_physical_map, money_cell, setup_isolated_db,
    temporal_cell, test_profile_name,
};

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        ..Default::default()
    }
}

fn quote_date() -> ColumnDefinition {
    ColumnDefinition {
        required: true,
        ..column("Quote date", "date")
    }
}

fn rate(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        exchange_rate: Some(ExchangeRateDefinition {
            source_currency: "USD".into(), target_currency: "EUR".into(),
            date_column: "Quote date".into(), ..Default::default()
        }),
        ..column(name, "exchange_rate")
    }
}

fn amount(name: &str, rate_column: &str) -> ColumnDefinition {
    ColumnDefinition {
        currency: "USD".into(),
        conversion: Some(ConversionDefinition {
            column: String::new(),
            rate_column: rate_column.into(),
            ledger_postings: Vec::new(),
        }),
        ..column(name, "money")
    }
}

fn authorized<T>(actor: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(server::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
        .extensions_mut()
        .insert(server::auth::middleware::AuthenticatedUser {
            id: actor,
            role: "quote_writer".to_string(),
        });
    request
}

fn new_operation<T>(actor: Uuid, message: T) -> Request<T> {
    let mut request = authorized(actor, message);
    let metadata = request.metadata_mut();
    metadata.insert(
        "idempotency-key",
        Uuid::new_v4().to_string().parse().unwrap(),
    );
    metadata.insert(
        "operation-created-at",
        jiff::Timestamp::now().to_string().parse().unwrap(),
    );
    request
}

struct Fixture {
    pool: DatabaseContext,
    profile: String,
    actor: Uuid,
    service: TablesDataService,
}

impl Fixture {
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let profile = test_profile_name(&pool).await;
        configure_rate_sources_fixture(&pool, &profile).await;
        let _ = server::auth::rbac::init_rbac(&pool).await;
        sqlx::query(
            "INSERT INTO roles (name, kind, built_in) VALUES ('quote_writer', 'data', FALSE)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let actor = sqlx::query_scalar(
            "INSERT INTO users (username, role, phone_country)
             VALUES ('quote_writer', 'quote_writer', 'SK') RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO role_permissions (role, object, action)
             SELECT 'quote_writer', $1, action FROM unnest(ARRAY['read', 'insert', 'update']) action",
        )
        .bind(format!("data:{profile}/*"))
        .execute(&pool)
        .await
        .unwrap();
        server::auth::rbac::reload(&pool).await.unwrap();
        let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel(64);
        let service = TablesDataService {
            db_pool: pool.clone(),
            indexer_tx,
        };
        Self {
            pool,
            profile,
            actor,
            service,
        }
    }

    async fn create(
        &self,
        table: &str,
        columns: Vec<ColumnDefinition>,
    ) -> Result<(), tonic::Status> {
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: table.into(),
                columns,
                ..Default::default()
            },
        )
        .await
        .map(|_| ())
    }

    fn row(&self, table: &str, data: Vec<(&str, CellValue)>) -> PostTableDataRequest {
        PostTableDataRequest {
            profile_name: self.profile.clone(),
            table_name: table.into(),
            data: data
                .into_iter()
                .map(|(name, cell)| (name.to_string(), cell.into()))
                .collect(),
        }
    }

    async fn post(
        &self,
        table: &str,
        data: Vec<(&str, CellValue)>,
    ) -> Result<(i64, i64), tonic::Status> {
        let row = self.row(table, data);
        let response = self.service.post_table_data(new_operation(self.actor, row)).await?.into_inner();
        Ok((response.inserted_id, response.row_revision))
    }

    async fn stored(&self, table: &str, id: i64) -> (Option<String>, Option<i64>) {
        let names = load_display_to_physical_map(&self.pool, &self.profile, table).await;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"SELECT trim_scale("{}")::TEXT AS converted, "{}" AS link FROM "{}"."{}" WHERE id = $1"#,
            names["Price in EUR"], names["Price in EUR conversion"], self.profile, table,
        )))
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .unwrap();
        (row.get("converted"), row.get("link"))
    }
}

fn quote_row(price: &str) -> Vec<(&'static str, CellValue)> {
    vec![
        ("Quote date", temporal_cell("2026-11-02")),
        ("Price", money_cell(price, "USD")),
    ]
}

#[tokio::test]
#[serial(db)]
async fn portable_conversion_round_trip_and_copy() {
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        PlanProfileBlueprintImportRequest,
    };
    use server::table_definition::{
        copy_profile, export_profile_blueprint, import_profile_blueprint,
        plan_profile_blueprint_import,
    };
    let fixture = Fixture::new().await;
    fixture.create("quotes", vec![
        quote_date(), amount("Price", "Purchase"), rate("Purchase"), rate("Invoice"),
        amount("Net", "Invoice"), amount("Tax", "Invoice"), rate("Reporting"),
    ]).await.unwrap();
    let exported = export_profile_blueprint(
        &fixture.pool,
        ExportProfileBlueprintRequest {
            profile_name: fixture.profile.clone(),
            table_names: vec!["quotes".into()],
        },
    )
    .await
    .unwrap()
    .blueprint_json;
    let blueprint: serde_json::Value = serde_json::from_str(&exported).unwrap();
    let table = blueprint["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|table| table["name"] == "quotes")
        .unwrap();
    let price = table["columns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|column| column["name"] == "Price")
        .unwrap();
    assert_eq!(price["conversion"]["rate_column"], "Purchase");
    let reporting = table["columns"].as_array().unwrap().iter().find(|c| c["name"] == "Reporting").unwrap();
    assert_eq!(reporting["field_type"], "exchange_rate");
    assert_eq!(reporting["exchange_rate"]["date_column"], "Quote date");
    assert_eq!(table["columns"].as_array().unwrap().iter()
        .filter(|column| column["conversion"]["rate_column"] == "Invoice").count(), 2);
    let imported = crate::common::unique_profile_name();
    let copied = crate::common::unique_profile_name();
    let plan = plan_profile_blueprint_import(
        &fixture.pool,
        PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: imported.clone(),
            blueprint_json: exported.clone(),
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    import_profile_blueprint(
        &fixture.pool,
        ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
            target_profile_name: imported.clone(),
            blueprint_json: exported.clone(),
            expected_plan_sha256: plan.plan_sha256,
        },
        fixture.actor,
    )
    .await
    .unwrap();
    copy_profile(
        &fixture.pool,
        CopyProfileRequest {
            source_profile_name: fixture.profile.clone(),
            target_profile_name: copied.clone(),
            table_names: vec!["quotes".into()],
        },
    )
    .await
    .unwrap();
    for profile in [imported, copied] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) SELECT 'quote_writer', $1, action FROM unnest(ARRAY['read', 'insert', 'update']) action")
            .bind(format!("data:{profile}/*")).execute(&fixture.pool).await.unwrap();
        server::auth::rbac::reload(&fixture.pool).await.unwrap();
        let target = Fixture {
            pool: fixture.pool.clone(),
            profile,
            actor: fixture.actor,
            service: TablesDataService {
                db_pool: fixture.pool.clone(),
                indexer_tx: tokio::sync::mpsc::channel(64).0,
            },
        };
        crate::common::saved_rate_fixture(&target.pool, &target.profile, "2026-11-02", "USD", "1.10").await;
        let mut row = quote_row("110.00");
        row.extend([("Purchase rate mode", CellValue { kind: Some(Kind::Text("manual".into())) }), ("Purchase rate date", CellValue { kind: Some(Kind::Temporal("2026-11-02".into())) })]);
        row.extend([("Net", money_cell("55.00", "USD")), ("Tax", money_cell("11.00", "USD")),
            ("Invoice rate mode", CellValue { kind: Some(Kind::Text("manual".into())) }),
            ("Invoice rate date", CellValue { kind: Some(Kind::Temporal("2026-11-02".into())) })]);
        let (id, _) = target
            .post("quotes", row)
            .await
            .unwrap();
        let (value, link) = target.stored("quotes", id).await;
        assert_eq!(value.as_deref(), Some("100"));
        assert!(link.is_some());
        let read = target
            .service
            .get_table_data(authorized(
                target.actor,
                GetTableDataRequest {
                    profile_name: target.profile.clone(),
                    table_name: "quotes".into(),
                    id,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(read.data["Invoice"].parse::<i64>().unwrap() > 0);
        assert!(!read.resolved_links.contains_key("Invoice"));
        assert_eq!(read.data["Net in EUR"], "50.00");
        assert_eq!(read.data["Tax in EUR"], "10.00");
        assert_ne!(read.resolved_links["Net in EUR conversion"].id, read.resolved_links["Tax in EUR conversion"].id);
        assert_eq!(
            read.resolved_links["Price in EUR conversion"].id,
            link.unwrap()
        );
    }
    for mutation in ["missing", "optional", "text", "currency", "wrong_rate", "row_currency", "absent_rate", "legacy", "evidence_link"] {
        let mut invalid = blueprint.clone();
        let table = invalid["tables"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|table| table["name"] == "quotes")
            .unwrap();
        fn column<'a>(table: &'a mut serde_json::Value, name: &str) -> &'a mut serde_json::Value {
            table["columns"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|column| column["name"] == name)
                .unwrap()
        }
        match mutation {
            "missing" => column(table, "Purchase")["exchange_rate"]["date_column"] = "missing".into(),
            "optional" => column(table, "Quote date")["required"] = false.into(),
            "text" => column(table, "Quote date")["field_type"] = "text".into(),
            // Neither side is the accounting currency.
            "currency" => column(table, "Purchase")["exchange_rate"]["target_currency"] = "CZK".into(),
            "absent_rate" => column(table, "Price")["conversion"]["rate_column"] = "missing".into(),
            "evidence_link" => column(table, "Invoice")["field_type"] = "link(rate_evidence)".into(),
            "legacy" => column(table, "Price")["conversion"] = serde_json::json!({
                "target_currency": "EUR", "date_column": "Quote date"
            }),
            "wrong_rate" => column(table, "Tax")["currency"] = "CZK".into(),
            "row_currency" => {
                let tax = column(table, "Tax");
                tax.as_object_mut().unwrap().remove("currency");
                tax["row_currency"] = serde_json::json!({"fill": {"kind": "manual"}});
            }
            _ => unreachable!(),
        }
        let invalid_json = invalid.to_string();
        let rejected = plan_profile_blueprint_import(
            &fixture.pool,
            PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
                target_profile_name: crate::common::unique_profile_name(),
                blueprint_json: invalid_json.clone(),
            },
        )
        .await;
        assert!(
            rejected.as_ref().map_or(true, |plan| !plan.can_import),
            "{mutation}: {rejected:?}"
        );
        assert!(
            import_profile_blueprint(
                &fixture.pool,
                ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
                    target_profile_name: crate::common::unique_profile_name(),
                    blueprint_json: invalid_json,
                    expected_plan_sha256: String::new(),
                },
                fixture.actor
            )
            .await
            .is_err(),
            "{mutation}"
        );
    }
}

#[tokio::test]
#[serial(db)]
async fn removing_the_first_amount_preserves_the_renamed_rate_and_its_other_consumers() {
    use common::proto::kompress::table_definition::{
        AddTableColumnsRequest, GetProfileDetailsRequest, PutTableDefinitionRequest,
    };
    use server::table_definition::{add_table_columns, get_profile_details, put_table_definition};
    use crate::common::{SingleColumnAliasChange, set_single_column_alias, superadmin_request};

    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), rate("Invoice")]).await.unwrap();
    let add = |columns| AddTableColumnsRequest {
        profile_name: f.profile.clone(), table_name: "quotes".into(), columns, ..Default::default()
    };
    add_table_columns(&f.pool, add(vec![amount("Net", "Invoice"), amount("VAT", "Invoice")])).await.unwrap();
    set_single_column_alias(&f.pool, SingleColumnAliasChange {
        profile_name: f.profile.clone(), table_name: "quotes".into(),
        old_column_name: "Invoice".into(), new_column_name: "Order quote".into(),
    }).await.unwrap();
    assert!(add_table_columns(&f.pool, add(vec![amount("Fee", "Invoice")])).await.is_err());
    add_table_columns(&f.pool, add(vec![amount("Fee", "Order quote")])).await.unwrap();
    let details = || superadmin_request(GetProfileDetailsRequest { profile_name: f.profile.clone() });
    let profile = get_profile_details(&f.pool, details()).await.unwrap().into_inner();
    let table = profile.tables.iter().find(|table| table.name == "quotes").unwrap();
    let rate_id = table.column_behaviors["Order quote"].column_id;
    assert!(table.column_behaviors["Order quote"].read_only);
    assert_eq!(table.column_behaviors["Invoice rate mode"].generated_from, "Order quote");
    let remove = |name: &str| PutTableDefinitionRequest {
        profile_name: f.profile.clone(), table_name: "quotes".into(), new_table_name: "quotes".into(),
        expected_row_version: table.row_version,
        remove_column_ids: table.column_behaviors.iter()
            .filter(|(alias, behavior)| alias.as_str() == name || behavior.generated_from == name)
            .map(|(_, behavior)| behavior.column_id).collect(),
        ..Default::default()
    };
    assert!(put_table_definition(&f.pool, remove("Order quote")).await.is_err());
    put_table_definition(&f.pool, remove("Net")).await.unwrap();
    let profile = get_profile_details(&f.pool, details()).await.unwrap().into_inner();
    let table = profile.tables.iter().find(|table| table.name == "quotes").unwrap();
    assert_eq!(table.column_behaviors["Order quote"].column_id, rate_id);
    assert!(!table.column_behaviors.contains_key("Net"));
    assert_eq!(table.columns.iter().filter_map(|column| column.conversion.as_ref())
        .filter(|conversion| conversion.rate_column == "Order quote").count(), 2);
}

#[tokio::test]
#[serial(db)]
async fn inherited_rate_is_bound_to_the_new_owner_even_when_lines_import_first() {
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, CreateOwnedTableRequest, ExportProfileBlueprintRequest, GetProfileDetailsRequest,
        ImportProfileBlueprintRequest, PlanProfileBlueprintImportRequest, table_definition_server::TableDefinition,
    };
    use server::table_definition::{
        copy_profile, export_profile_blueprint, get_profile_details, grpc::TableDefinitionService,
        import_profile_blueprint, plan_profile_blueprint_import,
    };
    use crate::common::superadmin_request;

    let f = Fixture::new().await;
    f.create("invoices", vec![
        quote_date(), rate("Invoice quote"),
        ColumnDefinition { currency: "EUR".into(), quantity_ledger: true, ..column("Balance", "money") },
    ]).await.unwrap();
    let mut price = amount("Price", "Line quote");
    let conversion = price.conversion.as_mut().unwrap();
    conversion.column = "Price at issue".into();
    let posting = common::proto::kompress::table_definition::LedgerPostingDefinition {
        link_column: "Invoice".into(), target_column: "Balance".into(), ..Default::default()
    };
    conversion.ledger_postings.push(posting.clone());
    let mut inherited = rate("Line quote");
    let definition = inherited.exchange_rate.as_mut().unwrap();
    definition.date_column.clear();
    definition.owner_rate_column = "Invoice quote".into();
    TableDefinitionService::new(f.pool.clone())
        .create_owned_table(superadmin_request(CreateOwnedTableRequest {
            definition: Some(PostTableDefinitionRequest {
                profile_name: f.profile.clone(),
                table_name: "items".into(),
                columns: vec![
                    column("Invoice", "link(invoices)"), price, inherited,
                ],
                ..Default::default()
            }),
            owner_link_column: "Invoice".into(),
            nonnegative_ledger_columns: Vec::new(),
        })).await.unwrap();
    let tables = vec!["items".into(), "invoices".into()];
    let exported = export_profile_blueprint(&f.pool, ExportProfileBlueprintRequest {
        profile_name: f.profile.clone(), table_names: tables.clone(),
    }).await.unwrap();
    let mut blueprint: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
    blueprint["tables"].as_array_mut().unwrap().sort_by_key(|table| table["name"] != "items");
    let imported = crate::common::unique_profile_name();
    let plan = plan_profile_blueprint_import(&f.pool, PlanProfileBlueprintImportRequest {
        target_profile_name: imported.clone(), blueprint_json: blueprint.to_string(),
        keep_existing_tables: Vec::new(),
    }).await.unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    import_profile_blueprint(&f.pool, ImportProfileBlueprintRequest {
        target_profile_name: imported.clone(), blueprint_json: blueprint.to_string(),
        expected_plan_sha256: plan.plan_sha256, keep_existing_tables: Vec::new(),
    }, f.actor).await.unwrap();
    let copied = crate::common::unique_profile_name();
    copy_profile(&f.pool, CopyProfileRequest {
        source_profile_name: f.profile.clone(), target_profile_name: copied.clone(), table_names: tables,
    }).await.unwrap();
    for profile_name in [f.profile.clone(), imported, copied] {
        let details = get_profile_details(&f.pool, superadmin_request(GetProfileDetailsRequest { profile_name }))
            .await.unwrap().into_inner();
        let owner = details.tables.iter().find(|table| table.name == "invoices").unwrap();
        let child = details.tables.iter().find(|table| table.name == "items").unwrap();
        let price = child.columns.iter().find(|column| column.name == "Price").unwrap();
        assert!(price.ledger_postings.is_empty());
        let result = price.conversion.as_ref().unwrap();
        assert_eq!(result.column, "Price at issue");
        assert_eq!(result.ledger_postings, [posting.clone()]);
        let line = child.columns.iter().find(|column| column.name == "Line quote").unwrap();
        assert_eq!(line.exchange_rate.as_ref().unwrap().owner_rate_column, "Invoice quote");
        assert!(!child.column_behaviors.values().any(|field| field.generated_from == "Line quote"));
        let target = sqlx::query_scalar::<_, i64>(
            "SELECT owner_rate_column_id FROM table_definition_rates WHERE rate_column_id = $1",
        ).bind(child.column_behaviors["Line quote"].column_id).fetch_one(&f.pool).await.unwrap();
        assert_eq!(target, owner.column_behaviors["Invoice quote"].column_id);
    }
}
