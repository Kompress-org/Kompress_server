//! Conversion metadata survives profile blueprints and copies.

use common::proto::komp_ac::common::{CellValue, cell_value::Kind};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, ConversionDefinition, PostTableDefinitionRequest,
};
use common::proto::komp_ac::tables_data::tables_data_server::TablesData;
use common::proto::komp_ac::tables_data::{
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

fn converted_price(currency: &str, target: &str) -> ColumnDefinition {
    ColumnDefinition {
        currency: currency.into(),
        conversion: Some(ConversionDefinition {
            column: String::new(),
            target_currency: target.into(),
            date_column: "Quote date".into(),
        }),
        ..column("Price", "money")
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
                .map(|(name, cell)| (name.to_string(), cell))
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
#[serial]
async fn portable_conversion_round_trip_and_copy() {
    use common::proto::komp_ac::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        PlanProfileBlueprintImportRequest,
    };
    use server::table_definition::{
        copy_profile, export_profile_blueprint, import_profile_blueprint,
        plan_profile_blueprint_import,
    };
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![quote_date(), converted_price("USD", "EUR")])
        .await
        .unwrap();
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
    assert_eq!(table["conversions"].as_array().unwrap().len(), 1);
    // Import the legacy layout that predates row rate companions.
    let mut legacy = blueprint.clone();
    let table = legacy["tables"].as_array_mut().unwrap().iter_mut().find(|table| table["name"] == "quotes").unwrap();
    let removed = table["columns"].as_array().unwrap().iter().filter(|column|
        matches!(column["generated_role"].as_str(), Some("rate_mode" | "rate_date" | "rate")))
        .map(|column| (column["physical_name"].clone(), column["display_name"].clone())).collect::<Vec<_>>();
    assert_eq!(removed.len(), 3);
    table["columns"].as_array_mut().unwrap().retain(|column| !removed.iter().any(|(physical, _)| column["physical_name"] == *physical));
    table["columns_json"].as_array_mut().unwrap().retain(|column| !removed.iter().any(|(_, alias)| column["name"] == *alias));
    table["links"].as_array_mut().unwrap().retain(|link| !removed.iter().any(|(physical, _)| link["physical_column"] == *physical));
    let exported = legacy.to_string();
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
        let rate = crate::common::saved_rate_fixture(&target.pool, &target.profile, "2026-11-02", "USD", "1.10").await;
        let mut row = quote_row("110.00");
        row.extend([("Price in EUR rate mode", CellValue { kind: Some(Kind::Text("rate".into())) }), ("Price in EUR rate", crate::common::link_cell(rate))]);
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
        assert_eq!(
            read.resolved_links["Price in EUR conversion"].id,
            link.unwrap()
        );
    }
    for mutation in ["missing", "optional", "text", "currency"] {
        let mut invalid = blueprint.clone();
        let table = invalid["tables"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|table| table["name"] == "quotes")
            .unwrap();
        match mutation {
            "missing" => table["conversions"][0]["date_physical_column"] = "missing".into(),
            "optional" | "text" => {
                let column = table["columns_json"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|column| column["name"] == "Quote date")
                    .unwrap();
                if mutation == "optional" {
                    column["required"] = false.into();
                } else {
                    column["field_type"] = "text".into();
                    table["columns"]
                        .as_array_mut()
                        .unwrap()
                        .iter_mut()
                        .find(|column| column["display_name"] == "Quote date")
                        .unwrap()["field_type"] = "text".into();
                }
            }
            "currency" => {
                table["columns_json"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|column| column["name"] == "Price in EUR")
                    .unwrap()["currency"] = "CZK".into();
                table["columns"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|column| column["display_name"] == "Price in EUR")
                    .unwrap()["currency"] = "CZK".into();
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
