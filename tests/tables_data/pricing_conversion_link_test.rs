//! Pricing companions are provisioned after binding commits and follow accepted decisions.

use common::proto::kompress::common::{CellValue, CurrencyConversionOptions, cell_value::Kind};
use common::proto::kompress::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use common::proto::kompress::pricing::{pricing_server::Pricing, *};
use common::proto::kompress::table_definition::*;
use common::proto::kompress::table_structure::GetTableStructureRequest;
use common::proto::kompress::tables_data::{tables_data_server::TablesData, *};
use serial_test::serial;
use server::db::DatabaseContext;
use server::modules::pricing::grpc::PricingService;
use server::table_definition::{
    export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
    post_table_definition,
};
use server::tables_data::grpc::TablesDataService;
use tonic::{Code, Request};
use uuid::Uuid;

use crate::common::{
    configure_rate_sources_fixture, enable_profile_modules, link_cell, money_cell,
    setup_isolated_db, temporal_cell, test_profile_name, unique_profile_name,
};

fn text(value: impl ToString) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn integer(value: i64) -> CellValue {
    CellValue {
        kind: Some(Kind::Integer(value)),
    }
}

fn decimal(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Decimal(value.into())),
    }
}

fn column(name: &str, kind: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: kind.into(),
        ..Default::default()
    }
}

fn rate() -> CurrencyConversionOptions {
    server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
        date_rule: ExchangeRateDateRule::SpecificPublicationDate.into(),
        source: ExchangeRateSource::SavedCustom.into(),
        specific_rate_date: Some("2026-11-02".into()),
        custom_rate_record_id: None,
        custom_rate_revision: None,
        reason: "Contract rate".into(),
        rate_source_id: None,
    })
    .unwrap()
}

struct Fixture {
    db: DatabaseContext,
    profile: String,
    actor: Uuid,
    service: TablesDataService,
    pricing: PricingService,
    source: i64,
    policy: i64,
    item: i64,
}

impl Fixture {
    async fn new(rates: bool, clash: bool, currency: &str) -> Self {
        let isolated = setup_isolated_db().await;
        let db = DatabaseContext::new(isolated.pool().clone());
        let profile = if rates {
            test_profile_name(&db).await
        } else {
            let profile = unique_profile_name();
            sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{profile}\"")))
                .execute(&db)
                .await
                .unwrap();
            profile
        };
        if rates {
            configure_rate_sources_fixture(&db, &profile).await;
        }
        enable_profile_modules(&db, &profile, &["pricing"]).await;
        let _ = server::auth::rbac::init_rbac(&db).await;
        sqlx::query(
            "INSERT INTO roles (name, kind, built_in) VALUES ('pricing_writer', 'data', FALSE)",
        )
        .execute(&db)
        .await
        .unwrap();
        let actor = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('pricing_writer', 'pricing_writer', 'SK') RETURNING id").fetch_one(&db).await.unwrap();
        sqlx::query("INSERT INTO role_permissions (role, object, action) SELECT 'pricing_writer', $1, action FROM unnest(ARRAY['read', 'insert', 'update', 'import']) action")
            .bind(format!("data:{profile}/*")).execute(&db).await.unwrap();
        server::auth::rbac::reload(&db).await.unwrap();
        let (indexer_tx, _) = tokio::sync::mpsc::channel(64);
        let service = TablesDataService {
            db_pool: db.clone(),
            indexer_tx: indexer_tx.clone(),
        };
        let pricing = PricingService {
            db_pool: db.clone(),
            indexer_tx,
        };
        let mut f = Self {
            db,
            profile,
            actor,
            service,
            pricing,
            source: 0,
            policy: 0,
            item: 0,
        };
        f.create("items", vec![column("Name", "text")]).await;
        let mut price = column("Price", "money");
        price.currency = currency.into();
        f.create(
            "entries",
            vec![
                column("List", "LINK(price_lists)"),
                column("Item", "LINK(items)"),
                column("Quantity", "numeric"),
                price,
            ],
        )
        .await;
        let mut price = column("Price", "money");
        price.currency = "EUR".into();
        let mut columns = vec![
            column("Item", "LINK(items)"),
            column("Quantity", "numeric"),
            column("Date", "date"),
            price,
        ];
        if clash {
            columns.push(column("Price conversion", "text"));
        }
        f.create("sales", columns).await;
        f.item = f
            .post("items", vec![("Name", text("Widget"))])
            .await
            .unwrap()
            .inserted_id;
        f.policy = f
            .post(
                "price_rules",
                vec![
                    ("name", text("Standard")),
                    ("selection_strategy", text("customer_then_quantity")),
                    ("missing_price", text("allow_manual")),
                    ("manual_price", text("allowed")),
                    (
                        "require_manual_reason",
                        CellValue {
                            kind: Some(Kind::Boolean(false)),
                        },
                    ),
                    ("rounding", text("none")),
                ],
            )
            .await
            .unwrap()
            .inserted_id;
        f.source = f
            .post(
                "sources",
                vec![
                    ("name", text("Catalog")),
                    ("entry_table_id", integer(f.table("entries").await)),
                    ("list_column_id", integer(f.col("entries", "List").await)),
                    ("item_column_id", integer(f.col("entries", "Item").await)),
                    (
                        "quantity_column_id",
                        integer(f.col("entries", "Quantity").await),
                    ),
                    ("price_column_id", integer(f.col("entries", "Price").await)),
                ],
            )
            .await
            .unwrap()
            .inserted_id;
        f
    }

    fn auth<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.extensions_mut().insert(server::auth::jwt::Claims {
            sub: self.actor,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        request
            .extensions_mut()
            .insert(server::auth::middleware::AuthenticatedUser {
                id: self.actor,
                role: "pricing_writer".into(),
            });
        request
    }

    fn operation<T>(&self, message: T) -> Request<T> {
        let mut request = self.auth(message);
        request.metadata_mut().insert(
            "idempotency-key",
            Uuid::new_v4().to_string().parse().unwrap(),
        );
        request.metadata_mut().insert(
            "operation-created-at",
            jiff::Timestamp::now().to_string().parse().unwrap(),
        );
        request
    }

    async fn create(&self, table: &str, columns: Vec<ColumnDefinition>) {
        post_table_definition(
            &self.db,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: table.into(),
                columns,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    async fn table(&self, table: &str) -> i64 {
        sqlx::query_scalar("SELECT d.id FROM table_definitions d JOIN schemas s ON s.id = d.schema_id WHERE s.name = $1 AND d.table_name = $2 AND d.deleted = FALSE")
            .bind(&self.profile).bind(table).fetch_one(&self.db).await.unwrap()
    }

    async fn col(&self, table: &str, column: &str) -> i64 {
        sqlx::query_scalar("SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2")
            .bind(self.table(table).await).bind(column).fetch_one(&self.db).await.unwrap()
    }

    fn row(&self, table: &str, data: Vec<(&str, CellValue)>) -> PostTableDataRequest {
        PostTableDataRequest {
            profile_name: self.profile.clone(),
            table_name: table.into(),
            data: data.into_iter().map(|(k, v)| (k.into(), v.into())).collect(),
        }
    }

    async fn post(
        &self,
        table: &str,
        data: Vec<(&str, CellValue)>,
    ) -> Result<PostTableDataResponse, tonic::Status> {
        self.service
            .post_table_data(self.operation(self.row(table, data)))
            .await
            .map(|r| r.into_inner())
    }

    async fn put(
        &self,
        table: &str,
        id: i64,
        revision: i64,
        data: Vec<(&str, CellValue)>,
    ) -> Result<PutTableDataResponse, tonic::Status> {
        self.service
            .put_table_data(self.auth(PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.into(),
                id,
                expected_revision: revision,
                data: self.row(table, data).data,
            }))
            .await
            .map(|r| r.into_inner())
    }

    async fn binding_data(&self) -> Vec<(&'static str, CellValue)> {
        vec![
            ("name", text("Sale price")),
            ("source_id", link_cell(self.source)),
            ("policy_id", link_cell(self.policy)),
            ("sale_table_id", integer(self.table("sales").await)),
            ("item_column_id", integer(self.col("sales", "Item").await)),
            (
                "quantity_column_id",
                integer(self.col("sales", "Quantity").await),
            ),
            ("date_column_id", integer(self.col("sales", "Date").await)),
            ("price_column_id", integer(self.col("sales", "Price").await)),
            (
                "enabled",
                CellValue {
                    kind: Some(Kind::Boolean(true)),
                },
            ),
        ]
    }

    async fn binding(&self) -> Result<PostTableDataResponse, tonic::Status> {
        self.post("price_links", self.binding_data().await).await
    }

    async fn read(&self, id: i64) -> GetTableDataResponse {
        self.service
            .get_table_data(self.auth(GetTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: "sales".into(),
                id,
            }))
            .await
            .unwrap()
            .into_inner()
    }

    async fn companions(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM table_definition_columns WHERE table_definition_id = $1 AND generated_role = 'conversion'")
            .bind(self.table("sales").await).fetch_one(&self.db).await.unwrap()
    }

    fn sale(&self, amount: &str) -> Vec<(&'static str, CellValue)> {
        vec![
            ("Item", link_cell(self.item)),
            ("Quantity", decimal("1")),
            ("Date", temporal_cell("2026-11-02")),
            ("Price", money_cell(amount, "EUR")),
        ]
    }

    async fn published(&self, binding: &PostTableDataResponse, currency: &str) {
        let list = self
            .post(
                "price_lists",
                vec![
                    ("name", text("Retail")),
                    ("source_id", link_cell(self.source)),
                    ("publication", text("draft")),
                ],
            )
            .await
            .unwrap();
        self.post(
            "entries",
            vec![
                ("List", link_cell(list.inserted_id)),
                ("Item", link_cell(self.item)),
                ("Quantity", decimal("1")),
                ("Price", money_cell("10", currency)),
            ],
        )
        .await
        .unwrap();
        self.service
            .put_table_data(self.auth(PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: "price_lists".into(),
                id: list.inserted_id,
                expected_revision: list.record_revision,
                data: self.row("price_lists", vec![("publication", text("published"))]).data,
            }))
            .await
            .unwrap();
        self.put(
            "price_links",
            binding.inserted_id,
            binding.record_revision,
            vec![("default_list_id", link_cell(list.inserted_id))],
        )
        .await
        .unwrap();
    }

    async fn accepted(&self, binding: i64, currency: &str) -> PostTableDataResponse {
        let options = (currency != "EUR").then(rate);
        let data = self.sale(if currency == "EUR" { "10" } else { "5" });
        let preview = self
            .pricing
            .preview_pricing(
                self.auth(PreviewPricingRequest {
                    profile_name: self.profile.clone(),
                    table_name: "sales".into(),
                    data: data.iter().map(|(key, value)| ((*key).into(), value.clone())).collect(),
                    conversions: options
                        .clone()
                        .map(|options| BindingConversion {
                            binding_id: binding,
                            options: Some(options),
                        })
                        .into_iter()
                        .collect(),
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_inner();
        self.pricing
            .post_priced_record(self.operation(PostPricedRecordRequest {
                row: Some(self.row("sales", data)),
                choices: vec![PricingChoice {
                    binding_id: binding,
                    kind: PricingChoiceKind::Suggestion.into(),
                    fingerprint: preview.prices[0].fingerprint.clone(),
                    conversion_options: options,
                    ..Default::default()
                }],
            }))
            .await
            .unwrap()
            .into_inner()
    }

    async fn proof(&self, id: i64) -> Option<i64> {
        let evidence: serde_json::Value = sqlx::query_scalar("SELECT evidence FROM price_choices WHERE sale_table_id = $1 AND sale_row_id = $2 ORDER BY id DESC LIMIT 1")
            .bind(self.table("sales").await).bind(id).fetch_one(&self.db).await.unwrap();
        evidence["conversion"]["row_id"].as_i64()
    }
}

#[tokio::test]
#[serial(db)]
async fn a_price_preview_accepts_only_the_reviewed_record_of_its_own_row() {
    use common::proto::kompress::common::AcceptLink;
    let f = Fixture::new(true, false, "EUR").await;
    let binding = f.binding().await.unwrap();
    f.published(&binding, "EUR").await;
    let other = f.post("items", vec![("Name", text("Gadget"))]).await.unwrap().inserted_id;
    let preview = |id, reviewed_revision, data: Vec<(&'static str, CellValue)>| {
        f.pricing.preview_pricing(f.auth(PreviewPricingRequest {
            profile_name: f.profile.clone(),
            table_name: "sales".into(),
            data: data.into_iter().map(|(key, value)| (key.into(), value)).collect(),
            accepted_links: [("Item".into(), AcceptLink { id, reviewed_revision })].into(),
            ..Default::default()
        }))
    };
    let prices = preview(f.item, 1, f.sale("10")).await.unwrap().into_inner().prices;
    assert_eq!(prices.len(), 1);

    let without_item = f.sale("10").into_iter().filter(|(name, _)| *name != "Item").collect();
    for refused in [preview(other, 1, f.sale("10")), preview(f.item, 1, without_item), preview(f.item, 0, f.sale("10"))] {
        assert_eq!(refused.await.unwrap_err().code(), Code::InvalidArgument);
    }
    f.put("items", f.item, 1, vec![("Name", text("Widget 2"))]).await.unwrap();
    assert_eq!(preview(f.item, 1, f.sale("10")).await.unwrap_err().code(), Code::FailedPrecondition);
    preview(f.item, 2, f.sale("10")).await.unwrap();
}

#[tokio::test]
#[serial(db)]
async fn binding_provisions_a_read_only_companion_and_invalidates_cached_reads() {
    let f = Fixture::new(true, false, "EUR").await;
    let sale = f.post("sales", f.sale("10")).await.unwrap();
    assert!(
        !f.read(sale.inserted_id)
            .await
            .data
            .contains_key("Price conversion")
    );
    let binding = f.binding().await.unwrap();
    assert_eq!(f.companions().await, 1);
    assert!(
        f.read(sale.inserted_id)
            .await
            .data
            .contains_key("Price conversion")
    );
    let structure = server::table_structure::get_table_structure(
        &f.db,
        GetTableStructureRequest {
            profile_name: f.profile.clone(),
            table_names: vec!["sales".into()],
        },
    )
    .await
    .unwrap();
    let link = structure.table_structures["sales"]
        .columns
        .iter()
        .find(|c| c.name == "Price conversion")
        .unwrap();
    assert!(link.read_only && link.generated);
    assert_eq!(link.generated_from, "Price");
    let mut second = f.binding_data().await;
    second.push((
        "enabled",
        CellValue {
            kind: Some(Kind::Boolean(false)),
        },
    ));
    f.post("price_links", second).await.unwrap();
    f.put(
        "price_links",
        binding.inserted_id,
        binding.record_revision,
        vec![("name", text("Renamed"))],
    )
    .await
    .unwrap();
    assert_eq!(f.companions().await, 1);
    let error = f
        .put(
            "sales",
            sale.inserted_id,
            sale.record_revision,
            vec![("Price conversion", link_cell(1))],
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-conversion-generated"
    );
}

#[tokio::test]
#[serial(db)]
async fn no_exchange_rates_means_no_companion() {
    let f = Fixture::new(false, false, "EUR").await;
    let binding = f.binding().await.unwrap();
    assert_eq!(f.companions().await, 0);
    enable_profile_modules(&f.db, &f.profile, &["exchange_rates"]).await;
    configure_rate_sources_fixture(&f.db, &f.profile).await;
    f.put(
        "price_links",
        binding.inserted_id,
        binding.record_revision,
        vec![("name", text("Retry"))],
    )
    .await
    .unwrap();
    assert_eq!(f.companions().await, 1);
}

#[tokio::test]
#[serial(db)]
async fn a_generated_name_clash_rolls_back_the_binding_save() {
    let f = Fixture::new(true, true, "EUR").await;
    let error = f.binding().await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-template-34c320955266"
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM price_links WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)").bind(&f.profile).fetch_one(&f.db).await.unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
#[serial(db)]
async fn accepted_foreign_price_links_to_proof_keep_retains_it_and_manual_clears_it() {
    let f = Fixture::new(true, false, "USD").await;
    crate::common::saved_rate_fixture(&f.db, &f.profile, "2026-11-02", "USD", "2").await;
    let binding = f.binding().await.unwrap();
    f.published(&binding, "USD").await;
    let sale = f.accepted(binding.inserted_id, "USD").await;
    let proof = f.proof(sale.inserted_id).await.unwrap();
    let read = f.read(sale.inserted_id).await;
    assert_eq!(read.data["Price conversion"], proof.to_string());
    assert_eq!(read.data["row_revision"], sale.record_revision.to_string());
    let kept = f
        .pricing
        .put_priced_record(f.auth(PutPricedRecordRequest {
            owner_move: None,
            row: Some(PutTableDataRequest {
                profile_name: f.profile.clone(),
                table_name: "sales".into(),
                id: sale.inserted_id,
                expected_revision: sale.record_revision,
                data: common::cell_input::value_writes([("Quantity".into(), decimal("2"))]),
            }),
            choices: vec![PricingChoice {
                binding_id: binding.inserted_id,
                kind: PricingChoiceKind::Keep.into(),
                reason: "Agreed".into(),
                conversion_options: Some(rate()),
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        f.read(sale.inserted_id).await.data["Price conversion"],
        proof.to_string()
    );
    let manual = f
        .pricing
        .put_priced_record(f.auth(PutPricedRecordRequest {
            owner_move: None,
            row: Some(PutTableDataRequest {
                profile_name: f.profile.clone(),
                table_name: "sales".into(),
                id: sale.inserted_id,
                expected_revision: kept.record_revision,
                data: common::cell_input::value_writes([("Price".into(), money_cell("7", "EUR"))]),
            }),
            choices: vec![PricingChoice {
                binding_id: binding.inserted_id,
                kind: PricingChoiceKind::Manual.into(),
                reason: "Negotiated".into(),
                conversion_options: Some(rate()),
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let read = f.read(sale.inserted_id).await;
    assert_eq!(read.data["Price conversion"], "");
    assert_eq!(read.data["row_revision"], manual.record_revision.to_string());
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM conversions WHERE id = $1)")
            .bind(proof)
            .fetch_one(&f.db)
            .await
            .unwrap();
    assert!(exists);
}

#[tokio::test]
#[serial(db)]
async fn same_currency_acceptance_keeps_empty_link_and_original_revision() {
    let f = Fixture::new(true, false, "EUR").await;
    let binding = f.binding().await.unwrap();
    f.published(&binding, "EUR").await;
    let sale = f.accepted(binding.inserted_id, "EUR").await;
    let read = f.read(sale.inserted_id).await;
    assert_eq!(read.data["Price conversion"], "");
    assert_eq!(read.data["row_revision"], sale.record_revision.to_string());
    assert_eq!(sale.record_revision, 1);
    assert_eq!(f.proof(sale.inserted_id).await, None);
}

#[tokio::test]
#[serial(db)]
async fn blueprint_round_trip_preserves_conversion_links_only_for_pricing() {
    let f = Fixture::new(true, false, "EUR").await;
    f.binding().await.unwrap();
    f.post("price_lists", vec![
        ("name", text("Imported list")), ("source_id", link_cell(f.source)), ("publication", text("draft")),
    ]).await.unwrap();
    crate::common::provision_accounting(&f.db, &f.profile).await;
    post_table_definition(
        &f.db,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            rate_source_id: "ecb".into(),
            foreign_currencies: vec!["CZK".into()],
            profile_name: f.profile.clone(),
            table_name: "invoices".into(),
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                rounding: MoneyRounding::None.into(),
                currency: "CZK".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["name".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let exported = export_profile_blueprint(
        &f.db,
        ExportProfileBlueprintRequest {
            profile_name: f.profile.clone(),
            table_names: vec![],
        },
    )
    .await
    .unwrap()
    .blueprint_json;
    let target = unique_profile_name();
    let plan = plan_profile_blueprint_import(
        &f.db,
        PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target.clone(),
            blueprint_json: exported.clone(),
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    import_profile_blueprint(
        &f.db,
        ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target.clone(),
            blueprint_json: exported,
            expected_plan_sha256: plan.plan_sha256,
        },
        f.actor,
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) SELECT 'pricing_writer', $1, action FROM unnest(ARRAY['read', 'insert', 'update']) action")
        .bind(format!("data:{target}/*")).execute(&f.db).await.unwrap();
    server::auth::rbac::reload(&f.db).await.unwrap();
    let (list, source): (i64, i64) = sqlx::query_as(
        "SELECT id, source_id FROM price_lists WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND name = 'Imported list'",
    ).bind(&target).fetch_one(&f.db).await.unwrap();
    let imported = f.service.get_table_data(f.auth(GetTableDataRequest {
        profile_name: target.clone(), table_name: "price_lists".into(), id: list,
    })).await.unwrap().into_inner();
    let baseline = imported.resolved_links["source_id"].accepted.as_ref().unwrap();
    assert_eq!(baseline.data["id"], source.to_string());
    assert!(!baseline.data["name"].is_empty());
    let (binding_id, revision): (i64, i64) = sqlx::query_as(
        "SELECT id, row_revision FROM price_links WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND deleted = FALSE",
    ).bind(&target).fetch_one(&f.db).await.unwrap();
    f.service
        .put_table_data(f.auth(PutTableDataRequest {
            profile_name: target.clone(),
            table_name: "price_links".into(),
            id: binding_id,
            expected_revision: revision,
            data: common::cell_input::value_writes([("name".into(), text("Imported binding"))]),
        }))
        .await
        .unwrap();
    for (table, expected) in [("sales", 1), ("invoices", 0)] {
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM table_definition_columns c JOIN table_definitions d ON d.id = c.table_definition_id JOIN schemas s ON s.id = d.schema_id WHERE s.name = $1 AND d.table_name = $2 AND c.generated_role = 'conversion' AND c.generated_from_physical_column IS NOT NULL")
            .bind(&target).bind(table).fetch_one(&f.db).await.unwrap();
        assert_eq!(count, expected, "{table}");
    }
}

#[tokio::test]
#[serial(db)]
async fn imported_bindings_also_provision_the_companion_after_commit() {
    let f = Fixture::new(true, false, "EUR").await;
    let import_id = f
        .service
        .begin_table_data_import(f.auth(BeginTableDataImportRequest {
            profile_name: f.profile.clone(),
        }))
        .await
        .unwrap()
        .into_inner()
        .import_id;
    let contract = crate::common::import_contract(&f.db, &f.profile, "price_links").await;
    f.service
        .stage_table_data_import(f.auth(StageTableDataImportRequest {
            import_id: import_id.clone(),
            table_name: "price_links".into(),
            table_id: contract.table_id.get(),
            expected_import_revision: contract.revision.get(),
            rows: vec![TableDataImportRow {
                data: f.row("price_links", f.binding_data().await).data,
                link_matches: vec![],
                reference_match: ImportReferenceMatch::Key.into(),
            }],
        }))
        .await
        .unwrap();
    assert_eq!(f.companions().await, 0);
    f.service
        .commit_table_data_import(f.auth(CommitTableDataImportRequest { import_id }))
        .await
        .unwrap();
    assert_eq!(f.companions().await, 1);
}
