// tests/tables_data/conversion_test.rs
//! A converted money column: its value and proof follow the row, in one save.

use std::collections::HashMap;

use common::proto::komp_ac::common::{
    CellValue, CurrencyConversionOptions, CurrencyFill, cell_value::Kind,
};
use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, ConversionDefinition, PostTableDefinitionRequest, PutTableDefinitionRequest,
    RowCurrencyDefinition,
};
use common::proto::komp_ac::tables_data::tables_data_server::TablesData;
use common::proto::komp_ac::tables_data::{
    BeginTableDataImportRequest, CommitTableDataImportRequest, GetTableDataRequest,
    ImportReferenceMatch, StageTableDataImportRequest, TableDataImportRow,
    PostConvertedTableDataRequest, PostTableDataRequest, PutConvertedTableDataRequest,
    PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::table_definition::{post_table_definition, put_table_definition};
use server::tables_data::grpc::TablesDataService;
use jiff_sqlx::ToSqlx;
use sqlx::Row;
use tonic::{Code, Request};
use uuid::Uuid;

use crate::common::{
    configure_rate_sources_fixture, enable_profile_modules, load_display_to_physical_map,
    superadmin_request, money_cell, setup_isolated_db,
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

fn manual_rate(foreign_units: &str) -> CurrencyConversionOptions {
    server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
        date_rule: ExchangeRateDateRule::SpecificPublicationDate as i32,
        source: ExchangeRateSource::Manual as i32,
        specific_rate_date: Some("2026-11-02".into()),
        manual_foreign_units: Some(foreign_units.into()),
        reason: "Rate stated on the quote".into(),
        rate_source_id: None,
    })
    .unwrap()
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
    metadata.insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    metadata.insert(
        "operation-created-at",
        jiff::Timestamp::now().to_string().parse().unwrap(),
    );
    request
}

fn text(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.into())),
    }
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
        sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('quote_writer', 'data', FALSE)")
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
             SELECT 'quote_writer', $1, action FROM unnest(ARRAY['read', 'insert', 'update', 'import']) action",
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
        Self { pool, profile, actor, service }
    }

    async fn create(&self, table: &str, columns: Vec<ColumnDefinition>) -> Result<(), tonic::Status> {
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
            data: data.into_iter().map(|(name, cell)| (name.to_string(), cell)).collect(),
        }
    }

    async fn post(
        &self,
        table: &str,
        data: Vec<(&str, CellValue)>,
        options: Option<CurrencyConversionOptions>,
    ) -> Result<(i64, i64), tonic::Status> {
        let row = self.row(table, data);
        let response = match options {
            Some(options) => {
                self.service
                    .post_converted_table_data(new_operation(
                        self.actor,
                        PostConvertedTableDataRequest {
                            row: Some(row),
                            conversion_options: Some(options),
                        },
                    ))
                    .await
            }
            None => self.service.post_table_data(new_operation(self.actor, row)).await,
        }?
        .into_inner();
        Ok((response.inserted_id, response.row_revision))
    }

    async fn put(
        &self,
        table: &str,
        id: i64,
        revision: i64,
        data: Vec<(&str, CellValue)>,
        options: Option<CurrencyConversionOptions>,
    ) -> Result<i64, tonic::Status> {
        let update = PutTableDataRequest {
            profile_name: self.profile.clone(),
            table_name: table.into(),
            id,
            expected_revision: revision,
            data: data.into_iter().map(|(name, cell)| (name.to_string(), cell)).collect::<HashMap<_, _>>(),
        };
        let response = match options {
            Some(options) => {
                self.service
                    .put_converted_table_data(authorized(
                        self.actor,
                        PutConvertedTableDataRequest {
                            update: Some(update),
                            conversion_options: Some(options),
                            confirmed: false,
                            expected_affected_profiles: Vec::new(),
                        },
                    ))
                    .await
            }
            None => self.service.put_table_data(authorized(self.actor, update)).await,
        }?
        .into_inner();
        Ok(response.row_revision)
    }

    /// The converted amount and the proof link stored on a row.
    async fn stored(&self, table: &str, id: i64) -> (Option<String>, Option<i64>) {
        self.stored_as(table, id, "Price in EUR").await
    }

    async fn stored_as(&self, table: &str, id: i64, converted: &str) -> (Option<String>, Option<i64>) {
        let names = load_display_to_physical_map(&self.pool, &self.profile, table).await;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"SELECT trim_scale("{}")::TEXT AS converted, "{}" AS link FROM "{}"."{}" WHERE id = $1"#,
            names[converted], names[&format!("{converted} conversion")], self.profile, table,
        )))
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .unwrap();
        (row.get("converted"), row.get("link"))
    }

    async fn conversion_count(&self) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM conversions conversion
             JOIN schemas owner ON owner.id = conversion.schema_id WHERE owner.name = $1",
        )
        .bind(&self.profile)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }
}

fn message_key(status: &tonic::Status) -> &str {
    status
        .metadata()
        .get("komp-ac-message-key")
        .and_then(|key| key.to_str().ok())
        .unwrap_or_default()
}

fn quote_row(price: &str) -> Vec<(&'static str, CellValue)> {
    vec![
        ("Quote date", temporal_cell("2026-11-02")),
        ("Price", money_cell(price, "USD")),
    ]
}

#[tokio::test]
#[serial]
async fn a_saved_row_carries_its_converted_amount_and_the_proof_of_it() {
    let fixture = Fixture::new().await;
    fixture
        .create(
            "quotes",
            vec![quote_date(), column("Note", "text"), converted_price("USD", "EUR")],
        )
        .await
        .unwrap();

    let details = server::table_definition::get_profile_details(
        &fixture.pool,
        authorized(
            fixture.actor,
            common::proto::komp_ac::table_definition::GetProfileDetailsRequest {
                profile_name: fixture.profile.clone(),
            },
        ),
    )
    .await
    .unwrap()
    .into_inner();
    let table = details.tables.iter().find(|table| table.name == "quotes").unwrap();
    let conversion = table.columns.iter().find_map(|column| column.conversion.as_ref()).unwrap();
    assert_eq!(conversion.target_currency, "EUR");
    assert_eq!(conversion.date_column, quote_date().name);

    let (id, revision) = fixture
        .post("quotes", quote_row("110.00"), Some(manual_rate("1.10")))
        .await
        .unwrap();
    let (converted, link) = fixture.stored("quotes", id).await;
    assert_eq!(converted.as_deref(), Some("100"));
    let first_link = link.expect("the row links to its proof");

    // The link is a real row of the proof, which points back at this row.
    let proof = sqlx::query(
        "SELECT trim_scale(conversion.original_amount)::TEXT AS original, conversion.original_currency,
                trim_scale(conversion.converted_amount)::TEXT AS converted, evidence.usage ->> 'record_id' AS record_id,
                evidence.requested_selection -> 'purpose' ->> 'kind' AS purpose,
                trim_scale(evidence.source_units)::TEXT AS rate
         FROM conversions conversion
         JOIN rate_evidence evidence ON evidence.id = conversion.metadata_id
         WHERE conversion.id = $1",
    )
    .bind(first_link)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(proof.get::<String, _>("original"), "110");
    assert_eq!(proof.get::<String, _>("original_currency"), "USD");
    assert_eq!(proof.get::<String, _>("converted"), "100");
    assert_eq!(proof.get::<String, _>("record_id"), id.to_string());
    assert_eq!(proof.get::<String, _>("purpose"), "row_value");
    assert_eq!(proof.get::<String, _>("rate"), "1.1");

    // Reading the row shows the amount padded and resolves the proof link.
    let read = fixture
        .service
        .get_table_data(authorized(
            fixture.actor,
            GetTableDataRequest {
                profile_name: fixture.profile.clone(),
                table_name: "quotes".into(),
                id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(read.data["Price in EUR"], "100.00");
    assert_eq!(read.data["Price in EUR conversion"], first_link.to_string());
    assert_eq!(read.resolved_links["Price in EUR conversion"].id, first_link);

    // The saved revision is the one holding the value: a stale one is refused.
    assert_eq!(
        fixture
            .put("quotes", id, revision - 1, vec![("Note", text("x"))], None)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );

    // Saving something else leaves the conversion alone.
    let revision = fixture
        .put("quotes", id, revision, vec![("Note", text("checked"))], None)
        .await
        .unwrap();
    assert_eq!(fixture.conversion_count().await, 1);
    assert_eq!(fixture.stored("quotes", id).await.1, Some(first_link));

    // A new amount converts again at the rate the row was given; the old proof stays.
    let revision = fixture
        .put("quotes", id, revision, vec![("Price", money_cell("220.00", "USD"))], None)
        .await
        .unwrap();
    let (converted, link) = fixture.stored("quotes", id).await;
    assert_eq!(converted.as_deref(), Some("200"));
    assert_ne!(link, Some(first_link));
    assert_eq!(fixture.conversion_count().await, 2);

    // A new rate alone converts again.
    let revision = fixture
        .put("quotes", id, revision, Vec::new(), Some(manual_rate("2")))
        .await
        .unwrap();
    assert_eq!(fixture.stored("quotes", id).await.0.as_deref(), Some("110"));
    assert_eq!(fixture.conversion_count().await, 3);

    // Without an amount there is nothing to convert, and nothing to prove.
    fixture
        .put(
            "quotes",
            id,
            revision,
            vec![("Price", CellValue { kind: Some(Kind::Empty(Default::default())) })],
            None,
        )
        .await
        .unwrap();
    assert_eq!(fixture.stored("quotes", id).await, (None, None));
}

#[tokio::test]
#[serial]
async fn accounting_currency_converts_to_a_foreign_target_with_proof() {
    let fixture = Fixture::new().await;
    fixture
        .create("offers", vec![quote_date(), converted_price("EUR", "CZK")])
        .await
        .unwrap();
    publish_ecb_rate(&fixture.pool, "2026-10-30", "CZK", "25").await;
    let row = || {
        vec![
            ("Quote date", temporal_cell("2026-11-02")),
            ("Price", money_cell("100.00", "EUR")),
        ]
    };

    let (official, _) = fixture.post("offers", row(), None).await.unwrap();
    let (converted, link) = fixture.stored_as("offers", official, "Price in CZK").await;
    assert_eq!(converted.as_deref(), Some("2500"));
    let proof = sqlx::query(
        "SELECT conversion.original_currency, conversion.converted_currency,
                trim_scale(evidence.target_units)::TEXT AS target_units,
                trim_scale(evidence.source_units)::TEXT AS source_units
         FROM conversions conversion
         JOIN rate_evidence evidence ON evidence.id = conversion.metadata_id
         WHERE conversion.id = $1",
    )
    .bind(link.expect("the row links to its proof"))
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(proof.get::<String, _>("original_currency"), "EUR");
    assert_eq!(proof.get::<String, _>("converted_currency"), "CZK");
    assert_eq!(proof.get::<String, _>("target_units"), "25");
    assert_eq!(proof.get::<String, _>("source_units"), "1");

    // A manual rate is still foreign units per one accounting unit.
    let (manual, _) = fixture
        .post("offers", row(), Some(manual_rate("24")))
        .await
        .unwrap();
    assert_eq!(
        fixture.stored_as("offers", manual, "Price in CZK").await.0.as_deref(),
        Some("2400")
    );
}

#[tokio::test]
#[serial]
async fn a_per_row_amount_needs_the_accounting_currency_on_one_side() {
    let fixture = Fixture::new().await;
    let mut price = converted_price("", "CZK");
    price.row_currency = Some(RowCurrencyDefinition {
        fill: CurrencyFill::Manual as i32,
        ..Default::default()
    });
    fixture.create("offers", vec![quote_date(), price]).await.unwrap();
    let row = |currency: &str| {
        vec![
            ("Quote date", temporal_cell("2026-11-02")),
            ("currency", text(currency)),
            ("Price", money_cell("100.00", currency)),
        ]
    };

    let refused = fixture
        .post("offers", row("USD"), Some(manual_rate("24")))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);

    let (id, _) = fixture
        .post("offers", row("EUR"), Some(manual_rate("24")))
        .await
        .unwrap();
    assert_eq!(
        fixture.stored_as("offers", id, "Price in CZK").await.0.as_deref(),
        Some("2400")
    );
}

#[tokio::test]
#[serial]
async fn an_amount_already_in_the_target_stays_empty_with_no_proof() {
    let fixture = Fixture::new().await;
    let mut price = converted_price("", "EUR");
    price.row_currency = Some(RowCurrencyDefinition {
        fill: CurrencyFill::Manual as i32,
        ..Default::default()
    });
    fixture.create("quotes", vec![quote_date(), price]).await.unwrap();

    let (id, _) = fixture
        .post(
            "quotes",
            vec![
                ("Quote date", temporal_cell("2026-11-02")),
                ("Price", money_cell("950.00", "EUR")),
                ("currency", text("EUR")),
            ],
            None,
        )
        .await
        .unwrap();
    assert_eq!(fixture.stored("quotes", id).await, (None, None));
    assert_eq!(fixture.conversion_count().await, 0);
}

#[tokio::test]
#[serial]
async fn a_save_with_no_rate_stores_the_row_without_value_or_proof() {
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![quote_date(), converted_price("USD", "EUR")])
        .await
        .unwrap();

    let (id, _) = fixture.post("quotes", quote_row("110.00"), None).await.unwrap();
    assert_eq!(fixture.stored("quotes", id).await, (None, None));
    assert_eq!(fixture.conversion_count().await, 0);
}

#[tokio::test]
#[serial]
async fn an_edit_without_a_rate_clears_a_stale_value_and_link() {
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![quote_date(), converted_price("USD", "EUR")])
        .await
        .unwrap();
    publish_ecb_rate(&fixture.pool, "2026-10-30", "USD", "1.10").await;
    let (id, revision) = fixture.post("quotes", quote_row("110.00"), None).await.unwrap();
    assert!(fixture.stored("quotes", id).await.1.is_some());
    fixture.put("quotes", id, revision,
        vec![("Quote date", temporal_cell("2027-11-02"))], None).await.unwrap();
    assert_eq!(fixture.stored("quotes", id).await, (None, None));
    assert_eq!(fixture.conversion_count().await, 1);
}

#[tokio::test]
#[serial]
async fn an_explicit_missing_rate_errors_and_keeps_nothing() {
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![quote_date(), converted_price("USD", "EUR")])
        .await
        .unwrap();
    let options = server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
        date_rule: ExchangeRateDateRule::PreviousPublication as i32,
        source: ExchangeRateSource::Official as i32,
        ..Default::default()
    }).unwrap();
    let refused = fixture.post("quotes", quote_row("110.00"), Some(options)).await.unwrap_err();
    assert_ne!(
        refused.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .and_then(|reason| reason.to_str().ok()),
        Some(common::grpc_error::RATE_SELECTION_REQUIRED_REASON),
    );
    let rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT count(*) FROM "{}"."quotes""#,
        fixture.profile
    )))
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(rows, 0);
    assert_eq!(fixture.conversion_count().await, 0);
}

#[tokio::test]
#[serial]
async fn nobody_writes_the_generated_columns() {
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![quote_date(), converted_price("USD", "EUR")])
        .await
        .unwrap();
    let mut row = quote_row("110.00");
    row.push(("Price in EUR", money_cell("1.00", "EUR")));
    let refused = fixture.post("quotes", row, Some(manual_rate("1.10"))).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-conversion-generated", "{refused:?}");
}

#[tokio::test]
#[serial]
async fn a_table_can_only_declare_a_conversion_it_can_carry() {
    let fixture = Fixture::new().await;
    let refused = |result: Result<(), tonic::Status>, key: &str| {
        let status = result.unwrap_err();
        assert_eq!(message_key(&status), key, "{status:?}");
    };
    // No such date column.
    refused(
        fixture.create("a", vec![converted_price("USD", "EUR")]).await,
        "server-conversion-date",
    );
    // The date is optional, so a row could have no rate date.
    refused(
        fixture
            .create("b", vec![column("Quote date", "date"), converted_price("USD", "EUR")])
            .await,
        "server-conversion-date",
    );
    // Not a date.
    refused(
        fixture
            .create(
                "c",
                vec![
                    ColumnDefinition { required: true, ..column("Quote date", "text") },
                    converted_price("USD", "EUR"),
                ],
            )
            .await,
        "server-conversion-date",
    );
    // One side must be the accounting currency.
    refused(
        fixture
            .create("d", vec![quote_date(), converted_price("USD", "CZK")])
            .await,
        "server-conversion-target",
    );
    // Only money converts.
    refused(
        fixture
            .create(
                "e",
                vec![
                    quote_date(),
                    ColumnDefinition { field_type: "text".into(), ..converted_price("", "EUR") },
                ],
            )
            .await,
        "server-conversion-not-money",
    );
}

#[tokio::test]
#[serial]
async fn the_columns_of_a_conversion_cannot_be_removed_from_under_it() {
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![quote_date(), converted_price("USD", "EUR")])
        .await
        .unwrap();
    let ids: HashMap<String, i64> = sqlx::query_as::<_, (String, i64)>(
        "SELECT tdc.display_name, tdc.id FROM table_definition_columns tdc
         JOIN table_definitions td ON td.id = tdc.table_definition_id
         JOIN schemas s ON s.id = td.schema_id
         WHERE s.name = $1 AND td.table_name = 'quotes'",
    )
    .bind(&fixture.profile)
    .fetch_all(&fixture.pool)
    .await
    .unwrap()
    .into_iter()
    .collect();
    let remove = |columns: Vec<i64>, version: i64| {
        put_table_definition(
            &fixture.pool,
            PutTableDefinitionRequest {
                profile_name: fixture.profile.clone(),
                table_name: "quotes".into(),
                new_table_name: "quotes".into(),
                expected_row_version: version,
                remove_column_ids: columns,
                ..Default::default()
            },
        )
    };
    // The date is what the rate is looked up by.
    let refused = remove(vec![ids["Quote date"]], 1).await.unwrap_err();
    assert_eq!(message_key(&refused), "server-conversion-removal", "{refused:?}");
    // The generated columns only go together with their amount.
    for name in ["Price", "Price in EUR", "Price in EUR conversion"] {
        let refused = remove(vec![ids[name]], 1).await.unwrap_err();
        assert_eq!(message_key(&refused), "server-template-bd9e8dec00e8", "{name}: {refused:?}");
    }
    // All of it together is fine, and frees the date.
    remove(vec![ids["Price"], ids["Price in EUR"], ids["Price in EUR conversion"]], 1)
        .await
        .unwrap();
    remove(vec![ids["Quote date"]], 2).await.unwrap();
}

#[tokio::test]
#[serial]
async fn a_conversion_needs_the_exchange_rates_module_and_keeps_it_on() {
    use common::proto::komp_ac::table_definition::{
        GetModuleConfigurationRequest, ModuleScope, SetModuleConfigurationRequest, module_scope,
        table_definition_server::TableDefinition,
    };
    use server::table_definition::grpc::TableDefinitionService;

    let fixture = Fixture::new().await;
    let profile = crate::common::unique_profile_name();
    enable_profile_modules(&fixture.pool, &profile, &[]).await;
    let definition = PostTableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: "quotes".into(),
        columns: vec![quote_date(), converted_price("USD", "EUR")],
        ..Default::default()
    };
    let refused = post_table_definition(&fixture.pool, definition.clone()).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused:?}");
    assert!(refused.message().contains("exchange_rates"), "{refused:?}");

    enable_profile_modules(&fixture.pool, &profile, &["exchange_rates"]).await;
    post_table_definition(&fixture.pool, definition).await.unwrap();

    let service = TableDefinitionService::new(fixture.pool.clone());
    let scope = Some(ModuleScope {
        target: Some(module_scope::Target::ProfileName(profile)),
    });
    let enabled = service
        .get_module_configuration(superadmin_request(GetModuleConfigurationRequest {
            scope: scope.clone(),
        }))
        .await
        .unwrap()
        .into_inner()
        .selected_modules;
    let refused = service
        .set_module_configuration(superadmin_request(SetModuleConfigurationRequest {
            data_access_updates: Vec::new(),
            accounting_currency: String::new(),
            scope,
            enabled_modules: enabled.into_iter().filter(|module| module != "exchange_rates").collect(),
        }))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused:?}");
}

/// One verified ECB publication, so a save with no rate choice has something to find.
async fn publish_ecb_rate(pool: &DatabaseContext, date: &str, currency: &str, units_per_eur: &str) {
    let payload_hash = "a".repeat(64);
    let date = date.parse::<jiff::civil::Date>().unwrap().to_sqlx();
    let batch: i64 = sqlx::query_scalar(
        "INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
         VALUES ('ecb', $1, $1, 'test') RETURNING id",
    )
    .bind(date)
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO official_rates (
             source_id, rate_date, accounting_currency, accounting_units,
             foreign_currency, foreign_units, source_record_key,
             source_payload_hash, observation_hash, import_batch_id
         )
         VALUES ('ecb', $1, 'EUR', 1, $2, $3::NUMERIC, $1::TEXT || ':' || $2, $4, $5, $6)",
    )
    .bind(date)
    .bind(currency)
    .bind(units_per_eur)
    .bind(&payload_hash)
    .bind(format!("{batch:064x}"))
    .bind(batch)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE rate_imports
         SET status = 'succeeded', completed_at = CURRENT_TIMESTAMP,
             verified_through_date = requested_through, source_payload_hash = $2,
             observation_count = 1, inserted_observation_count = 1
         WHERE id = $1",
    )
    .bind(batch)
    .bind(payload_hash)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
#[serial]
async fn an_imported_row_converts_like_a_saved_one() {
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![quote_date(), converted_price("USD", "EUR")])
        .await
        .unwrap();
    publish_ecb_rate(&fixture.pool, "2026-10-30", "USD", "1.10").await;
    let row = |extra: Option<(&str, CellValue)>| {
        let mut data = HashMap::from([
            ("Quote date".to_string(), temporal_cell("2026-11-02")),
            ("Price".to_string(), money_cell("110.00", "USD")),
        ]);
        if let Some((name, cell)) = extra {
            data.insert(name.to_string(), cell);
        }
        TableDataImportRow {
            data,
            link_display_columns: Vec::new(),
            reference_match: ImportReferenceMatch::Key as i32,
        }
    };
    let import = |rows: Vec<TableDataImportRow>| async {
        let revision: i64 = sqlx::query_scalar(
            "SELECT definition.import_revision FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = 'quotes'",
        )
        .bind(&fixture.profile)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        let import_id = fixture
            .service
            .begin_table_data_import(authorized(
                fixture.actor,
                BeginTableDataImportRequest { profile_name: fixture.profile.clone() },
            ))
            .await?
            .into_inner()
            .import_id;
        fixture
            .service
            .stage_table_data_import(authorized(
                fixture.actor,
                StageTableDataImportRequest {
                    import_id: import_id.clone(),
                    table_name: "quotes".into(),
                    rows,
                    expected_table_revision: revision,
                },
            ))
            .await?;
        fixture
            .service
            .commit_table_data_import(authorized(
                fixture.actor,
                CommitTableDataImportRequest { import_id },
            ))
            .await
    };

    // A file cannot bring its own converted value.
    let refused = import(vec![row(Some(("Price in EUR", money_cell("1.00", "EUR"))))])
        .await
        .unwrap_err();
    assert_eq!(message_key(&refused), "server-conversion-generated", "{refused:?}");
    assert_eq!(fixture.conversion_count().await, 0);

    assert_eq!(import(vec![row(None)]).await.unwrap().into_inner().inserted_rows, 1);
    let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM "{}"."quotes""#,
        fixture.profile
    )))
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    let (converted, link) = fixture.stored("quotes", id).await;
    assert_eq!(converted.as_deref(), Some("100"));
    assert!(link.is_some());
    assert_eq!(fixture.conversion_count().await, 1);
}

#[tokio::test]
#[serial]
async fn healthcheck_lists_waiting_rows_until_a_resave_converts_them() {
    use common::proto::komp_ac::exchange_rates::{
        exchange_rate_service_server::ExchangeRateService, WaitingConversionsRequest,
    };
    use server::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;

    let fixture = Fixture::new().await;
    fixture.create("quotes", vec![quote_date(), converted_price("USD", "EUR")]).await.unwrap();
    let (waiting_id, revision) = fixture.post("quotes", quote_row("110.00"), None).await.unwrap();
    assert_eq!(fixture.stored("quotes", waiting_id).await, (None, None));
    let (filled_id, _) = fixture.post("quotes", quote_row("220.00"), Some(manual_rate("1.10"))).await.unwrap();
    let service = ExchangeRateServiceImpl { db_pool: fixture.pool.pool().clone() };
    let request = || authorized(fixture.actor, WaitingConversionsRequest { profile_name: fixture.profile.clone() });
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, 'read')")
        .bind(format!("exchange-rates:{}", fixture.profile)).execute(&fixture.pool).await.unwrap();
    server::auth::rbac::reload(&fixture.pool).await.unwrap();

    let listed = service.list_waiting_conversions(request()).await.unwrap().into_inner();
    assert!(!listed.has_more);
    assert_eq!(listed.rows.len(), 1);
    let row = &listed.rows[0];
    assert_eq!(row.table_name, "quotes");
    assert_eq!(row.record_id, waiting_id);
    assert_ne!(row.record_id, filled_id);
    assert_eq!(row.amount_column_name, "Price");
    assert_eq!(row.amount.as_ref().unwrap().amount, "110.00");
    assert_eq!(row.amount.as_ref().unwrap().currency, "USD");
    assert_eq!(row.target_currency, "EUR");
    assert_eq!(row.date, "2026-11-02");

    sqlx::query("DELETE FROM role_permissions WHERE role = 'quote_writer' AND action = 'update'")
        .execute(&fixture.pool).await.unwrap();
    server::auth::rbac::reload(&fixture.pool).await.unwrap();
    assert!(service.list_waiting_conversions(request()).await.unwrap().into_inner().rows.is_empty());
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('quote_writer', $1, 'update')")
        .bind(format!("data:{}/*", fixture.profile)).execute(&fixture.pool).await.unwrap();
    server::auth::rbac::reload(&fixture.pool).await.unwrap();
    publish_ecb_rate(&fixture.pool, "2026-10-30", "USD", "1.10").await;
    fixture.put("quotes", waiting_id, revision, quote_row("110.00"), None).await.unwrap();
    let stored = fixture.stored("quotes", waiting_id).await;
    assert_eq!(stored.0.as_deref(), Some("100"));
    let proof_id = stored.1.unwrap();
    let proof = sqlx::query(
        "SELECT conversion.selected_by_user_id, evidence.usage ->> 'row_revision' AS revision
         FROM conversions conversion JOIN rate_evidence evidence ON evidence.id = conversion.metadata_id
         WHERE conversion.id = $1",
    ).bind(proof_id).fetch_one(&fixture.pool).await.unwrap();
    assert_eq!(proof.get::<Uuid, _>("selected_by_user_id"), fixture.actor);
    let read = fixture.service.get_table_data(authorized(fixture.actor, GetTableDataRequest {
        profile_name: fixture.profile.clone(), table_name: "quotes".into(), id: waiting_id,
    })).await.unwrap().into_inner();
    assert_eq!(read.data["row_revision"], (revision + 1).to_string());
    assert_eq!(proof.get::<String, _>("revision"), read.data["row_revision"]);
    assert_eq!(read.resolved_links["Price in EUR conversion"].id, proof_id);
    assert!(service.list_waiting_conversions(request()).await.unwrap().into_inner().rows.is_empty());
}

#[tokio::test]
#[serial]
async fn accountant_reads_conversion_selector_display_without_listing_users() {
    let fixture = Fixture::new().await;
    fixture.create("quotes", vec![quote_date(), converted_price("USD", "EUR")]).await.unwrap();
    let (id, _) = fixture.post("quotes", quote_row("110.00"), Some(manual_rate("1.10"))).await.unwrap();
    let proof_id = fixture.stored("quotes", id).await.1.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')")
        .bind(format!("data:{}/*", fixture.profile)).execute(&fixture.pool).await.unwrap();
    server::auth::rbac::reload(&fixture.pool).await.unwrap();
    let read = || {
        let mut request = authorized(fixture.actor, GetTableDataRequest {
            profile_name: fixture.profile.clone(), table_name: "conversions".into(), id: proof_id,
        });
        request.extensions_mut().insert(server::auth::middleware::AuthenticatedUser {
            id: fixture.actor, role: "accountant".into(),
        });
        request
    };
    let response = fixture.service.get_table_data(read()).await.unwrap().into_inner();
    assert_eq!(response.data["selected_by_user_id"], fixture.actor.to_string());
    let selector = response.row_display_columns.iter().position(|column| column == "selected_by_user_id").unwrap();
    assert_eq!(response.row_display_values[selector], "quote_writer");
    sqlx::query("UPDATE users SET username = 'renamed_selector' WHERE id = $1")
        .bind(fixture.actor).execute(&fixture.pool).await.unwrap();
    let response = fixture.service.get_table_data(read()).await.unwrap().into_inner();
    assert_eq!(response.row_display_values[selector], "renamed_selector");
}
