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
    PostConvertedTableDataRequest, PostTableDataRequest, PutConvertedTableDataRequest,
    PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::table_definition::{post_table_definition, put_table_definition};
use server::tables_data::grpc::TablesDataService;
use sqlx::Row;
use tonic::{Code, Request};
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
async fn an_amount_already_in_the_target_is_copied_with_no_proof() {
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
    assert_eq!(fixture.stored("quotes", id).await, (Some("950".into()), None));
    assert_eq!(fixture.conversion_count().await, 0);
}

#[tokio::test]
#[serial]
async fn a_save_with_no_rate_leaves_nothing_behind() {
    let fixture = Fixture::new().await;
    fixture
        .create("quotes", vec![quote_date(), converted_price("USD", "EUR")])
        .await
        .unwrap();

    let refused = fixture.post("quotes", quote_row("110.00"), None).await.unwrap_err();
    assert_ne!(refused.code(), Code::PermissionDenied, "{refused:?}");
    println!("no rate: {refused:?}");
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
    assert_eq!(
        fixture.post("quotes", row, Some(manual_rate("1.10"))).await.unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[tokio::test]
#[serial]
async fn a_table_can_only_declare_a_conversion_it_can_carry() {
    let fixture = Fixture::new().await;
    let refused = |result: Result<(), tonic::Status>| {
        assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);
    };
    // No such date column.
    refused(fixture.create("a", vec![converted_price("USD", "EUR")]).await);
    // The date is optional, so a row could have no rate date.
    refused(
        fixture
            .create("b", vec![column("Quote date", "date"), converted_price("USD", "EUR")])
            .await,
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
    );
    // Only the accounting currency, for now.
    refused(
        fixture
            .create("d", vec![quote_date(), converted_price("USD", "CZK")])
            .await,
    );
    // Only money converts.
    refused(
        fixture
            .create(
                "e",
                vec![
                    quote_date(),
                    ColumnDefinition { currency: String::new(), ..converted_price("", "EUR") }
                        .with_type("text"),
                ],
            )
            .await,
    );
}

trait WithType {
    fn with_type(self, field_type: &str) -> Self;
}

impl WithType for ColumnDefinition {
    fn with_type(mut self, field_type: &str) -> Self {
        self.field_type = field_type.into();
        self
    }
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
    for name in ["Quote date", "Price", "Price in EUR", "Price in EUR conversion"] {
        let result = put_table_definition(
            &fixture.pool,
            PutTableDefinitionRequest {
                profile_name: fixture.profile.clone(),
                table_name: "quotes".into(),
                remove_column_ids: vec![ids[name]],
                ..Default::default()
            },
        )
        .await;
        assert!(result.is_err(), "removing '{name}' must be refused");
    }
}
