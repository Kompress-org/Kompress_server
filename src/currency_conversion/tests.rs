use common::field_type::FieldType;
use super::*;
use jiff::civil::date;
use sqlx::Row;

struct CorporateConversion {
    currency: &'static iso::Currency,
}

impl CurrencyConversion for CorporateConversion {
    async fn record(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        request: &ConversionRequest,
        context: &ConversionContext,
        result: &ConversionResult,
    ) -> Result<ConversionRecord, Status> {
        let table_definition_id = sqlx::query_scalar::<_, i64>(
            "SELECT id FROM table_definitions WHERE table_name = 'treasury_conversions'",
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(db)?;
        let record_id = sqlx::query_scalar::<_, i64>(
            r#"INSERT INTO company.treasury_conversions (
                original_amount, converted_amount, selected_by_user_id, provider_evidence, usage
            )
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id"#,
        )
        .bind(*request.original.amount())
        .bind(*result.converted.amount())
        .bind(context.actor.to_string())
        .bind(result.details.evidence.to_string())
        .bind(serde_json::to_string(&context.target).unwrap())
        .fetch_one(&mut **tx)
        .await
        .map_err(db)?;
        crate::search::enqueue_search_index_job(
            tx,
            "company",
            "treasury_conversions",
            record_id,
            crate::search::SearchIndexOperation::Upsert,
        )
        .await
        .map_err(db)?;
        Ok(ConversionRecord {
            table_definition_id,
            record_id,
        })
    }
    async fn quote_row(
        &self,
        connection: &mut PgConnection,
        request: &ConversionRequest,
    ) -> Result<Option<ConversionQuote>, Status> {
        self.quote(connection, request).await.map(Some)
    }

    async fn recorded_options(
        &self,
        _connection: &mut PgConnection,
        _profile_name: &str,
        _evidence_id: i64,
    ) -> Result<Option<CurrencyConversionOptions>, Status> {
        Ok(None)
    }
    async fn quote(
        &self,
        _connection: &mut PgConnection,
        request: &ConversionRequest,
    ) -> Result<ConversionQuote, Status> {
        let multiplier = match &request.options {
            Some(options) => {
                let value: serde_json::Value = serde_json::from_str(&options.options_json)
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                value["treasury_multiplier"]
                    .as_str()
                    .ok_or_else(|| Status::invalid_argument("treasury_multiplier is required"))?
                    .parse::<Decimal>()
                    .map_err(|error| Status::invalid_argument(error.to_string()))?
            }
            None => match &request.purpose {
                ConversionPurpose::ClosingValuation {
                    policy: ClosingRatePolicy::Saved,
                    ..
                } => Decimal::from(4),
                _ => Decimal::from(3),
            },
        };
        Ok(ConversionQuote {
            converted: IsoMoney::from_decimal(
                *request.original.amount() * multiplier,
                self.currency,
            ),
            details: ConversionDetails {
                source_id: "treasury".into(),
                method: "corporate monthly rate".into(),
                context: "monthly treasury policy".into(),
                rate_date: Some(request.basis_date),
                target_units: Some(multiplier),
                source_units: Some(Decimal::ONE),
                reason: "approved treasury schedule".into(),
                evidence: serde_json::json!({"schedule": "corporate-2026-09", "approved": true, "purpose": request.purpose, "options": request.options}),
            },
        })
    }

    async fn validate_currency(
        &self,
        _connection: &mut PgConnection,
        _profile_name: &str,
        _currency: &'static iso::Currency,
        _require_coverage: bool,
    ) -> Result<(), Status> {
        Ok(())
    }
    async fn validate_source(&self, _source_id: &str) -> Result<(), Status> {
        Ok(())
    }
}

fn request() -> ConversionRequest {
    ConversionRequest {
        profile_name: "company".into(),
        original: IsoMoney::from_decimal(Decimal::from(10), iso::USD),
        target_currency: iso::EUR,
        basis_date: date(2026, 9, 7),
        rounding: MoneyRounding::HalfUp,
        purpose: ConversionPurpose::Posting,
        options: None,
    }
}

async fn setup(pool: &sqlx::PgPool) -> Uuid {
    crate::db::MIGRATOR.run(pool).await.unwrap();
    sqlx::raw_sql(
        r#"
        DELETE FROM profile_modules;
        INSERT INTO schemas (id, name) VALUES (2, 'company'), (3, 'other');
        CREATE SCHEMA company;
        CREATE SCHEMA other;
        INSERT INTO table_definitions (id, schema_id, table_name, columns, indexes)
        VALUES (10, 2, 'invoices', '[]', '[]'), (20, 3, 'invoices', '[]', '[]');
        INSERT INTO table_definition_columns (
            table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type
        )
        VALUES (10, 1, 'column_0', 'amount', 'amount', 'NUMERIC'),
            (20, 1, 'column_0', 'amount', 'amount', 'NUMERIC');
        "#,
    )
    .execute(pool)
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    use crate::table_definition::managed_table::{
        ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
    };
    let columns = [
        ("original_amount", FieldType::Numeric),
        ("converted_amount", FieldType::Numeric),
        ("selected_by_user_id", FieldType::Text),
        ("provider_evidence", FieldType::Text),
        ("usage", FieldType::Text),
    ];
    create_managed_table(
        &mut tx,
        &ManagedTableDefinition {
            default_currency: None,
            schema_id: 2,
            global: false,
            profile_name: "company".into(),
            table_name: "treasury_conversions".into(),
            stored_columns: columns
                .iter()
                .map(|(name, field_type)| {
                    crate::table_definition::models::ColumnDeclaration::new(*name, field_type.clone())
                })
                .collect(),
            columns: columns
                .iter()
                .enumerate()
                .map(|(index, (name, field_type))| ManagedColumnDefinition {
                    ordinal: (index + 1) as i32,
                    display_name: (*name).into(),
                    physical_name: (*name).into(),
                    field_type: field_type.clone(),
                    rounding: MoneyRounding::None,
                    currency: None,
                    row_currency: Default::default(),
                    required: false,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    generated_from_physical_column: None,
                    generated_role: None,
                    hidden_from_forms: false,
                    invoice_template_managed: false,
                    option_aliases: Vec::new(),
                })
                .collect(),
            indexes: Vec::new(),
            links: Vec::new(),
            row_display_columns: vec!["converted_amount".into()],
            table_kind: ManagedTableKind::SystemLocked,
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let actor = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO users (id, username, phone_country) VALUES ($1, 'conversion-test', 'SK')",
    )
    .bind(actor)
    .execute(pool)
    .await
    .unwrap();
    actor
}

fn context(actor: Uuid) -> ConversionContext {
    ConversionContext {
        actor,
        target: ConversionTarget::Operation {
            name: "invoice_posting".into(),
            reference: "invoice-42".into(),
        },
    }
}

#[sqlx::test(migrations = false)]
async fn alternative_provider_records_its_own_evidence_atomically(pool: sqlx::PgPool) {
    let actor = setup(&pool).await;
    let provider = CorporateConversion { currency: iso::EUR };
    let mut tx = pool.begin().await.unwrap();
    let quote = quote_with_provider(&mut *tx, &request(), "conversions2", &provider)
        .await
        .unwrap();
    assert_eq!(*quote.converted.amount(), Decimal::from(30));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM company.treasury_conversions")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 0);
    let result = convert_with_provider(
        &mut tx,
        &request(),
        context(actor),
        "conversions2",
        &provider,
    )
    .await
    .unwrap();
    assert!(result.evidence_id > 0);
    tx.rollback().await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM company.treasury_conversions")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    let rolled_back: (i64, i64) = sqlx::query_as(
        r#"SELECT
            (SELECT COUNT(*) FROM company.treasury_conversions),
            (SELECT COUNT(*) FROM search_index_outbox WHERE profile_name = 'company')"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(rolled_back, (0, 0));

    let mut tx = pool.begin().await.unwrap();
    let result = convert_with_provider(
        &mut tx,
        &request(),
        context(actor),
        "conversions2",
        &provider,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let row = sqlx::query(
        r#"SELECT original_amount, converted_amount, selected_by_user_id,
            provider_evidence::JSONB, usage::JSONB, created_at
        FROM company.treasury_conversions
        WHERE id = $1"#,
    )
    .bind(result.evidence_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(result.table_definition_id > 0);
    assert_eq!(
        row.get::<String, _>("selected_by_user_id"),
        actor.to_string()
    );
    assert_eq!(row.get::<Decimal, _>("original_amount"), Decimal::from(10));
    assert_eq!(row.get::<Decimal, _>("converted_amount"), Decimal::from(30));
    assert_eq!(
        row.get::<serde_json::Value, _>("usage")["reference"],
        "invoice-42"
    );
    assert_eq!(
        row.get::<serde_json::Value, _>("provider_evidence"),
        result.conversion.details.evidence
    );
    assert!(row.try_get::<jiff_sqlx::Timestamp, _>("created_at").is_ok());
    assert_eq!(
        crate::catalog::shared::system_table::reject_system_table_rows_by_name(
            &pool,
            2,
            "treasury_conversions"
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::FailedPrecondition,
    );
    let indexed_tables = sqlx::query_scalar::<_, String>(
        "SELECT table_name FROM search_index_outbox WHERE profile_name = 'company' ORDER BY table_name",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(indexed_tables, vec!["treasury_conversions"]);
    let exchange_storage: bool = sqlx::query_scalar(
        r#"SELECT to_regclass('rate_imports') IS NOT NULL
            OR to_regclass('company.conversions') IS NOT NULL"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!exchange_storage);
}

#[sqlx::test(migrations = false)]
async fn missing_module_rejects_preview_and_committed_conversion(pool: sqlx::PgPool) {
    let actor = setup(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        preview(&mut tx, &request()).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        convert(&mut tx, &request(), context(actor))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM company.treasury_conversions")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[sqlx::test(migrations = false)]
async fn provider_currency_and_target_profile_are_checked_before_recording(pool: sqlx::PgPool) {
    let actor = setup(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    let wrong_currency = CorporateConversion { currency: iso::GBP };
    assert_eq!(
        convert_with_provider(
            &mut tx,
            &request(),
            context(actor),
            "conversions2",
            &wrong_currency
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::FailedPrecondition
    );
    let provider = CorporateConversion { currency: iso::EUR };
    let target = RecordReference {
        table_definition_id: 20,
        record_id: 1,
        row_revision: 1,
        column_physical_name: "column_0".into(),
    };
    let foreign_profile = ConversionContext {
        actor,
        target: ConversionTarget::Record(target.clone()),
    };
    assert_eq!(
        convert_with_provider(
            &mut tx,
            &request(),
            foreign_profile,
            "conversions2",
            &provider
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
    let alias = RecordReference {
        table_definition_id: 10,
        column_physical_name: "Amount".into(),
        ..target
    };
    assert!(
        convert_with_provider(
            &mut tx,
            &request(),
            ConversionContext {
                actor,
                target: ConversionTarget::Record(alias)
            },
            "conversions2",
            &provider
        )
        .await
        .is_err()
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM company.treasury_conversions")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn conversion_dispatch_rejects_ambiguity_instead_of_choosing_by_order() {
    let selected = {
        let module = crate::capabilities::runtime::Module::ExchangeRates(
            crate::modules::exchange_rates::application::capability::ExchangeRatesCapability,
        );
        let selected = crate::capabilities::CapabilityRegistry::new(vec![module, module]);
        assert_eq!(
            selected.currency_conversion().err().unwrap().code(),
            tonic::Code::FailedPrecondition
        );
        let selected = crate::capabilities::CapabilityRegistry::new(vec![module]);
        selected.currency_conversion().unwrap()
    };
    assert_eq!(selected.0, "exchange_rates");
}

#[sqlx::test(migrations = false)]
async fn alternative_provider_accepts_its_own_posting_options_and_closing_policies(
    pool: sqlx::PgPool,
) {
    let actor = setup(&pool).await;
    let provider = CorporateConversion { currency: iso::EUR };
    let mut tx = pool.begin().await.unwrap();
    let mut request = request();
    request.options = Some(CurrencyConversionOptions {
        module_id: "conversions2".into(),
        options_json: r#"{"treasury_multiplier":"7"}"#.into(),
    });
    let receipt =
        convert_with_provider(&mut tx, &request, context(actor), "conversions2", &provider)
            .await
            .unwrap();
    assert_eq!(*receipt.conversion.converted.amount(), Decimal::from(70));
    assert_eq!(
        receipt.conversion.details.evidence["options"]["module_id"],
        "conversions2"
    );
    request.options = None;
    for (policy, expected) in [
        (ClosingRatePolicy::Published, 30),
        (ClosingRatePolicy::Saved, 40),
    ] {
        request.purpose = ConversionPurpose::ClosingValuation {
            policy,
            source_id: Some("treasury".into()),
            reason: "Configured closing revaluation for bank/usd".into(),
        };
        let preview = quote_with_provider(&mut tx, &request, "conversions2", &provider)
            .await
            .unwrap();
        let receipt =
            convert_with_provider(&mut tx, &request, context(actor), "conversions2", &provider)
                .await
                .unwrap();
        assert_eq!(
            *receipt.conversion.converted.amount(),
            Decimal::from(expected)
        );
        assert_eq!(preview.converted, receipt.conversion.converted);
        assert_eq!(
            receipt.conversion.details.evidence["purpose"]["kind"],
            "closing_valuation"
        );
        assert_eq!(
            receipt.conversion.details.evidence["purpose"]["source_id"],
            "treasury"
        );
    }
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn changing_provider_rejects_options_owned_by_the_previous_provider(pool: sqlx::PgPool) {
    let actor = setup(&pool).await;
    let provider = CorporateConversion { currency: iso::EUR };
    let mut tx = pool.begin().await.unwrap();
    let mut request = request();
    request.options = Some(CurrencyConversionOptions {
        module_id: "previous_provider".into(),
        options_json: "must not reach the new provider".into(),
    });
    let error = quote_with_provider(&mut tx, &request, "conversions2", &provider)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let error = convert_with_provider(&mut tx, &request, context(actor), "conversions2", &provider)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM company.treasury_conversions")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 0);
    tx.rollback().await.unwrap();
}
