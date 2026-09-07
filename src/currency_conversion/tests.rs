use super::*;
use jiff::civil::date;
use sqlx::Row;

struct CorporateConversion {
    currency: &'static iso::Currency,
}

impl CurrencyConversion for CorporateConversion {
    async fn quote(
        &self,
        _connection: &mut PgConnection,
        request: &ConversionRequest,
    ) -> Result<ConversionQuote, Status> {
        Ok(ConversionQuote {
            converted: IsoMoney::from_decimal(
                *request.original.amount() * Decimal::from(3),
                self.currency,
            ),
            details: ConversionDetails {
                source_id: "treasury".into(),
                date_rule: None,
                source: None,
                method: "corporate monthly rate".into(),
                context: "monthly treasury policy".into(),
                rate_date: Some(request.basis_date),
                target_units: Some(Decimal::from(3)),
                source_units: Some(Decimal::ONE),
                reason: "approved treasury schedule".into(),
                evidence: serde_json::json!({"version": 1, "schedule": "corporate-2026-09"}),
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
        selection: None,
    }
}

async fn setup(pool: &sqlx::PgPool) -> Uuid {
    sqlx::raw_sql(
        r#"
        CREATE TABLE schemas (id BIGINT PRIMARY KEY, name TEXT NOT NULL);
        CREATE TABLE users (id UUID PRIMARY KEY);
        CREATE TABLE table_definitions (id BIGINT PRIMARY KEY, schema_id BIGINT, deleted BOOLEAN);
        CREATE TABLE table_definition_columns (table_definition_id BIGINT, physical_name TEXT);
        CREATE TABLE profile_modules (scope_name TEXT, module_id TEXT);
        INSERT INTO schemas VALUES (1, 'company'), (2, 'other');
        INSERT INTO table_definitions VALUES (10, 1, FALSE), (20, 2, FALSE);
        INSERT INTO table_definition_columns VALUES (10, 'column_0'), (20, 'column_0');
    "#,
    )
    .execute(pool)
    .await
    .unwrap();
    let migration =
        include_str!("../../migrations/20260907150000_create_currency_conversion_records.sql");
    sqlx::raw_sql(
        migration
            .split("INSERT INTO currency_conversion_records (")
            .next()
            .unwrap(),
    )
    .execute(pool)
    .await
    .unwrap();
    let (_, immutable) = migration
        .split_once("CREATE FUNCTION reject_currency_conversion_mutation()")
        .unwrap();
    sqlx::raw_sql(&format!(
        "CREATE FUNCTION reject_currency_conversion_mutation(){immutable}"
    ))
    .execute(pool)
    .await
    .unwrap();
    let actor = Uuid::new_v4();
    sqlx::query("INSERT INTO users VALUES ($1)")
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
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM currency_conversion_records")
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
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM currency_conversion_records")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);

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
    let row = sqlx::query("SELECT * FROM currency_conversion_records WHERE id = $1")
        .bind(result.evidence_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>("module_id"), "conversions2");
    assert_eq!(row.get::<Uuid, _>("selected_by_user_id"), actor);
    assert_eq!(row.get::<Decimal, _>("original_amount"), Decimal::from(10));
    assert_eq!(
        row.get::<Decimal, _>("accounting_amount"),
        Decimal::from(30)
    );
    assert_eq!(row.get::<String, _>("operation_reference"), "invoice-42");
    assert_eq!(
        row.get::<serde_json::Value, _>("provider_evidence"),
        result.conversion.details.evidence
    );
    assert!(row.try_get::<jiff_sqlx::Timestamp, _>("created_at").is_ok());
    assert!(
        sqlx::query("UPDATE currency_conversion_records SET accounting_amount = 1")
            .execute(&pool)
            .await
            .is_err()
    );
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
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM currency_conversion_records")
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
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM currency_conversion_records")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn selection_rejects_unknown_or_unspecified_protocol_values() {
    for value in [
        ExchangeRateSelection::default(),
        ExchangeRateSelection {
            date_rule: 999,
            source: ExchangeRateSource::Official.into(),
            ..Default::default()
        },
    ] {
        assert_eq!(
            Selection::from_proto(value).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn conversion_dispatch_rejects_ambiguity_instead_of_choosing_by_order() {
    let selected = {
        let module = crate::capabilities::module::Module::ExchangeRates(
            crate::modules::exchange_rates::capability::ExchangeRatesCapability,
        );
        let selected = crate::capabilities::CapabilityRegistry::new(vec![&module, &module]);
        assert_eq!(
            selected.currency_conversion().err().unwrap().code(),
            tonic::Code::FailedPrecondition
        );
        let selected = crate::capabilities::CapabilityRegistry::new(vec![&module]);
        selected.currency_conversion().unwrap()
    };
    assert_eq!(selected.0, "exchange_rates");
}
