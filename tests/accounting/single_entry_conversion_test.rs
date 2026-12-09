use common::proto::kompress::single_entry_accounting::{
    self as api, single_entry_accounting_server::SingleEntryAccounting,
};
use server::modules::single_entry_accounting::grpc::SingleEntryAccountingService;
use uuid::Uuid;

use crate::common::{
    close_isolated_db_and_wait, configure_rate_sources_fixture, enable_profile_modules,
    setup_isolated_db, superadmin_request, unique_profile_name,
};

async fn revaluation(automatic: bool) {
    use futures::FutureExt;
    let db = setup_isolated_db().await;
    let result = std::panic::AssertUnwindSafe(async {
        let profile = unique_profile_name();
        let modules = if automatic {
            vec!["single_entry_accounting", "exchange_rates"]
        } else {
            vec!["single_entry_accounting"]
        };
        enable_profile_modules(&db, &profile, &modules).await;
        let schema: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
            .bind(&profile).fetch_one(&db).await.unwrap();
        sqlx::query("INSERT INTO users (id, username, role, phone_country) VALUES ($1, $2, 'superadmin', 'SK') ON CONFLICT (id) DO NOTHING")
            .bind(Uuid::nil()).bind(format!("closing_{}", Uuid::new_v4())).execute(&db).await.unwrap();
        let period: i64 = sqlx::query_scalar("INSERT INTO se_periods (schema_id, starts_on, ends_on) VALUES ($1, DATE '2026-01-01', DATE '2026-12-31') RETURNING id")
            .bind(schema).fetch_one(&db).await.unwrap();
        let form: i64 = sqlx::query_scalar("INSERT INTO se_form_lines (schema_id, statement, form_row, label, section) VALUES ($1, 'assets_and_liabilities', 1, 'Cash', 'asset') RETURNING id")
            .bind(schema).fetch_one(&db).await.unwrap();
        let cash: i64 = sqlx::query_scalar("INSERT INTO se_cash_accounts (schema_id, name, kind, currency, line_id) VALUES ($1, 'Foreign cash', 'cash', 'USD', $2) RETURNING id")
            .bind(schema).bind(form).fetch_one(&db).await.unwrap();
        let gain: i64 = sqlx::query_scalar("INSERT INTO se_categories (schema_id, name, kind) VALUES ($1, 'Exchange gain', 'income') RETURNING id")
            .bind(schema).fetch_one(&db).await.unwrap();
        let loss: i64 = sqlx::query_scalar("INSERT INTO se_categories (schema_id, name, kind) VALUES ($1, 'Exchange loss', 'expense') RETURNING id")
            .bind(schema).fetch_one(&db).await.unwrap();
        let opening: i64 = sqlx::query_scalar("INSERT INTO se_postings (schema_id, period_id, booked_on, document_number, description, kind, created_by) VALUES ($1, $2, DATE '2026-01-01', 'Opening', '', 'opening', $3) RETURNING id")
            .bind(schema).bind(period).bind(Uuid::nil()).fetch_one(&db).await.unwrap();
        sqlx::query("INSERT INTO se_posting_lines (schema_id, posting_id, cash_account_id, amount, amount_accounting) VALUES ($1, $2, $3, 100, 80)")
            .bind(schema).bind(opening).bind(cash).execute(&db).await.unwrap();
        sqlx::query("INSERT INTO se_fx_rules (schema_id, cash_account_id, mode, rate_policy, rate_source, gain_category_id, loss_category_id) VALUES ($1, $2, $3, 'published', 'ecb', $4, $5)")
            .bind(schema).bind(cash).bind(if automatic { "automatic" } else { "manual" }).bind(gain).bind(loss).execute(&db).await.unwrap();
        if automatic {
            configure_rate_sources_fixture(&db, &profile).await;
            let batch: i64 = sqlx::query_scalar("INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint) VALUES ('ecb', DATE '2026-12-31', DATE '2026-12-31', 'test') RETURNING id")
                .fetch_one(&db).await.unwrap();
            sqlx::query("INSERT INTO official_rates (source_id, rate_date, accounting_currency, accounting_units, foreign_currency, foreign_units, source_record_key, source_payload_hash, observation_hash, import_batch_id) VALUES ('ecb', DATE '2026-12-31', 'EUR', 1, 'USD', 1.6, '2026-12-31:USD', $1, $2, $3)")
                .bind("a".repeat(64)).bind(format!("{batch:064x}")).bind(batch).execute(&db).await.unwrap();
            sqlx::query("UPDATE rate_imports SET status = 'succeeded', completed_at = CURRENT_TIMESTAMP, verified_through_date = requested_through, source_payload_hash = $2, observation_count = 1, inserted_observation_count = 1 WHERE id = $1")
                .bind(batch).bind("a".repeat(64)).execute(&db).await.unwrap();
        }
        let service = SingleEntryAccountingService { db_pool: db.pool().clone() };
        let request = api::RevalueRequest {
            profile_name: profile.clone(), request_key: Uuid::new_v4().to_string(),
            period_id: period.to_string(), target: api::LineTarget::CashAccount as i32,
            item_id: cash.to_string(), exchange_rate: if automatic { "" } else { "1" }.into(),
            exchange_rate_evidence: if automatic { "" } else { "Manual closing rate" }.into(),
            document_number: "Closing".into(), description: "Closing valuation".into(),
        };
        let posting = service.revalue(superadmin_request(request.clone())).await.unwrap().into_inner();
        let repeated = service.revalue(superadmin_request(request)).await.unwrap().into_inner();
        assert_eq!(posting, repeated);
        if automatic {
            assert!(posting.conversion_evidence_id > 0);
            let (table, converted): (i64, rust_decimal::Decimal) = sqlx::query_as("SELECT definition.id, conversion.converted_amount FROM conversions conversion JOIN table_definitions definition ON definition.schema_id = conversion.schema_id AND definition.table_name = 'conversions' WHERE conversion.id = $1")
                .bind(posting.conversion_evidence_id).fetch_one(&db).await.unwrap();
            assert_eq!(table, posting.conversion_table_definition_id);
            let valuation: rust_decimal::Decimal = sqlx::query_scalar("SELECT SUM(amount_accounting) FROM se_posting_lines WHERE schema_id = $1 AND cash_account_id = $2")
                .bind(schema).bind(cash).fetch_one(&db).await.unwrap();
            assert_eq!(converted, valuation);
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversions WHERE schema_id = $1")
                .bind(schema).fetch_one(&db).await.unwrap();
            assert_eq!(count, 1, "retry must reuse the conversion");
        } else {
            assert_eq!(posting.conversion_evidence_id, 0);
            assert_eq!(posting.conversion_table_definition_id, 0);
            let exists: Option<String> = sqlx::query_scalar("SELECT to_regclass('public.conversions')::text")
                .fetch_one(&db).await.unwrap();
            if exists.is_some() {
                let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversions WHERE schema_id = $1")
                    .bind(schema).fetch_one(&db).await.unwrap();
                assert_eq!(count, 0);
            }
        }
        let reversal = service.reverse(superadmin_request(api::ReverseRequest {
            profile_name: profile, request_key: Uuid::new_v4().to_string(), posting_id: posting.id,
            booked_on: "2026-12-31".into(), document_number: "Correction".into(), reason: "Correct valuation".into(),
        })).await.unwrap().into_inner();
        assert_eq!(reversal.conversion_evidence_id, posting.conversion_evidence_id);
        assert_eq!(reversal.conversion_table_definition_id, posting.conversion_table_definition_id);
    }).catch_unwind().await;
    close_isolated_db_and_wait(&db).await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial]
async fn automatic_revaluation_records_and_reuses_conversion() {
    revaluation(true).await;
}

#[tokio::test]
#[serial]
async fn manual_revaluation_without_exchange_rates_records_no_conversion() {
    revaluation(false).await;
}
