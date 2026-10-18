use common::iso_money::parse_decimal_exact;
use common::proto::komp_ac::table_definition::MoneyRounding;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use server::db::DatabaseContext;
use server::{IsoMoney, MoneyCalculation, money_from_decimal, round_money};

use crate::common::setup_isolated_db;

fn money(amount: &str, currency: &str) -> IsoMoney {
    let amount = parse_decimal_exact(amount).unwrap();
    money_from_decimal(amount, currency).unwrap()
}

fn oracle_calculation(amounts: &[&str], currency: &str) -> Result<MoneyCalculation, String> {
    let zero = money_from_decimal(Decimal::ZERO, currency).unwrap();
    amounts
        .iter()
        .try_fold(MoneyCalculation::from(zero), |total, amount| {
            total.add(money(amount, currency).into())
        })
}

fn deterministic_property_amounts() -> Vec<String> {
    let mut state = 0x6d2b79f5_u64;
    (0..120)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let negative = state % 2 == 0;
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let units = (state % 1_000_000) as i64;
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let scale = (state % 9) as u32;
            let amount = Decimal::new(if negative { -units } else { units }, scale);
            amount.to_string()
        })
        .collect()
}

fn oracle(amounts: &[&str], currency: &str) -> IsoMoney {
    oracle_calculation(amounts, currency)
        .unwrap()
        .finish(MoneyRounding::None)
        .unwrap()
}

fn debit_credit_oracle(
    debits: &[&str],
    credits: &[&str],
    currency: &str,
) -> Result<IsoMoney, String> {
    let zero = money_from_decimal(Decimal::ZERO, currency).unwrap();
    let total = debits
        .iter()
        .try_fold(MoneyCalculation::from(zero), |total, amount| {
            total.add(money(amount, currency).into())
        })?;
    credits
        .iter()
        .try_fold(total, |total, amount| {
            total.sub(money(amount, currency).into())
        })?
        .finish(MoneyRounding::None)
}

async fn money_table(pool: &DatabaseContext, amounts: &[&str]) {
    sqlx::query("CREATE TABLE money_sql_semantics_rows (value NUMERIC NOT NULL)")
        .execute(pool)
        .await
        .unwrap();
    for amount in amounts {
        sqlx::query("INSERT INTO money_sql_semantics_rows VALUES ($1::NUMERIC)")
            .bind(amount)
            .execute(pool)
            .await
            .unwrap();
    }
}

async fn sql_sum(pool: &DatabaseContext) -> String {
    sqlx::query_scalar("SELECT COALESCE(SUM(value), 0)::TEXT FROM money_sql_semantics_rows")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn sql_sum_matches_the_exact_money_oracle() {
    let cases: &[&[&str]] = &[
        &["0.1", "0.0000000000000000000000000001", "1"],
        &[
            "792281625142643375935439503.35",
            "-792281625142643375935439503.35",
            "12.345",
        ],
        &["-0.0000000000000000000000000001", "0.1", "-1", "12.345678"],
    ];
    let pool = setup_isolated_db().await;

    for amounts in cases {
        money_table(&pool, amounts).await;
        let sql_amount = sql_sum(&pool).await;
        let actual = money_from_decimal(parse_decimal_exact(&sql_amount).unwrap(), "EUR").unwrap();
        assert_eq!(actual, oracle(amounts, "EUR"));
        sqlx::query("DROP TABLE money_sql_semantics_rows")
            .execute(&pool)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn deterministic_sql_sum_property_matches_the_exact_oracle() {
    let amounts = deterministic_property_amounts();
    let expected = oracle(
        &amounts.iter().map(String::as_str).collect::<Vec<_>>(),
        "EUR",
    );
    let pool = setup_isolated_db().await;
    money_table(
        &pool,
        &amounts.iter().map(String::as_str).collect::<Vec<_>>(),
    )
    .await;

    let actual =
        money_from_decimal(parse_decimal_exact(&sql_sum(&pool).await).unwrap(), "EUR").unwrap();

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn sql_debit_credit_sum_matches_the_exact_money_oracle() {
    let debits = ["12.34", "0.0000000000000000000000000001"];
    let credits = ["1.23", "0.1"];
    let pool = setup_isolated_db().await;
    sqlx::query(
        "CREATE TABLE money_sql_semantics_rows (side TEXT NOT NULL, value NUMERIC NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (side, amounts) in [("debit", debits.as_slice()), ("credit", credits.as_slice())] {
        for amount in amounts {
            sqlx::query("INSERT INTO money_sql_semantics_rows VALUES ($1::TEXT, $2::NUMERIC)")
                .bind(side)
                .bind(amount)
                .execute(&pool)
                .await
                .unwrap();
        }
    }

    let sql_amount: String = sqlx::query_scalar(
        "SELECT COALESCE(
            SUM(CASE side WHEN 'debit' THEN value ELSE -value END),
            0
         )::TEXT
         FROM money_sql_semantics_rows",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let actual = money_from_decimal(parse_decimal_exact(&sql_amount).unwrap(), "EUR").unwrap();

    assert_eq!(
        actual,
        debit_credit_oracle(&debits, &credits, "EUR").unwrap()
    );
}

#[tokio::test]
async fn unrepresentable_sql_sum_is_rejected_by_both_boundaries() {
    let maximum = "792281625142643375935439503.35";
    let pool = setup_isolated_db().await;
    money_table(&pool, &[maximum, "0.01"]).await;

    let sql_amount = sql_sum(&pool).await;
    let oracle_result = oracle_calculation(&[maximum, "0.01"], "EUR")
        .unwrap()
        .finish(MoneyRounding::None);

    assert_eq!(sql_amount, "792281625142643375935439503.36");
    assert!(parse_decimal_exact(&sql_amount).is_err());
    assert!(oracle_result.is_err());
}

#[tokio::test]
async fn grouped_sql_sum_preserves_currency_boundaries() {
    let amounts = [("EUR", vec!["1.23", "0.005"]), ("JPY", vec!["123", "1"])];
    let pool = setup_isolated_db().await;
    sqlx::query(
        "CREATE TABLE money_sql_semantics_currency_rows (
            currency TEXT NOT NULL,
            value NUMERIC NOT NULL
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (currency, values) in amounts {
        for value in values {
            sqlx::query(
                "INSERT INTO money_sql_semantics_currency_rows VALUES ($1::TEXT, $2::NUMERIC)",
            )
            .bind(currency)
            .bind(value)
            .execute(&pool)
            .await
            .unwrap();
        }
    }

    let totals: Vec<(String, String)> = sqlx::query_as(
        "SELECT currency, COALESCE(SUM(value), 0)::TEXT
         FROM money_sql_semantics_currency_rows
         GROUP BY currency
         ORDER BY currency",
    )
    .fetch_all(&pool)
    .await
    .unwrap();

    for (currency, values) in amounts {
        let actual = totals
            .iter()
            .find(|(total_currency, _)| total_currency == currency)
            .map(|(_, total)| money_from_decimal(parse_decimal_exact(total).unwrap(), currency))
            .unwrap()
            .unwrap();
        assert_eq!(actual, oracle(&values, currency));
    }

    let eur = money("1.23", "EUR");
    let jpy = money("123", "JPY");
    assert!(eur.add(jpy).is_err());
    assert!(MoneyCalculation::from(eur).add(jpy.into()).is_err());
}

#[tokio::test]
async fn sql_rounding_matches_money_half_up_at_minor_unit_ties() {
    let cases = [
        ("2.005", "EUR"),
        ("-2.005", "EUR"),
        ("2.5", "JPY"),
        ("-2.5", "JPY"),
        ("0.0005", "KWD"),
        ("-0.0005", "KWD"),
    ];
    let pool = setup_isolated_db().await;

    for (amount, currency) in cases {
        let exponent = money(amount, currency).currency().exponent;
        let sql_amount: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT ROUND($1::NUMERIC, {exponent})::TEXT"
        )))
        .bind(amount)
        .fetch_one(&pool)
        .await
        .unwrap();
        let actual =
            money_from_decimal(parse_decimal_exact(&sql_amount).unwrap(), currency).unwrap();
        let expected = round_money(money(amount, currency), MoneyRounding::HalfUp);

        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn exact_oracle_detects_a_lossy_decimal_sum() {
    let left = dec!(792281625142643375935439503.35);
    let right = dec!(0.01);
    let calculation = MoneyCalculation::from(money("792281625142643375935439503.35", "EUR"))
        .add(money("0.01", "EUR").into())
        .unwrap();

    assert_eq!(
        left.checked_add(right),
        Some(dec!(792281625142643375935439503.4))
    );
    assert!(calculation.finish(MoneyRounding::None).is_err());
}
