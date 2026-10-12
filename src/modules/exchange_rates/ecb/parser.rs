use std::collections::{HashMap, HashSet};

use jiff::civil::Date;
use rust_decimal::Decimal;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::{
    CurrencyCode, ExchangeRateError, ParsedEcbObservation, ParsedEcbPayload,
    expected_publication_dates, is_target_business_day,
};

const MINIMUM_FIXTURE_CURRENCIES: usize = 20;

#[derive(Debug, Deserialize)]
struct CsvObservation {
    #[serde(rename = "KEY")]
    key: String,
    #[serde(rename = "FREQ")]
    frequency: String,
    #[serde(rename = "CURRENCY")]
    currency: String,
    #[serde(rename = "CURRENCY_DENOM")]
    denominator: String,
    #[serde(rename = "EXR_TYPE")]
    exchange_rate_type: String,
    #[serde(rename = "EXR_SUFFIX")]
    suffix: String,
    #[serde(rename = "TIME_PERIOD")]
    time_period: String,
    #[serde(rename = "OBS_VALUE")]
    observation_value: String,
}

pub fn parse_ecb_csv(
    payload: &[u8],
    requested_from: Date,
    requested_through: Date,
) -> Result<ParsedEcbPayload, ExchangeRateError> {
    let expected_dates = expected_publication_dates(requested_from, requested_through)?;
    let source_payload_hash = sha256_hex(payload);
    let mut reader = csv::ReaderBuilder::new().from_reader(payload);
    let mut observations = Vec::new();
    let mut seen = HashSet::new();
    let mut fixture_counts = HashMap::<Date, usize>::new();

    for (index, result) in reader.deserialize::<CsvObservation>().enumerate() {
        let row_number = index + 2;
        let row = result.map_err(|error| {
            ExchangeRateError::ProviderData(crate::i18n::text_args(
                "server-final-5e9ea43e296c",
                &[
                    ("v0", format!("{}", row_number)),
                    ("detail1", format!("{}", error)),
                ],
            ))
        })?;
        let parsed_row = parse_row(row, row_number, requested_from, requested_through)?;
        if parsed_row.fixture_present {
            let key = (parsed_row.rate_date, parsed_row.source_currency.clone());
            if !seen.insert(key) {
                return Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
                    "server-final-206f82273436",
                    &[
                        ("v0", format!("{}", parsed_row.source_currency)),
                        ("v1", format!("{}", parsed_row.rate_date)),
                    ],
                )));
            }
            *fixture_counts.entry(parsed_row.rate_date).or_default() += 1;
        }
        if let Some(observation) = parsed_row.observation {
            observations.push(observation);
        }
    }

    let actual_dates = fixture_counts.keys().copied().collect::<HashSet<_>>();
    if let Some(date) = actual_dates.difference(&expected_dates).copied().min() {
        return Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
            "server-final-464d226f1e14",
            &[("v0", format!("{}", date))],
        )));
    }
    if let Some(date) = expected_dates.difference(&actual_dates).copied().min() {
        return Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
            "server-final-8feffb31b81d",
            &[("v0", format!("{}", date))],
        )));
    }
    for (date, count) in fixture_counts {
        if count < MINIMUM_FIXTURE_CURRENCIES {
            return Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
                "server-final-a8a3270fe3b0",
                &[
                    ("v0", format!("{}", date)),
                    ("v1", format!("{}", count)),
                    ("v2", format!("{}", MINIMUM_FIXTURE_CURRENCIES)),
                ],
            )));
        }
    }

    observations.sort_by(|left, right| {
        left.rate_date
            .cmp(&right.rate_date)
            .then_with(|| left.currency.code().cmp(right.currency.code()))
    });
    Ok(ParsedEcbPayload {
        source_payload: payload.to_vec(),
        source_payload_hash,
        observations,
    })
}

pub fn sha256_hex(value: &[u8]) -> String {
    format!("{:x}", Sha256::digest(value))
}

struct ParsedCsvRow {
    rate_date: Date,
    source_currency: String,
    fixture_present: bool,
    observation: Option<ParsedEcbObservation>,
}

fn parse_row(
    row: CsvObservation,
    row_number: usize,
    requested_from: Date,
    requested_through: Date,
) -> Result<ParsedCsvRow, ExchangeRateError> {
    if row.frequency != "D"
        || row.denominator != "EUR"
        || row.exchange_rate_type != "SP00"
        || row.suffix != "A"
    {
        return invalid_row(
            row_number,
            "expected daily EUR-denominated SP00.A reference series",
        );
    }
    if row.currency.len() != 3
        || !row
            .currency
            .chars()
            .all(|character| character.is_ascii_uppercase())
    {
        return invalid_row(row_number, "currency must be a three-letter uppercase code");
    }
    let expected_key = format!("EXR.D.{}.EUR.SP00.A", row.currency);
    if row.key != expected_key {
        return invalid_row(
            row_number,
            "series key does not match the observation dimensions",
        );
    }
    let rate_date = crate::column_types::temporal::parse_civil_date(&row.time_period, "Date")
        .map_err(|_| {
            ExchangeRateError::ProviderData(crate::i18n::text_args(
                "server-final-4e945b614645",
                &[("v0", format!("{}", row_number))],
            ))
        })?;
    if rate_date < requested_from || rate_date > requested_through {
        return invalid_row(row_number, "observation is outside the requested range");
    }
    if !is_target_business_day(rate_date) && !row.observation_value.is_empty() {
        return Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
            "server-final-464d226f1e14",
            &[("v0", format!("{}", rate_date))],
        )));
    }
    if row.observation_value.is_empty() {
        return Ok(ParsedCsvRow {
            rate_date,
            source_currency: row.currency,
            fixture_present: false,
            observation: None,
        });
    }
    let units_per_eur = parse_exact_observation_decimal(&row.observation_value).map_err(|_| {
        ExchangeRateError::ProviderData(crate::i18n::text_args(
            "server-final-4229d4807191",
            &[("v0", format!("{}", row_number))],
        ))
    })?;
    if units_per_eur <= Decimal::ZERO {
        return invalid_row(row_number, "OBS_VALUE must be greater than zero");
    }
    let Ok(currency) = CurrencyCode::from_stored_code(&row.currency) else {
        return Ok(ParsedCsvRow {
            rate_date,
            source_currency: row.currency,
            fixture_present: true,
            observation: None,
        });
    };
    let normalized = units_per_eur.normalize().to_string();
    let observation_hash =
        sha256_hex(format!("{}|{}|{}", rate_date, currency.code(), normalized).as_bytes());
    Ok(ParsedCsvRow {
        rate_date,
        source_currency: row.currency,
        fixture_present: true,
        observation: Some(ParsedEcbObservation {
            rate_date,
            currency,
            units_per_eur,
            observation_hash,
        }),
    })
}

fn parse_exact_observation_decimal(value: &str) -> Result<Decimal, ()> {
    if value.len() > 128 {
        return Err(());
    }
    let Some((base, exponent)) = value.split_once(['e', 'E']) else {
        return Decimal::from_str_exact(value).map_err(|_| ());
    };
    if exponent.contains(['e', 'E']) {
        return Err(());
    }
    let exponent = exponent.parse::<i32>().map_err(|_| ())?;
    if !(-64..=64).contains(&exponent) {
        return Err(());
    }
    let (negative, unsigned) = match base.strip_prefix('-') {
        Some(unsigned) => (true, unsigned),
        None => (false, base),
    };
    let mut parts = unsigned.split('.');
    let integer = parts.next().unwrap_or_default();
    let fraction = parts.next().unwrap_or_default();
    if parts.next().is_some()
        || integer.is_empty()
        || (unsigned.contains('.') && fraction.is_empty())
        || !integer.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(());
    }
    let digits = format!("{}{}", integer, fraction);
    let decimal_position = i32::try_from(integer.len()).map_err(|_| ())? + exponent;
    let mut expanded = String::with_capacity(digits.len() + 66);
    if negative {
        expanded.push('-');
    }
    if decimal_position <= 0 {
        expanded.push_str("0.");
        for _ in 0..decimal_position.unsigned_abs() {
            expanded.push('0');
        }
        expanded.push_str(&digits);
    } else if usize::try_from(decimal_position).map_err(|_| ())? >= digits.len() {
        expanded.push_str(&digits);
        for _ in digits.len()..usize::try_from(decimal_position).map_err(|_| ())? {
            expanded.push('0');
        }
    } else {
        let decimal_position = usize::try_from(decimal_position).map_err(|_| ())?;
        expanded.push_str(&digits[..decimal_position]);
        expanded.push('.');
        expanded.push_str(&digits[decimal_position..]);
    }
    Decimal::from_str_exact(&expanded).map_err(|_| ())
}

fn invalid_row<T>(row: usize, reason: &str) -> Result<T, ExchangeRateError> {
    Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
        "server-final-5e9ea43e296c",
        &[
            ("v0", format!("{}", row)),
            ("detail1", format!("{}", reason)),
        ],
    )))
}

#[cfg(test)]
mod tests {
    use jiff::civil::date;

    use super::*;

    fn fixture(date: &str, currencies: usize) -> Vec<u8> {
        const CURRENCIES: [&str; 20] = [
            "JPY", "BGN", "CZK", "DKK", "GBP", "HUF", "PLN", "RON", "SEK", "CHF", "ISK", "NOK",
            "TRY", "AUD", "BRL", "CAD", "CNY", "HKD", "IDR", "ILS",
        ];
        let mut csv = String::from(
            "KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE\n",
        );
        for (index, currency) in CURRENCIES.iter().take(currencies).enumerate() {
            csv.push_str(&format!(
                "EXR.D.{currency}.EUR.SP00.A,D,{currency},EUR,SP00,A,{date},1.{index:04}\n"
            ));
        }
        csv.into_bytes()
    }

    #[test]
    fn parses_complete_exact_decimal_fixture() {
        let date = date(2026, 7, 17);
        let parsed = parse_ecb_csv(&fixture("2026-07-17", 20), date, date).unwrap();
        assert_eq!(parsed.observations.len(), 20);
        assert_eq!(parsed.source_payload_hash.len(), 64);
    }

    #[test]
    fn rejects_truncated_but_well_formed_fixture() {
        let date = date(2026, 7, 17);
        let error = parse_ecb_csv(&fixture("2026-07-17", 19), date, date).unwrap_err();
        assert!(matches!(error, ExchangeRateError::ProviderData(_)));
    }

    #[test]
    fn accepts_empty_authoritative_target_closing_day() {
        let date = date(2026, 7, 18);
        let payload =
            b"KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE\n";
        let parsed = parse_ecb_csv(payload, date, date).unwrap();
        assert!(parsed.observations.is_empty());
    }

    fn single_row_payload(obs_value: &str) -> Vec<u8> {
        let mut csv = fixture("2026-07-17", 20);
        csv.extend_from_slice(
            format!("EXR.D.USD.EUR.SP00.A,D,USD,EUR,SP00,A,2026-07-17,{obs_value}\n").as_bytes(),
        );
        csv
    }

    #[test]
    fn scientific_notation_rates_parse_to_the_exact_value() {
        let date = date(2026, 7, 17);
        for (source, expected) in [
            ("1.08e0", rust_decimal_macros::dec!(1.08)),
            ("1.08e2", rust_decimal_macros::dec!(108)),
            ("1.08e-2", rust_decimal_macros::dec!(0.0108)),
        ] {
            let parsed = parse_ecb_csv(&single_row_payload(source), date, date).unwrap();
            let usd = parsed
                .observations
                .iter()
                .find(|observation| observation.currency.code() == "USD")
                .unwrap();
            assert_eq!(usd.units_per_eur, expected);
        }
    }

    #[test]
    fn observation_precision_is_never_silently_rounded() {
        let date = date(2026, 7, 17);
        for value in [
            "0.00000000000000000000000000001",
            "1.00000000000000000000000000001",
            "1e-29",
            "1.e2",
            &format!("1{}e0", "0".repeat(128)),
        ] {
            assert!(parse_ecb_csv(&single_row_payload(value), date, date).is_err());
        }
    }

    #[test]
    fn unsupported_currency_is_not_imported() {
        let date = date(2026, 7, 17);
        let mut csv = fixture("2026-07-17", 20);
        csv.extend_from_slice(b"EXR.D.SIT.EUR.SP00.A,D,SIT,EUR,SP00,A,2026-07-17,239.64\n");
        let parsed = parse_ecb_csv(&csv, date, date).unwrap();
        assert_eq!(parsed.observations.len(), 20);
        assert!(
            parsed
                .observations
                .iter()
                .all(|observation| observation.currency.code() != "SIT")
        );
    }

    #[test]
    fn rejects_zero_and_negative_rates() {
        let date = date(2026, 7, 17);
        for value in ["0", "-1.08"] {
            let error = parse_ecb_csv(&single_row_payload(value), date, date).unwrap_err();
            assert!(matches!(error, ExchangeRateError::ProviderData(_)));
        }
    }

    #[test]
    fn rejects_duplicate_currency_on_same_date() {
        let date = date(2026, 7, 17);
        let mut csv = single_row_payload("1.08");
        csv.extend_from_slice(b"EXR.D.USD.EUR.SP00.A,D,USD,EUR,SP00,A,2026-07-17,1.09\n");
        let error = parse_ecb_csv(&csv, date, date).unwrap_err();
        assert!(matches!(error, ExchangeRateError::ProviderData(_)));
    }

    #[test]
    fn rejects_observation_outside_requested_range() {
        let requested = date(2026, 7, 16);
        let error = parse_ecb_csv(&fixture("2026-07-17", 20), requested, requested).unwrap_err();
        assert!(matches!(error, ExchangeRateError::ProviderData(_)));
    }

    #[test]
    fn rejects_missing_target_business_day() {
        let date = date(2026, 7, 17);
        let payload =
            b"KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE\n";
        let error = parse_ecb_csv(payload, date, date).unwrap_err();
        assert!(matches!(error, ExchangeRateError::ProviderData(_)));
    }
}
