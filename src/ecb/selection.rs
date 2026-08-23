use common::proto::komp_ac::ecb::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use jiff::civil::Date;
use sqlx::{PgConnection, PgPool};

use super::native_conversion::ECB_SOURCE_ID;
use super::{
    ConversionRate, EcbConversionContext, EcbCurrency, EcbError, IntoPivotConversion,
    ManualRateObservation, convert_foreign_money_to_eur, convert_to_eur_on_connection,
    convert_to_eur_with_custom_rate_on_connection,
};
use crate::column_types::money::{IsoMoney, parse_decimal_exact};

const MAX_SELECTION_REASON_LENGTH: usize = 1_000;

#[derive(Clone, Debug)]
pub struct ResolvedExchangeRateSelection {
    date_rule: ExchangeRateDateRule,
    context: EcbConversionContext,
    source: ExchangeRateSource,
    manual_units_per_pivot: Option<rust_decimal::Decimal>,
    reason: String,
}

impl ResolvedExchangeRateSelection {
    pub fn previous_publication(basis_date: Date) -> Self {
        Self {
            date_rule: ExchangeRateDateRule::PreviousPublication,
            context: EcbConversionContext::OrdinaryTransaction {
                transaction_date: basis_date,
            },
            source: ExchangeRateSource::Official,
            manual_units_per_pivot: None,
            reason: String::new(),
        }
    }

    pub fn date_rule(&self) -> ExchangeRateDateRule {
        self.date_rule
    }

    pub fn source(&self) -> ExchangeRateSource {
        self.source
    }

    /// True for the rate source's own published rate, as opposed to a
    /// saved-custom or manual override. The generic pivot-conversion engine
    /// checks this, not the concrete source, when deciding whether a two-hop
    /// conversion may proceed (see `pivot_engine::convert_via_pivot`).
    pub(crate) fn is_official(&self) -> bool {
        self.source == ExchangeRateSource::Official
    }

    pub(crate) fn context(&self) -> EcbConversionContext {
        self.context
    }

    pub(crate) fn manual_units_per_pivot(&self) -> Option<rust_decimal::Decimal> {
        self.manual_units_per_pivot
    }

    pub(crate) fn reason(&self) -> &str {
        &self.reason
    }
}

pub fn resolve_exchange_rate_selection(
    selection: Option<ExchangeRateSelection>,
    basis_date: Date,
) -> Result<ResolvedExchangeRateSelection, EcbError> {
    let Some(selection) = selection else {
        return Ok(ResolvedExchangeRateSelection::previous_publication(basis_date));
    };

    let date_rule = ExchangeRateDateRule::try_from(selection.date_rule)
        .map_err(|_| EcbError::InvalidRateSelection("date_rule is invalid".to_string()))?;
    let source = ExchangeRateSource::try_from(selection.source)
        .map_err(|_| EcbError::InvalidRateSelection("source is invalid".to_string()))?;
    if date_rule == ExchangeRateDateRule::Unspecified {
        return Err(EcbError::InvalidRateSelection(
            "date_rule is required".to_string(),
        ));
    }
    if source == ExchangeRateSource::Unspecified {
        return Err(EcbError::InvalidRateSelection("source is required".to_string()));
    }

    let reason = selection.reason.trim().to_string();
    if reason.chars().count() > MAX_SELECTION_REASON_LENGTH {
        return Err(EcbError::InvalidRateSelection(format!(
            "reason cannot exceed {MAX_SELECTION_REASON_LENGTH} characters"
        )));
    }
    let specific_rate_date = selection
        .specific_rate_date
        .as_deref()
        .map(parse_date)
        .transpose()?;

    let mut context = match date_rule {
        ExchangeRateDateRule::PreviousPublication => {
            reject_specific_date(specific_rate_date)?;
            EcbConversionContext::OrdinaryTransaction {
                transaction_date: basis_date,
            }
        }
        ExchangeRateDateRule::OnOrBeforeDate => {
            reject_specific_date(specific_rate_date)?;
            EcbConversionContext::FinancialStatement {
                statement_date: basis_date,
            }
        }
        ExchangeRateDateRule::SpecificPublicationDate => {
            require_reason(&reason, "specific publication date")?;
            EcbConversionContext::SpecificPublicationDate {
                basis_date,
                publication_date: specific_rate_date.ok_or_else(|| {
                    EcbError::InvalidRateSelection(
                        "specific_rate_date is required for a specific publication date"
                            .to_string(),
                    )
                })?,
            }
        }
        ExchangeRateDateRule::Unspecified => unreachable!(),
    };

    let manual_units_per_pivot = match source {
        ExchangeRateSource::Manual => {
            require_reason(&reason, "manual rate")?;
            let EcbConversionContext::SpecificPublicationDate {
                publication_date: rate_date,
                ..
            } = context else {
                return Err(EcbError::InvalidRateSelection(
                    "a manual rate requires SPECIFIC_PUBLICATION_DATE and its effective date"
                        .to_string(),
                ));
            };
            context = EcbConversionContext::ManualRate {
                basis_date,
                rate_date,
            };
            let text = selection.manual_units_per_pivot.as_deref().ok_or_else(|| {
                EcbError::InvalidRateSelection(
                    "manual_units_per_pivot is required for a manual rate".to_string(),
                )
            })?;
            let rate = parse_decimal_exact(text).map_err(|_| {
                EcbError::InvalidRateSelection(
                    "manual_units_per_pivot must be an exact decimal".to_string(),
                )
            })?;
            if rate <= rust_decimal::Decimal::ZERO {
                return Err(EcbError::InvalidRateSelection(
                    "manual_units_per_pivot must be greater than zero".to_string(),
                ));
            }
            Some(rate)
        }
        ExchangeRateSource::Official | ExchangeRateSource::SavedCustom => {
            if selection.manual_units_per_pivot.is_some() {
                return Err(EcbError::InvalidRateSelection(
                    "manual_units_per_pivot is allowed only for a manual rate".to_string(),
                ));
            }
            None
        }
        ExchangeRateSource::Unspecified => unreachable!(),
    };

    Ok(ResolvedExchangeRateSelection {
        date_rule,
        context,
        source,
        manual_units_per_pivot,
        reason,
    })
}

pub async fn convert_to_eur_with_selection(
    pool: &PgPool,
    profile_name: &str,
    original_money: IsoMoney,
    selection: ResolvedExchangeRateSelection,
) -> Result<IntoPivotConversion, EcbError> {
    if let Some(conversion) = convert_without_database(original_money, &selection)? {
        return Ok(conversion);
    }
    let mut connection = pool.acquire().await?;
    convert_to_eur_with_selection_on_connection(
        &mut connection,
        profile_name,
        original_money,
        selection,
    )
    .await
}

pub(crate) async fn convert_to_eur_with_selection_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    original_money: IsoMoney,
    selection: ResolvedExchangeRateSelection,
) -> Result<IntoPivotConversion, EcbError> {
    if let Some(conversion) = convert_without_database(original_money, &selection)? {
        return Ok(conversion);
    }
    let mut conversion = match selection.source {
        ExchangeRateSource::Official => {
            convert_to_eur_on_connection(connection, original_money, selection.context).await?
        }
        ExchangeRateSource::SavedCustom => {
            convert_to_eur_with_custom_rate_on_connection(
                connection,
                profile_name,
                original_money,
                selection.context,
            )
            .await?
        }
        ExchangeRateSource::Manual => unreachable!("manual rates do not query the database"),
        ExchangeRateSource::Unspecified => {
            return Err(EcbError::InvalidRateSelection("source is required".to_string()));
        }
    };
    conversion.selection_reason = selection.reason;
    Ok(conversion)
}

fn convert_without_database(
    original_money: IsoMoney,
    selection: &ResolvedExchangeRateSelection,
) -> Result<Option<IntoPivotConversion>, EcbError> {
    let currency = EcbCurrency::from_iso(original_money.currency());
    if currency.is_eur() {
        if selection.source == ExchangeRateSource::Manual {
            return Err(EcbError::InvalidRateSelection(
                "a manual rate cannot be applied to EUR input".to_string(),
            ));
        }
        return Ok(Some(IntoPivotConversion {
            original_money,
            pivot_money: original_money,
            context: selection.context,
            rate: ConversionRate::AlreadySameCurrency,
            selection_reason: selection.reason.clone(),
            source_id: None,
        }));
    }
    if selection.source != ExchangeRateSource::Manual {
        return Ok(None);
    }
    let units_per_pivot = selection.manual_units_per_pivot.ok_or_else(|| {
        EcbError::InvalidRateSelection("manual rate is missing".to_string())
    })?;
    let rate_date = super::required_publication_date(selection.context)?;
    let pivot_money = convert_foreign_money_to_eur(original_money, units_per_pivot)?;
    Ok(Some(IntoPivotConversion {
        original_money,
        pivot_money,
        context: selection.context,
        rate: ConversionRate::Manual(ManualRateObservation {
            rate_date,
            units_per_pivot,
        }),
        selection_reason: selection.reason.clone(),
        source_id: Some(ECB_SOURCE_ID),
    }))
}

fn parse_date(value: &str) -> Result<Date, EcbError> {
    if value != value.trim() {
        return Err(EcbError::InvalidRateSelection(
            "specific_rate_date cannot have surrounding whitespace".to_string(),
        ));
    }
    Date::strptime("%Y-%m-%d", value)
        .ok()
        .filter(|date| date.to_string() == value)
        .ok_or_else(|| {
            EcbError::InvalidRateSelection(
                "specific_rate_date must use YYYY-MM-DD".to_string(),
            )
        })
}

fn reject_specific_date(date: Option<Date>) -> Result<(), EcbError> {
    if date.is_some() {
        Err(EcbError::InvalidRateSelection(
            "specific_rate_date is allowed only with SPECIFIC_PUBLICATION_DATE".to_string(),
        ))
    } else {
        Ok(())
    }
}

fn require_reason(reason: &str, choice: &str) -> Result<(), EcbError> {
    if reason.is_empty() {
        Err(EcbError::InvalidRateSelection(format!(
            "reason is required for {choice}"
        )))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_types::money::money_from_decimal;
    use crate::ecb::required_publication_date;
    use jiff::civil::date;
    use rust_decimal_macros::dec;
    use sqlx::postgres::PgPoolOptions;

    fn selection(
        date_rule: ExchangeRateDateRule,
        source: ExchangeRateSource,
    ) -> ExchangeRateSelection {
        ExchangeRateSelection {
            date_rule: date_rule as i32,
            source: source as i32,
            specific_rate_date: None,
            manual_units_per_pivot: None,
            reason: String::new(),
        }
    }

    #[test]
    fn absent_selection_is_previous_publication_ecb() {
        let resolved = resolve_exchange_rate_selection(None, date(2026, 8, 13)).unwrap();
        assert_eq!(resolved.date_rule(), ExchangeRateDateRule::PreviousPublication);
        assert_eq!(resolved.source(), ExchangeRateSource::Official);
        assert_eq!(
            resolved.context,
            EcbConversionContext::OrdinaryTransaction {
                transaction_date: date(2026, 8, 13),
            }
        );
    }

    #[test]
    fn on_or_before_can_use_a_saved_custom_rate() {
        let resolved = resolve_exchange_rate_selection(
            Some(selection(
                ExchangeRateDateRule::OnOrBeforeDate,
                ExchangeRateSource::SavedCustom,
            )),
            date(2026, 8, 13),
        )
        .unwrap();
        assert_eq!(resolved.source(), ExchangeRateSource::SavedCustom);
        assert_eq!(
            resolved.context,
            EcbConversionContext::FinancialStatement {
                statement_date: date(2026, 8, 13),
            }
        );
    }

    #[test]
    fn specific_publication_requires_a_date_and_reason() {
        let missing = selection(
            ExchangeRateDateRule::SpecificPublicationDate,
            ExchangeRateSource::Official,
        );
        assert!(resolve_exchange_rate_selection(Some(missing), date(2026, 8, 13)).is_err());

        let mut valid = selection(
            ExchangeRateDateRule::SpecificPublicationDate,
            ExchangeRateSource::Official,
        );
        valid.specific_rate_date = Some("2026-08-12".to_string());
        valid.reason = "contract requires this publication".to_string();
        let resolved =
            resolve_exchange_rate_selection(Some(valid), date(2026, 8, 13)).unwrap();
        assert_eq!(
            required_publication_date(resolved.context).unwrap(),
            date(2026, 8, 12)
        );
    }

    #[test]
    fn manual_rate_requires_an_effective_date_positive_rate_and_reason() {
        let mut manual = selection(
            ExchangeRateDateRule::SpecificPublicationDate,
            ExchangeRateSource::Manual,
        );
        manual.specific_rate_date = Some("2026-08-12".to_string());
        manual.manual_units_per_pivot = Some("2.5".to_string());
        manual.reason = "documented statutory exception".to_string();
        let resolved =
            resolve_exchange_rate_selection(Some(manual), date(2026, 8, 13)).unwrap();
        assert_eq!(resolved.manual_units_per_pivot, Some(dec!(2.5)));
        assert_eq!(resolved.source(), ExchangeRateSource::Manual);

        let mut invalid = selection(
            ExchangeRateDateRule::SpecificPublicationDate,
            ExchangeRateSource::Manual,
        );
        invalid.specific_rate_date = Some("2026-08-12".to_string());
        invalid.manual_units_per_pivot = Some("0".to_string());
        invalid.reason = "exception".to_string();
        assert!(resolve_exchange_rate_selection(Some(invalid), date(2026, 8, 13)).is_err());
    }

    #[tokio::test]
    async fn manual_rate_is_rejected_for_eur_before_database_access() {
        let mut manual = selection(
            ExchangeRateDateRule::SpecificPublicationDate,
            ExchangeRateSource::Manual,
        );
        manual.specific_rate_date = Some("2026-08-12".to_string());
        manual.manual_units_per_pivot = Some("2.5".to_string());
        manual.reason = "exception".to_string();
        let resolved =
            resolve_exchange_rate_selection(Some(manual), date(2026, 8, 13)).unwrap();
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://unused:unused@localhost/unused")
            .unwrap();

        let error = convert_to_eur_with_selection(
            &pool,
            "unused",
            money_from_decimal(dec!(10), "EUR").unwrap(),
            resolved,
        )
        .await
        .expect_err("manual selection for EUR must be rejected");

        assert!(matches!(error, EcbError::InvalidRateSelection(_)));
    }
}
