use rust_decimal::Decimal;
use sqlx::PgPool;

use crate::shared::money::IsoMoney;
use super::{
    ConversionRate, EcbConversionContext, EcbCurrency, EcbError, EurConversion, custom_rate_on,
    ecb_observation_on, required_publication_date,
};

pub const ECB_DETERMINATION_METHOD: &str = "ecb_reference_rate";
pub const CUSTOM_DETERMINATION_METHOD: &str = "custom_rate";
pub const EUR_DETERMINATION_METHOD: &str = "already_eur";
pub const NO_ROUNDING_METHOD: &str = "none";

/// Which rate a caller is asking for. Entering a rate into the profile's table makes it
/// *available*; it takes effect only where a posting asks for it, so two accounting cases
/// on the same day can be converted differently and deliberately.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum RequestedRate {
    /// The official ECB reference rate for the required publication date.
    #[default]
    EcbReference,
    /// The profile's own rate for that same date, which must already be entered.
    CustomEntry,
}

impl RequestedRate {
    pub fn from_use_custom_rate(use_custom_rate: bool) -> Self {
        if use_custom_rate {
            Self::CustomEntry
        } else {
            Self::EcbReference
        }
    }
}

/// The single door every conversion goes through, for posting and for preview alike.
///
/// The context decides which publication date the conversion is entitled to, and
/// `requested` decides who supplies the rate for it. Neither choice is inferred: a
/// posting that asks for nothing gets the official rate even where the profile has a rate
/// of its own for that day, and a posting that asks for the profile's rate is refused if
/// none was entered rather than quietly falling back. Nothing here reaches for a
/// neighbouring date on the user's behalf.
pub async fn convert_to_eur(
    pool: &PgPool,
    profile_name: &str,
    original_money: IsoMoney,
    context: EcbConversionContext,
    requested: RequestedRate,
) -> Result<EurConversion, EcbError> {
    let currency = EcbCurrency::from_iso(original_money.currency());
    // Euro input is not converted at all, so it needs neither a profile's rates nor ECB
    // coverage. Checking either would make a euro posting fail over configuration that
    // could not have affected its outcome.
    if currency.is_eur() {
        return Ok(EurConversion {
            original_money,
            eur_money: original_money,
            context,
            rate: ConversionRate::AlreadyEur,
        });
    }

    let rate_date = required_publication_date(context)?;
    let rate = match requested {
        RequestedRate::EcbReference => ConversionRate::Ecb(
            ecb_observation_on(pool, rate_date, currency, context.anchor_date()).await?,
        ),
        // A hand-entered rate is the user's own evidence, so it does not additionally
        // require the ECB import to have covered that date.
        RequestedRate::CustomEntry => ConversionRate::Custom(
            custom_rate_on(pool, profile_name, currency, rate_date)
                .await?
                .ok_or_else(|| EcbError::CustomRateNotEntered {
                    currency: currency.code().to_string(),
                    date: rate_date,
                })?,
        ),
    };
    let units_per_eur = match &rate {
        ConversionRate::Ecb(observation) => observation.units_per_eur,
        ConversionRate::Custom(custom) => custom.units_per_eur,
        ConversionRate::AlreadyEur => unreachable!("euro input returned above"),
    };

    let eur_money = convert_foreign_money_to_eur(original_money, units_per_eur)?;
    Ok(EurConversion {
        original_money,
        eur_money,
        context,
        rate,
    })
}

pub(crate) fn convert_foreign_money_to_eur(
    money: IsoMoney,
    units_per_eur: Decimal,
) -> Result<IsoMoney, EcbError> {
    EcbCurrency::from_iso(money.currency()).checked_eur_money(money, units_per_eur)
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use rusty_money::Money;

    use super::*;

    fn money(code: &str, amount: Decimal) -> IsoMoney {
        Money::from_decimal(amount, EcbCurrency::from_user_input(code).unwrap().as_iso())
    }

    #[test]
    fn periodic_rate_preserves_available_decimal_precision() {
        assert_eq!(
            *convert_foreign_money_to_eur(money("USD", dec!(100)), dec!(1.08))
                .unwrap()
                .amount(),
            dec!(92.59259259259259259259259259)
        );
    }

    #[test]
    fn conversion_does_not_round_to_eur_cents() {
        assert_eq!(
            *convert_foreign_money_to_eur(money("USD", dec!(1)), dec!(8))
                .unwrap()
                .amount(),
            dec!(0.125)
        );
    }

    #[test]
    fn negative_amounts_convert_symmetrically() {
        assert_eq!(
            *convert_foreign_money_to_eur(money("USD", dec!(-100)), dec!(2))
                .unwrap()
                .amount(),
            dec!(-50)
        );
    }

    #[test]
    fn overflowing_division_returns_an_error() {
        let huge = Decimal::MAX;
        assert!(matches!(
            convert_foreign_money_to_eur(money("GBP", huge), dec!(0.86)),
            Err(EcbError::ArithmeticOverflow)
        ));
    }

    #[test]
    fn zero_rate_returns_an_error() {
        assert!(matches!(
            convert_foreign_money_to_eur(money("USD", dec!(100)), Decimal::ZERO),
            Err(EcbError::ArithmeticOverflow)
        ));
    }
}
