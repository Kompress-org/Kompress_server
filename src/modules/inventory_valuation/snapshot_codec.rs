use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

use crate::column_types::money::{
    IsoMoney, format_decimal, parse_decimal_exact, require_iso_currency_code,
};

pub(super) mod decimal {
    use super::*;
    use rust_decimal::Decimal;

    pub fn serialize<S: Serializer>(value: &Decimal, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&format_decimal(value))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
        let value = String::deserialize(deserializer)?;
        parse_decimal_exact(&value).map_err(D::Error::custom)
    }
}

pub(super) mod currency {
    use super::*;
    use rusty_money::iso::Currency;

    pub fn serialize<S: Serializer>(value: &&Currency, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(value.iso_alpha_code)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<&'static Currency, D::Error> {
        let value = String::deserialize(deserializer)?;
        require_iso_currency_code(&value).map_err(D::Error::custom)
    }
}

pub(crate) mod money {
    use super::*;

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Amount {
        #[serde(with = "decimal")]
        amount: rust_decimal::Decimal,
        #[serde(with = "currency")]
        currency: &'static rusty_money::iso::Currency,
    }

    pub fn serialize<S: Serializer>(value: &IsoMoney, serializer: S) -> Result<S::Ok, S::Error> {
        Amount {
            amount: *value.amount(),
            currency: value.currency(),
        }
        .serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<IsoMoney, D::Error> {
        let value = Amount::deserialize(deserializer)?;
        let money = IsoMoney::from_decimal(value.amount, value.currency);
        super::super::allocation::validate_amount(money.abs()).map_err(D::Error::custom)?;
        Ok(money)
    }
}

macro_rules! temporal {
    ($module:ident, $type:ty) => {
        pub(super) mod $module {
            use super::*;

            pub fn serialize<S: Serializer>(
                value: &$type,
                serializer: S,
            ) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&value.to_string())
            }

            pub fn deserialize<'de, D: Deserializer<'de>>(
                deserializer: D,
            ) -> Result<$type, D::Error> {
                let value = String::deserialize(deserializer)?;
                value.parse().map_err(D::Error::custom)
            }
        }
    };
}

temporal!(date, jiff::civil::Date);
temporal!(instant, jiff::Timestamp);
