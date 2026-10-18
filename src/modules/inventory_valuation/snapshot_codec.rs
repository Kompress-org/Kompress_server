use serde::{Deserialize, Deserializer, Serializer, de::Error};

use crate::column_types::money::require_iso_currency_code;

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
