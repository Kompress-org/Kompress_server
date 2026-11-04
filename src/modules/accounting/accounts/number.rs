const MAX_ACCOUNT_NUMBER_LENGTH: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AccountNumber(String);

impl AccountNumber {
    pub fn parse(value: &str) -> Result<Self, String> {
        if value.is_empty() {
            return Err(crate::i18n::text("server-account-number-empty"));
        }
        if !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(crate::i18n::text("server-account-number-invalid-digits"));
        }
        if value.len() > MAX_ACCOUNT_NUMBER_LENGTH {
            return Err(crate::i18n::text_args(
                "server-account-number-too-long",
                &[("v0", MAX_ACCOUNT_NUMBER_LENGTH.to_string())],
            ));
        }
        Ok(Self(value.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn prefixes(&self) -> impl Iterator<Item = &str> {
        (1..self.0.len()).rev().map(|length| &self.0[..length])
    }

    pub fn is_under(&self, prefix: &AccountNumber) -> bool {
        self.0.starts_with(prefix.as_str())
    }
}

impl std::fmt::Display for AccountNumber {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl sqlx::Type<sqlx::Postgres> for AccountNumber {
    fn type_info() -> sqlx::postgres::PgTypeInfo {
        <String as sqlx::Type<sqlx::Postgres>>::type_info()
    }

    fn compatible(ty: &sqlx::postgres::PgTypeInfo) -> bool {
        <String as sqlx::Type<sqlx::Postgres>>::compatible(ty)
    }
}

impl<'r> sqlx::Decode<'r, sqlx::Postgres> for AccountNumber {
    fn decode(value: sqlx::postgres::PgValueRef<'r>) -> Result<Self, sqlx::error::BoxDynError> {
        let value = <String as sqlx::Decode<sqlx::Postgres>>::decode(value)?;
        Self::parse(&value).map_err(Into::into)
    }
}

impl<'q> sqlx::Encode<'q, sqlx::Postgres> for AccountNumber {
    fn encode_by_ref(&self, buffer: &mut sqlx::postgres::PgArgumentBuffer) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
        <String as sqlx::Encode<sqlx::Postgres>>::encode_by_ref(&self.0, buffer)
    }
}

#[cfg(test)]
mod tests {
    use super::AccountNumber;

    #[test]
    fn accepts_ascii_digit_numbers_and_preserves_their_text() {
        for value in [
            "0",
            "1",
            "123104",
            "000",
            "01234567890123456789012345678901",
        ] {
            let number = AccountNumber::parse(value).unwrap();

            assert_eq!(number.as_str(), value);
            assert_eq!(number.to_string(), value);
        }
    }

    #[test]
    fn preserves_distinct_leading_zeros_and_text_ordering() {
        let padded = AccountNumber::parse("013").unwrap();
        let unpadded = AccountNumber::parse("13").unwrap();

        assert_eq!(padded.as_str(), "013");
        assert_ne!(padded, unpadded);
        assert!(padded < unpadded);
        assert!(AccountNumber::parse("10").unwrap() < AccountNumber::parse("2").unwrap());
    }

    #[test]
    fn rejects_empty_non_ascii_digit_and_overlong_numbers() {
        for value in ["", "12/34", "12a", " 12", "12 ", "١٢", "-1", "12\n", "１２"] {
            assert!(AccountNumber::parse(value).is_err(), "accepted {value:?}");
        }
        assert!(AccountNumber::parse(&"1".repeat(33)).is_err());
    }

    #[test]
    fn yields_strict_prefixes_from_longest_to_shortest() {
        let number = AccountNumber::parse("123104").unwrap();

        assert_eq!(
            number.prefixes().collect::<Vec<_>>(),
            ["12310", "1231", "123", "12", "1"]
        );
        assert_eq!(AccountNumber::parse("1").unwrap().prefixes().count(), 0);
        assert_eq!(
            AccountNumber::parse("013")
                .unwrap()
                .prefixes()
                .collect::<Vec<_>>(),
            ["01", "0"]
        );
    }

    #[test]
    fn matches_exact_numbers_and_digit_prefixes() {
        for (value, prefix, expected) in [
            ("2212", "2212", true),
            ("2212", "221", true),
            ("221", "2212", false),
            ("2212", "222", false),
            ("013", "01", true),
            ("13", "01", false),
        ] {
            let number = AccountNumber::parse(value).unwrap();
            let prefix = AccountNumber::parse(prefix).unwrap();

            assert_eq!(
                number.is_under(&prefix),
                expected,
                "{number} under {prefix}"
            );
        }
    }
}
