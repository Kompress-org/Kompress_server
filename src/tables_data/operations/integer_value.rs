//! Exact integers from protobuf values.
//!
//! A protobuf `NumberValue` is an f64, which holds every integer only up to
//! 2^53 - 1. BIGINT accepts numbers inside that range and decimal strings for
//! the full i64 range; INTEGER accepts numbers inside the i32 range.

use prost_types::value::Kind;
use tonic::Status;

/// The largest integer an f64 represents together with all its neighbours.
pub(crate) const MAX_EXACT_NUMBER: f64 = 9_007_199_254_740_991.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BigintError {
    NotWhole,
    BeyondExactNumber,
    InvalidString,
    WrongKind,
}

/// Reads a non-null BIGINT value without ever passing through a lossy f64.
pub(crate) fn exact_bigint(kind: &Kind) -> Result<i64, BigintError> {
    match kind {
        Kind::NumberValue(value) => {
            if value.fract() != 0.0 {
                return Err(BigintError::NotWhole);
            }
            if value.abs() > MAX_EXACT_NUMBER {
                return Err(BigintError::BeyondExactNumber);
            }
            Ok(*value as i64)
        }
        Kind::StringValue(value) => value.parse().map_err(|_| BigintError::InvalidString),
        _ => Err(BigintError::WrongKind),
    }
}

/// A BIGINT column value, with the request diagnostics for `column`.
pub(crate) fn bigint_column(kind: &Kind, column: &str) -> Result<i64, Status> {
    exact_bigint(kind).map_err(|error| {
        let key = match error {
            BigintError::NotWhole => "server-template-26e2ca47e576",
            BigintError::BeyondExactNumber => "server-template-547344e615b9",
            BigintError::InvalidString => "server-template-5feb70c6d5e3",
            BigintError::WrongKind => "server-template-5d37957c5210",
        };
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            key,
            &[("v0", column.to_string())],
        )
    })
}

/// An INTEGER column value, with the request diagnostics for `column`.
pub(crate) fn integer_column(kind: &Kind, column: &str) -> Result<i32, Status> {
    let status = |key| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            key,
            &[("v0", column.to_string())],
        )
    };
    let Kind::NumberValue(value) = kind else {
        return Err(status("server-template-c8f2fc259147"));
    };
    if value.fract() != 0.0 {
        return Err(status("server-template-26e2ca47e576"));
    }
    if *value < f64::from(i32::MIN) || *value > f64::from(i32::MAX) {
        return Err(status("server-template-304fe1852d2d"));
    }
    Ok(*value as i32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number(value: f64) -> Kind {
        Kind::NumberValue(value)
    }

    fn string(value: &str) -> Kind {
        Kind::StringValue(value.to_string())
    }

    #[test]
    fn bigint_numbers_stop_at_the_exact_f64_range() {
        assert_eq!(
            exact_bigint(&number(MAX_EXACT_NUMBER)),
            Ok(9_007_199_254_740_991)
        );
        assert_eq!(
            exact_bigint(&number(-MAX_EXACT_NUMBER)),
            Ok(-9_007_199_254_740_991)
        );
        assert_eq!(
            exact_bigint(&number(9_007_199_254_740_992.0)),
            Err(BigintError::BeyondExactNumber)
        );
        assert_eq!(exact_bigint(&number(1.5)), Err(BigintError::NotWhole));
        assert_eq!(exact_bigint(&number(f64::NAN)), Err(BigintError::NotWhole));
        assert_eq!(
            exact_bigint(&number(f64::INFINITY)),
            Err(BigintError::NotWhole)
        );
    }

    #[test]
    fn bigint_strings_cover_the_full_i64_range() {
        assert_eq!(
            exact_bigint(&string("9007199254740993")),
            Ok(9_007_199_254_740_993)
        );
        assert_eq!(exact_bigint(&string(&i64::MAX.to_string())), Ok(i64::MAX));
        assert_eq!(exact_bigint(&string(&i64::MIN.to_string())), Ok(i64::MIN));
        assert_eq!(
            exact_bigint(&string("9223372036854775808")),
            Err(BigintError::InvalidString)
        );
        assert_eq!(
            exact_bigint(&string("1.0")),
            Err(BigintError::InvalidString)
        );
        assert_eq!(
            exact_bigint(&Kind::BoolValue(true)),
            Err(BigintError::WrongKind)
        );
    }

    #[test]
    fn integer_numbers_obey_the_i32_range() {
        assert_eq!(
            integer_column(&number(f64::from(i32::MAX)), "c").unwrap(),
            i32::MAX
        );
        assert_eq!(
            integer_column(&number(f64::from(i32::MIN)), "c").unwrap(),
            i32::MIN
        );
        for value in [2_147_483_648.0, -2_147_483_649.0, 0.5, f64::NAN] {
            assert_eq!(
                integer_column(&number(value), "c").unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
        assert!(integer_column(&string("1"), "c").is_err());
    }
}
