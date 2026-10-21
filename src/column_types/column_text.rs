use sqlx::Row;
use sqlx::postgres::PgRow;
use tonic::Status;

use super::money::{format_decimal, money_from_decimal, money_text};
use super::stored_decimal;
use super::temporal::{InstantText, TemporalType, read_temporal_text};

/// Whether a row reader must select this column as its native value instead
/// of casting it to TEXT, so `column_text` can decode it.
pub(crate) fn reads_natively(field_type: &str) -> bool {
    TemporalType::parse(field_type).is_ok() || is_numeric(field_type)
}

/// Money and numeric columns are both stored as NUMERIC.
fn is_numeric(field_type: &str) -> bool {
    crate::table_definition::models::map_field_type(field_type)
        .is_ok_and(|kind| kind.starts_with("NUMERIC"))
}

/// A column value as text, or empty for null. Every row reader turns columns
/// into text through this, so one value has one spelling: money is padded to
/// its currency's decimals (`10.5` EUR is `10.50`). A column without a
/// `field_type` is read as plain text.
pub(crate) fn column_text(
    row: &PgRow,
    alias: &str,
    label: &str,
    field_type: Option<&str>,
    currency: Option<&str>,
    instants: InstantText<'_>,
) -> Result<String, Status> {
    let read_error =
        |error| crate::error::internal(format!("Failed to read column '{label}': {error}"));
    let Some(field_type) = field_type.filter(|field_type| reads_natively(field_type)) else {
        return row
            .try_get::<Option<String>, _>(alias)
            .map(Option::unwrap_or_default)
            .map_err(read_error);
    };
    if let Ok(temporal_type) = TemporalType::parse(field_type) {
        return read_temporal_text(row, alias, temporal_type, instants);
    }
    let Some(amount) = stored_decimal::read_optional(row, alias).map_err(read_error)? else {
        return Ok(String::new());
    };
    if !field_type.eq_ignore_ascii_case("money") {
        return Ok(format_decimal(&amount));
    }
    let currency = currency.ok_or_else(|| {
        crate::error::internal(format!("MONEY column '{label}' is missing its currency"))
    })?;
    money_from_decimal(amount, currency)
        .map(|money| money_text(&money))
        .map_err(crate::error::internal)
}
