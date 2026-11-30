//! How long a record is kept: until a requested day, or ten years from the
//! day it was archived.

use jiff::ToSpan;
use jiff::civil::Date;
use tonic::Status;

use super::invalid_entry;

pub(crate) const DEFAULT_RETENTION_YEARS: i16 = 10;

/// Ten years from `today`; a leap day ends on the 28th of February.
pub(crate) fn default_retain_until(today: Date) -> Result<Date, Status> {
    today
        .checked_add(DEFAULT_RETENTION_YEARS.years())
        .map_err(crate::error::internal)
}

/// A requested `YYYY-MM-DD` day, `None` when left empty.
pub(crate) fn parse_optional(input: &str, today: Date) -> Result<Option<Date>, Status> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let date = trimmed
        .parse::<Date>()
        .ok()
        .filter(|date| date.to_string() == trimmed)
        .ok_or_else(|| {
            invalid_entry(format!("retain_until '{trimmed}' is not a YYYY-MM-DD date"))
        })?;
    not_past(date, today).map(Some)
}

/// The day a record archived `today` is kept until.
pub(crate) fn resolve(requested: Option<Date>, today: Date) -> Result<Date, Status> {
    match requested {
        Some(date) => not_past(date, today),
        None => default_retain_until(today),
    }
}

fn not_past(date: Date, today: Date) -> Result<Date, Status> {
    if date < today {
        return Err(invalid_entry("retain_until cannot be in the past"));
    }
    Ok(date)
}

#[cfg(test)]
mod tests {
    use jiff::civil::date;

    use super::*;

    const TODAY: Date = date(2026, 11, 30);

    #[test]
    fn empty_input_falls_back_to_ten_years() {
        assert_eq!(parse_optional("  ", TODAY).unwrap(), None);
        assert_eq!(resolve(None, TODAY).unwrap(), date(2036, 11, 30));
    }

    #[test]
    fn today_and_future_days_are_kept() {
        assert_eq!(
            parse_optional(" 2045-12-31 ", TODAY).unwrap(),
            Some(date(2045, 12, 31))
        );
        assert_eq!(parse_optional("2026-11-30", TODAY).unwrap(), Some(TODAY));
        assert_eq!(resolve(Some(TODAY), TODAY).unwrap(), TODAY);
    }

    #[test]
    fn past_and_malformed_days_are_rejected() {
        for input in [
            "2026-11-29",
            "not-a-date",
            "2026-02-30",
            "2045-12-31T00:00",
            "20451231",
        ] {
            let error = parse_optional(input, TODAY).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{input}");
        }
        let error = resolve(Some(date(2000, 1, 1)), TODAY).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn a_leap_day_is_kept_until_the_end_of_february() {
        assert_eq!(
            default_retain_until(date(2028, 2, 29)).unwrap(),
            date(2038, 2, 28)
        );
    }
}
