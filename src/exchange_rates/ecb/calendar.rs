use std::collections::HashSet;

use jiff::{
    ToSpan,
    civil::{Date, Weekday},
};

use super::ExchangeRateError;

pub fn ecb_history_start() -> Date {
    match Date::new(1999, 1, 4) {
        Ok(date) => date,
        Err(_) => Date::MIN,
    }
}

pub fn is_target_business_day(date: Date) -> bool {
    if date < ecb_history_start() || matches!(date.weekday(), Weekday::Saturday | Weekday::Sunday) {
        return false;
    }

    if date.year() == 1999 {
        return !matches!((date.month(), date.day()), (1, 1) | (12, 25) | (12, 31));
    }

    if matches!(
        (date.month(), date.day()),
        (1, 1) | (5, 1) | (12, 25) | (12, 26)
    ) {
        return false;
    }

    let easter = easter_sunday(date.year());
    let good_friday = easter.checked_sub(2.days()).ok();
    let easter_monday = easter.checked_add(1.day()).ok();
    if Some(date) == good_friday || Some(date) == easter_monday {
        return false;
    }

    !(date.year() == 2001 && date.month() == 12 && date.day() == 31)
}

pub fn expected_publication_dates(
    from: Date,
    through: Date,
) -> Result<HashSet<Date>, ExchangeRateError> {
    if from > through || from < ecb_history_start() {
        return Err(ExchangeRateError::InvalidDateRange { from, through });
    }

    let mut dates = HashSet::new();
    let mut current = from;
    loop {
        if is_target_business_day(current) {
            dates.insert(current);
        }
        if current == through {
            break;
        }
        current = current
            .tomorrow()
            .map_err(|_| ExchangeRateError::InvalidDateRange { from, through })?;
    }
    Ok(dates)
}

pub fn latest_target_business_day_on_or_before(date: Date) -> Result<Date, ExchangeRateError> {
    let mut candidate = date;
    while !is_target_business_day(candidate) {
        candidate = candidate
            .yesterday()
            .map_err(|_| ExchangeRateError::InvalidDateRange {
                from: ecb_history_start(),
                through: date,
            })?;
        if candidate < ecb_history_start() {
            return Err(ExchangeRateError::InvalidDateRange {
                from: ecb_history_start(),
                through: date,
            });
        }
    }
    Ok(candidate)
}

/// The first publication day strictly after `date`. Where
/// [`latest_target_business_day_on_or_before`] answers "which publication does
/// this date use", this answers "when does that stop being the answer", which
/// is what turns coverage into a range of postable dates.
pub fn next_target_business_day_after(date: Date) -> Result<Date, ExchangeRateError> {
    let mut candidate = date;
    loop {
        candidate = candidate
            .tomorrow()
            .map_err(|_| ExchangeRateError::InvalidDateRange {
                from: date,
                through: Date::MAX,
            })?;
        if is_target_business_day(candidate) {
            return Ok(candidate);
        }
    }
}

fn easter_sunday(year: i16) -> Date {
    let numeric_year = i32::from(year);
    let a = numeric_year % 19;
    let b = numeric_year / 100;
    let c = numeric_year % 100;
    let d = b / 4;
    let e = b % 4;
    let f = (b + 8) / 25;
    let g = (b - f + 1) / 3;
    let h = (19 * a + b - d - g + 15) % 30;
    let i = c / 4;
    let k = c % 4;
    let l = (32 + 2 * e + 2 * i - h - k) % 7;
    let m = (a + 11 * h + 22 * l) / 451;
    let month = (h + l - 7 * m + 114) / 31;
    let day = ((h + l - 7 * m + 114) % 31) + 1;
    let (Ok(month), Ok(day)) = (i8::try_from(month), i8::try_from(day)) else {
        return Date::MAX;
    };
    Date::new(year, month, day).unwrap_or(Date::MAX)
}

#[cfg(test)]
mod tests {
    use jiff::civil::date;

    use super::*;

    #[test]
    fn historical_target_exceptions_are_preserved() {
        assert!(is_target_business_day(date(1999, 4, 2)));
        assert!(!is_target_business_day(date(1999, 12, 31)));
        assert!(!is_target_business_day(date(2001, 12, 31)));
    }

    #[test]
    fn modern_target_closings_are_excluded() {
        assert!(!is_target_business_day(date(2026, 4, 3)));
        assert!(!is_target_business_day(date(2026, 4, 6)));
        assert!(is_target_business_day(date(2026, 4, 7)));
    }

    /// The day after a Wednesday publication is the next one; the day after a
    /// Friday's is Monday, and Easter pushes it further still. This is what
    /// widens the postable range over a closure.
    #[test]
    fn the_next_publication_day_skips_closures() {
        assert_eq!(
            next_target_business_day_after(date(2026, 8, 12)).unwrap(),
            date(2026, 8, 13)
        );
        assert_eq!(
            next_target_business_day_after(date(2026, 8, 14)).unwrap(),
            date(2026, 8, 17)
        );
        // Maundy Thursday 2026-04-02: Good Friday and Easter Monday are shut.
        assert_eq!(
            next_target_business_day_after(date(2026, 4, 2)).unwrap(),
            date(2026, 4, 7)
        );
    }
}
