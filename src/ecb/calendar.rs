use std::collections::HashSet;

use chrono::{Datelike, Days, NaiveDate, Weekday};

use super::EcbError;

pub fn ecb_history_start() -> NaiveDate {
    match NaiveDate::from_ymd_opt(1999, 1, 4) {
        Some(date) => date,
        None => NaiveDate::MIN,
    }
}

pub fn is_target_business_day(date: NaiveDate) -> bool {
    if date < ecb_history_start() || matches!(date.weekday(), Weekday::Sat | Weekday::Sun) {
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
    let good_friday = easter.checked_sub_days(Days::new(2));
    let easter_monday = easter.checked_add_days(Days::new(1));
    if Some(date) == good_friday || Some(date) == easter_monday {
        return false;
    }

    !(date.year() == 2001 && date.month() == 12 && date.day() == 31)
}

pub fn expected_publication_dates(
    from: NaiveDate,
    through: NaiveDate,
) -> Result<HashSet<NaiveDate>, EcbError> {
    if from > through || from < ecb_history_start() {
        return Err(EcbError::InvalidDateRange { from, through });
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
            .succ_opt()
            .ok_or(EcbError::InvalidDateRange { from, through })?;
    }
    Ok(dates)
}

pub fn latest_target_business_day_on_or_before(date: NaiveDate) -> Result<NaiveDate, EcbError> {
    let mut candidate = date;
    while !is_target_business_day(candidate) {
        candidate = candidate.pred_opt().ok_or(EcbError::InvalidDateRange {
            from: ecb_history_start(),
            through: date,
        })?;
        if candidate < ecb_history_start() {
            return Err(EcbError::InvalidDateRange {
                from: ecb_history_start(),
                through: date,
            });
        }
    }
    Ok(candidate)
}

fn easter_sunday(year: i32) -> NaiveDate {
    let a = year % 19;
    let b = year / 100;
    let c = year % 100;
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
    NaiveDate::from_ymd_opt(year, month as u32, day as u32).unwrap_or(NaiveDate::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_target_exceptions_are_preserved() {
        assert!(is_target_business_day(
            NaiveDate::from_ymd_opt(1999, 4, 2).unwrap()
        ));
        assert!(!is_target_business_day(
            NaiveDate::from_ymd_opt(1999, 12, 31).unwrap()
        ));
        assert!(!is_target_business_day(
            NaiveDate::from_ymd_opt(2001, 12, 31).unwrap()
        ));
    }

    #[test]
    fn modern_target_closings_are_excluded() {
        assert!(!is_target_business_day(
            NaiveDate::from_ymd_opt(2026, 4, 3).unwrap()
        ));
        assert!(!is_target_business_day(
            NaiveDate::from_ymd_opt(2026, 4, 6).unwrap()
        ));
        assert!(is_target_business_day(
            NaiveDate::from_ymd_opt(2026, 4, 7).unwrap()
        ));
    }
}
