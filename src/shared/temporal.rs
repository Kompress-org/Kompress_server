use jiff::{civil, tz::TimeZone, SignedDuration, Span, Timestamp};
use jiff_sqlx::ToSqlx;
use sqlx::postgres::{types::PgInterval, PgArguments};
use sqlx::Arguments;
use tonic::Status;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemporalKind {
    Instant,
    UserDateTime,
    RawDateTime,
    Date,
    Time,
    Duration,
    Period,
}

pub enum SqlxTemporalValue {
    Timestamp(jiff_sqlx::Timestamp),
    DateTime(jiff_sqlx::DateTime),
    Date(jiff_sqlx::Date),
    Time(jiff_sqlx::Time),
    Interval(PgInterval),
}

impl SqlxTemporalValue {
    pub fn add_to(self, arguments: &mut PgArguments) -> Result<(), sqlx::error::BoxDynError> {
        match self {
            Self::Timestamp(value) => arguments.add(value),
            Self::DateTime(value) => arguments.add(value),
            Self::Date(value) => arguments.add(value),
            Self::Time(value) => arguments.add(value),
            Self::Interval(value) => arguments.add(value),
        }
    }
}

impl TemporalKind {
    pub fn parse(field_type: &str) -> Result<Self, Status> {
        match field_type.to_ascii_lowercase().as_str() {
            "instant" => Ok(Self::Instant),
            "user_datetime" => Ok(Self::UserDateTime),
            "raw_datetime" => Ok(Self::RawDateTime),
            "date" => Ok(Self::Date),
            "time" => Ok(Self::Time),
            "duration" => Ok(Self::Duration),
            "period" => Ok(Self::Period),
            _ => Err(Status::invalid_argument(format!(
                "Invalid temporal field type: {}",
                field_type
            ))),
        }
    }

    pub fn sql_type(self) -> &'static str {
        match self {
            Self::Instant | Self::UserDateTime => "TIMESTAMPTZ",
            Self::RawDateTime => "TIMESTAMP",
            Self::Date => "DATE",
            Self::Time => "TIME",
            Self::Duration | Self::Period => "INTERVAL",
        }
    }

    pub fn source_timezone(self, user_timezone: &str) -> Option<String> {
        matches!(self, Self::UserDateTime).then(|| user_timezone.to_string())
    }
}

pub fn validate_timezone(timezone: &str) -> Result<TimeZone, Status> {
    if timezone.trim().is_empty() {
        return Err(Status::invalid_argument("Timezone cannot be empty"));
    }

    TimeZone::get(timezone)
        .map_err(|_| Status::invalid_argument(format!("Invalid IANA timezone: {}", timezone)))
}

fn require_postgres_precision(nanoseconds: i64, value_name: &str) -> Result<(), Status> {
    if nanoseconds % 1_000 != 0 {
        return Err(Status::invalid_argument(format!(
            "{} has sub-microsecond precision, but PostgreSQL stores only microseconds",
            value_name
        )));
    }
    Ok(())
}

fn parse_civil_date(value: &str, value_name: &str) -> Result<civil::Date, Status> {
    if value.contains('T')
        || value.contains(' ')
        || value.contains('[')
        || value.contains(']')
        || value.contains('+')
    {
        return Err(Status::invalid_argument(format!(
            "{} must contain only a calendar date",
            value_name
        )));
    }
    value.parse::<civil::Date>().map_err(|error| {
        Status::invalid_argument(format!("Invalid {}: {}", value_name.to_lowercase(), error))
    })
}

fn parse_civil_time(value: &str, value_name: &str) -> Result<civil::Time, Status> {
    if value.contains('T')
        || value.contains(' ')
        || value.contains('[')
        || value.contains(']')
        || value.contains('+')
        || value.contains('-')
        || value.ends_with('Z')
        || value.ends_with('z')
    {
        return Err(Status::invalid_argument(format!(
            "{} must contain only a timezone-free time",
            value_name
        )));
    }
    value.parse::<civil::Time>().map_err(|error| {
        Status::invalid_argument(format!("Invalid {}: {}", value_name.to_lowercase(), error))
    })
}

fn parse_civil_datetime(value: &str, value_name: &str) -> Result<civil::DateTime, Status> {
    let separator = value.find('T').or_else(|| value.find(' ')).ok_or_else(|| {
        Status::invalid_argument(format!(
            "{} must contain a date and time separated by 'T' or a space",
            value_name
        ))
    })?;
    let (date, time_with_separator) = value.split_at(separator);
    let time = time_with_separator.get(1..).unwrap_or_default();
    if date.is_empty() || time.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{} must contain both a date and a time",
            value_name
        )));
    }

    let date = parse_civil_date(date, value_name)?;
    let time = parse_civil_time(time, value_name)?;
    Ok(civil::DateTime::from_parts(date, time))
}

fn parse_duration(value: &str) -> Result<PgInterval, Status> {
    let duration = value.parse::<SignedDuration>().map_err(|error| {
        Status::invalid_argument(format!(
            "Invalid duration; use elapsed time units from hours through nanoseconds: {}",
            error
        ))
    })?;
    require_postgres_precision(i64::from(duration.subsec_nanos()), "Duration")?;
    let microseconds = i64::try_from(duration.as_micros()).map_err(|_| {
        Status::invalid_argument("Duration is outside PostgreSQL INTERVAL range")
    })?;

    Ok(PgInterval {
        months: 0,
        days: 0,
        microseconds,
    })
}

fn parse_period(value: &str) -> Result<PgInterval, Status> {
    let period = value.parse::<Span>().map_err(|error| {
        Status::invalid_argument(format!(
            "Invalid period; use calendar units from years through days: {}",
            error
        ))
    })?;
    if period.get_hours() != 0
        || period.get_minutes() != 0
        || period.get_seconds() != 0
        || period.get_milliseconds() != 0
        || period.get_microseconds() != 0
        || period.get_nanoseconds() != 0
    {
        return Err(Status::invalid_argument(
            "Period accepts only calendar units: years, months, weeks, and days",
        ));
    }

    let months = i64::from(period.get_years())
        .checked_mul(12)
        .and_then(|years| years.checked_add(i64::from(period.get_months())))
        .and_then(|months| i32::try_from(months).ok())
        .ok_or_else(|| Status::invalid_argument("Period month component is too large"))?;
    let days = i64::from(period.get_weeks())
        .checked_mul(7)
        .and_then(|weeks| weeks.checked_add(i64::from(period.get_days())))
        .and_then(|days| i32::try_from(days).ok())
        .ok_or_else(|| Status::invalid_argument("Period day component is too large"))?;

    Ok(PgInterval {
        months,
        days,
        microseconds: 0,
    })
}

pub fn parse_for_sqlx(
    value: &str,
    kind: TemporalKind,
    user_timezone: &str,
) -> Result<SqlxTemporalValue, Status> {
    if value.is_empty() {
        return Err(Status::invalid_argument("Temporal value cannot be empty"));
    }

    match kind {
        TemporalKind::Instant => {
            let timestamp = value.parse::<Timestamp>().map_err(|error| {
                Status::invalid_argument(format!("Invalid instant: {}", error))
            })?;
            require_postgres_precision(
                i64::from(timestamp.subsec_nanosecond()),
                "Instant",
            )?;
            Ok(SqlxTemporalValue::Timestamp(timestamp.to_sqlx()))
        }
        TemporalKind::UserDateTime => {
            let timezone = validate_timezone(user_timezone)?;
            let local = parse_civil_datetime(value, "User datetime")?;
            require_postgres_precision(
                i64::from(local.subsec_nanosecond()),
                "User datetime",
            )?;
            let zoned = timezone
                .to_ambiguous_zoned(local)
                .unambiguous()
                .map_err(|error| {
                    Status::invalid_argument(format!(
                        "User datetime is ambiguous or does not exist in {}: {}",
                        user_timezone, error
                    ))
                })?;
            Ok(SqlxTemporalValue::Timestamp(zoned.timestamp().to_sqlx()))
        }
        TemporalKind::RawDateTime => {
            let datetime = parse_civil_datetime(value, "Raw datetime")?;
            require_postgres_precision(
                i64::from(datetime.subsec_nanosecond()),
                "Raw datetime",
            )?;
            Ok(SqlxTemporalValue::DateTime(datetime.to_sqlx()))
        }
        TemporalKind::Date => {
            let date = parse_civil_date(value, "Date")?;
            Ok(SqlxTemporalValue::Date(date.to_sqlx()))
        }
        TemporalKind::Time => {
            let time = parse_civil_time(value, "Time")?;
            require_postgres_precision(i64::from(time.subsec_nanosecond()), "Time")?;
            Ok(SqlxTemporalValue::Time(time.to_sqlx()))
        }
        TemporalKind::Duration => Ok(SqlxTemporalValue::Interval(parse_duration(value)?)),
        TemporalKind::Period => Ok(SqlxTemporalValue::Interval(parse_period(value)?)),
    }
}

pub fn add_null_for_sqlx(
    arguments: &mut PgArguments,
    kind: TemporalKind,
) -> Result<(), sqlx::error::BoxDynError> {
    match kind {
        TemporalKind::Instant | TemporalKind::UserDateTime => {
            arguments.add(None::<jiff_sqlx::Timestamp>)
        }
        TemporalKind::RawDateTime => arguments.add(None::<jiff_sqlx::DateTime>),
        TemporalKind::Date => arguments.add(None::<jiff_sqlx::Date>),
        TemporalKind::Time => arguments.add(None::<jiff_sqlx::Time>),
        TemporalKind::Duration | TemporalKind::Period => arguments.add(None::<PgInterval>),
    }
}

pub fn format_timestamp_for_user(
    timestamp: Timestamp,
    user_timezone: &str,
) -> Result<String, Status> {
    let timezone = validate_timezone(user_timezone)?;
    Ok(timestamp.to_zoned(timezone).to_string())
}

pub fn format_interval_for_kind(
    value: jiff_sqlx::Span,
    kind: TemporalKind,
) -> Result<String, Status> {
    let span = value.to_jiff();
    match kind {
        TemporalKind::Duration => {
            if span.get_months() != 0 || span.get_days() != 0 {
                return Err(Status::internal(
                    "Stored duration contains calendar components",
                ));
            }
            Ok(SignedDuration::from_micros(span.get_microseconds()).to_string())
        }
        TemporalKind::Period => {
            if span.get_microseconds() != 0 {
                return Err(Status::internal(
                    "Stored period contains elapsed-time components",
                ));
            }
            Ok(span.to_string())
        }
        _ => Err(Status::internal(
            "Non-interval temporal kind used for INTERVAL value",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        format_interval_for_kind, format_timestamp_for_user, parse_for_sqlx, SqlxTemporalValue,
        TemporalKind,
    };

    fn timestamp(value: SqlxTemporalValue) -> jiff::Timestamp {
        match value {
            SqlxTemporalValue::Timestamp(value) => value.to_jiff(),
            _ => panic!("expected timestamp"),
        }
    }

    fn interval(value: SqlxTemporalValue) -> sqlx::postgres::types::PgInterval {
        match value {
            SqlxTemporalValue::Interval(value) => value,
            _ => panic!("expected interval"),
        }
    }

    #[test]
    fn instant_is_formatted_in_viewer_timezone() {
        let stored = timestamp(
            parse_for_sqlx("2026-07-18T13:00:00Z", TemporalKind::Instant, "UTC").unwrap(),
        );
        let displayed = format_timestamp_for_user(stored, "Europe/Bratislava").unwrap();

        assert_eq!(stored.to_string(), "2026-07-18T13:00:00Z");
        assert!(displayed.starts_with("2026-07-18T15:00:00+02:00"));
    }

    #[test]
    fn user_datetime_uses_the_profile_timezone() {
        let stored = timestamp(
            parse_for_sqlx(
                "2026-07-18 15:00:00",
                TemporalKind::UserDateTime,
                "Europe/Bratislava",
            )
            .unwrap(),
        );

        assert_eq!(stored.to_string(), "2026-07-18T13:00:00Z");
    }

    #[test]
    fn user_datetime_rejects_dst_gap_and_fold() {
        let gap = parse_for_sqlx(
            "2026-03-29 02:30:00",
            TemporalKind::UserDateTime,
            "Europe/Bratislava",
        );
        let fold = parse_for_sqlx(
            "2026-10-25 02:30:00",
            TemporalKind::UserDateTime,
            "Europe/Bratislava",
        );

        assert!(gap.is_err());
        assert!(fold.is_err());
    }

    #[test]
    fn duration_is_a_fixed_elapsed_interval() {
        let stored = interval(
            parse_for_sqlx("PT2H30M1.123456S", TemporalKind::Duration, "UTC").unwrap(),
        );

        assert_eq!(stored.months, 0);
        assert_eq!(stored.days, 0);
        assert_eq!(stored.microseconds, 9_001_123_456);
    }

    #[test]
    fn duration_rejects_calendar_units_and_unrepresentable_precision() {
        assert!(parse_for_sqlx("P1D", TemporalKind::Duration, "UTC").is_err());
        assert!(
            parse_for_sqlx("PT0.000000001S", TemporalKind::Duration, "UTC").is_err()
        );
    }

    #[test]
    fn period_preserves_calendar_components() {
        let stored = interval(
            parse_for_sqlx("P1Y2M3W4D", TemporalKind::Period, "UTC").unwrap(),
        );

        assert_eq!(stored.months, 14);
        assert_eq!(stored.days, 25);
        assert_eq!(stored.microseconds, 0);
    }

    #[test]
    fn period_rejects_elapsed_time_components() {
        assert!(parse_for_sqlx("P1DT1H", TemporalKind::Period, "UTC").is_err());
    }

    #[test]
    fn postgres_precision_is_enforced_for_temporal_values() {
        assert!(
            parse_for_sqlx(
                "2026-07-18T13:00:00.000000001Z",
                TemporalKind::Instant,
                "UTC",
            )
            .is_err()
        );
        assert!(
            parse_for_sqlx("13:00:00.000000001", TemporalKind::Time, "UTC").is_err()
        );
    }

    #[test]
    fn civil_fields_reject_offsets_and_extra_components() {
        assert!(
            parse_for_sqlx(
                "2026-07-18T13:00:00+02:00",
                TemporalKind::UserDateTime,
                "Europe/Bratislava",
            )
            .is_err()
        );
        assert!(
            parse_for_sqlx(
                "2026-07-18T13:00:00+02:00",
                TemporalKind::RawDateTime,
                "UTC",
            )
            .is_err()
        );
        assert!(
            parse_for_sqlx("2026-07-18T13:00:00", TemporalKind::Date, "UTC").is_err()
        );
        assert!(parse_for_sqlx("2026-07-18T13:00:00", TemporalKind::Time, "UTC").is_err());
    }

    #[test]
    fn only_user_datetime_records_the_profile_timezone() {
        assert_eq!(
            TemporalKind::UserDateTime.source_timezone("Europe/Bratislava"),
            Some("Europe/Bratislava".to_string())
        );
        assert_eq!(TemporalKind::Instant.source_timezone("Europe/Bratislava"), None);
        assert_eq!(TemporalKind::RawDateTime.source_timezone("Europe/Bratislava"), None);
    }

    #[test]
    fn decoded_intervals_are_formatted_by_logical_kind() {
        use jiff_sqlx::ToSqlx;

        let duration = jiff::Span::new().microseconds(1_500_000).to_sqlx();
        let period = jiff::Span::new().months(14).days(25).to_sqlx();

        assert_eq!(
            format_interval_for_kind(duration, TemporalKind::Duration).unwrap(),
            "PT1.5S"
        );
        assert_eq!(
            format_interval_for_kind(period, TemporalKind::Period).unwrap(),
            "P14M25D"
        );
    }
}
