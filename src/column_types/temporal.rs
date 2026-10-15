use jiff::{SignedDuration, Span, Timestamp, civil, tz::TimeZone};
use jiff_sqlx::ToSqlx;
use sqlx::postgres::{PgArguments, PgRow, types::PgInterval};
use sqlx::{Arguments, Row};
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TemporalType {
    kind: TemporalKind,
    precision: u8,
}

#[derive(Debug, Clone)]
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
            _ => Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-70bdcc7f23c6",
                &[("v0", format!("{}", field_type))],
            )),
        }
    }

    pub fn source_timezone(self, user_timezone: &str) -> Option<String> {
        matches!(self, Self::Instant | Self::UserDateTime).then(|| user_timezone.to_string())
    }
}

impl TemporalType {
    pub const DEFAULT_PRECISION: u8 = 0;
    pub const MAX_PRECISION: u8 = 6;

    pub fn parse(field_type: &str) -> Result<Self, Status> {
        let normalized = field_type.trim().to_ascii_lowercase();
        let (kind_name, precision) =
            if let Some((kind_name, precision_with_suffix)) = normalized.split_once('(') {
                let precision = precision_with_suffix.strip_suffix(')').ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-0afca5079cde",
                        &[("v0", format!("{}", field_type))],
                    )
                })?;
                if precision.is_empty()
                    || !precision
                        .chars()
                        .all(|character| character.is_ascii_digit())
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-b6239c17f11a",
                        &[("v0", format!("{}", field_type))],
                    ));
                }
                if precision.len() > 1 && precision.starts_with('0') {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-d311bb77cf78",
                        &[("v0", format!("{}", field_type))],
                    ));
                }
                let precision = precision.parse::<u8>().map_err(|_| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-b6239c17f11a",
                        &[("v0", format!("{}", field_type))],
                    )
                })?;
                (kind_name, Some(precision))
            } else {
                (normalized.as_str(), None)
            };

        let kind = TemporalKind::parse(kind_name)?;
        if precision.is_some() && matches!(kind, TemporalKind::Date | TemporalKind::Period) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-2bb6553f3707",
                &[("v0", format!("{}", kind_name))],
            ));
        }
        let precision = precision.unwrap_or(Self::DEFAULT_PRECISION);
        if precision > Self::MAX_PRECISION {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-4f9501dd38d0",
                &[("v0", format!("{}", precision))],
            ));
        }

        Ok(Self { kind, precision })
    }

    pub fn kind(self) -> TemporalKind {
        self.kind
    }

    pub fn precision(self) -> u8 {
        self.precision
    }

    pub fn sql_type(self) -> String {
        match self.kind {
            TemporalKind::Instant | TemporalKind::UserDateTime => {
                format!("TIMESTAMPTZ({})", self.precision)
            }
            TemporalKind::RawDateTime => format!("TIMESTAMP({})", self.precision),
            TemporalKind::Date => "DATE".to_string(),
            TemporalKind::Time => format!("TIME({})", self.precision),
            TemporalKind::Duration => format!("INTERVAL({})", self.precision),
            TemporalKind::Period => "INTERVAL".to_string(),
        }
    }
}

pub fn validate_timezone(timezone: &str) -> Result<TimeZone, Status> {
    if timezone.trim().is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-349356f3e49b",
        ));
    }

    TimeZone::get(timezone).map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-aeadafbcf069",
            &[("v0", format!("{}", timezone))],
        )
    })
}

pub fn is_temporal_sql_type(sql_type: &str) -> bool {
    let base_type = sql_type
        .split_once('(')
        .map(|(base_type, _)| base_type)
        .unwrap_or(sql_type);
    matches!(
        base_type,
        "TIMESTAMPTZ" | "TIMESTAMP" | "DATE" | "TIME" | "INTERVAL"
    )
}

fn require_configured_precision(
    nanoseconds: i64,
    precision: u8,
    value_name: &str,
) -> Result<(), Status> {
    let precision_unit = 10_i64.pow(u32::from(9 - precision));
    if nanoseconds % precision_unit != 0 {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d302cf27575e",
            &[
                ("v0", format!("{}", value_name)),
                ("v1", format!("{}", precision)),
            ],
        ));
    }
    Ok(())
}

pub(crate) fn parse_civil_date(value: &str, value_name: &str) -> Result<civil::Date, Status> {
    if value.contains('T')
        || value.contains(' ')
        || value.contains('[')
        || value.contains(']')
        || value.contains('+')
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-9d13e33f71e9",
            &[("v0", format!("{}", value_name))],
        ));
    }
    let date = value.parse::<civil::Date>().map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-extra-a20d6afb7c2e",
            &[
                ("v0", format!("{}", value_name.to_lowercase())),
                ("detail1", format!("{}", error)),
            ],
        )
    })?;
    if date.to_string() != value {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-fdf1fe1dc5b0",
            &[("v0", format!("{}", value_name))],
        ));
    }
    Ok(date)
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
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-1d249cab5c75",
            &[("v0", format!("{}", value_name))],
        ));
    }
    value.parse::<civil::Time>().map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-extra-a20d6afb7c2e",
            &[
                ("v0", format!("{}", value_name.to_lowercase())),
                ("detail1", format!("{}", error)),
            ],
        )
    })
}

fn parse_civil_datetime(value: &str, value_name: &str) -> Result<civil::DateTime, Status> {
    let separator = value.find('T').or_else(|| value.find(' ')).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-ce3aa6d55ce8",
            &[("v0", format!("{}", value_name))],
        )
    })?;
    let (date, time_with_separator) = value.split_at(separator);
    let time = time_with_separator.get(1..).unwrap_or_default();
    if date.is_empty() || time.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-4fff7c6f7c1a",
            &[("v0", format!("{}", value_name))],
        ));
    }

    let date = parse_civil_date(date, value_name)?;
    let time = parse_civil_time(time, value_name)?;
    Ok(civil::DateTime::from_parts(date, time))
}

fn parse_duration(value: &str, precision: u8) -> Result<PgInterval, Status> {
    let duration = value.parse::<SignedDuration>().map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-7c1d7e71d0dc",
            &[("detail0", format!("{}", error))],
        )
    })?;
    require_configured_precision(i64::from(duration.subsec_nanos()), precision, "Duration")?;
    let microseconds = i64::try_from(duration.as_micros())
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-8582820774c8"))?;

    Ok(PgInterval {
        months: 0,
        days: 0,
        microseconds,
    })
}

fn parse_period(value: &str) -> Result<PgInterval, Status> {
    let period = value.parse::<Span>().map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-e172fb14c6e5",
            &[("detail0", format!("{}", error))],
        )
    })?;
    if period.get_hours() != 0
        || period.get_minutes() != 0
        || period.get_seconds() != 0
        || period.get_milliseconds() != 0
        || period.get_microseconds() != 0
        || period.get_nanoseconds() != 0
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-82899ace992d",
        ));
    }

    let months = i64::from(period.get_years())
        .checked_mul(12)
        .and_then(|years| years.checked_add(i64::from(period.get_months())))
        .and_then(|months| i32::try_from(months).ok())
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-4afc07d3c7a6"))?;
    let days = i64::from(period.get_weeks())
        .checked_mul(7)
        .and_then(|weeks| weeks.checked_add(i64::from(period.get_days())))
        .and_then(|days| i32::try_from(days).ok())
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-09e3860a44a8"))?;

    Ok(PgInterval {
        months,
        days,
        microseconds: 0,
    })
}

pub fn parse_for_sqlx(
    value: &str,
    temporal_type: TemporalType,
    user_timezone: &str,
) -> Result<SqlxTemporalValue, Status> {
    if value.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ea4c3a83987d",
        ));
    }

    let precision = temporal_type.precision();
    match temporal_type.kind() {
        TemporalKind::Instant => {
            let timezone = validate_timezone(user_timezone)?;
            let local = parse_civil_datetime(value, "Instant")?;
            require_configured_precision(
                i64::from(local.subsec_nanosecond()),
                precision,
                "Instant",
            )?;
            let zoned = timezone
                .to_ambiguous_zoned(local)
                .unambiguous()
                .map_err(|error| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-ef065631579d",
                        &[
                            ("v0", format!("{}", user_timezone)),
                            ("detail1", format!("{}", error)),
                        ],
                    )
                })?;
            Ok(SqlxTemporalValue::Timestamp(zoned.timestamp().to_sqlx()))
        }
        TemporalKind::UserDateTime => {
            let timezone = validate_timezone(user_timezone)?;
            let local = parse_civil_datetime(value, "User datetime")?;
            require_configured_precision(
                i64::from(local.subsec_nanosecond()),
                precision,
                "User datetime",
            )?;
            let zoned = timezone
                .to_ambiguous_zoned(local)
                .unambiguous()
                .map_err(|error| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-9bd01fb46673",
                        &[
                            ("v0", format!("{}", user_timezone)),
                            ("detail1", format!("{}", error)),
                        ],
                    )
                })?;
            Ok(SqlxTemporalValue::Timestamp(zoned.timestamp().to_sqlx()))
        }
        TemporalKind::RawDateTime => {
            let datetime = parse_civil_datetime(value, "Raw datetime")?;
            require_configured_precision(
                i64::from(datetime.subsec_nanosecond()),
                precision,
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
            require_configured_precision(i64::from(time.subsec_nanosecond()), precision, "Time")?;
            Ok(SqlxTemporalValue::Time(time.to_sqlx()))
        }
        TemporalKind::Duration => Ok(SqlxTemporalValue::Interval(parse_duration(
            value, precision,
        )?)),
        TemporalKind::Period => Ok(SqlxTemporalValue::Interval(parse_period(value)?)),
    }
}

pub fn add_null_for_sqlx(
    arguments: &mut PgArguments,
    temporal_type: TemporalType,
) -> Result<(), sqlx::error::BoxDynError> {
    match temporal_type.kind() {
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
        TemporalKind::Duration => SignedDuration::try_from(span)
            .map(|duration| duration.to_string())
            .map_err(|error| {
                crate::error::internal(format!(
                    "Stored duration contains calendar components: {}",
                    error
                ))
            }),
        TemporalKind::Period => {
            if span.get_hours() != 0
                || span.get_minutes() != 0
                || span.get_seconds() != 0
                || span.get_milliseconds() != 0
                || span.get_microseconds() != 0
                || span.get_nanoseconds() != 0
            {
                return Err(crate::error::internal(
                    "Stored period contains elapsed-time components",
                ));
            }
            Ok(span.to_string())
        }
        _ => Err(crate::error::internal(
            "Non-interval temporal kind used for INTERVAL value",
        )),
    }
}

pub fn read_for_sqlx(
    row: &PgRow,
    column: &str,
    temporal_type: TemporalType,
) -> Result<Option<SqlxTemporalValue>, Status> {
    let value = match temporal_type.kind() {
        TemporalKind::Instant | TemporalKind::UserDateTime => row
            .try_get::<Option<jiff_sqlx::Timestamp>, _>(column)
            .map(|value| value.map(SqlxTemporalValue::Timestamp)),
        TemporalKind::RawDateTime => row
            .try_get::<Option<jiff_sqlx::DateTime>, _>(column)
            .map(|value| value.map(SqlxTemporalValue::DateTime)),
        TemporalKind::Date => row
            .try_get::<Option<jiff_sqlx::Date>, _>(column)
            .map(|value| value.map(SqlxTemporalValue::Date)),
        TemporalKind::Time => row
            .try_get::<Option<jiff_sqlx::Time>, _>(column)
            .map(|value| value.map(SqlxTemporalValue::Time)),
        TemporalKind::Duration | TemporalKind::Period => row
            .try_get::<Option<PgInterval>, _>(column)
            .map(|value| value.map(SqlxTemporalValue::Interval)),
    };
    value.map_err(crate::error::internal)
}

/// How a stored instant is written as text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstantText<'a> {
    /// Canonical UTC text, for scripts, search and other internal processing.
    Canonical,
    /// The instant in this IANA time zone, for showing to a user.
    UserZone(&'a str),
}

/// A temporal column as text, or empty for null. Only instants depend on
/// `instants`; every other kind has one canonical spelling.
pub fn read_temporal_text(
    row: &PgRow,
    column: &str,
    temporal_type: TemporalType,
    instants: InstantText<'_>,
) -> Result<String, Status> {
    let read_error = |error| {
        crate::error::internal(format!(
            "Failed to read temporal column '{}': {}",
            column, error
        ))
    };
    match temporal_type.kind() {
        TemporalKind::Instant | TemporalKind::UserDateTime => row
            .try_get::<Option<jiff_sqlx::Timestamp>, _>(column)
            .map_err(read_error)?
            .map(|value| match instants {
                InstantText::Canonical => Ok(value.to_jiff().to_string()),
                InstantText::UserZone(timezone) => {
                    format_timestamp_for_user(value.to_jiff(), timezone)
                }
            })
            .transpose()
            .map(|value| value.unwrap_or_default()),
        TemporalKind::RawDateTime => row
            .try_get::<Option<jiff_sqlx::DateTime>, _>(column)
            .map_err(read_error)
            .map(|value| {
                value
                    .map(|value| value.to_jiff().to_string())
                    .unwrap_or_default()
            }),
        TemporalKind::Date => row
            .try_get::<Option<jiff_sqlx::Date>, _>(column)
            .map_err(read_error)
            .map(|value| {
                value
                    .map(|value| value.to_jiff().to_string())
                    .unwrap_or_default()
            }),
        TemporalKind::Time => row
            .try_get::<Option<jiff_sqlx::Time>, _>(column)
            .map_err(read_error)
            .map(|value| {
                value
                    .map(|value| value.to_jiff().to_string())
                    .unwrap_or_default()
            }),
        TemporalKind::Duration | TemporalKind::Period => row
            .try_get::<Option<jiff_sqlx::Span>, _>(column)
            .map_err(read_error)?
            .map(|value| format_interval_for_kind(value, temporal_type.kind()))
            .transpose()
            .map(|value| value.unwrap_or_default()),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        SqlxTemporalValue, TemporalKind, TemporalType, format_interval_for_kind,
        format_timestamp_for_user, parse_for_sqlx,
    };

    fn field_type(value: &str) -> TemporalType {
        TemporalType::parse(value).unwrap()
    }

    #[test]
    fn calendar_date_input_rejects_datetime_suffixes() {
        assert_eq!(
            super::parse_civil_date("2024-02-29", "Date")
                .unwrap()
                .to_string(),
            "2024-02-29"
        );
        for value in [
            "2024-02-29T12:00:00Z",
            "2024-02-29t12:00:00z",
            "20240229",
            "2023-02-29",
        ] {
            assert!(super::parse_civil_date(value, "Date").is_err(), "{value}");
        }
    }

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
            parse_for_sqlx(
                "2026-07-18 15:00:00",
                field_type("instant"),
                "Europe/Bratislava",
            )
            .unwrap(),
        );
        let displayed = format_timestamp_for_user(stored, "Europe/Bratislava").unwrap();

        assert_eq!(stored.to_string(), "2026-07-18T13:00:00Z");
        assert!(displayed.starts_with("2026-07-18T15:00:00+02:00"));
    }

    #[test]
    fn instant_rejects_dst_gap_and_fold() {
        let gap = parse_for_sqlx(
            "2026-03-29 02:30:00",
            field_type("instant"),
            "Europe/Bratislava",
        );
        let fold = parse_for_sqlx(
            "2026-10-25 02:30:00",
            field_type("instant"),
            "Europe/Bratislava",
        );

        assert!(gap.is_err());
        assert!(fold.is_err());
    }

    #[test]
    fn user_datetime_uses_the_profile_timezone() {
        let stored = timestamp(
            parse_for_sqlx(
                "2026-07-18 15:00:00",
                field_type("user_datetime"),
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
            field_type("user_datetime"),
            "Europe/Bratislava",
        );
        let fold = parse_for_sqlx(
            "2026-10-25 02:30:00",
            field_type("user_datetime"),
            "Europe/Bratislava",
        );

        assert!(gap.is_err());
        assert!(fold.is_err());
    }

    #[test]
    fn duration_is_a_fixed_elapsed_interval() {
        let stored =
            interval(parse_for_sqlx("PT2H30M1.123456S", field_type("duration(6)"), "UTC").unwrap());

        assert_eq!(stored.months, 0);
        assert_eq!(stored.days, 0);
        assert_eq!(stored.microseconds, 9_001_123_456);
    }

    #[test]
    fn duration_rejects_calendar_units_and_unrepresentable_precision() {
        assert!(parse_for_sqlx("P1D", field_type("duration"), "UTC").is_err());
        assert!(parse_for_sqlx("PT0.000000001S", field_type("duration(6)"), "UTC").is_err());
    }

    #[test]
    fn period_preserves_calendar_components() {
        let stored = interval(parse_for_sqlx("P1Y2M3W4D", field_type("period"), "UTC").unwrap());

        assert_eq!(stored.months, 14);
        assert_eq!(stored.days, 25);
        assert_eq!(stored.microseconds, 0);
    }

    #[test]
    fn period_rejects_elapsed_time_components() {
        assert!(parse_for_sqlx("P1DT1H", field_type("period"), "UTC").is_err());
    }

    #[test]
    fn postgres_precision_is_enforced_for_temporal_values() {
        assert!(
            parse_for_sqlx(
                "2026-07-18 13:00:00.000000001",
                field_type("instant(6)"),
                "UTC",
            )
            .is_err()
        );
        assert!(parse_for_sqlx("13:00:00.000000001", field_type("time(6)"), "UTC").is_err());
    }

    #[test]
    fn temporal_precision_defaults_to_whole_seconds() {
        assert!(parse_for_sqlx("2026-07-18 13:00:00", field_type("instant"), "UTC",).is_ok());
        assert!(parse_for_sqlx("2026-07-18 13:00:00.001", field_type("instant"), "UTC",).is_err());
    }

    #[test]
    fn declared_precision_controls_fractional_seconds() {
        assert!(
            parse_for_sqlx("2026-07-18 13:00:00.123", field_type("instant(3)"), "UTC",).is_ok()
        );
        assert!(
            parse_for_sqlx(
                "2026-07-18 13:00:00.123456",
                field_type("instant(3)"),
                "UTC",
            )
            .is_err()
        );
        assert!(
            parse_for_sqlx(
                "2026-07-18 13:00:00.123456",
                field_type("instant(6)"),
                "UTC",
            )
            .is_ok()
        );
    }

    #[test]
    fn temporal_precision_drives_postgres_types() {
        assert_eq!(field_type("instant").sql_type(), "TIMESTAMPTZ(0)");
        assert_eq!(field_type("user_datetime(3)").sql_type(), "TIMESTAMPTZ(3)");
        assert_eq!(field_type("raw_datetime(6)").sql_type(), "TIMESTAMP(6)");
        assert_eq!(field_type("time(2)").sql_type(), "TIME(2)");
        assert_eq!(field_type("duration(6)").sql_type(), "INTERVAL(6)");
        assert_eq!(field_type("date").sql_type(), "DATE");
        assert_eq!(field_type("period").sql_type(), "INTERVAL");
    }

    #[test]
    fn nanosecond_and_non_fractional_precision_are_rejected() {
        assert!(TemporalType::parse("instant(7)").is_err());
        assert!(TemporalType::parse("instant(9)").is_err());
        assert!(TemporalType::parse("date(0)").is_err());
        assert!(TemporalType::parse("period(0)").is_err());
    }

    #[test]
    fn civil_fields_reject_offsets_and_extra_components() {
        assert!(
            parse_for_sqlx(
                "2026-07-18T13:00:00+02:00",
                field_type("instant"),
                "Europe/Bratislava",
            )
            .is_err()
        );
        assert!(
            parse_for_sqlx(
                "2026-07-18T13:00:00+02:00",
                field_type("user_datetime"),
                "Europe/Bratislava",
            )
            .is_err()
        );
        assert!(
            parse_for_sqlx(
                "2026-07-18T13:00:00+02:00",
                field_type("raw_datetime"),
                "UTC",
            )
            .is_err()
        );
        assert!(parse_for_sqlx("2026-07-18T13:00:00", field_type("date"), "UTC").is_err());
        assert!(parse_for_sqlx("2026-07-18T13:00:00", field_type("time"), "UTC").is_err());
    }

    #[test]
    fn timezone_resolved_types_record_the_source_timezone() {
        assert_eq!(
            TemporalKind::UserDateTime.source_timezone("Europe/Bratislava"),
            Some("Europe/Bratislava".to_string())
        );
        assert_eq!(
            TemporalKind::Instant.source_timezone("Europe/Bratislava"),
            Some("Europe/Bratislava".to_string())
        );
        assert_eq!(
            TemporalKind::RawDateTime.source_timezone("Europe/Bratislava"),
            None
        );
    }

    #[test]
    fn decoded_intervals_are_formatted_by_logical_kind() {
        use jiff_sqlx::ToSqlx;

        let duration = jiff::Span::new()
            .hours(2)
            .minutes(30)
            .seconds(1)
            .milliseconds(123)
            .microseconds(456)
            .to_sqlx();
        let period = jiff::Span::new().months(14).days(25).to_sqlx();

        assert_eq!(
            format_interval_for_kind(duration, TemporalKind::Duration).unwrap(),
            "PT2H30M1.123456S"
        );
        assert_eq!(
            format_interval_for_kind(period, TemporalKind::Period).unwrap(),
            "P14M25D"
        );

        let invalid_duration = jiff::Span::new().days(1).to_sqlx();
        let invalid_period = jiff::Span::new().hours(1).to_sqlx();
        assert!(format_interval_for_kind(invalid_duration, TemporalKind::Duration).is_err());
        assert!(format_interval_for_kind(invalid_period, TemporalKind::Period).is_err());
    }
}
