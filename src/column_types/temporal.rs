use common::field_type::{FieldPrecision, FieldType};
use jiff::{SignedDuration, Span, Timestamp, civil, tz::TimeZone};
use jiff_sqlx::ToSqlx;
use sqlx::postgres::{PgArguments, PgRow, types::PgInterval};
use sqlx::{Arguments, Row};
use tonic::Status;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemporalKind {
    Instant,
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
    pub fn source_timezone(self, user_timezone: &str) -> Option<String> {
        matches!(self, Self::Instant).then(|| user_timezone.to_string())
    }
}

impl TemporalType {
    pub const DEFAULT_PRECISION: u8 = FieldPrecision::ZERO.get();
    pub const MAX_PRECISION: u8 = FieldPrecision::MAX;

    pub fn kind(self) -> TemporalKind {
        self.kind
    }

    pub fn precision(self) -> u8 {
        self.precision
    }

    pub fn sql_type(self) -> String {
        match self.kind {
            TemporalKind::Instant => {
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

impl TryFrom<&FieldType> for TemporalType {
    type Error = Status;

    fn try_from(field_type: &FieldType) -> Result<Self, Status> {
        let (kind, precision) = match field_type {
            FieldType::Instant(p) => (TemporalKind::Instant, p.get()),
            FieldType::RawDateTime(p) => (TemporalKind::RawDateTime, p.get()),
            FieldType::Time(p) => (TemporalKind::Time, p.get()),
            FieldType::Duration(p) => (TemporalKind::Duration, p.get()),
            FieldType::Date => (TemporalKind::Date, 0),
            FieldType::Period => (TemporalKind::Period, 0),
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b15ac2e7b614",
                    &[("v0", format!("{}", field_type))],
                ));
            }
        };
        Ok(Self { kind, precision })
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

/// Stored instants can be ambiguous in the user's zone. Replay them in UTC.
pub(crate) fn stored_instant_input(value: &str) -> Result<String, Status> {
    let instant: Timestamp = value.parse().map_err(crate::error::data_loss)?;
    Ok(instant.to_zoned_datetime(TimeZone::UTC).datetime().to_string())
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
                .to_ambiguous_zoned_datetime(local)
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
        TemporalKind::Instant => {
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
    Ok(timestamp.to_zoned_datetime(timezone).to_string())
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
        TemporalKind::Instant => row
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
        TemporalKind::Instant => row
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
    use common::field_type::{FieldPrecision, FieldType};
    use super::{
        SqlxTemporalValue, TemporalKind, TemporalType, format_interval_for_kind,
        format_timestamp_for_user, parse_for_sqlx,
    };

    const P2: FieldPrecision = FieldPrecision::new(2).unwrap();
    const P3: FieldPrecision = FieldPrecision::new(3).unwrap();
    const P6: FieldPrecision = FieldPrecision::new(6).unwrap();

    fn field_type(value: FieldType) -> TemporalType {
        TemporalType::try_from(&value).unwrap()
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
                field_type(FieldType::Instant(FieldPrecision::ZERO)),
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
            field_type(FieldType::Instant(FieldPrecision::ZERO)),
            "Europe/Bratislava",
        );
        let fold = parse_for_sqlx(
            "2026-10-25 02:30:00",
            field_type(FieldType::Instant(FieldPrecision::ZERO)),
            "Europe/Bratislava",
        );

        assert!(gap.is_err());
        assert!(fold.is_err());
    }

    #[test]
    fn duration_is_a_fixed_elapsed_interval() {
        let stored = interval(
            parse_for_sqlx("PT2H30M1.123456S", field_type(FieldType::Duration(P6)), "UTC")
                .unwrap(),
        );

        assert_eq!(stored.months, 0);
        assert_eq!(stored.days, 0);
        assert_eq!(stored.microseconds, 9_001_123_456);
    }

    #[test]
    fn negative_fractional_durations_keep_their_sign() {
        for (input, microseconds, text) in [
            ("-PT0.5S", -500_000, "-PT0.5S"),
            ("-PT0.000001S", -1, "-PT0.000001S"),
            ("-PT1.5S", -1_500_000, "-PT1.5S"),
            ("-0.5s", -500_000, "-PT0.5S"),
            ("-0.5h", -1_800_000_000, "-PT30M"),
        ] {
            let stored =
                interval(parse_for_sqlx(input, field_type(FieldType::Duration(P6)), "UTC").unwrap());
            assert_eq!(
                (stored.months, stored.days, stored.microseconds),
                (0, 0, microseconds),
                "{input}"
            );
            // What jiff-sqlx decodes from that interval.
            let decoded = jiff::Span::new().microseconds(microseconds).into();
            assert_eq!(
                format_interval_for_kind(decoded, TemporalKind::Duration).unwrap(),
                text,
                "{input}"
            );
        }
    }

    #[test]
    fn negative_periods_keep_one_sign_for_every_unit() {
        let stored = interval(
            parse_for_sqlx("-P1Y2M3W4D", field_type(FieldType::Period), "UTC").unwrap(),
        );

        assert_eq!((stored.months, stored.days, stored.microseconds), (-14, -25, 0));
    }

    /// An interval of mixed signs has no Jiff span. Reading it fails instead of
    /// showing another length of time.
    #[sqlx::test(migrations = false)]
    async fn stored_intervals_are_read_with_their_sign_or_not_at_all(pool: sqlx::PgPool) {
        let row = sqlx::query(
            "SELECT INTERVAL '-00:00:00.5' AS elapsed, INTERVAL '-14 months -25 days' AS calendar,
                    INTERVAL '1 month -1 day' AS mixed",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let read = |column, field| {
            super::read_temporal_text(&row, column, field_type(field), super::InstantText::Canonical)
        };

        assert_eq!(read("elapsed", FieldType::Duration(P6)).unwrap(), "-PT0.5S");
        assert_eq!(read("calendar", FieldType::Period).unwrap(), "-P14M25D");
        assert_eq!(read("mixed", FieldType::Period).unwrap_err().code(), tonic::Code::Internal);
    }

    #[test]
    fn duration_rejects_calendar_units_and_unrepresentable_precision() {
        assert!(parse_for_sqlx(
            "P1D", field_type(FieldType::Duration(FieldPrecision::ZERO)), "UTC",
        ).is_err());
        assert!(parse_for_sqlx("PT0.000000001S", field_type(FieldType::Duration(P6)), "UTC").is_err());
    }

    #[test]
    fn period_preserves_calendar_components() {
        let stored = interval(
            parse_for_sqlx("P1Y2M3W4D", field_type(FieldType::Period), "UTC").unwrap(),
        );

        assert_eq!(stored.months, 14);
        assert_eq!(stored.days, 25);
        assert_eq!(stored.microseconds, 0);
    }

    #[test]
    fn period_rejects_elapsed_time_components() {
        assert!(parse_for_sqlx("P1DT1H", field_type(FieldType::Period), "UTC").is_err());
    }

    #[test]
    fn postgres_precision_is_enforced_for_temporal_values() {
        assert!(
            parse_for_sqlx(
                "2026-07-18 13:00:00.000000001",
                field_type(FieldType::Instant(P6)),
                "UTC",
            )
            .is_err()
        );
        assert!(parse_for_sqlx("13:00:00.000000001", field_type(FieldType::Time(P6)), "UTC").is_err());
    }

    #[test]
    fn temporal_precision_defaults_to_whole_seconds() {
        let instant = field_type(FieldType::Instant(FieldPrecision::ZERO));
        assert!(parse_for_sqlx("2026-07-18 13:00:00", instant, "UTC").is_ok());
        assert!(parse_for_sqlx("2026-07-18 13:00:00.001", instant, "UTC").is_err());
    }

    #[test]
    fn declared_precision_controls_fractional_seconds() {
        assert!(
            parse_for_sqlx("2026-07-18 13:00:00.123", field_type(FieldType::Instant(P3)), "UTC",).is_ok()
        );
        assert!(
            parse_for_sqlx(
                "2026-07-18 13:00:00.123456",
                field_type(FieldType::Instant(P3)),
                "UTC",
            )
            .is_err()
        );
        assert!(
            parse_for_sqlx(
                "2026-07-18 13:00:00.123456",
                field_type(FieldType::Instant(P6)),
                "UTC",
            )
            .is_ok()
        );
    }

    #[test]
    fn temporal_precision_drives_postgres_types() {
        assert_eq!(field_type(FieldType::Instant(FieldPrecision::ZERO)).sql_type(), "TIMESTAMPTZ(0)");
        assert_eq!(field_type(FieldType::Instant(P3)).sql_type(), "TIMESTAMPTZ(3)");
        assert_eq!(field_type(FieldType::RawDateTime(P6)).sql_type(), "TIMESTAMP(6)");
        assert_eq!(field_type(FieldType::Time(P2)).sql_type(), "TIME(2)");
        assert_eq!(field_type(FieldType::Duration(P6)).sql_type(), "INTERVAL(6)");
        assert_eq!(field_type(FieldType::Date).sql_type(), "DATE");
        assert_eq!(field_type(FieldType::Period).sql_type(), "INTERVAL");
    }

    #[test]
    fn nanosecond_and_non_fractional_precision_are_rejected() {
        assert!(FieldType::parse("instant(7)").is_err());
        assert!(FieldType::parse("instant(9)").is_err());
        assert!(FieldType::parse("date(0)").is_err());
        assert!(FieldType::parse("period(0)").is_err());
    }

    #[test]
    fn civil_fields_reject_offsets_and_extra_components() {
        assert!(
            parse_for_sqlx(
                "2026-07-18T13:00:00+02:00",
                field_type(FieldType::Instant(FieldPrecision::ZERO)),
                "Europe/Bratislava",
            )
            .is_err()
        );
        assert!(
            parse_for_sqlx(
                "2026-07-18T13:00:00+02:00",
                field_type(FieldType::Instant(FieldPrecision::ZERO)),
                "Europe/Bratislava",
            )
            .is_err()
        );
        assert!(
            parse_for_sqlx(
                "2026-07-18T13:00:00+02:00",
                field_type(FieldType::RawDateTime(FieldPrecision::ZERO)),
                "UTC",
            )
            .is_err()
        );
        assert!(parse_for_sqlx("2026-07-18T13:00:00", field_type(FieldType::Date), "UTC").is_err());
        assert!(parse_for_sqlx("2026-07-18T13:00:00", field_type(FieldType::Time(FieldPrecision::ZERO)), "UTC").is_err());
    }

    #[test]
    fn timezone_resolved_types_record_the_source_timezone() {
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
