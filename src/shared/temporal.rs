use jiff::{civil, tz::TimeZone, Timestamp};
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
}

pub fn validate_timezone(timezone: &str) -> Result<TimeZone, Status> {
    if timezone.trim().is_empty() {
        return Err(Status::invalid_argument("Timezone cannot be empty"));
    }

    TimeZone::get(timezone)
        .map_err(|_| Status::invalid_argument(format!("Invalid IANA timezone: {}", timezone)))
}

pub fn parse_for_storage(
    value: &str,
    kind: TemporalKind,
    user_timezone: &str,
) -> Result<String, Status> {
    if value.is_empty() {
        return Err(Status::invalid_argument("Temporal value cannot be empty"));
    }

    match kind {
        TemporalKind::Instant => value
            .parse::<Timestamp>()
            .map(|timestamp| timestamp.to_string())
            .map_err(|error| Status::invalid_argument(format!("Invalid instant: {}", error))),
        TemporalKind::UserDateTime => {
            validate_timezone(user_timezone)?;
            let local = value.parse::<civil::DateTime>().map_err(|error| {
                Status::invalid_argument(format!("Invalid user datetime: {}", error))
            })?;
            local
                .in_tz(user_timezone)
                .map(|zoned| zoned.timestamp().to_string())
                .map_err(|error| {
                    Status::invalid_argument(format!(
                        "User datetime is invalid or ambiguous in {}: {}",
                        user_timezone, error
                    ))
                })
        }
        TemporalKind::RawDateTime => value
            .parse::<civil::DateTime>()
            .map(|datetime| datetime.to_string())
            .map_err(|error| Status::invalid_argument(format!("Invalid raw datetime: {}", error))),
        TemporalKind::Date => value
            .parse::<civil::Date>()
            .map(|date| date.to_string())
            .map_err(|error| Status::invalid_argument(format!("Invalid date: {}", error))),
        TemporalKind::Time => value
            .parse::<civil::Time>()
            .map(|time| time.to_string())
            .map_err(|error| Status::invalid_argument(format!("Invalid time: {}", error))),
        TemporalKind::Duration | TemporalKind::Period => value
            .parse::<jiff::Span>()
            .map(|span| span.to_string())
            .map_err(|error| Status::invalid_argument(format!("Invalid temporal span: {}", error))),
    }
}

pub fn format_for_user(value: &str, kind: TemporalKind, user_timezone: &str) -> Result<String, Status> {
    match kind {
        TemporalKind::Instant | TemporalKind::UserDateTime => {
            let timestamp = value.parse::<Timestamp>().map_err(|error| {
                Status::internal(format!("Stored temporal value is invalid: {}", error))
            })?;
            let timezone = validate_timezone(user_timezone)?;
            let zoned = timestamp.to_zoned(timezone);
            Ok(zoned.to_string())
        }
        _ => Ok(value.to_string()),
    }
}

pub fn is_temporal_sql_type(sql_type: &str) -> bool {
    matches!(sql_type, "TIMESTAMPTZ" | "TIMESTAMP" | "DATE" | "TIME" | "INTERVAL")
}

#[cfg(test)]
mod tests {
    use super::{TemporalKind, format_for_user, parse_for_storage};

    #[test]
    fn instant_is_normalized_and_formatted_in_viewer_timezone() {
        let stored = parse_for_storage(
            "2026-07-18T13:00:00Z",
            TemporalKind::Instant,
            "UTC",
        )
        .unwrap();
        let displayed = format_for_user(&stored, TemporalKind::Instant, "Europe/Bratislava")
            .unwrap();

        assert_eq!(stored, "2026-07-18T13:00:00Z");
        assert!(displayed.starts_with("2026-07-18T15:00:00+02:00"));
    }

    #[test]
    fn raw_datetime_is_not_timezone_adjusted() {
        let stored = parse_for_storage(
            "2026-07-18 15:00:00",
            TemporalKind::RawDateTime,
            "America/New_York",
        )
        .unwrap();

        assert_eq!(stored, "2026-07-18 15:00:00");
    }

    #[test]
    fn user_datetime_uses_the_profile_timezone() {
        let stored = parse_for_storage(
            "2026-07-18 15:00:00",
            TemporalKind::UserDateTime,
            "Europe/Bratislava",
        )
        .unwrap();

        assert_eq!(stored, "2026-07-18T13:00:00Z");
    }
}
