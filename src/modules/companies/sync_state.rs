pub(crate) struct FeedHealth {
    pub(crate) succeeded: Option<jiff::Timestamp>,
    pub(crate) failed: Option<jiff::Timestamp>,
    /// Last sign of work; `Some` only while an attempt runs.
    pub(crate) activity: Option<jiff::Timestamp>,
}

impl FeedHealth {
    /// The last attempt failed: there is no success after it.
    pub(crate) fn has_failed(&self) -> bool {
        self.failed
            .is_some_and(|failed| self.succeeded.is_none_or(|succeeded| failed > succeeded))
    }
}

/// A running sync reports progress at least after every part, which takes minutes.
const STUCK_AFTER: jiff::SignedDuration = jiff::SignedDuration::from_mins(30);

/// What the admin should do, checked in order: a running sync decides alone, then failures,
/// a first load still missing, stale data, and finally set-aside records.
pub(crate) fn state(
    feeds: &[FeedHealth],
    applied_through: Option<jiff::civil::Date>,
    unreadable: i64,
    now: jiff::Timestamp,
    today: jiff::civil::Date,
    max_age: jiff::Span,
) -> common::proto::kompress::backup::CompanySyncState {
    use common::proto::kompress::backup::CompanySyncState;
    if let Some(activity) = feeds.iter().filter_map(|feed| feed.activity).max() {
        return if now.duration_since(activity) > STUCK_AFTER {
            CompanySyncState::Stuck
        } else {
            CompanySyncState::Working
        };
    }
    if feeds.iter().any(FeedHealth::has_failed) {
        return CompanySyncState::Failed;
    }
    let Some(through) =
        applied_through.filter(|_| feeds.iter().all(|feed| feed.succeeded.is_some()))
    else {
        return CompanySyncState::NotLoaded;
    };
    if today
        .checked_sub(max_age)
        .is_ok_and(|oldest| through < oldest)
    {
        return CompanySyncState::Outdated;
    }
    if unreadable > 0 {
        return CompanySyncState::Unreadable;
    }
    CompanySyncState::Ok
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn company_sync_state() {
        use common::proto::kompress::backup::CompanySyncState as S;
        let today = jiff::civil::date(2026, 11, 10);
        let now: jiff::Timestamp = "2026-11-10T12:00:00Z".parse().unwrap();
        let at = |time: &str| Some(format!("2026-11-10T{time}:00Z").parse().unwrap());
        let ok = || FeedHealth {
            succeeded: at("10:00"),
            failed: None,
            activity: None,
        };
        let mut feeds = [ok(), ok(), ok()];
        assert_eq!(
            state(
                &feeds,
                Some(today),
                0,
                now,
                today,
                jiff::Span::new().days(2)
            ),
            S::Ok
        );
        assert_eq!(
            state(
                &feeds,
                Some(jiff::civil::date(2026, 11, 8)),
                0,
                now,
                today,
                jiff::Span::new().days(2)
            ),
            S::Ok
        );
        assert_eq!(
            state(
                &feeds,
                Some(jiff::civil::date(2026, 11, 7)),
                0,
                now,
                today,
                jiff::Span::new().days(2)
            ),
            S::Outdated
        );
        assert_eq!(
            state(&feeds, None, 0, now, today, jiff::Span::new().days(2)),
            S::NotLoaded
        );
        assert_eq!(
            state(
                &feeds,
                Some(today),
                3,
                now,
                today,
                jiff::Span::new().days(2)
            ),
            S::Unreadable
        );
        assert_eq!(
            state(
                &feeds,
                Some(jiff::civil::date(2026, 11, 3)),
                0,
                now,
                today,
                jiff::Span::new().days(7)
            ),
            S::Ok
        );
        assert_eq!(
            state(
                &feeds,
                Some(jiff::civil::date(2026, 11, 2)),
                0,
                now,
                today,
                jiff::Span::new().days(7)
            ),
            S::Outdated
        );
        feeds[1].failed = at("09:00");
        assert_eq!(
            state(
                &feeds,
                Some(today),
                0,
                now,
                today,
                jiff::Span::new().days(2)
            ),
            S::Ok
        );
        feeds[1].failed = at("11:00");
        assert_eq!(
            state(
                &feeds,
                Some(today),
                0,
                now,
                today,
                jiff::Span::new().days(2)
            ),
            S::Failed
        );
        // A running attempt decides alone, whatever happened before.
        feeds[0].activity = at("11:45");
        assert_eq!(
            state(&feeds, None, 0, now, today, jiff::Span::new().days(2)),
            S::Working
        );
        feeds[0].activity = at("11:15");
        assert_eq!(
            state(&feeds, None, 0, now, today, jiff::Span::new().days(2)),
            S::Stuck
        );
        feeds = [ok(), ok(), ok()];
        feeds[2].succeeded = None;
        assert_eq!(
            state(
                &feeds,
                Some(today),
                0,
                now,
                today,
                jiff::Span::new().days(2)
            ),
            S::NotLoaded
        );
        feeds[2].failed = at("11:00");
        assert_eq!(
            state(
                &feeds,
                Some(today),
                0,
                now,
                today,
                jiff::Span::new().days(2)
            ),
            S::Failed
        );
    }
}
