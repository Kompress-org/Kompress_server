//! The one place that decides what a failed question to a digital postman
//! means for a person. Sending, Check, the customer lookup, receiving and the
//! background work take their words and their next step from here.

use std::sync::Arc;

use common::proto::kompress::einvoicing::{self as api, PostmanProblemKind as Kind};
use digital_postman::{Failure, FailureKind, SubmissionIssue as Issue};
use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use tonic::{Code, Status};

use super::super::{storage::{self, Channel, DeliveryStatus, History}, submission::Submission};
use crate::db::DatabaseContext;
use crate::i18n::{text, text_args};

/// Something about the account or the connection, never about one document.
/// It passes, or a person removes it, and the same question works again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::modules::einvoicing) struct Problem {
    pub kind: Kind,
    issue: Option<Issue>,
    /// The end of the pause the postman asked for.
    pub until: Option<Timestamp>,
}

/// Any failure of the automatic work, in the words a person would get.
pub(in crate::modules::einvoicing) fn of_status(error: &Status) -> api::PostmanProblem {
    match Problem::in_status(error) {
        Some(problem) => problem.to_proto(),
        None => api::PostmanProblem { message: error.message().into(), ..Default::default() },
    }
}

impl Problem {
    /// Nothing if only what was asked for is affected.
    pub fn of(failure: &Failure) -> Option<Self> {
        let (kind, issue) = match (failure.kind, failure.http_status) {
            (FailureKind::Paused, _) => (Kind::Wait, Issue::Paused),
            (FailureKind::Unavailable, _) => (Kind::NoAnswer, Issue::LostAnswer),
            (_, 401) => (Kind::Key, Issue::Unauthorized),
            (_, 402) => (Kind::Credit, Issue::Credit),
            (_, 403) => (Kind::Access, Issue::Denied),
            (_, 429) => (Kind::Wait, Issue::RateLimit),
            (_, 408 | 500..=599) => (Kind::NoAnswer, Issue::ValidatorUnavailable),
            _ => return None,
        };
        let wait = failure.retry_after_seconds.and_then(|seconds| i64::try_from(seconds).ok());
        let until = wait.and_then(|seconds| Timestamp::now().checked_add(SignedDuration::from_secs(seconds)).ok());
        Some(Self { kind, issue: Some(issue), until })
    }

    /// The sandbox account was activated. Its connection stays a sandbox one.
    pub fn activated() -> Self {
        Self { kind: Kind::Activated, issue: None, until: None }
    }

    /// The same after the account was connected for real sending. Nothing is
    /// left to do, the old connection only keeps what was saved.
    pub fn finished() -> Self {
        Self { kind: Kind::Unspecified, issue: None, until: None }
    }

    /// What happened and what to do.
    pub fn message(&self) -> String {
        let reason = match (self.kind, self.issue, self.until) {
            (_, Some(Issue::Paused), Some(until)) => return paused(until),
            (Kind::Activated, ..) => return text("server-postman-activated"),
            (Kind::Unspecified, None, _) => return text("server-postman-sandbox-over"),
            (Kind::Key, ..) => return text("server-postman-why-key"),
            (Kind::Credit, ..) => return text("server-postman-why-credit"),
            (Kind::Access, ..) => return text("server-postman-why-access"),
            (_, Some(Issue::LostAnswer), _) => return text("server-postman-why-silent"),
            (Kind::Wait, ..) => text("server-postman-why-limit"),
            (Kind::NoAnswer | Kind::Unspecified, ..) => text("server-postman-why-down"),
        };
        let next = match self.until {
            Some(until) => text_args("server-postman-wait-until", &[("until", shown(until))]),
            None => text("server-postman-wait-later"),
        };
        format!("{reason}\n{next}")
    }

    pub fn to_proto(self) -> api::PostmanProblem {
        api::PostmanProblem {
            kind: self.kind.into(),
            message: self.message(),
            until: self.until.map(|until| until.to_string()).unwrap_or_default(),
            since: String::new(),
        }
    }

    /// The same for an invoice that was not handed over because of it. After
    /// an earlier lost answer nobody may claim that it did not go out.
    pub fn sending(self, uncertain: bool) -> api::PostmanProblem {
        let message = match self.issue {
            Some(_) => Submission { issue: self.issue, wait_until: self.until, ..Default::default() }.advice(
                if uncertain { DeliveryStatus::Failed } else { DeliveryStatus::Rejected }, Timestamp::now(),
            ),
            None if uncertain => self.message(),
            None => format!("{}\n{}", text("server-postman-nothing-sent"), self.message()),
        };
        api::PostmanProblem { message, ..self.to_proto() }
    }

    pub fn in_status(status: &Status) -> Option<Self> {
        std::error::Error::source(status)?.downcast_ref().copied()
    }
}

impl std::fmt::Display for Problem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message())
    }
}
impl std::error::Error for Problem {}

// Our own server works. Only the code Unavailable would say that it does not.
impl From<Problem> for Status {
    fn from(problem: Problem) -> Self {
        let mut status = Status::failed_precondition(problem.message());
        status.set_source(Arc::new(problem));
        status
    }
}

/// Work nobody watches. Whatever stops it stays saved with its connection
/// until the work succeeds again.
#[derive(Clone, Copy)]
pub(in crate::modules::einvoicing) enum Work {
    Receiving,
    Following,
}

#[derive(Deserialize, PartialEq, Serialize)]
struct Standing {
    /// The first failure in a row.
    since: Timestamp,
    kind: i32,
    message: String,
    until: Option<Timestamp>,
}

impl Standing {
    fn to_proto(&self) -> api::PostmanProblem {
        api::PostmanProblem {
            kind: self.kind,
            message: self.message.clone(),
            until: self.until.map(|until| until.to_string()).unwrap_or_default(),
            since: self.since.to_string(),
        }
    }
}

impl Work {
    fn column(self) -> &'static str {
        match self {
            Self::Receiving => "receiving_problem",
            Self::Following => "following_problem",
        }
    }

    /// Saves how the last look ended. Nothing clears an earlier problem. The
    /// look itself is over, so a failure here only leaves the old note.
    pub async fn note(
        self, db: &DatabaseContext, schema: i64, channel: &Channel, problem: Option<api::PostmanProblem>,
    ) -> Option<api::PostmanProblem> {
        match self.save(db, schema, channel, problem.as_ref()).await {
            Ok(saved) => saved,
            Err(error) => {
                if error.code() != Code::Aborted {
                    tracing::warn!(id = channel.id, ?error, "Could not note how the work of a postman ended");
                }
                problem
            }
        }
    }

    async fn save(
        self, db: &DatabaseContext, schema: i64, channel: &Channel, problem: Option<&api::PostmanProblem>,
    ) -> Result<Option<api::PostmanProblem>, Status> {
        let column = self.column();
        let _step = db.setup_pause.step().await;
        let mut tx = db.begin().await.map_err(crate::error::database)?;
        let saved = sqlx::query_scalar::<_, Option<sqlx::types::Json<Standing>>>(sqlx::AssertSqlSafe(format!(
            "SELECT {column} FROM einvoicing_channels WHERE schema_id = $1 AND id = $2 FOR UPDATE"
        ))).bind(schema).bind(channel.id).fetch_optional(&mut *tx).await.map_err(crate::error::database)?
            .ok_or_else(super::changed)?.map(|saved| saved.0);
        // A new key starts without the troubles of the old one.
        storage::lock_receiver(&mut tx, schema, channel).await?;
        let standing = problem.map(|problem| Standing {
            since: saved.as_ref().map_or_else(Timestamp::now, |saved| saved.since),
            kind: problem.kind,
            message: problem.message.clone(),
            until: problem.until.parse().ok(),
        });
        if standing != saved {
            sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE einvoicing_channels SET {column} = $2 WHERE id = $1")))
                .bind(channel.id).bind(standing.as_ref().map(sqlx::types::Json))
                .execute(&mut *tx).await.map_err(crate::error::database)?;
            let table = match self {
                Self::Receiving => crate::catalog::repo::tables::id_in_schema(&mut *tx, schema, super::super::RECEIVED_TABLE)
                    .await.map_err(crate::error::database)?,
                Self::Following => Some(channel.table_id),
            };
            // An open list shows and hides it without Refresh.
            sqlx::query("SELECT public.notify_record_change($1, 0) WHERE $1 IS NOT NULL")
                .bind(table).execute(&mut *tx).await.map_err(crate::error::database)?;
        }
        tx.commit().await.map_err(crate::error::database)?;
        Ok(standing.map(|standing| standing.to_proto()))
    }

    /// What stands in the way now. Only the current postman receives. Earlier
    /// ones are followed, but matter only while something they sent can change.
    pub async fn standing(
        self, connection: &mut PgConnection, schema: i64, history: &History,
    ) -> Result<Option<api::PostmanProblem>, Status> {
        let (column, working) = (self.column(), match self {
            Self::Receiving => "NOT c.disabled",
            Self::Following => super::tracking::UNSETTLED,
        });
        let only = match history {
            History::Channel(id) => Some(*id),
            History::Profile(_) => None,
        };
        let row = sqlx::query_as::<_, (String, bool, sqlx::types::Json<Standing>)>(sqlx::AssertSqlSafe(format!(
            "SELECT c.name, c.disabled, c.{column} FROM einvoicing_channels c
             WHERE c.schema_id = $1 AND ($2::BIGINT IS NULL OR c.id = $2) AND c.{column} IS NOT NULL AND {working}
             ORDER BY c.disabled, c.id DESC LIMIT 1"
        ))).bind(schema).bind(only).fetch_optional(connection).await.map_err(crate::error::database)?;
        Ok(row.map(|(name, earlier, standing)| {
            let mut problem = standing.to_proto();
            if earlier {
                let earlier = text_args("server-postman-earlier-problem", &[("name", name)]);
                problem.message = format!("{earlier}\n{}", problem.message);
            }
            problem
        }))
    }
}

/// The program itself keeps the pause, so no new answer explains it.
pub(in crate::modules::einvoicing) fn paused(until: Timestamp) -> String {
    text_args("server-postman-why-paused", &[("until", shown(until))])
}

/// The first whole minute after the pause. The desktop shows it in local time.
fn shown(until: Timestamp) -> String {
    let late = until.as_second() + i64::from(until.subsec_nanosecond() > 0);
    Timestamp::from_second((late + 59).div_euclid(60) * 60).unwrap_or(until).to_string()
}

#[test]
fn one_failure_has_one_meaning_and_never_blames_our_server() {
    let failure = |kind, http_status, wait| Failure {
        kind, http_status, message: String::new(), retryable: true, retry_after_seconds: wait,
    };
    for (kind, http, wait, expected, words) in [
        (FailureKind::Paused, 0, Some(3600), Kind::Wait, "asked for a pause until"),
        (FailureKind::Unavailable, 0, None, Kind::NoAnswer, "did not answer"),
        (FailureKind::Http, 401, None, Kind::Key, "key"),
        (FailureKind::Http, 402, None, Kind::Credit, "Credit"),
        (FailureKind::Http, 403, None, Kind::Access, "denied"),
        (FailureKind::Http, 429, Some(120), Kind::Wait, "Try again after"),
        (FailureKind::Http, 503, Some(120), Kind::NoAnswer, "Try again after"),
    ] {
        let problem = Problem::of(&failure(kind, http, wait)).unwrap();
        assert_eq!(problem.kind, expected);
        assert!(problem.message().contains(words), "{}", problem.message());
        let status = Status::from(problem);
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(Problem::in_status(&status), Some(problem));
        let unsent = problem.sending(false).message;
        assert!(unsent.starts_with("Not sent. You can send it again"), "{unsent}");
        assert_eq!(wait.is_some(), unsent.contains(" s."), "{unsent}");
        assert!(!problem.sending(true).message.contains("Not sent"));
    }
    // A missing document or an unreadable answer says nothing about the account.
    assert!(Problem::of(&failure(FailureKind::Http, 404, None)).is_none());
    assert!(Problem::of(&failure(FailureKind::InvalidResponse, 0, None)).is_none());
    assert_eq!(shown(Timestamp::from_second(61).unwrap()), "1970-01-01T00:02:00Z");
    assert_eq!(shown(Timestamp::from_second(120).unwrap()), "1970-01-01T00:02:00Z");
}
