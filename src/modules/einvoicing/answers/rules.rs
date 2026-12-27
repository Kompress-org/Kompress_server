use digital_postman::answers::{Answer, AnswerReason, AnswerStatus};
use jiff::{
    Timestamp,
    civil::{Date, Weekday},
};
use tonic::Status;

use AnswerStatus::*;

pub(super) const ALL: [AnswerStatus; 7] = [
    Received,
    InProcess,
    Disputed,
    ConditionallyAccepted,
    Rejected,
    Accepted,
    Paid,
];

// OP-BR111-R004, R005, R012 and BIS 3.4.1 table 3.
pub(super) fn may_follow(previous: &Answer, next: AnswerStatus) -> bool {
    match previous.status {
        Received => next != Received,
        InProcess => !matches!(next, Received | InProcess),
        Disputed => matches!(
            next,
            Disputed | ConditionallyAccepted | Rejected | Accepted | Paid
        ),
        ConditionallyAccepted => matches!(next, Rejected | Accepted | Paid),
        Accepted => next == Paid,
        Paid => previous.reason_code == Some(AnswerReason::PartialPayment) && next == Paid,
        Rejected => false,
    }
}

pub(super) fn valid(answer: &Answer) -> bool {
    if matches!(answer.status, Rejected | Disputed | ConditionallyAccepted)
        && answer.reason_code.is_none() && answer.reason.is_none()
    {
        return false;
    }
    if answer
        .reason
        .as_ref()
        .is_some_and(|text| text.trim().is_empty() || text.contains('\0'))
    {
        return false;
    }
    answer.reason_code != Some(AnswerReason::PartialPayment)
        || (answer.status == Paid && answer.reason.is_some())
}

// Receipt is day zero. Only the date is shown, in the Slovak postman's time zone.
pub(super) fn answer_by(received: Timestamp) -> Result<Date, Status> {
    let mut date = received
        .in_tz("Europe/Bratislava")
        .map_err(crate::error::internal)?
        .date();
    let mut remaining = 3;
    while remaining > 0 {
        date = date.tomorrow().map_err(crate::error::internal)?;
        if !matches!(date.weekday(), Weekday::Saturday | Weekday::Sunday) {
            remaining -= 1;
        }
    }
    Ok(date)
}
