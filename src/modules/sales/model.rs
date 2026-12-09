use common::proto::kompress::sales::{DocumentKind, SaleState};
use tonic::Status;

pub(super) fn id(value: &str) -> Result<i64, Status> {
    value
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-eb4e8c12ce3c"))
}

pub(super) const KINDS: &[&str] = &["quote", "order"];

pub(super) fn kind(value: &str) -> Result<DocumentKind, Status> {
    match value {
        "quote" => Ok(DocumentKind::Quote),
        "order" => Ok(DocumentKind::Order),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f471779d0b75",
        )),
    }
}

pub(super) fn stored_kind(kind: DocumentKind) -> Result<&'static str, Status> {
    match kind {
        DocumentKind::Quote => Ok("quote"),
        DocumentKind::Order => Ok("order"),
        DocumentKind::Unspecified => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f471779d0b75",
        )),
    }
}

pub(super) fn state(value: &str) -> Result<SaleState, Status> {
    match value {
        "draft" => Ok(SaleState::Draft),
        "sent" => Ok(SaleState::Sent),
        "accepted" => Ok(SaleState::Accepted),
        "confirmed" => Ok(SaleState::Confirmed),
        "cancelled" => Ok(SaleState::Cancelled),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a166bdf949e2",
        )),
    }
}

pub(super) fn validate_state(kind: DocumentKind, state: SaleState) -> Result<(), Status> {
    let valid = match kind {
        DocumentKind::Quote => matches!(
            state,
            SaleState::Draft | SaleState::Sent | SaleState::Accepted | SaleState::Cancelled
        ),
        DocumentKind::Order => matches!(
            state,
            SaleState::Draft | SaleState::Confirmed | SaleState::Cancelled
        ),
        DocumentKind::Unspecified => false,
    };
    if valid {
        Ok(())
    } else {
        Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3e3ebe01e421",
        ))
    }
}

pub(super) fn transition(kind: DocumentKind, from: SaleState, to: SaleState) -> Result<(), Status> {
    validate_state(kind, from)?;
    validate_state(kind, to)?;
    if from == to {
        return Ok(());
    }
    let allowed = match kind {
        DocumentKind::Quote => matches!(
            (from, to),
            (SaleState::Draft, SaleState::Sent | SaleState::Cancelled)
                | (
                    SaleState::Sent,
                    SaleState::Draft | SaleState::Accepted | SaleState::Cancelled
                )
        ),
        DocumentKind::Order => matches!(
            (from, to),
            (
                SaleState::Draft,
                SaleState::Confirmed | SaleState::Cancelled
            ) | (SaleState::Confirmed, SaleState::Cancelled)
        ),
        DocumentKind::Unspecified => false,
    };
    if allowed {
        Ok(())
    } else {
        Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-5819eb875442",
        ))
    }
}
