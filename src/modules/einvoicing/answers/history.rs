use super::{HistoryRead, rules};
use digital_postman::{Approval, answers::*};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct Journal {
    pub decision: Decision,
    pub sandbox: Option<bool>,
    pub entries: Vec<Entry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct Entry {
    pub attempt: Option<Uuid>,
    pub actor: Option<Uuid>,
    pub created_at: Timestamp,
    pub answer: Answer,
    pub receipt: Receipt,
    pub saved_decision: Option<Decision>,
    pub resolution: Option<Resolution>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct Resolution {
    pub actor: Uuid,
    pub name: String,
    pub recorded_at: Timestamp,
    pub finding: Finding,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) enum Finding {
    Sent,
    NotSent,
}

impl Entry {
    pub fn communicated(&self) -> bool {
        matches!(
            self.receipt.delivery,
            AnswerDelivery::Sent | AnswerDelivery::Sandbox
        )
    }

    fn pending(&self) -> bool {
        matches!(
            self.receipt.delivery,
            AnswerDelivery::Queued | AnswerDelivery::Unknown
        )
    }

    fn matches_new(&self, item: &HistoryItem) -> bool {
        self.attempt.is_some()
            && self.receipt.id.is_none()
            && (self.pending() || self.communicated())
            && self.answer == item.answer
            && match &self.receipt.message_id {
                Some(id) => Some(id) == item.receipt.message_id.as_ref(),
                None => item.within_request(self.created_at),
            }
    }
}

impl Journal {
    pub fn allows(&self, next: AnswerStatus) -> bool {
        self.entries.iter().all(|entry| {
            match entry.receipt.delivery {
                AnswerDelivery::Unknown => entry.attempt.is_none(),
                AnswerDelivery::Queued | AnswerDelivery::Sent | AnswerDelivery::Sandbox => {
                    rules::may_follow(&entry.answer, next)
                }
                _ => true,
            }
        })
    }

    fn open_attempt(&self) -> Option<&Entry> {
        self.entries.iter().rev().find(|entry| {
            entry.attempt.is_some() && entry.receipt.delivery == AnswerDelivery::Unknown
        })
    }

    pub fn unresolved(&self) -> Option<Uuid> {
        self.open_attempt().and_then(|entry| entry.attempt)
    }

    pub fn latest(&self) -> Option<&Entry> {
        // The outstanding send is the one the person needs to check, even
        // when a portal answer sorts later on the provider's clock.
        self.open_attempt().or_else(|| self.entries.last())
    }

    pub fn resolve(&mut self, resolution: Resolution) -> Result<(), tonic::Status> {
        let attempt = self.unresolved().ok_or_else(super::invalid)?;
        if super::sending::active(attempt) {
            return Err(super::invalid());
        }
        let entry = self.entries.iter_mut().find(|entry| entry.attempt == Some(attempt))
            .ok_or_else(super::invalid)?;
        entry.receipt.delivery = match (resolution.finding, self.sandbox) {
            (Finding::NotSent, _) => AnswerDelivery::NotSent,
            (Finding::Sent, Some(true)) => AnswerDelivery::Sandbox,
            (Finding::Sent, _) => AnswerDelivery::Sent,
        };
        entry.resolution = Some(resolution);
        Ok(())
    }

    pub fn can_send(&self, answer: &Answer) -> bool {
        rules::valid(answer)
            && self.allows(answer.status)
            && !(self.decision.approval.is_some()
                && answer.status == AnswerStatus::Accepted
                && (answer.reason_code.is_some() || answer.reason.is_some()))
    }

    pub fn reserve(&mut self, actor: Uuid, answer: Answer) -> Uuid {
        let attempt = Uuid::new_v4();
        self.entries.push(Entry {
            attempt: Some(attempt),
            actor: Some(actor),
            created_at: Timestamp::now(),
            answer,
            receipt: Receipt::new(AnswerDelivery::Unknown),
            saved_decision: None,
            resolution: None,
        });
        attempt
    }

    pub fn finish(&mut self, attempt: Uuid, outcome: Outcome) -> bool {
        let Some(entry) = self.entries.iter_mut().find(|e| e.attempt == Some(attempt)) else {
            return false;
        };
        if let Some(decision) = outcome.decision {
            if self.decision.approval_at <= decision.approval_at || decision.approval_at.is_none() {
                self.decision = decision.clone();
            }
            entry.saved_decision = Some(decision);
        }
        // A parallel history read may already have observed a final dispatch.
        if entry.receipt.delivery == AnswerDelivery::Unknown {
            entry.receipt = normalize(outcome.receipt, self.sandbox);
        }
        true
    }

    // Keep independent observations even when another row conflicts. Only
    // match an id-less POST if the match is unique in both directions.
    pub fn reconcile(&mut self, rows: Vec<HistoryItem>, mut missing: bool) -> HistoryRead {
        let mut incomplete = missing;
        let mut fresh = Vec::new();
        for row in rows {
            if !rules::valid(&row.answer)
                || row.receipt.id.is_none()
                || (row.receipt.delivery == AnswerDelivery::Sandbox && self.sandbox != Some(true))
            {
                missing = true;
                incomplete = true;
                continue;
            }
            if let Some(entry) = self.entries.iter_mut().find(|e| e.receipt.id == row.receipt.id) {
                if merge(entry, row, self.sandbox).is_err() {
                    incomplete = true;
                }
            } else {
                fresh.push(row);
            }
        }

        // A missing row on an incomplete page could be another candidate
        // for our lost POST. An unrelated conflict between recognizable rows
        // does not prevent matching the other answers.
        let mut candidates = Vec::new();
        let mut counts = vec![0_usize; self.entries.len()];
        for row in &fresh {
            let mut possible = Vec::new();
            for (index, entry) in self.entries.iter().enumerate() {
                if entry.matches_new(row) {
                    possible.push(index);
                    counts[index] += 1;
                }
            }
            candidates.push(possible);
        }
        for (row, possible) in fresh.into_iter().zip(candidates) {
            match possible.as_slice() {
                [] => self.entries.push(Entry {
                    attempt: None,
                    actor: None,
                    created_at: row.created_at,
                    answer: row.answer,
                    receipt: normalize(row.receipt, self.sandbox),
                    saved_decision: None,
                    resolution: None,
                }),
                &[index] if counts[index] == 1 => {
                    let entry = &mut self.entries[index];
                    if missing && entry.receipt.delivery == AnswerDelivery::Unknown {
                        continue;
                    }
                    if merge(entry, row, self.sandbox).is_err() {
                        incomplete = true;
                    }
                }
                _ => incomplete = true,
            }
        }
        self.entries.sort_by_key(|e| e.created_at);
        if incomplete { HistoryRead::Incomplete } else { HistoryRead::Complete }
    }

    pub fn rejected(&self) -> bool {
        self.decision.approval == Some(Approval::Rejected)
            || self.entries.iter().any(|entry| {
                entry.answer.status == AnswerStatus::Rejected
                    && (entry.communicated() || entry.receipt.delivery == AnswerDelivery::Queued)
            })
    }
}

fn normalize(mut receipt: Receipt, sandbox: Option<bool>) -> Receipt {
    match (sandbox, receipt.delivery) {
        (Some(true), AnswerDelivery::Sent) => receipt.delivery = AnswerDelivery::Sandbox,
        (Some(false), AnswerDelivery::Sandbox) => receipt.delivery = AnswerDelivery::Unknown,
        _ => {}
    }
    receipt
}

fn merge(entry: &mut Entry, row: HistoryItem, sandbox: Option<bool>) -> Result<(), ()> {
    let mut receipt = normalize(row.receipt, sandbox);
    if entry.answer != row.answer
        || entry
            .receipt
            .message_id
            .as_ref()
            .zip(receipt.message_id.as_ref())
            .is_some_and(|(a, b)| a != b)
    {
        return Err(());
    }
    // A person's finding remains in the audit trail. The first matching
    // provider receipt supplies the actual queue or failure state.
    let manual = entry.resolution.is_some() && entry.receipt.id.is_none();
    if !manual && !entry.pending() && receipt.delivery != entry.receipt.delivery {
        return Err(());
    }
    receipt.message_id = receipt
        .message_id
        .or_else(|| entry.receipt.message_id.clone());
    entry.receipt = receipt;
    // Local creation time orders our own attempts and must never be replaced
    // with the postman's clock.
    if entry.attempt.is_none() {
        entry.created_at = row.created_at;
    }
    Ok(())
}
