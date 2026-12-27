use super::rules;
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
        self.receipt.id.is_none()
            && (self.pending() || self.communicated())
            && self.answer == item.answer
            && self.created_at.duration_since(item.created_at) < jiff::SignedDuration::from_secs(1)
            && self
                .receipt
                .message_id
                .as_ref()
                .is_none_or(|id| Some(id) == item.receipt.message_id.as_ref())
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

    pub fn unresolved(&self) -> Option<Uuid> {
        self.entries.iter().rev().find(|entry| entry.attempt.is_some())
            .filter(|entry| entry.receipt.delivery == AnswerDelivery::Unknown)
            .and_then(|entry| entry.attempt)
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

    // Merge, never replace. The portal may have sent other answers, omitted
    // old ones or returned a queue entry before our POST returned.
    pub fn reconcile(&mut self, rows: Vec<HistoryItem>) -> Result<(), ()> {
        let mut fresh = Vec::new();
        for row in rows {
            if !rules::valid(&row.answer)
                || row.receipt.id.is_none()
                || (row.receipt.delivery == AnswerDelivery::Sandbox && self.sandbox != Some(true))
            {
                return Err(());
            }
            if let Some(entry) = self
                .entries
                .iter_mut()
                .find(|e| e.receipt.id == row.receipt.id)
            {
                merge(entry, row, self.sandbox)?;
            } else {
                fresh.push(row);
            }
        }
        // A lost response or a 202 without an id has no replay key. Only
        // correlate a unique new match, in both directions. An empty list
        // or an ambiguous match leaves a pending attempt on hold.
        let mut matched = Vec::new();
        for row in &fresh {
            let candidates: Vec<_> = self
                .entries
                .iter()
                .enumerate()
                .filter(|(_, entry)| entry.matches_new(row))
                .collect();
            match candidates.as_slice() {
                [] => matched.push(None),
                [(index, entry)]
                    if fresh.iter().filter(|item| entry.matches_new(item)).count() == 1 =>
                {
                    matched.push(Some(*index))
                }
                _ => return Err(()),
            }
        }
        for (row, index) in fresh.into_iter().zip(matched) {
            if let Some(index) = index {
                merge(&mut self.entries[index], row, self.sandbox)?;
            } else {
                self.entries.push(Entry {
                    attempt: None,
                    actor: None,
                    created_at: row.created_at,
                    answer: row.answer,
                    receipt: normalize(row.receipt, self.sandbox),
                    saved_decision: None,
                    resolution: None,
                });
            }
        }
        self.entries.sort_by_key(|e| e.created_at);
        Ok(())
    }

    pub fn rejected(&self) -> bool {
        self.decision.approval == Some(Approval::Rejected)
            || self
                .entries
                .iter()
                .any(|e| e.communicated() && e.answer.status == AnswerStatus::Rejected)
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
    if !entry.pending() && receipt.delivery != entry.receipt.delivery {
        return Err(());
    }
    receipt.message_id = receipt
        .message_id
        .or_else(|| entry.receipt.message_id.clone());
    entry.receipt = receipt;
    entry.created_at = row.created_at;
    Ok(())
}
