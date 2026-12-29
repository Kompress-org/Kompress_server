use super::rules;
use digital_postman::{Approval, answers::*};
use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct Journal {
    pub decision: Decision,
    pub pending_decision: Option<Uuid>,
    /// The entry with the present decision while only we know it. The postman
    /// was not told yet, or could not take it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<Uuid>,
    pub sandbox: Option<bool>,
    pub entries: Vec<Entry>,
}

/// The list tells the time of a decision more exactly than the answer to it,
/// or not at all.
fn same(known: &Decision, approval: Option<Approval>, at: Option<Timestamp>) -> bool {
    known.approval == approval && known.approval_at.zip(at)
        .is_none_or(|(known, told)| known.duration_since(told).abs() < SignedDuration::from_secs(1))
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct Entry {
    /// None: known only from the postman's list.
    pub attempt: Option<Uuid>,
    pub actor: Option<Uuid>,
    pub created_at: Timestamp,
    pub answer: Answer,
    pub receipt: Receipt,
    pub saved_decision: Option<Decision>,
    pub resolution: Option<Resolution>,
    /// No message to the supplier belongs to it, only the saved decision.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub decision_only: bool,
    /// The bank accounts of the document a person confirmed with this approval,
    /// without spaces and in capitals.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verified_ibans: Vec<String>,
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
}

impl Journal {
    /// Adds what the postman lists. Only its own number says that a row is one
    /// of our answers. The same words at the same time prove nothing.
    pub fn include(&mut self, listed: Vec<ListedAnswer>) {
        for ListedAnswer { id, answer, delivery, created_at } in listed {
            let receipt = normalize(Receipt { id: Some(id), ..Receipt::new(delivery) }, self.sandbox);
            if let Some(known) = self.entries.iter_mut().find(|entry| entry.receipt.id == Some(id)) {
                // Only the list tells what became of an answer that waited at the postman.
                if known.attempt.is_none() || known.receipt.delivery == AnswerDelivery::Queued {
                    known.receipt.delivery = receipt.delivery;
                }
                continue;
            }
            self.insert(Entry {
                attempt: None, actor: None, created_at, answer, receipt, saved_decision: None, resolution: None,
                decision_only: false, verified_ibans: Vec::new(),
            });
        }
    }

    fn insert(&mut self, entry: Entry) {
        let place = self.entries.iter().rposition(|known| known.created_at <= entry.created_at).map_or(0, |last| last + 1);
        self.entries.insert(place, entry);
    }

    /// A decision of the postman that a newer one kept here outweighs. The
    /// postman may lose it too, so it stays in the history. No message
    /// belongs to it. `at` is its time, or the one of the listing.
    pub fn remember(&mut self, decision: Decision, at: Timestamp) {
        let status = match decision.approval {
            Some(Approval::Approved) => AnswerStatus::Accepted,
            Some(Approval::Rejected) => AnswerStatus::Rejected,
            Some(Approval::Pending) | None => return,
        };
        let known = |entry: &Entry| entry.saved_decision.as_ref().is_some_and(|saved| same(saved, decision.approval, Some(at)));
        if self.entries.iter().any(known) {
            return;
        }
        self.insert(Entry {
            attempt: None,
            actor: None,
            created_at: at,
            answer: Answer { status, reason_code: None, reason: None },
            receipt: Receipt::new(AnswerDelivery::NotSent),
            saved_decision: Some(decision),
            resolution: None,
            decision_only: false,
            verified_ibans: Vec::new(),
        });
    }

    /// The list tells neither who decided nor why. Both stay with the decision they were saved for.
    pub fn tell(&mut self, told: ListedDecision) {
        let listed = Decision { approval: told.approval, approval_at: told.approval_at, ..Default::default() };
        if self.kept.is_some() {
            // Of two decisions the newer one counts. `checkpoint` keeps the same rule for the row in the list.
            // Waiting there is no decision, it only means that the postman does not know ours yet.
            let newer = matches!(told.approval, Some(Approval::Approved | Approval::Rejected))
                && told.approval_at > self.decision.approval_at;
            if newer && told.approval == self.decision.approval {
                return self.confirm(listed);
            }
            if !newer {
                if let Some(at) = told.approval_at {
                    self.remember(listed, at);
                }
                return;
            }
            self.kept = None;
        }
        // The postman was told ours. That it waits there again, or takes no
        // decisions any more, is none.
        let decided = matches!(told.approval, Some(Approval::Approved | Approval::Rejected));
        if !decided && self.own().is_some_and(|entry| entry.decision_only) {
            return;
        }
        if !same(&self.decision, told.approval, told.approval_at) {
            self.confirm(listed);
        } else if self.decision.approval_at.is_none() {
            self.decision.approval_at = told.approval_at;
        }
    }

    /// The postman has the same decision now. Its time counts from then on, so
    /// that its list never looks newer. Who decided here and why stays, also
    /// when a later message carries the decision there once more.
    fn confirm(&mut self, told: Decision) {
        let ours = self.kept.take().is_some() || self.own().is_some_and(|entry| entry.decision_only);
        if ours && self.decision.approval == told.approval {
            self.decision.approval_at = told.approval_at;
        } else {
            self.decision = told;
        }
    }

    /// A decision made here is never older than one already known or just
    /// being told, whatever the two clocks say. The list tells a time more
    /// exactly than the answer to it, so there is a second between them.
    fn outlast(&mut self, known: Option<Timestamp>) {
        let after = known.and_then(|known| known.checked_add(SignedDuration::from_secs(1)).ok());
        self.decision.approval_at = self.decision.approval_at.max(after);
    }

    /// The postman took the decision of this entry.
    pub fn taken(&mut self, attempt: Uuid, told: &Decision) -> bool {
        let Some(place) = self.entries.iter().position(|entry| entry.attempt == Some(attempt)) else {
            return false;
        };
        self.settle(place, told);
        true
    }

    /// When a person decided here anew while this one was on its way, the new
    /// one counts and the postman still has to hear it.
    fn settle(&mut self, place: usize, told: &Decision) {
        if let Some(saved) = &mut self.entries[place].saved_decision && saved.approval == told.approval {
            // Its list tells this time from now on, and that is no other decision.
            saved.approval_at = told.approval_at.or(saved.approval_at);
        }
        let later = self.entries[place + 1..].iter().rev()
            .find(|entry| entry.decision_only || entry.attempt.is_some() && entry.attempt == self.kept);
        let Some(later) = later else {
            if self.kept.is_some() || self.decision.approval_at <= told.approval_at || told.approval_at.is_none() {
                self.confirm(told.clone());
            }
            return;
        };
        // A list read before the answer came told the earlier decision as a newer one. It is not.
        if self.kept.is_none() && same(&self.decision, told.approval, told.approval_at)
            && let Some(saved) = later.saved_decision.clone()
        {
            self.kept = later.attempt;
            self.decision = saved;
        }
        if self.kept.is_some() {
            self.outlast(told.approval_at);
        }
    }

    pub fn can_decide(&self) -> bool {
        self.decision.approval.is_some() && self.can_keep()
    }

    pub fn can_keep(&self) -> bool {
        self.pending_decision.is_none() && self.unresolved().is_none()
    }

    /// A decision the postman can not take. Nothing is sent.
    pub fn keep(&mut self, actor: Uuid, name: String, answer: Answer, note: Option<String>) {
        let attempt = self.reserve(actor, answer);
        self.decide(attempt, name, note);
        if let Some(entry) = self.entries.last_mut() {
            entry.receipt = Receipt::new(AnswerDelivery::NotFound);
        }
    }

    /// A decision that counts here at once, whatever the postman knows or
    /// thinks. An older one of the postman stays in the history.
    pub fn record(&mut self, actor: Uuid, name: String, status: AnswerStatus, note: Option<String>, listed: Option<Timestamp>) -> Uuid {
        // The answer to a private decision that is still on its way comes too late.
        self.pending_decision = None;
        if self.own().is_none() {
            let earlier = self.decision.clone();
            let at = earlier.approval_at.or(listed).unwrap_or_else(Timestamp::now);
            self.remember(earlier, at);
        }
        let attempt = self.reserve(actor, Answer { status, reason_code: None, reason: None });
        self.decide(attempt, name, note);
        self.outlast(listed);
        if let Some(entry) = self.entries.last_mut() {
            entry.receipt = Receipt::new(AnswerDelivery::NotSent);
            entry.decision_only = true;
        }
        attempt
    }

    /// The accounts confirmed with the present decision. One made elsewhere has
    /// none, because nobody could confirm them there.
    pub fn verified_ibans(&self) -> &[String] {
        self.own().map_or(&[][..], |entry| entry.verified_ibans.as_slice())
    }

    /// The person of this entry confirmed these accounts.
    pub fn verify(&mut self, attempt: Uuid, ibans: Vec<String>) {
        if let Some(entry) = self.entries.iter_mut().find(|entry| entry.attempt == Some(attempt)) {
            entry.verified_ibans = ibans;
        }
    }

    /// A message that waited here and never went out stands in the history, so
    /// that a person hears of it. Not when the supplier got the same words already.
    pub fn unsent(&mut self, actor: Uuid, answer: Answer, delivery: AnswerDelivery) {
        let told = |entry: &Entry| entry.answer == answer
            && (entry.communicated() || entry.receipt.delivery == AnswerDelivery::Queued);
        if self.entries.iter().any(told) {
            return;
        }
        self.reserve(actor, answer);
        if let Some(entry) = self.entries.last_mut() {
            entry.receipt = Receipt::new(delivery);
        }
    }

    /// The entry of the present decision when a person made it here.
    pub fn own(&self) -> Option<&Entry> {
        self.decision.approval_by.as_ref()?;
        self.entries.iter().rev().find(|entry| entry.attempt.is_some() && entry.saved_decision.as_ref().is_some_and(|saved| {
            saved.approval == self.decision.approval && saved.approval_by == self.decision.approval_by
                && saved.approval_note == self.decision.approval_note
        }))
    }

    /// Accepting or rejecting is a decision too, and here it counts alone,
    /// whatever becomes of the message.
    pub fn decide(&mut self, attempt: Uuid, name: String, note: Option<String>) {
        let Some(entry) = self.entries.iter_mut().find(|entry| entry.attempt == Some(attempt)) else { return };
        let approval = match entry.answer.status {
            AnswerStatus::Accepted => Approval::Approved,
            AnswerStatus::Rejected => Approval::Rejected,
            _ => return,
        };
        let known = self.decision.approval_at;
        self.decision = Decision {
            approval: Some(approval), approval_at: Some(entry.created_at), approval_by: Some(name), approval_note: note,
        };
        entry.saved_decision = Some(self.decision.clone());
        self.kept = Some(attempt);
        self.outlast(known);
    }

    pub fn allows(&self, next: AnswerStatus) -> bool {
        self.pending_decision.is_none() && self.entries.iter().all(|entry| {
            match entry.receipt.delivery {
                AnswerDelivery::Unknown => entry.attempt.is_none(),
                AnswerDelivery::Queued | AnswerDelivery::Sent | AnswerDelivery::Sandbox => {
                    rules::may_follow(&entry.answer, next)
                }
                _ => true,
            }
        })
    }

    fn newest(&self, delivery: AnswerDelivery) -> Option<&Entry> {
        self.entries.iter().rev().find(|entry| entry.attempt.is_some() && entry.receipt.delivery == delivery)
    }

    /// The postman did not have the document for a decision or a message of ours.
    pub fn not_found(&self) -> bool {
        self.newest(AnswerDelivery::NotFound).is_some()
    }

    fn open_attempt(&self) -> Option<&Entry> {
        self.newest(AnswerDelivery::Unknown)
    }

    pub fn unresolved(&self) -> Option<Uuid> {
        self.open_attempt().and_then(|entry| entry.attempt)
    }

    /// The answer whose end a person can record. iPoštár never tells what
    /// became of one it queued, only its website does.
    pub fn resolvable(&self) -> Option<Uuid> {
        self.open_attempt().or_else(|| self.newest(AnswerDelivery::Queued)).and_then(|entry| entry.attempt)
    }

    pub fn latest(&self) -> Option<&Entry> {
        // The outstanding send is the one the person needs to check, even
        // when a portal answer sorts later on the provider's clock.
        self.open_attempt().or_else(|| self.entries.iter().rev().find(|entry| !entry.decision_only))
    }

    pub fn resolve(&mut self, resolution: Resolution) -> Result<(), tonic::Status> {
        let attempt = self.resolvable().ok_or_else(super::invalid)?;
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

    /// Just this message of ours went out, or nobody knows whether it did.
    pub fn told(&self, answer: &Answer) -> bool {
        use AnswerDelivery::{Queued, Sandbox, Sent, Unknown};
        self.entries.iter().any(|entry| {
            entry.attempt.is_some() && entry.answer == *answer
                && matches!(entry.receipt.delivery, Unknown | Queued | Sent | Sandbox)
        })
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
            decision_only: false,
            verified_ibans: Vec::new(),
        });
        attempt
    }

    pub fn finish(&mut self, attempt: Uuid, outcome: Outcome) -> bool {
        let Some(index) = self.entries.iter().position(|e| e.attempt == Some(attempt)) else {
            return false;
        };
        if let Some(decision) = &outcome.decision {
            self.settle(index, decision);
        }
        let entry = &mut self.entries[index];
        if outcome.decision.is_some() {
            entry.saved_decision = outcome.decision;
        }
        if entry.receipt.delivery == AnswerDelivery::Unknown {
            entry.receipt = normalize(outcome.receipt, self.sandbox);
        }
        true
    }

    pub fn rejected(&self) -> bool {
        self.decision.approval == Some(Approval::Rejected)
            || self.entries.iter().any(|entry| {
                entry.answer.status == AnswerStatus::Rejected
                    && (entry.communicated() || entry.receipt.delivery == AnswerDelivery::Queued)
            })
            || self.decided_here().is_some_and(|entry| entry.answer.status == AnswerStatus::Rejected)
    }

    /// The decision that counts, whoever made it and wherever. Without one of the
    /// approvals the newest answer to the supplier stands for it. `DECIDED` tells
    /// the same for many documents.
    pub fn decided(&self) -> Option<Approval> {
        match self.decision.approval {
            Some(approval @ (Approval::Approved | Approval::Rejected)) => Some(approval),
            _ if self.rejected() => Some(Approval::Rejected),
            _ => self.decided_here()
                .filter(|entry| matches!(entry.answer.status, AnswerStatus::Accepted | AnswerStatus::Paid))
                .map(|_| Approval::Approved),
        }
    }

    /// An account without approvals has no other record of a decision than the
    /// answer to the supplier. One the supplier can not get still counts here,
    /// with its person and time. Nobody else knows it, so the newest one holds.
    fn decided_here(&self) -> Option<&Entry> {
        use AnswerDelivery::{NotPeppol, NotSupported, Queued};
        if self.decision.approval.is_some() {
            return None;
        }
        self.entries.iter().rev()
            .find(|entry| entry.communicated() || matches!(entry.receipt.delivery, Queued | NotSupported | NotPeppol))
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
