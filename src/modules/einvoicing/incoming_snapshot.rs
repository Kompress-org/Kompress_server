//! One server-owned receipt format. Hash the stored bytes, never a
//! reserialization of the API response or a fresh interpretation of the XML.

use common::proto::kompress::einvoicing as api;
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::JsonObject;
use super::correction::Correction;
use super::incoming::State;
use super::invoice_validation::{Difference, Invoice, Kind};
use crate::digest::sha256_hex;

const FORMAT: &[u8] = b"kompress-inbox\n";

// Bind a correction to one reviewed receipt. Local advisory reports never
// affect the comparison, the review digest or approval.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Original {
    pub id: i64,
    pub snapshot_sha256: String,
    pub comparison: Correction,
}

impl Original {
    fn consistent(&self, invoice: &Invoice) -> bool {
        let valid_hash = |value: &str| value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit());
        let comparison = &self.comparison;
        self.id > 0
            && valid_hash(&self.snapshot_sha256)
            && valid_hash(&comparison.original_xml_sha256)
            && !comparison.original_number.trim().is_empty()
            && comparison.original_number != invoice.number
            && invoice.prior_invoice_numbers.as_slice() == std::slice::from_ref(&comparison.original_number)
            && matches!(
                (comparison.original_issue_date.parse::<jiff::civil::Date>(), invoice.issue_date.parse::<jiff::civil::Date>()),
                (Ok(original), Ok(correction)) if original <= correction
            )
            && !comparison.changes.is_empty()
            && comparison.changes.iter().all(|change| !change.path.is_empty() && change.before != change.after)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CorrectionReview {
    Unmatched,
    Invalid,
    Linked(Original),
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Validation {
    Passed,
    Warnings,
    Blocked(String),
}

impl Validation {
    // Match the frozen findings to their sources without rerunning the
    // parser. Structural and routing failures have no verified projection.
    fn from_evidence(
        invoice: Option<&Invoice>, correction: Option<&CorrectionReview>, error: &str,
    ) -> Result<Self, Unreadable> {
        use Unreadable::Damaged;
        let blocked = match (invoice, correction) {
            (None, None | Some(CorrectionReview::Invalid)) => true,
            (None, _) => return Err(Damaged),
            (Some(invoice), _) if !invoice.consistent() => return Err(Damaged),
            (Some(invoice), None) if !matches!(invoice.kind, Kind::Correction) => invoice.blocked(),
            (Some(invoice), Some(review)) if matches!(invoice.kind, Kind::Correction) => match review {
                CorrectionReview::Linked(link) if !invoice.blocked() && link.consistent(invoice) => false,
                CorrectionReview::Unmatched | CorrectionReview::Invalid => true,
                _ => return Err(Damaged),
            },
            _ => return Err(Damaged),
        };
        if blocked == error.is_empty() {
            return Err(Damaged);
        }
        Ok(if blocked {
            Self::Blocked(error.to_owned())
        } else if invoice.is_some_and(|value| value.has_warnings() || !value.vat_differences.is_empty()) {
            Self::Warnings
        } else {
            Self::Passed
        })
    }

    fn to_proto(&self, correction: bool) -> api::ReceivedValidation {
        use api::ReceivedValidation as Verdict;
        match (correction, self) {
            (false, Self::Passed) => Verdict::Passed,
            (false, Self::Warnings) => Verdict::Warnings,
            (false, Self::Blocked(_)) => Verdict::Blocked,
            (true, Self::Passed) => Verdict::CorrectionPassed,
            (true, Self::Warnings) => Verdict::CorrectionWarnings,
            (true, Self::Blocked(_)) => Verdict::CorrectionBlocked,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    xml_sha256: String,
    identity: Option<String>,
    invoice: Option<Invoice>,
    validation: Validation,
    correction: Option<CorrectionReview>,
}

pub(super) struct Sealed {
    pub state: State,
    pub validation: api::ReceivedValidation,
    pub evidence: Stored,
}

pub(super) struct VerifiedReview {
    pub invoice: Option<api::ReceivedInvoice>,
    pub validation: api::ReceivedValidation,
    pub vat_differences: Vec<api::ReceivedVatDifference>,
    pub discrepancies: Vec<api::ReceivedDiscrepancy>,
    pub correction: Option<CorrectionReview>,
}

impl VerifiedReview {
    pub fn original(&self) -> Option<&Original> {
        match &self.correction {
            Some(CorrectionReview::Linked(original)) => Some(original),
            _ => None,
        }
    }
}

#[derive(sqlx::FromRow)]
pub(super) struct Stored {
    pub invoice_snapshot: Option<Vec<u8>>,
    pub invoice_sha256: Option<String>,
    pub invoice_identity: Option<String>,
    pub invoice_number: Option<String>,
    pub decided_snapshot_sha256: Option<String>,
    pub review_error: String,
    pub has_vat_rounding: bool,
    pub has_calculation_warning: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Unreadable {
    UnsupportedFormat,
    Damaged,
}

impl Unreadable {
    pub fn message_key(&self) -> &'static str {
        match self {
            Self::UnsupportedFormat => "server-receipt-format",
            Self::Damaged => "server-receipt-damaged",
        }
    }

    pub fn status(self) -> Status {
        match self {
            Self::UnsupportedFormat => {
                crate::i18n::status(tonic::Code::FailedPrecondition, self.message_key())
            }
            Self::Damaged => crate::error::data_loss("Received invoice evidence mismatch"),
        }
    }
}

impl Sealed {
    pub fn new(
        xml_sha256: &str, invoice: Option<Invoice>, error: &str, correction: Option<CorrectionReview>,
    ) -> Result<Self, Status> {
        let validation = Validation::from_evidence(invoice.as_ref(), correction.as_ref(), error)
            .map_err(|_| crate::error::internal("Inconsistent invoice validation result"))?;
        let state = match validation {
            Validation::Blocked(_) => State::Blocked,
            Validation::Passed | Validation::Warnings => State::Pending,
        };
        let invoice_identity = invoice.as_ref().map(Invoice::identity).transpose()?;
        let invoice_number = invoice.as_ref().map(|value| value.number.clone());
        let has_vat_rounding = invoice.as_ref().is_some_and(|value| !value.vat_differences.is_empty());
        let has_calculation_warning = invoice.as_ref().is_some_and(Invoice::has_warnings);
        let snapshot = Snapshot {
            xml_sha256: xml_sha256.into(),
            identity: invoice_identity.clone(),
            invoice,
            validation,
            correction,
        };
        let mut bytes = FORMAT.to_vec();
        serde_json::to_writer(&mut bytes, &snapshot).map_err(crate::error::internal)?;
        Ok(Self {
            state,
            validation: snapshot.validation.to_proto(snapshot.correction.is_some()),
            evidence: Stored {
                invoice_sha256: Some(sha256_hex(&bytes)),
                invoice_snapshot: Some(bytes),
                invoice_identity,
                invoice_number,
                decided_snapshot_sha256: None,
                review_error: error.into(),
                has_vat_rounding,
                has_calculation_warning,
            },
        })
    }
}

impl Stored {
    /// The indexed number and identity and the human decision must refer to
    /// this exact snapshot. A blocked receipt also carries a frozen result.
    pub fn verify(
        &self,
        xml_sha256: &str,
        state: State,
    ) -> Result<VerifiedReview, Unreadable> {
        use Unreadable::{Damaged, UnsupportedFormat};

        let bytes = self.invoice_snapshot.as_deref().filter(|bytes| !bytes.is_empty()).ok_or(Damaged)?;
        let digest = self.invoice_sha256.as_deref().ok_or(Damaged)?;
        let decided = matches!(
            state,
            State::Approved | State::Rejected | State::Journaled | State::ClosedWithoutPosting | State::CorrectionAccepted
        );
        if sha256_hex(bytes) != digest
            || self.decided_snapshot_sha256.as_deref() != decided.then_some(digest)
        {
            return Err(Damaged);
        }
        let body = bytes.strip_prefix(FORMAT).ok_or(UnsupportedFormat)?;
        let JsonObject(saved) = serde_json::from_slice::<JsonObject<Snapshot>>(body).map_err(|_| Damaged)?;
        let invoice = saved.invoice.as_ref();
        let correction = saved.correction.is_some();
        if saved.xml_sha256 != xml_sha256
            || saved.identity != self.invoice_identity
            || invoice.map(Invoice::identity).transpose().map_err(|_| Damaged)? != saved.identity
            || invoice.map(|value| &value.number) != self.invoice_number.as_ref()
            || invoice.is_some_and(Invoice::has_warnings) != self.has_calculation_warning
            || invoice.is_some_and(|value| !value.vat_differences.is_empty()) != self.has_vat_rounding
            || saved.validation != Validation::from_evidence(invoice, saved.correction.as_ref(), &self.review_error)?
            || matches!(saved.validation, Validation::Blocked(_)) != (state == State::Blocked)
            || (state == State::CorrectionAccepted && !correction)
            || (correction && matches!(state, State::Approved | State::Journaled | State::ClosedWithoutPosting))
        {
            return Err(Damaged);
        }
        Ok(VerifiedReview {
            invoice: invoice.map(Invoice::to_proto),
            validation: saved.validation.to_proto(correction),
            correction: saved.correction,
            vat_differences: invoice.into_iter().flat_map(|value| &value.vat_differences)
                .map(Difference::to_proto).collect(),
            discrepancies: invoice.map(Invoice::discrepancies).unwrap_or_default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::incoming_invoice;
    use super::super::tests::database::{EXPECTED, FULL_CREDIT_NOTE};
    use super::*;

    #[test]
    fn one_format_binds_the_suppliers_amounts_and_vat_warning_to_the_decision() {
        let xml = FULL_CREDIT_NOTE
            .replace(">10.00<", ">1.50<")
            .replace(">2.30<", ">0.34<")
            .replace(">12.30<", ">1.84<");
        let digest = sha256_hex(xml.as_bytes());
        let invoice = incoming_invoice::parse(&xml).unwrap();
        let mut stored = Sealed::new(&digest, Some(invoice), "", None).unwrap().evidence;
        let review = stored.verify(&digest, State::Pending).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::Warnings);
        assert_eq!(review.vat_differences.len(), 1);
        let warning = &review.vat_differences[0];
        assert_eq!(warning.declared.as_ref().unwrap().amount, "0.34");
        assert_eq!(warning.calculated.as_ref().unwrap().amount, "0.35");
        assert_eq!(warning.difference.as_ref().unwrap().amount, "-0.01");
        let invoice = review.invoice.unwrap();
        assert_eq!(invoice.lines[0].unit_price.as_ref().unwrap().amount, "1.50");
        assert_eq!(invoice.gross.unwrap().amount, "1.84");
        stored.decided_snapshot_sha256 = stored.invoice_sha256.clone();
        assert!(stored.verify(&digest, State::Approved).is_ok());
        stored.has_vat_rounding = false;
        assert!(matches!(stored.verify(&digest, State::Approved), Err(Unreadable::Damaged)));
        stored.has_vat_rounding = true;
        let bytes = stored.invoice_snapshot.as_mut().unwrap();
        let at = bytes.windows(5).position(|part| part == b"-0.01").unwrap();
        bytes[at + 4] = b'2';
        stored.invoice_sha256 = Some(sha256_hex(bytes));
        stored.decided_snapshot_sha256 = stored.invoice_sha256.clone();
        assert!(matches!(stored.verify(&digest, State::Approved), Err(Unreadable::Damaged)));
    }

    #[test]
    fn freezes_line_evidence_for_both_warnings_and_blocked_documents() {
        for (price, state, validation) in [
            ("10.01", State::Pending, api::ReceivedValidation::Warnings),
            ("16.00", State::Blocked, api::ReceivedValidation::Blocked),
        ] {
            let xml = FULL_CREDIT_NOTE.replace(
                "10.00</cbc:PriceAmount>", &format!("{price}</cbc:PriceAmount>"),
            );
            let digest = sha256_hex(xml.as_bytes());
            let invoice = incoming_invoice::parse(&xml).unwrap();
            let error = if state == State::Blocked { "invalid amount" } else { "" };
            let mut stored = Sealed::new(&digest, Some(invoice), error, None).unwrap().evidence;
            let review = stored.verify(&digest, state).unwrap();
            assert_eq!(review.validation, validation);
            assert_eq!(review.discrepancies.len(), 1);
            let discrepancy = &review.discrepancies[0];
            assert_eq!(discrepancy.rule(), api::InvoiceRule::LineNet);
            assert_eq!(discrepancy.declared.as_ref().unwrap().amount, "10.00");
            assert_eq!(discrepancy.calculated.as_ref().unwrap().amount, price);
            let invoice = review.invoice.unwrap();
            assert_eq!(invoice.lines[0].unit_price.as_ref().unwrap().amount, price);
            assert_eq!(invoice.payments[0].account_id, "SK3112000000198742637541");
            stored.has_calculation_warning = !stored.has_calculation_warning;
            assert!(matches!(stored.verify(&digest, state), Err(Unreadable::Damaged)));
            stored.has_calculation_warning = !stored.has_calculation_warning;
            stored.decided_snapshot_sha256 = stored.invoice_sha256.clone();
            assert_eq!(stored.verify(&digest, State::Approved).is_ok(), state == State::Pending);
        }
    }

    #[test]
    fn decision_is_bound_to_the_exact_review_even_if_the_snapshot_hash_is_replaced() {
        let xml = sha256_hex(EXPECTED.as_bytes());
        let mut review =
            Sealed::new(&xml, Some(incoming_invoice::parse(EXPECTED).unwrap()), "", None).unwrap().evidence;
        review.decided_snapshot_sha256 = review.invoice_sha256.clone();
        assert_eq!(review.verify(&xml, State::Approved).unwrap().validation, api::ReceivedValidation::Passed);
        let bytes = review.invoice_snapshot.as_mut().unwrap();
        bytes.push(b' ');
        review.invoice_sha256 = Some(sha256_hex(bytes));
        assert!(matches!(
            review.verify(&xml, State::Approved),
            Err(Unreadable::Damaged)
        ));
        review.decided_snapshot_sha256 = review.invoice_sha256.clone();
        review.invoice_identity = None;
        assert!(matches!(
            review.verify(&xml, State::Approved),
            Err(Unreadable::Damaged)
        ));
    }

    #[test]
    fn blocked_reviews_retain_the_original_error_and_distinguish_unsupported_formats() {
        let mut stored = Sealed::new("xml", None, "wrong receiver", None).unwrap().evidence;
        let review = stored.verify("xml", State::Blocked).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::Blocked);
        assert!(review.invoice.is_none());
        assert!(matches!(
            stored.verify("xml", State::Pending),
            Err(Unreadable::Damaged)
        ));
        stored.review_error.clear();
        assert!(matches!(
            stored.verify("xml", State::Blocked),
            Err(Unreadable::Damaged)
        ));
        stored.review_error = "wrong receiver".into();
        for marker in [1, 2, 3, 4, u8::MAX] {
            let bytes = stored.invoice_snapshot.as_mut().unwrap();
            bytes[0] = marker;
            stored.invoice_sha256 = Some(sha256_hex(bytes));
            assert!(matches!(
                stored.verify("xml", State::Blocked),
                Err(Unreadable::UnsupportedFormat)
            ));
        }
    }

    #[test]
    fn a_recognized_format_requires_named_fields_and_complete_line_prices() {
        let digest = sha256_hex(EXPECTED.as_bytes());
        let invoice = incoming_invoice::parse(EXPECTED).unwrap();
        let mut stored = Sealed::new(&digest, Some(invoice), "", None).unwrap().evidence;
        let bytes = stored.invoice_snapshot.as_ref().unwrap();
        let mut body: serde_json::Value = serde_json::from_slice(bytes.strip_prefix(FORMAT).unwrap()).unwrap();
        let mut extra = body.clone();
        extra["extra"] = true.into();
        let positional = serde_json::json!([
            body["xml_sha256"], body["identity"], body["invoice"], body["validation"], body["correction"]
        ]);
        body["invoice"]["lines"][0].as_object_mut().unwrap().remove("pricing");
        for damaged in [body, extra, positional] {
            let mut bytes = FORMAT.to_vec();
            serde_json::to_writer(&mut bytes, &damaged).unwrap();
            stored.invoice_sha256 = Some(sha256_hex(&bytes));
            stored.invoice_snapshot = Some(bytes);
            assert!(matches!(stored.verify(&digest, State::Pending), Err(Unreadable::Damaged)));
        }
    }

    #[test]
    fn correction_evidence_is_forbidden_on_ordinary_invoices_and_credit_notes() {
        for xml in [EXPECTED, FULL_CREDIT_NOTE] {
            let digest = sha256_hex(xml.as_bytes());
            let invoice = incoming_invoice::parse(xml).unwrap();
            assert!(Sealed::new(&digest, Some(invoice), "invalid", Some(CorrectionReview::Invalid)).is_err());

            let invoice = incoming_invoice::parse(xml).unwrap();
            let mut stored = Sealed::new(&digest, Some(invoice), "", None).unwrap().evidence;
            stored.decided_snapshot_sha256 = stored.invoice_sha256.clone();
            assert!(matches!(stored.verify(&digest, State::CorrectionAccepted), Err(Unreadable::Damaged)));

            let bytes = stored.invoice_snapshot.as_mut().unwrap();
            let mut saved: Snapshot = serde_json::from_slice(bytes.strip_prefix(FORMAT).unwrap()).unwrap();
            saved.correction = Some(CorrectionReview::Invalid);
            saved.validation = Validation::Blocked("invalid".into());
            bytes.truncate(FORMAT.len());
            serde_json::to_writer(&mut *bytes, &saved).unwrap();
            stored.invoice_sha256 = Some(sha256_hex(bytes));
            stored.decided_snapshot_sha256 = None;
            stored.review_error = "invalid".into();
            assert!(matches!(stored.verify(&digest, State::Blocked), Err(Unreadable::Damaged)));
        }
        let invalid = Sealed::new("xml", None, "invalid", Some(CorrectionReview::Invalid)).unwrap();
        assert_eq!(invalid.evidence.verify("xml", State::Blocked).unwrap().validation,
            api::ReceivedValidation::CorrectionBlocked);
        assert!(Sealed::new("xml", None, "missing", Some(CorrectionReview::Unmatched)).is_err());
    }
}
