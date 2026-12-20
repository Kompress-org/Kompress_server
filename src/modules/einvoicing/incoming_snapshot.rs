//! An inbox snapshot is an archival format owned by the server. Its first
//! byte selects the decoder. Hash the stored bytes, never a reserialization
//! of the API response or a fresh interpretation of the original XML.

use common::iso_money::{IsoMoney, money_to_proto};
use common::proto::kompress::einvoicing as api;
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::correction::Correction;
use super::incoming::State;
use super::invoice_validation::InvoiceV3;
use super::official::Report;
use crate::digest::sha256_hex;

const VERSION_1: u8 = 1;
const VERSION_2: u8 = 2;
const VERSION_3: u8 = 3;
const VERSION_4: u8 = 4;
const VERSION_5: u8 = 5;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Invoice,
    CreditNote,
    Correction,
}

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct Amount(#[serde(with = "common::iso_money::serde")] pub IsoMoney);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LineV1 {
    pub id: String,
    pub description: String,
    pub quantity: String,
    pub unit: String,
    pub net: Amount,
    pub vat_rate: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct VatV1 {
    pub category: String,
    pub rate: String,
    pub taxable: Amount,
    pub tax: Amount,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InvoiceV1 {
    pub kind: Kind,
    pub number: String,
    pub issue_date: String,
    pub due_date: String,
    pub supplier: String,
    pub supplier_id: String,
    pub customer: String,
    pub customer_id: String,
    pub net: Amount,
    pub tax: Amount,
    pub gross: Amount,
    pub payable: Amount,
    pub lines: Vec<LineV1>,
    pub prepaid: Option<Amount>,
    pub rounding: Option<Amount>,
    pub buyer_reference: String,
    pub order_reference: String,
    pub prior_invoice_numbers: Vec<String>,
    pub vat_breakdown: Vec<VatV1>,
    pub allowances: Option<Amount>,
    pub charges: Option<Amount>,
}

impl InvoiceV1 {
    /// The duplicate key stays independent of protobuf numbering, receiving
    /// channel, snapshot format and future changes to the review fields.
    fn identity(&self) -> Result<String, Status> {
        let key = serde_json::to_vec(&(
            self.supplier_id.to_ascii_lowercase(),
            // A correction has its own invoice number. It cannot reserve a
            // second copy of the same supplier invoice under a different kind.
            match self.kind {
                Kind::Correction => Kind::Invoice,
                kind => kind,
            },
            self.number.trim(),
            &self.issue_date,
        ))
        .map_err(crate::error::internal)?;
        Ok(sha256_hex(&key))
    }

    pub(super) fn to_proto(&self) -> api::ReceivedInvoice {
        let optional =
            |value: &Option<Amount>| value.as_ref().map(|value| money_to_proto(&value.0));
        api::ReceivedInvoice {
            kind: match self.kind {
                Kind::Invoice => api::ReceivedKind::Invoice,
                Kind::CreditNote => api::ReceivedKind::CreditNote,
                Kind::Correction => api::ReceivedKind::Correction,
            }
            .into(),
            number: self.number.clone(),
            issue_date: self.issue_date.clone(),
            due_date: self.due_date.clone(),
            supplier: self.supplier.clone(),
            supplier_id: self.supplier_id.clone(),
            customer: self.customer.clone(),
            customer_id: self.customer_id.clone(),
            currency: self.gross.0.currency().iso_alpha_code.into(),
            net: Some(money_to_proto(&self.net.0)),
            tax: Some(money_to_proto(&self.tax.0)),
            gross: Some(money_to_proto(&self.gross.0)),
            payable: Some(money_to_proto(&self.payable.0)),
            lines: self
                .lines
                .iter()
                .map(|line| api::ReceivedLine {
                    id: line.id.clone(),
                    description: line.description.clone(),
                    quantity: line.quantity.clone(),
                    unit: line.unit.clone(),
                    net: Some(money_to_proto(&line.net.0)),
                    vat_rate: line.vat_rate.clone(),
                    ..Default::default()
                })
                .collect(),
            prepaid: optional(&self.prepaid),
            rounding: optional(&self.rounding),
            buyer_reference: self.buyer_reference.clone(),
            order_reference: self.order_reference.clone(),
            prior_invoice_numbers: self.prior_invoice_numbers.clone(),
            vat_breakdown: self
                .vat_breakdown
                .iter()
                .map(|vat| api::ReceivedVat {
                    category: vat.category.clone(),
                    rate: vat.rate.clone(),
                    taxable: Some(money_to_proto(&vat.taxable.0)),
                    tax: Some(money_to_proto(&vat.tax.0)),
                })
                .collect(),
            allowances: optional(&self.allowances),
            charges: optional(&self.charges),
            ..Default::default()
        }
    }
}

/// These checks cover receipt participants and the supported UBL fields,
/// totals and VAT breakdown. A changed rule set needs its own variant.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Validation {
    InvoiceAndParticipantsV1Passed(Box<InvoiceV1>),
    InvoiceAndParticipantsV1Blocked(String),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotV1 {
    xml_sha256: String,
    identity: Option<String>,
    validation: Validation,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Difference {
    pub category: String,
    pub rate: String,
    pub taxable: Amount,
    pub declared: Amount,
    pub calculated: Amount,
    pub difference: Amount,
}

impl Difference {
    pub fn to_proto(&self) -> api::ReceivedVatDifference {
        api::ReceivedVatDifference {
            category: self.category.clone(),
            rate: self.rate.clone(),
            taxable: Some(money_to_proto(&self.taxable.0)),
            declared: Some(money_to_proto(&self.declared.0)),
            calculated: Some(money_to_proto(&self.calculated.0)),
            difference: Some(money_to_proto(&self.difference.0)),
        }
    }
}

/// Keep the supplier's invoice unchanged. The separate list records the
/// signed discrepancy for each affected category in document order.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InvoiceV2 {
    pub invoice: InvoiceV1,
    pub vat_differences: Vec<Difference>,
}

impl std::ops::Deref for InvoiceV2 {
    type Target = InvoiceV1;

    fn deref(&self) -> &Self::Target {
        &self.invoice
    }
}

impl InvoiceV2 {
    // Validate the links and signed amounts in the frozen evidence without
    // running today's parser or replacing any historical VAT decision.
    pub(super) fn consistent_differences(&self) -> bool {
        let mut breakdown = self.vat_breakdown.iter();
        let currency = self.gross.0.currency();
        self.vat_differences.iter().all(|warning| {
            let Some(group) = breakdown.find(|vat| {
                vat.category == warning.category && vat.rate == warning.rate
            }) else {
                return false;
            };
            warning.taxable.0 == group.taxable.0
                && warning.declared.0 == group.tax.0
                && warning.taxable.0.currency() == currency
                && warning.declared.0.currency() == currency
                && warning.calculated.0.currency() == currency
                && warning.difference.0.currency() == currency
                && !warning.difference.0.amount().is_zero()
                && warning.declared.0.amount().checked_sub(*warning.calculated.0.amount())
                    == Some(*warning.difference.0.amount())
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ValidationV2 {
    Passed(Box<InvoiceV2>),
    VatRounding(Box<InvoiceV2>),
    Blocked(String),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotV2 {
    xml_sha256: String,
    identity: Option<String>,
    validation: ValidationV2,
}

// A mathematical failure retains the supplier's values for inspection.
// Structural and routing failures never expose an unverified projection.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ValidationV3 {
    Passed(Box<InvoiceV3>),
    Warnings(Box<InvoiceV3>),
    Inconsistent(Box<InvoiceV3>, String),
    Blocked(String),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotV3 {
    xml_sha256: String,
    identity: Option<String>,
    validation: ValidationV3,
}

// Keep the full report even when no invoice can be projected. Its release,
// diagnostics and the supplier's original XML digest share one decision hash.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotV4 {
    review: SnapshotV3,
    official: Report,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Original {
    pub id: i64,
    pub snapshot_sha256: String,
    pub comparison: Correction,
}

impl Original {
    fn consistent(&self, invoice: &InvoiceV3) -> bool {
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

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotV5 {
    invoice: SnapshotV4,
    correction: CorrectionReview,
}

pub(super) struct VerifiedReview {
    pub invoice: Option<api::ReceivedInvoice>,
    pub validation: api::ReceivedValidation,
    pub vat_differences: Vec<api::ReceivedVatDifference>,
    pub discrepancies: Vec<api::ReceivedDiscrepancy>,
    pub official: Option<Report>,
    pub correction: Option<CorrectionReview>,
}

impl VerifiedReview {
    pub fn needs_refresh(&self, state: State) -> Result<bool, Status> {
        // A later release cannot invalidate an existing business decision.
        if !matches!(state, State::Pending | State::Blocked) {
            return Ok(false);
        }
        if matches!(self.correction, Some(CorrectionReview::Unmatched)) {
            return Ok(true);
        }
        match &self.official {
            Some(report) => Ok(!report.current()?),
            None => Ok(true),
        }
    }

    pub fn needs_recheck(&self, state: State, xml: &str) -> Result<bool, Status> {
        // Earlier parsers blocked 384 before recording a projection.
        Ok(self.needs_refresh(state)? || (state == State::Blocked
            && self.validation == api::ReceivedValidation::V4Blocked
            && self.invoice.is_none()
            && crate::modules::xml::parse(xml).is_ok_and(|doc| super::correction::is_correction(&doc))))
    }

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
    UnsupportedVersion,
    Damaged,
}

impl Unreadable {
    pub fn message_key(&self) -> &'static str {
        match self {
            Self::UnsupportedVersion => "server-receipt-version",
            Self::Damaged => "server-receipt-damaged",
        }
    }

    pub fn status(self) -> Status {
        match self {
            Self::UnsupportedVersion => {
                crate::i18n::status(tonic::Code::FailedPrecondition, self.message_key())
            }
            Self::Damaged => crate::error::data_loss("Received invoice evidence mismatch"),
        }
    }
}

impl Stored {
    pub fn seal(
        xml_sha256: &str, invoice: Option<InvoiceV3>, error: &str, official: Report,
    ) -> Result<(State, Self), Status> {
        Self::seal_review(xml_sha256, invoice, error, official, None)
    }

    pub fn seal_review(
        xml_sha256: &str, invoice: Option<InvoiceV3>, error: &str, official: Report,
        correction: Option<CorrectionReview>,
    ) -> Result<(State, Self), Status> {
        if invoice.as_ref().is_some_and(|value| matches!(value.kind, Kind::Correction) != correction.is_some()) {
            return Err(crate::error::internal("Inconsistent correction evidence"));
        }
        let invoice_identity = invoice.as_ref().map(|value| value.identity()).transpose()?;
        let invoice_number = invoice.as_ref().map(|value| value.number.clone());
        let has_vat_rounding = invoice.as_ref().is_some_and(|value| !value.vat_differences.is_empty());
        let has_calculation_warning = invoice.as_ref().is_some_and(InvoiceV3::has_warnings);
        let blocked = official.blocked() || invoice.as_ref().is_none_or(InvoiceV3::blocked)
            || matches!(correction, Some(CorrectionReview::Unmatched | CorrectionReview::Invalid));
        let validation = match invoice {
            Some(invoice) if blocked && !error.is_empty() => {
                ValidationV3::Inconsistent(Box::new(invoice), error.into())
            }
            Some(invoice) if !blocked && error.is_empty() => {
                if has_calculation_warning || has_vat_rounding || official.has_warnings() {
                    ValidationV3::Warnings(Box::new(invoice))
                } else {
                    ValidationV3::Passed(Box::new(invoice))
                }
            }
            None if !error.is_empty() => ValidationV3::Blocked(error.into()),
            _ => {
                return Err(crate::error::internal(
                    "Inconsistent invoice validation result",
                ));
            }
        };
        let invoice = SnapshotV4 {
            review: SnapshotV3 {
                xml_sha256: xml_sha256.into(),
                identity: invoice_identity.clone(),
                validation,
            },
            official,
        };
        let mut bytes = Vec::new();
        if let Some(correction) = correction {
            bytes.push(VERSION_5);
            serde_json::to_writer(&mut bytes, &SnapshotV5 { invoice, correction })
        } else {
            bytes.push(VERSION_4);
            serde_json::to_writer(&mut bytes, &invoice)
        }.map_err(crate::error::internal)?;
        let state = if blocked { State::Blocked } else { State::Pending };
        Ok((state, Self {
            invoice_sha256: Some(sha256_hex(&bytes)),
            invoice_snapshot: Some(bytes),
            invoice_identity,
            invoice_number,
            decided_snapshot_sha256: None,
            review_error: error.into(),
            has_vat_rounding,
            has_calculation_warning,
        }))
    }

    fn verify_priced(
        &self, saved: SnapshotV3, official: Option<Report>, correction: Option<CorrectionReview>,
        xml_sha256: &str, state: State,
    ) -> Result<VerifiedReview, Unreadable> {
        use api::ReceivedValidation as ResultKind;
        use Unreadable::Damaged;

        if saved.xml_sha256 != xml_sha256 || saved.identity != self.invoice_identity {
            return Err(Damaged);
        }
        let (passed, warnings, blocked) = if correction.is_some() {
            (ResultKind::V5Passed, ResultKind::V5Warnings, ResultKind::V5Blocked)
        } else if official.is_some() {
            (ResultKind::V4Passed, ResultKind::V4Warnings, ResultKind::V4Blocked)
        } else {
            (ResultKind::V3Passed, ResultKind::V3Warnings, ResultKind::V3Blocked)
        };
        let money_warning = self.has_vat_rounding || self.has_calculation_warning;
        let flagged = money_warning || official.as_ref().is_some_and(Report::has_warnings);
        let (invoice, validation, error) = match saved.validation {
            ValidationV3::Passed(invoice) if !flagged => (invoice, passed, None),
            ValidationV3::Warnings(invoice) if flagged => (invoice, warnings, None),
            ValidationV3::Inconsistent(invoice, error) if !error.is_empty() => {
                (invoice, blocked, Some(error))
            }
            ValidationV3::Blocked(error)
                if state == State::Blocked && !error.is_empty() && error == self.review_error
                    && matches!(correction, None | Some(CorrectionReview::Invalid))
                    && !money_warning && self.invoice_number.is_none() && self.invoice_identity.is_none() =>
            {
                return Ok(VerifiedReview {
                    invoice: None, validation: blocked, official, correction,
                    vat_differences: Vec::new(), discrepancies: Vec::new(),
                });
            }
            _ => return Err(Damaged),
        };
        let bad_link = match &correction {
            Some(CorrectionReview::Linked(original)) => {
                if !original.consistent(&invoice) {
                    return Err(Damaged);
                }
                false
            }
            Some(CorrectionReview::Unmatched | CorrectionReview::Invalid) => true,
            None => false,
        };
        if matches!(invoice.kind, Kind::Correction) != correction.is_some()
            || error.is_some() != (state == State::Blocked)
            || error.as_deref().unwrap_or_default() != self.review_error
            || (invoice.blocked() || official.as_ref().is_some_and(Report::blocked) || bad_link) != error.is_some()
            || invoice.has_warnings() != self.has_calculation_warning
            || invoice.vat_differences.is_empty() == self.has_vat_rounding
            || Some(&invoice.number) != self.invoice_number.as_ref()
            || Some(invoice.identity().map_err(|_| Damaged)?) != self.invoice_identity
            || !invoice.consistent()
        {
            return Err(Damaged);
        }
        Ok(VerifiedReview {
            invoice: Some(invoice.to_proto()),
            validation,
            official,
            correction,
            vat_differences: invoice.vat_differences.iter().map(Difference::to_proto).collect(),
            discrepancies: invoice.discrepancies(),
        })
    }

    /// The indexed number and identity and the human decision must refer to
    /// this exact snapshot. A blocked receipt also carries a frozen result.
    pub fn verify(
        &self,
        xml_sha256: &str,
        state: State,
    ) -> Result<VerifiedReview, Unreadable> {
        use api::ReceivedValidation as ResultKind;
        use Unreadable::{Damaged, UnsupportedVersion};

        let bytes = self.invoice_snapshot.as_deref().ok_or(Damaged)?;
        let digest = self.invoice_sha256.as_deref().ok_or(Damaged)?;
        let decided = matches!(state, State::Approved | State::Rejected | State::Journaled | State::CorrectionAccepted);
        if sha256_hex(bytes) != digest
            || self.decided_snapshot_sha256.as_deref() != decided.then_some(digest)
        {
            return Err(Damaged);
        }
        let (&version, body) = bytes.split_first().ok_or(Damaged)?;
        if (state == State::CorrectionAccepted && version != VERSION_5)
            || (version == VERSION_5 && matches!(state, State::Approved | State::Journaled))
        {
            return Err(Damaged);
        }
        let (source, identity, validation, outcome) = match version {
            VERSION_1 => {
                let saved: SnapshotV1 = serde_json::from_slice(body).map_err(|_| Damaged)?;
                let (validation, outcome) = match saved.validation {
                    Validation::InvoiceAndParticipantsV1Passed(invoice) => {
                        (ResultKind::V1Passed, Ok((invoice, Vec::new())))
                    }
                    Validation::InvoiceAndParticipantsV1Blocked(error) => (ResultKind::V1Blocked, Err(error)),
                };
                (saved.xml_sha256, saved.identity, validation, outcome)
            }
            VERSION_2 => {
                let saved: SnapshotV2 = serde_json::from_slice(body).map_err(|_| Damaged)?;
                let (validation, outcome) = match saved.validation {
                    ValidationV2::Passed(value) if value.vat_differences.is_empty() => {
                        (ResultKind::V2Passed, Ok((Box::new(value.invoice), Vec::new())))
                    }
                    ValidationV2::VatRounding(value)
                        if !value.vat_differences.is_empty() && value.consistent_differences() =>
                    {
                        let differences = value.vat_differences.iter().map(Difference::to_proto).collect();
                        (ResultKind::V2VatRounding, Ok((Box::new(value.invoice), differences)))
                    }
                    ValidationV2::Blocked(error) => (ResultKind::V2Blocked, Err(error)),
                    _ => return Err(Damaged),
                };
                (saved.xml_sha256, saved.identity, validation, outcome)
            }
            VERSION_3 => {
                let saved = serde_json::from_slice(body).map_err(|_| Damaged)?;
                return self.verify_priced(saved, None, None, xml_sha256, state);
            }
            VERSION_4 => {
                let saved: SnapshotV4 = serde_json::from_slice(body).map_err(|_| Damaged)?;
                return self.verify_priced(saved.review, Some(saved.official), None, xml_sha256, state);
            }
            VERSION_5 => {
                let saved: SnapshotV5 = serde_json::from_slice(body).map_err(|_| Damaged)?;
                return self.verify_priced(
                    saved.invoice.review, Some(saved.invoice.official), Some(saved.correction), xml_sha256, state,
                );
            }
            _ => return Err(UnsupportedVersion),
        };
        if source != xml_sha256 || identity != self.invoice_identity || self.has_calculation_warning
            || self.has_vat_rounding != (validation == ResultKind::V2VatRounding)
        {
            return Err(Damaged);
        }
        match outcome {
            Ok((invoice, vat_differences)) => {
                if state == State::Blocked || matches!(invoice.kind, Kind::Correction)
                    || !self.review_error.is_empty()
                    || Some(&invoice.number) != self.invoice_number.as_ref()
                    || Some(invoice.identity().map_err(|_| Damaged)?) != self.invoice_identity
                {
                    return Err(Damaged);
                }
                Ok(VerifiedReview {
                    invoice: Some(invoice.to_proto()), validation, vat_differences, discrepancies: Vec::new(),
                    official: None, correction: None,
                })
            }
            Err(error) => {
                if state != State::Blocked
                    || error != self.review_error
                    || error.is_empty()
                    || self.invoice_number.is_some()
                    || self.invoice_identity.is_some()
                {
                    return Err(Damaged);
                }
                Ok(VerifiedReview {
                    invoice: None, validation, vat_differences: Vec::new(), discrepancies: Vec::new(),
                    official: None, correction: None,
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::incoming_invoice;
    use super::super::tests::database::{EXPECTED, FULL_CREDIT_NOTE};
    use super::*;

    fn legacy_v3(xml_sha256: &str, invoice: InvoiceV3, error: &str) -> Stored {
        let identity = invoice.identity().unwrap();
        let number = invoice.number.clone();
        let has_vat_rounding = !invoice.vat_differences.is_empty();
        let has_calculation_warning = invoice.has_warnings();
        let validation = if invoice.blocked() {
            ValidationV3::Inconsistent(Box::new(invoice), error.into())
        } else if has_vat_rounding || has_calculation_warning {
            ValidationV3::Warnings(Box::new(invoice))
        } else {
            ValidationV3::Passed(Box::new(invoice))
        };
        let mut bytes = vec![VERSION_3];
        serde_json::to_writer(&mut bytes, &SnapshotV3 {
            xml_sha256: xml_sha256.into(), identity: Some(identity.clone()), validation,
        }).unwrap();
        Stored {
            invoice_sha256: Some(sha256_hex(&bytes)),
            invoice_snapshot: Some(bytes),
            invoice_identity: Some(identity),
            invoice_number: Some(number),
            decided_snapshot_sha256: None,
            review_error: error.into(),
            has_vat_rounding,
            has_calculation_warning,
        }
    }

    fn report(severity: &str) -> Report {
        serde_json::from_value(serde_json::json!({
            "version": "3.1.0",
            "issues": [{
                "layer": "peppol", "severity": severity, "rule_id": "SK-R-002",
                "location": "/Invoice/AccountingSupplierParty", "message": "Missing street"
            }]
        })).unwrap()
    }

    #[test]
    fn official_findings_are_bound_to_the_review_and_do_not_create_money_warnings() {
        let digest = sha256_hex(EXPECTED.as_bytes());
        let invoice = || Some(incoming_invoice::parse(EXPECTED).unwrap());
        let (state, mut stored) = Stored::seal(&digest, invoice(), "", report("warning")).unwrap();
        assert!(state == State::Pending);
        assert!(!stored.has_vat_rounding && !stored.has_calculation_warning);
        let review = stored.verify(&digest, state).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V4Warnings);
        assert!(review.discrepancies.is_empty() && review.vat_differences.is_empty());
        let recorded = review.official.unwrap().to_proto();
        assert_eq!(recorded.version, "3.1.0");
        assert_eq!(recorded.issues[0].rule_id, "SK-R-002");
        assert_eq!(recorded.issues[0].severity(), api::Severity::Warning);
        stored.decided_snapshot_sha256 = stored.invoice_sha256.clone();
        assert!(stored.verify(&digest, State::Approved).is_ok());

        // The supplier data and XML digest are unchanged. Replacing only the
        // report must invalidate the decision, even with a new snapshot hash.
        let bytes = stored.invoice_snapshot.as_mut().unwrap();
        let at = bytes.windows(5).position(|part| part == b"3.1.0").unwrap();
        bytes.splice(at..at + 5, b"3.0.22".iter().copied());
        stored.invoice_sha256 = Some(sha256_hex(bytes));
        assert!(matches!(stored.verify(&digest, State::Approved), Err(Unreadable::Damaged)));

        assert!(Stored::seal(&digest, invoice(), "", report("error")).is_err());
        let (state, mut fatal) = Stored::seal(&digest, invoice(), "invalid", report("error")).unwrap();
        assert!(state == State::Blocked);
        assert_eq!(fatal.invoice_identity, stored.invoice_identity);
        let review = fatal.verify(&digest, state).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V4Blocked);
        assert!(review.official.unwrap().blocked());
        assert_eq!(review.invoice.unwrap().gross.unwrap().amount, "184.50");
        fatal.decided_snapshot_sha256 = fatal.invoice_sha256.clone();
        assert!(matches!(fatal.verify(&digest, State::Approved), Err(Unreadable::Damaged)));
    }

    #[test]
    fn a_new_rule_release_requires_review_only_before_a_decision() {
        let digest = sha256_hex(EXPECTED.as_bytes());
        let old_version = if Report::passed().to_proto().version == "3.0.22" { "3.1.0" } else { "3.0.22" };
        let report = serde_json::from_value(serde_json::json!({
            "version": old_version, "issues": [],
        })).unwrap();
        let (state, mut stored) = Stored::seal(
            &digest, Some(incoming_invoice::parse(EXPECTED).unwrap()), "", report,
        ).unwrap();
        let pending = stored.verify(&digest, state).unwrap();
        assert!(pending.needs_refresh(state).unwrap());
        stored.decided_snapshot_sha256 = stored.invoice_sha256.clone();
        for state in [State::Approved, State::Rejected, State::Journaled] {
            let decided = stored.verify(&digest, state).unwrap();
            assert!(!decided.needs_refresh(state).unwrap());
            assert_eq!(decided.official.unwrap().to_proto().version, old_version);
        }
    }

    #[test]
    fn v1_evidence_is_read_verbatim_without_regenerating_api_or_reparsing_xml() {
        // A stored fixture independent of today's encoder. Whitespace and
        // key order deliberately differ from serde_json::to_writer.
        let mut bytes = vec![1];
        bytes.extend_from_slice(br#"{
            "identity":"9c845517726de12e8eb69a8f9648f7df82a948a966a589a5bce2ddd039e8a46a",
            "xml_sha256":"b8dbbfb2620e9346480364a8d935a0ff2038ce9bac7738f5ec58f22e639d2607",
            "validation":{"invoice_and_participants_v1_passed":{
                "kind":"invoice","number":"INV-1","issue_date":"2027-01-02","due_date":"",
                "supplier":"Supplier","supplier_id":"0245:11","customer":"Buyer","customer_id":"0245:22",
                "net":{"amount":"10.50","currency":"EUR"},"tax":{"amount":"2.10","currency":"EUR"},
                "gross":{"amount":"12.60","currency":"EUR"},"payable":{"amount":"12.60","currency":"EUR"},
                "lines":[{"id":"1","description":"Item","quantity":"1","unit":"H87","vat_rate":"20",
                          "net":{"amount":"10.50","currency":"EUR"}}],
                "buyer_reference":"A","order_reference":"","prior_invoice_numbers":[],
                "vat_breakdown":[{"category":"S","rate":"20","taxable":{"amount":"10.50","currency":"EUR"},
                                  "tax":{"amount":"2.10","currency":"EUR"}}],
                "prepaid":null,"rounding":null,"allowances":null,"charges":null
            }}
        }"#);
        let digest = sha256_hex(&bytes);
        let stored = Stored {
            invoice_snapshot: Some(bytes),
            invoice_sha256: Some(digest.clone()),
            invoice_identity: Some(
                "9c845517726de12e8eb69a8f9648f7df82a948a966a589a5bce2ddd039e8a46a".into(),
            ),
            invoice_number: Some("INV-1".into()),
            decided_snapshot_sha256: Some(digest),
            review_error: String::new(),
            has_vat_rounding: false,
            has_calculation_warning: false,
        };
        let review = stored.verify(&sha256_hex(b"<Invoice/>"), State::Approved).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V1Passed);
        assert!(review.vat_differences.is_empty());
        let invoice = review.invoice.unwrap();
        assert_eq!(invoice.number, "INV-1");
        assert!(invoice.lines[0].unit_price.is_none());
        assert_eq!(invoice.lines[0].net.as_ref().unwrap().amount, "10.50");
        assert_eq!(invoice.gross.unwrap().amount, "12.60");
    }

    #[test]
    fn a_v1_vat_block_is_never_reclassified_by_the_v2_reader() {
        let mut bytes = vec![1];
        bytes.extend_from_slice(br#"{
            "xml_sha256":"xml","identity":null,
            "validation":{"invoice_and_participants_v1_blocked":"VAT category tax does not reconcile"}
        }"#);
        let stored = Stored {
            invoice_sha256: Some(sha256_hex(&bytes)),
            invoice_snapshot: Some(bytes),
            invoice_identity: None,
            invoice_number: None,
            decided_snapshot_sha256: None,
            review_error: "VAT category tax does not reconcile".into(),
            has_vat_rounding: false,
            has_calculation_warning: false,
        };
        let review = stored.verify("xml", State::Blocked).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V1Blocked);
        assert!(review.invoice.is_none());
        assert!(review.vat_differences.is_empty());
        assert!(matches!(stored.verify("xml", State::Pending), Err(Unreadable::Damaged)));
    }

    #[test]
    fn v2_retains_the_suppliers_amounts_and_binds_the_warning_to_the_decision() {
        let mut bytes = vec![2];
        bytes.extend_from_slice(br#"{
            "identity":"9c845517726de12e8eb69a8f9648f7df82a948a966a589a5bce2ddd039e8a46a",
            "xml_sha256":"xml",
            "validation":{"vat_rounding":{"invoice":{
                "kind":"invoice","number":"INV-1","issue_date":"2027-01-02","due_date":"",
                "supplier":"Supplier","supplier_id":"0245:11","customer":"Buyer","customer_id":"0245:22",
                "net":{"amount":"1.50","currency":"EUR"},"tax":{"amount":"0.34","currency":"EUR"},
                "gross":{"amount":"1.84","currency":"EUR"},"payable":{"amount":"1.84","currency":"EUR"},
                "lines":[{"id":"1","description":"Item","quantity":"1","unit":"H87","vat_rate":"23",
                          "net":{"amount":"1.50","currency":"EUR"}}],
                "buyer_reference":"A","order_reference":"","prior_invoice_numbers":[],
                "vat_breakdown":[{"category":"S","rate":"23","taxable":{"amount":"1.50","currency":"EUR"},
                                  "tax":{"amount":"0.34","currency":"EUR"}}],
                "prepaid":null,"rounding":null,"allowances":null,"charges":null
            },"vat_differences":[{"category":"S","rate":"23","taxable":{"amount":"1.50","currency":"EUR"},
                "declared":{"amount":"0.34","currency":"EUR"},"calculated":{"amount":"0.35","currency":"EUR"},
                "difference":{"amount":"-0.01","currency":"EUR"}}]}}
        }"#);
        let digest = "xml".to_string();
        let mut stored = Stored {
            invoice_sha256: Some(sha256_hex(&bytes)),
            invoice_snapshot: Some(bytes),
            invoice_identity: Some(
                "9c845517726de12e8eb69a8f9648f7df82a948a966a589a5bce2ddd039e8a46a".into(),
            ),
            invoice_number: Some("INV-1".into()),
            decided_snapshot_sha256: None,
            review_error: String::new(),
            has_vat_rounding: true,
            has_calculation_warning: false,
        };
        assert!(stored.has_vat_rounding);
        let review = stored.verify(&digest, State::Pending).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V2VatRounding);
        assert_eq!(review.vat_differences.len(), 1);
        let warning = &review.vat_differences[0];
        assert_eq!(warning.declared.as_ref().unwrap().amount, "0.34");
        assert_eq!(warning.calculated.as_ref().unwrap().amount, "0.35");
        assert_eq!(warning.difference.as_ref().unwrap().amount, "-0.01");
        let invoice = review.invoice.unwrap();
        assert!(invoice.lines[0].unit_price.is_none());
        assert_eq!(invoice.gross.unwrap().amount, "1.84");
        stored.decided_snapshot_sha256 = stored.invoice_sha256.clone();
        assert!(stored.verify(&digest, State::Approved).is_ok());
        stored.has_vat_rounding = false;
        assert!(matches!(stored.verify(&digest, State::Approved), Err(Unreadable::Damaged)));
        stored.has_vat_rounding = true;
        let bytes = stored.invoice_snapshot.as_mut().unwrap();
        assert_eq!(bytes[0], VERSION_2);
        let at = bytes.windows(5).position(|part| part == b"-0.01").unwrap();
        bytes[at + 4] = b'2';
        assert!(matches!(stored.verify(&digest, State::Approved), Err(Unreadable::Damaged)));
        stored.invoice_sha256 = stored.invoice_snapshot.as_deref().map(sha256_hex);
        stored.decided_snapshot_sha256 = stored.invoice_sha256.clone();
        assert!(matches!(stored.verify(&digest, State::Approved), Err(Unreadable::Damaged)));
    }

    #[test]
    fn v3_freezes_line_evidence_for_both_warnings_and_blocked_documents() {
        for (price, state, validation) in [
            ("10.01", State::Pending, api::ReceivedValidation::V3Warnings),
            ("16.00", State::Blocked, api::ReceivedValidation::V3Blocked),
        ] {
            let xml = FULL_CREDIT_NOTE.replace(
                "10.00</cbc:PriceAmount>", &format!("{price}</cbc:PriceAmount>"),
            );
            let digest = sha256_hex(xml.as_bytes());
            let invoice = incoming_invoice::parse(&xml).unwrap();
            let error = if state == State::Blocked { "invalid amount" } else { "" };
            let mut stored = legacy_v3(&digest, invoice, error);
            let review = stored.verify(&digest, state).unwrap();
            assert_eq!(review.validation, validation);
            assert!(review.official.is_none());
            assert!(review.needs_refresh(state).unwrap());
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
        let mut review = legacy_v3(&xml, incoming_invoice::parse(EXPECTED).unwrap(), "");
        review.decided_snapshot_sha256 = review.invoice_sha256.clone();
        assert_eq!(review.verify(&xml, State::Approved).unwrap().validation, api::ReceivedValidation::V3Passed);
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
    fn blocked_reviews_retain_the_original_error_and_distinguish_unknown_versions() {
        let (_, mut stored) = Stored::seal("xml", None, "wrong receiver", report("error")).unwrap();
        let review = stored.verify("xml", State::Blocked).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V4Blocked);
        assert!(review.official.unwrap().blocked());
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
        let bytes = stored.invoice_snapshot.as_mut().unwrap();
        bytes[0] = 6;
        stored.invoice_sha256 = Some(sha256_hex(bytes));
        assert!(matches!(
            stored.verify("xml", State::Blocked),
            Err(Unreadable::UnsupportedVersion)
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn blocked_v3_without_a_projection_can_refresh_but_cannot_be_approved_directly(pool: sqlx::PgPool) {
        use super::super::{incoming, service, storage};
        use super::super::tests::database::{CHANNEL, build_preset, listed};
        use crate::modules::xml::tests::database::{PROFILE, setup};

        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut connection = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
        drop(connection);
        let xml_sha256 = sha256_hex(EXPECTED.as_bytes());
        let mut bytes = vec![VERSION_3];
        serde_json::to_writer(&mut bytes, &SnapshotV3 {
            xml_sha256: xml_sha256.clone(), identity: None,
            validation: ValidationV3::Blocked("unsupported field".into()),
        }).unwrap();
        let digest = sha256_hex(&bytes);
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, metadata, xml, xml_sha256,
                                  receiver, invoice_snapshot, invoice_sha256, review_status, review_error, settled_at)
             VALUES ($1, $2, 'blocked', $3, $4, $5, '0245:2020654321', $6, $7, 'blocked', 'unsupported field', CURRENT_TIMESTAMP)
             RETURNING id",
        )
        .bind(schema).bind(channel.id).bind(listed("blocked")).bind(EXPECTED).bind(&xml_sha256)
        .bind(&bytes).bind(&digest).fetch_one(&pool).await.unwrap();
        let detail = service::get_received(&db, &api::GetReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id,
        }).await.unwrap();
        assert!(detail.invoice.is_none());
        assert!(detail.document.unwrap().validation_refresh_required);
        let approval = api::DecideReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id,
            xml_sha256: xml_sha256.clone(), snapshot_sha256: digest.clone(),
            decision: api::ReceivedDecision::Approve.into(),
            ..Default::default()
        };
        assert!(incoming::decide(&db, writer.actor, &approval).await.is_err());
        let refreshed = incoming::refresh(&db, writer.actor, &api::RefreshReceivedDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), id, xml_sha256, snapshot_sha256: digest,
        }).await.unwrap();
        assert_eq!(refreshed.status(), api::ReceivedStatus::Pending);
        assert!(refreshed.official_validation.unwrap().issues.is_empty());
        assert!(refreshed.decided_by.is_empty() && refreshed.journal_id.is_none());
        assert!(incoming::decide(&db, writer.actor, &approval).await.is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn pending_refresh_preserves_the_original_version_and_requires_a_new_decision(pool: sqlx::PgPool) {
        use super::super::{incoming, service, storage};
        use super::super::tests::database::{CHANNEL, build_preset, listed};
        use crate::modules::xml::tests::database::{PROFILE, setup};

        let (db, writer) = setup(&pool, &["xml", "einvoicing"]).await;
        build_preset(&db).await;
        let mut connection = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
        drop(connection);
        for version in [VERSION_1, VERSION_2, VERSION_3] {
            let xml = match version {
                VERSION_2 => EXPECTED.replace("12.00</cbc:PriceAmount>", "15.00</cbc:PriceAmount>"),
                // V3 parsed this invoice, but never ran official EN 16931 validation.
                VERSION_3 => EXPECTED.replace("SK2020123456", "2020123456"),
                _ => EXPECTED.to_string(),
            };
            let xml_sha256 = sha256_hex(xml.as_bytes());
            // V1 and V2 accepted the declared line total without checking price.
            let invoice = incoming_invoice::parse(EXPECTED).unwrap().review;
            let identity = invoice.identity().unwrap();
            let number = invoice.number.clone();
            let mut initial = vec![version];
            if version == VERSION_1 {
                serde_json::to_writer(&mut initial, &SnapshotV1 {
                    xml_sha256: xml_sha256.clone(),
                    identity: Some(identity.clone()),
                    validation: Validation::InvoiceAndParticipantsV1Passed(Box::new(invoice.invoice)),
                }).unwrap();
            } else if version == VERSION_2 {
                serde_json::to_writer(&mut initial, &SnapshotV2 {
                    xml_sha256: xml_sha256.clone(),
                    identity: Some(identity.clone()),
                    validation: ValidationV2::Passed(Box::new(invoice)),
                }).unwrap();
            } else {
                let expected = legacy_v3(&xml_sha256, incoming_invoice::parse(&xml).unwrap(), "");
                initial = expected.invoice_snapshot.unwrap();
            }
            let digest = sha256_hex(&initial);
            let provider = format!("legacy-{version}");
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO e_inbox (schema_id, channel_id, provider_document_id, metadata, xml, xml_sha256,
                                      receiver, invoice_snapshot, invoice_sha256, invoice_number, invoice_identity, settled_at)
                 VALUES ($1, $2, $3, $4, $5, $6, '0245:2020654321', $7, $8, $9, $10, CURRENT_TIMESTAMP)
                 RETURNING id",
            )
            .bind(schema).bind(channel.id).bind(&provider).bind(listed(&provider)).bind(&xml).bind(&xml_sha256)
            .bind(&initial).bind(&digest).bind(number).bind(identity)
            .fetch_one(&pool).await.unwrap();
            let opened = service::get_received(&db, &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(), channel: CHANNEL.into(), id,
            }).await.unwrap().document.unwrap();
            assert!(opened.validation_refresh_required);
            assert!(opened.official_validation.is_none());
            let mut approval = api::DecideReceivedDocumentRequest {
                profile_name: PROFILE.into(), channel: CHANNEL.into(), id,
                xml_sha256: xml_sha256.clone(), snapshot_sha256: digest.clone(),
                decision: api::ReceivedDecision::Approve.into(),
                ..Default::default()
            };
            assert!(incoming::decide(&db, writer.actor, &approval).await.is_err());
            let mut request = api::RefreshReceivedDocumentRequest {
                profile_name: PROFILE.into(), channel: CHANNEL.into(), id,
                xml_sha256: xml_sha256.clone(), snapshot_sha256: "stale".into(),
            };
            assert!(incoming::refresh(&db, writer.actor, &request).await.is_err());
            request.snapshot_sha256 = digest.clone();
            let current = incoming::refresh(&db, writer.actor, &request).await.unwrap();
            assert!(!current.validation_refresh_required);
            let official = current.official_validation.as_ref().unwrap();
            assert_ne!(current.snapshot_sha256, digest);
            assert_eq!(current.refreshed_by, writer.actor.to_string());
            assert!(!current.refreshed_at.is_empty());
            assert!(current.decided_by.is_empty() && current.journal_id.is_none());
            assert!(incoming::refresh(&db, writer.actor, &request).await.is_err());
            assert!(incoming::decide(&db, writer.actor, &approval).await.is_err());
            approval.snapshot_sha256 = current.snapshot_sha256.clone();
            request.snapshot_sha256 = current.snapshot_sha256.clone();
            if version == VERSION_1 {
                assert_eq!(current.status(), api::ReceivedStatus::Pending);
                assert_eq!(current.validation(), api::ReceivedValidation::V4Passed);
                assert!(official.issues.is_empty());
                assert!(incoming::refresh(&db, writer.actor, &request).await.is_err());
                let approved = incoming::decide(&db, writer.actor, &approval).await.unwrap();
                assert_eq!(approved.status(), api::ReceivedStatus::Approved);
            } else {
                assert_eq!(current.status(), api::ReceivedStatus::Blocked);
                assert_eq!(current.validation(), api::ReceivedValidation::V4Blocked);
                if version == VERSION_2 {
                    assert_eq!(current.discrepancies[0].rule(), api::InvoiceRule::LineNet);
                } else {
                    assert!(current.discrepancies.is_empty());
                    assert!(official.issues.iter().any(|issue| issue.rule_id == "BR-CO-09"
                        && issue.layer() == api::OfficialLayer::En16931
                        && issue.severity() == api::Severity::Error));
                }
                assert!(incoming::decide(&db, writer.actor, &approval).await.is_err());
            }
            assert!(incoming::refresh(&db, writer.actor, &request).await.is_err());
            let rows = sqlx::query_as::<_, (String, String, Vec<u8>, String, String)>(
                "SELECT xml, source_xml_sha256, prior_snapshot, prior_sha256, replacement_sha256
                 FROM e_inbox JOIN e_inbox_review_history ON inbox_id = id
                 WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
            )
            .bind(schema).bind(channel.id).bind(id)
            .fetch_all(&pool).await.unwrap();
            assert_eq!(rows, vec![(xml, xml_sha256, initial, digest, current.snapshot_sha256)]);
        }
    }
}
