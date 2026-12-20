//! An inbox snapshot is an archival format owned by the server. Its first
//! byte selects the decoder. Hash the stored bytes, never a reserialization
//! of the API response or a fresh interpretation of the original XML.

use common::iso_money::{IsoMoney, money_to_proto};
use common::proto::kompress::einvoicing as api;
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::incoming::State;
use crate::digest::sha256_hex;

const VERSION_1: u8 = 1;
const VERSION_2: u8 = 2;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Invoice,
    CreditNote,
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
            self.kind,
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
    fn consistent_differences(&self) -> bool {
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

pub(super) struct VerifiedReview {
    pub invoice: Option<Box<InvoiceV1>>,
    pub validation: api::ReceivedValidation,
    pub vat_differences: Vec<api::ReceivedVatDifference>,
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
    pub fn seal(xml_sha256: &str, invoice: Option<InvoiceV2>, error: &str) -> Result<Self, Status> {
        let invoice_identity = invoice.as_ref().map(|value| value.identity()).transpose()?;
        let invoice_number = invoice.as_ref().map(|value| value.number.clone());
        let has_vat_rounding = invoice.as_ref().is_some_and(|value| !value.vat_differences.is_empty());
        let validation = match invoice {
            Some(invoice) if error.is_empty() && has_vat_rounding => {
                ValidationV2::VatRounding(Box::new(invoice))
            }
            Some(invoice) if error.is_empty() => {
                ValidationV2::Passed(Box::new(invoice))
            }
            None if !error.is_empty() => ValidationV2::Blocked(error.into()),
            _ => {
                return Err(crate::error::internal(
                    "Inconsistent invoice validation result",
                ));
            }
        };
        let mut bytes = vec![VERSION_2];
        serde_json::to_writer(
            &mut bytes,
            &SnapshotV2 {
                xml_sha256: xml_sha256.into(),
                identity: invoice_identity.clone(),
                validation,
            },
        )
        .map_err(crate::error::internal)?;
        Ok(Self {
            invoice_sha256: Some(sha256_hex(&bytes)),
            invoice_snapshot: Some(bytes),
            invoice_identity,
            invoice_number,
            decided_snapshot_sha256: None,
            review_error: error.into(),
            has_vat_rounding,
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
        let decided = matches!(state, State::Approved | State::Rejected | State::Journaled);
        if sha256_hex(bytes) != digest
            || self.decided_snapshot_sha256.as_deref() != decided.then_some(digest)
        {
            return Err(Damaged);
        }
        let (&version, body) = bytes.split_first().ok_or(Damaged)?;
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
            _ => return Err(UnsupportedVersion),
        };
        if source != xml_sha256 || identity != self.invoice_identity
            || self.has_vat_rounding != (validation == ResultKind::V2VatRounding)
        {
            return Err(Damaged);
        }
        match outcome {
            Ok((invoice, vat_differences)) => {
                if state == State::Blocked
                    || !self.review_error.is_empty()
                    || Some(&invoice.number) != self.invoice_number.as_ref()
                    || Some(invoice.identity().map_err(|_| Damaged)?) != self.invoice_identity
                {
                    return Err(Damaged);
                }
                Ok(VerifiedReview { invoice: Some(invoice), validation, vat_differences })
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
                Ok(VerifiedReview { invoice: None, validation, vat_differences: Vec::new() })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::incoming_invoice;
    use super::super::tests::database::{EXPECTED, FULL_CREDIT_NOTE};
    use super::*;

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
        };
        let review = stored.verify(&sha256_hex(b"<Invoice/>"), State::Approved).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V1Passed);
        assert!(review.vat_differences.is_empty());
        let invoice = review.invoice.unwrap().to_proto();
        assert_eq!(invoice.number, "INV-1");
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
        };
        let review = stored.verify("xml", State::Blocked).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V1Blocked);
        assert!(review.invoice.is_none());
        assert!(review.vat_differences.is_empty());
        assert!(matches!(stored.verify("xml", State::Pending), Err(Unreadable::Damaged)));
    }

    #[test]
    fn v2_retains_the_suppliers_amounts_and_binds_the_warning_to_the_decision() {
        let xml = FULL_CREDIT_NOTE
            .replace(">10.00<", ">1.50<")
            .replace(">2.30<", ">0.34<")
            .replace(">12.30<", ">1.84<");
        let digest = sha256_hex(xml.as_bytes());
        let mut stored = Stored::seal(&digest, Some(incoming_invoice::parse(&xml).unwrap()), "").unwrap();
        assert!(stored.has_vat_rounding);
        let review = stored.verify(&digest, State::Pending).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V2VatRounding);
        assert_eq!(review.vat_differences.len(), 1);
        let warning = &review.vat_differences[0];
        assert_eq!(warning.declared.as_ref().unwrap().amount, "0.34");
        assert_eq!(warning.calculated.as_ref().unwrap().amount, "0.35");
        assert_eq!(warning.difference.as_ref().unwrap().amount, "-0.01");
        assert_eq!(review.invoice.unwrap().to_proto().gross.unwrap().amount, "1.84");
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
    fn decision_is_bound_to_the_exact_review_even_if_the_snapshot_hash_is_replaced() {
        let xml = sha256_hex(EXPECTED.as_bytes());
        let mut review =
            Stored::seal(&xml, Some(incoming_invoice::parse(EXPECTED).unwrap()), "").unwrap();
        review.decided_snapshot_sha256 = review.invoice_sha256.clone();
        assert_eq!(review.verify(&xml, State::Approved).unwrap().validation, api::ReceivedValidation::V2Passed);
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
        let mut stored = Stored::seal("xml", None, "wrong receiver").unwrap();
        let review = stored.verify("xml", State::Blocked).unwrap();
        assert_eq!(review.validation, api::ReceivedValidation::V2Blocked);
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
        bytes[0] = 3;
        stored.invoice_sha256 = Some(sha256_hex(bytes));
        assert!(matches!(
            stored.verify("xml", State::Blocked),
            Err(Unreadable::UnsupportedVersion)
        ));
    }
}
