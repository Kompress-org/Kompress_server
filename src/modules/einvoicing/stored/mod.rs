//! How a reviewed invoice is hashed and archived.
//!
//! The archive keeps the data of an issued invoice as a JSON attachment, with a
//! digest of the whole review beside it. Both are evidence and never change, so
//! these types write the keys the archive has always had, in their order.

#[cfg(test)]
mod tests;

use common::proto::kompress::{common::Money, einvoicing as api};
use serde::{Deserialize, Serialize};

/// The print template of an invoice. Its saved text revision is called a
/// template version in the archive.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct StoredTemplate {
    profile_name: String,
    template_name: String,
    #[serde(rename = "template_version_id")]
    template_revision_id: i64,
    may_use: bool,
    format: i32,
}

impl From<&api::InvoiceTemplate> for StoredTemplate {
    fn from(value: &api::InvoiceTemplate) -> Self {
        Self {
            profile_name: value.profile_name.clone(),
            template_name: value.template_name.clone(),
            template_revision_id: value.template_revision_id,
            may_use: value.may_use,
            format: value.format,
        }
    }
}

impl From<StoredTemplate> for api::InvoiceTemplate {
    fn from(value: StoredTemplate) -> Self {
        Self {
            profile_name: value.profile_name,
            template_name: value.template_name,
            template_revision_id: value.template_revision_id,
            may_use: value.may_use,
            format: value.format,
        }
    }
}

/// Something a check found in the invoice. The archive calls it an issue.
#[derive(Debug, PartialEq, Serialize)]
pub(super) struct StoredProblem {
    severity: i32,
    path: String,
    message: String,
}

impl From<&api::InvoiceProblem> for StoredProblem {
    fn from(value: &api::InvoiceProblem) -> Self {
        Self { severity: value.severity, path: value.path.clone(), message: value.message.clone() }
    }
}

#[derive(Debug, PartialEq, Serialize)]
pub(super) struct StoredValidation {
    version: String,
    #[serde(rename = "issues")]
    problems: Vec<StoredOfficialProblem>,
}

#[derive(Debug, PartialEq, Serialize)]
struct StoredOfficialProblem {
    layer: i32,
    severity: i32,
    rule_id: String,
    location: String,
    message: String,
}

impl From<&api::OfficialValidation> for StoredValidation {
    fn from(value: &api::OfficialValidation) -> Self {
        Self {
            version: value.version.clone(),
            problems: value
                .problems
                .iter()
                .map(|problem| StoredOfficialProblem {
                    layer: problem.layer,
                    severity: problem.severity,
                    rule_id: problem.rule_id.clone(),
                    location: problem.location.clone(),
                    message: problem.message.clone(),
                })
                .collect(),
        }
    }
}

/// Everything a person saw in the review, as its digest counts it.
#[derive(Serialize)]
pub(super) struct StoredPreview<'a> {
    xml: &'a str,
    template: Option<StoredTemplate>,
    review_sha256: &'a str,
    xml_unavailable: &'a str,
    pdf_unavailable: &'a str,
    #[serde(rename = "issues")]
    problems: Vec<StoredProblem>,
    official_validation: Option<StoredValidation>,
    requires_validation_override: bool,
    can_issue: bool,
    issue_date: &'a str,
    pdf: &'a [u8],
    pdf_pages: u32,
    issue_date_locked: bool,
    issue_date_source: &'a str,
}

impl<'a> From<&'a api::OutgoingInvoicePreview> for StoredPreview<'a> {
    fn from(value: &'a api::OutgoingInvoicePreview) -> Self {
        // Taken apart without `..`, so a new field is counted or left out on purpose.
        let api::OutgoingInvoicePreview {
            xml,
            template,
            review_sha256,
            xml_unavailable,
            pdf_unavailable,
            problems,
            official_validation,
            requires_validation_override,
            can_issue,
            issue_date,
            pdf,
            pdf_pages,
            issue_date_locked,
            issue_date_source,
        } = value;
        Self {
            xml,
            template: template.as_ref().map(Into::into),
            review_sha256,
            xml_unavailable,
            pdf_unavailable,
            problems: problems.iter().map(Into::into).collect(),
            official_validation: official_validation.as_ref().map(Into::into),
            requires_validation_override: *requires_validation_override,
            can_issue: *can_issue,
            issue_date,
            pdf,
            pdf_pages: *pdf_pages,
            issue_date_locked: *issue_date_locked,
            issue_date_source,
        }
    }
}

/// The header of an issued invoice, read again for every list of them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct StoredInvoice {
    record_id: i64,
    number: String,
    customer: String,
    total: Option<StoredMoney>,
    pub(super) issue_date: String,
    recipient_participant_id: String,
    unreadable: bool,
    templates: Vec<StoredTemplate>,
    source_profile: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct StoredMoney {
    amount: String,
    currency: String,
}

impl From<&api::PreparedInvoice> for StoredInvoice {
    fn from(value: &api::PreparedInvoice) -> Self {
        Self {
            record_id: value.record_id,
            number: value.number.clone(),
            customer: value.customer.clone(),
            total: value
                .total
                .as_ref()
                .map(|total| StoredMoney { amount: total.amount.clone(), currency: total.currency.clone() }),
            issue_date: value.issue_date.clone(),
            recipient_participant_id: value.recipient_participant_id.clone(),
            unreadable: value.unreadable,
            // The templates on offer belong to the day of the review.
            templates: Vec::new(),
            source_profile: value.source_profile.clone(),
        }
    }
}

impl From<StoredInvoice> for api::PreparedInvoice {
    fn from(value: StoredInvoice) -> Self {
        Self {
            record_id: value.record_id,
            number: value.number,
            customer: value.customer,
            total: value.total.map(|total| Money { amount: total.amount, currency: total.currency }),
            issue_date: value.issue_date,
            recipient_participant_id: value.recipient_participant_id,
            unreadable: value.unreadable,
            templates: value.templates.into_iter().map(Into::into).collect(),
            source_profile: value.source_profile,
        }
    }
}

/// A kind of correction that can be drafted from an issued invoice.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub(super) enum StoredDraftKind {
    Unspecified,
    CreditNote,
    Correction,
}

impl From<api::DraftKind> for StoredDraftKind {
    fn from(value: api::DraftKind) -> Self {
        match value {
            api::DraftKind::Unspecified => Self::Unspecified,
            api::DraftKind::CreditNote => Self::CreditNote,
            api::DraftKind::Correction => Self::Correction,
        }
    }
}

impl From<StoredDraftKind> for api::DraftKind {
    fn from(value: StoredDraftKind) -> Self {
        match value {
            StoredDraftKind::Unspecified => Self::Unspecified,
            StoredDraftKind::CreditNote => Self::CreditNote,
            StoredDraftKind::Correction => Self::Correction,
        }
    }
}
