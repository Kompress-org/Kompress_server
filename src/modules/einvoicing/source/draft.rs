//! Invoice drafts and their amounts between the API and the calculation.

use common::iso_money::{can_pad_to_currency, money_from_decimal, money_from_strings, money_to_proto};
use common::proto::kompress::common::Money;
use common::proto::kompress::einvoicing as api;
use common::proto::kompress::einvoicing::InvoiceProblemKind;
use invoice_calculation::{
    AdjustmentKind, Draft, DraftAdjustment, DraftLine, Field, Invoice, Place, Problem, ProblemKind, Section, Values,
};
use rust_decimal::Decimal;
use tonic::Status;

use super::fields::{field_from_proto, field_to_proto, section_to_proto};
use super::invalid_source;

pub(super) const EURO: &str = "EUR";

/// Why there is no invoice: something about its content that the operator can
/// put right, or a request that failed.
#[derive(Debug)]
pub(super) enum Refusal {
    Problem(api::InvoiceProblem),
    Failed(Status),
}

impl From<Status> for Refusal {
    fn from(status: Status) -> Self {
        Self::Failed(status)
    }
}

impl From<Problem> for Refusal {
    fn from(problem: Problem) -> Self {
        let kind = match problem.kind {
            ProblemKind::Missing => InvoiceProblemKind::Missing,
            ProblemKind::Invalid => InvoiceProblemKind::Invalid,
            ProblemKind::VatInEur => InvoiceProblemKind::VatInEur,
            ProblemKind::NoReference => InvoiceProblemKind::NoReference,
            ProblemKind::NoTaxPointDate => InvoiceProblemKind::NoTaxPointDate,
            ProblemKind::NotDomestic => InvoiceProblemKind::NotDomestic,
            ProblemKind::NoLines => InvoiceProblemKind::NoLines,
            ProblemKind::VatRate => InvoiceProblemKind::VatRate,
            ProblemKind::NoDueDate => InvoiceProblemKind::NoDueDate,
            ProblemKind::AmountTooLarge => InvoiceProblemKind::AmountTooLarge,
        };
        refuse(kind, problem.place, problem.field, problem.rule.unwrap_or_default())
    }
}

pub(super) fn refuse(
    kind: InvoiceProblemKind,
    place: Option<Place>,
    field: Option<Field>,
    detail: impl Into<String>,
) -> Refusal {
    Refusal::Problem(api::InvoiceProblem {
        kind: kind as i32,
        place: place.map(place_to_proto),
        field: field.map_or(api::InvoiceField::Unspecified, field_to_proto) as i32,
        detail: detail.into(),
    })
}

fn place_to_proto(place: Place) -> api::InvoicePlace {
    let (index, adjustment_index) = match place {
        Place::Header | Place::Seller | Place::Buyer => (0, 0),
        Place::Reference(index) | Place::Payment(index) | Place::Line(index) | Place::Adjustment(index) => (index, 0),
        Place::LineAdjustment { line, index } => (line, index),
    };
    api::InvoicePlace {
        section: section_to_proto(place.section()) as i32,
        index: index as u32,
        adjustment_index: adjustment_index as u32,
    }
}

pub(super) fn text(values: &Values, field: Field) -> &str {
    values.get(&field).map_or("", |value| value.trim())
}

/// The currency an amount of the draft has to be in.
pub(super) fn currency_of(field: Field, invoice_currency: &str) -> &str {
    if field == Field::VatTotalInEur { EURO } else { invoice_currency }
}

pub(super) fn from_proto(proto: &api::InvoiceDraft) -> Result<Draft, Refusal> {
    let code = api::InvoiceField::CurrencyCode as i32;
    let currency = proto
        .header
        .iter()
        .find_map(|value| match &value.value {
            Some(api::invoice_field_value::Value::Text(text)) if value.field == code => Some(text.trim()),
            _ => None,
        })
        .unwrap_or_default();
    let read = |place: Place, values: &[api::InvoiceFieldValue]| values_from_proto(place, values, currency);
    let entries = |place: fn(usize) -> Place, entries: &[api::InvoiceFields]| {
        entries
            .iter()
            .enumerate()
            .map(|(index, entry)| read(place(index), &entry.values))
            .collect::<Result<Vec<_>, _>>()
    };
    let adjustments = |place: &dyn Fn(usize) -> Place, adjustments: &[api::InvoiceAdjustment]| {
        adjustments
            .iter()
            .enumerate()
            .map(|(index, adjustment)| {
                let kind = match api::InvoiceAdjustmentKind::try_from(adjustment.kind) {
                    Ok(api::InvoiceAdjustmentKind::Allowance) => AdjustmentKind::Allowance,
                    Ok(api::InvoiceAdjustmentKind::Charge) => AdjustmentKind::Charge,
                    Ok(api::InvoiceAdjustmentKind::Unspecified) | Err(_) => {
                        return Err(Refusal::from(invalid_source("unknown adjustment kind")));
                    }
                };
                Ok(DraftAdjustment { kind, values: read(place(index), &adjustment.values)? })
            })
            .collect::<Result<Vec<_>, _>>()
    };
    Ok(Draft {
        header: read(Place::Header, &proto.header)?,
        seller: read(Place::Seller, &proto.seller)?,
        buyer: read(Place::Buyer, &proto.buyer)?,
        references: entries(Place::Reference, &proto.references)?,
        payments: entries(Place::Payment, &proto.payments)?,
        lines: proto
            .lines
            .iter()
            .enumerate()
            .map(|(line, entry)| {
                Ok(DraftLine {
                    values: read(Place::Line(line), &entry.values)?,
                    adjustments: adjustments(&|index| Place::LineAdjustment { line, index }, &entry.adjustments)?,
                })
            })
            .collect::<Result<_, Refusal>>()?,
        adjustments: adjustments(&Place::Adjustment, &proto.adjustments)?,
        exemption_reason: proto.exemption_reason.clone(),
    })
}

fn values_from_proto(place: Place, proto: &[api::InvoiceFieldValue], currency: &str) -> Result<Values, Refusal> {
    use api::invoice_field_value::Value;
    let section = place.section();
    let mut values = Values::new();
    for entry in proto {
        let field = field_from_proto(entry.field)?;
        if !section.fields().contains(&field) {
            return Err(invalid_source(format!("'{}' has no '{}'", section.name(), field.name())).into());
        }
        let value = match &entry.value {
            Some(Value::Text(text)) if !field.is_money() => text.clone(),
            // The amount stays as typed, so that a slip is reported on its
            // field. The calculation accepts nothing but a plain decimal.
            Some(Value::Money(money)) if field.is_money() => {
                if !money.amount.trim().is_empty() && money.currency != currency_of(field, currency) {
                    return Err(refuse(InvoiceProblemKind::Currency, Some(place), Some(field), &money.currency));
                }
                money.amount.clone()
            }
            None => continue,
            Some(_) => return Err(invalid_source(format!("'{}' has a value of another type", field.name())).into()),
        };
        if values.insert(field, value).is_some() {
            return Err(invalid_source(format!("'{}' is given twice", field.name())).into());
        }
    }
    Ok(values)
}

pub(super) fn to_proto(draft: &Draft) -> Result<api::InvoiceDraft, Refusal> {
    let currency = text(&draft.header, Field::CurrencyCode);
    let write = |place: Place, values: &Values| values_to_proto(place, values, currency);
    let entries = |place: fn(usize) -> Place, entries: &[Values]| {
        entries
            .iter()
            .enumerate()
            .map(|(index, values)| Ok(api::InvoiceFields { values: write(place(index), values)? }))
            .collect::<Result<Vec<_>, Refusal>>()
    };
    let adjustments = |place: &dyn Fn(usize) -> Place, adjustments: &[DraftAdjustment]| {
        adjustments
            .iter()
            .enumerate()
            .map(|(index, adjustment)| {
                Ok(api::InvoiceAdjustment {
                    kind: match adjustment.kind {
                        AdjustmentKind::Allowance => api::InvoiceAdjustmentKind::Allowance,
                        AdjustmentKind::Charge => api::InvoiceAdjustmentKind::Charge,
                    } as i32,
                    values: write(place(index), &adjustment.values)?,
                })
            })
            .collect::<Result<Vec<_>, Refusal>>()
    };
    Ok(api::InvoiceDraft {
        header: write(Place::Header, &draft.header)?,
        seller: write(Place::Seller, &draft.seller)?,
        buyer: write(Place::Buyer, &draft.buyer)?,
        references: entries(Place::Reference, &draft.references)?,
        payments: entries(Place::Payment, &draft.payments)?,
        lines: draft
            .lines
            .iter()
            .enumerate()
            .map(|(line, entry)| {
                Ok(api::InvoiceDraftLine {
                    values: write(Place::Line(line), &entry.values)?,
                    adjustments: adjustments(&|index| Place::LineAdjustment { line, index }, &entry.adjustments)?,
                })
            })
            .collect::<Result<_, Refusal>>()?,
        adjustments: adjustments(&Place::Adjustment, &draft.adjustments)?,
        exemption_reason: draft.exemption_reason.clone(),
    })
}

fn values_to_proto(place: Place, values: &Values, currency: &str) -> Result<Vec<api::InvoiceFieldValue>, Refusal> {
    use api::invoice_field_value::Value;
    values
        .iter()
        .filter(|(_, value)| !value.trim().is_empty())
        .map(|(field, value)| {
            let value = if field.is_money() {
                Value::Money(
                    money_from_strings(currency_of(*field, currency), value.trim())
                        .map(|money| money_to_proto(&money))
                        .map_err(|_| refuse(InvoiceProblemKind::Invalid, Some(place), Some(*field), value))?,
                )
            } else {
                Value::Text(value.clone())
            };
            Ok(api::InvoiceFieldValue { field: field_to_proto(*field) as i32, value: Some(value) })
        })
        .collect()
}

/// The required fields that are still empty.
pub(super) fn missing(draft: &Draft) -> Vec<api::InvoiceFieldPlace> {
    let single = [
        (Place::Header, &draft.header),
        (Place::Seller, &draft.seller),
        (Place::Buyer, &draft.buyer),
    ];
    let references = draft.references.iter().enumerate().map(|(index, values)| (Place::Reference(index), values));
    let payments = draft.payments.iter().enumerate().map(|(index, values)| (Place::Payment(index), values));
    let lines = draft.lines.iter().enumerate().map(|(index, line)| (Place::Line(index), &line.values));
    single
        .into_iter()
        .chain(references)
        .chain(payments)
        .chain(lines)
        .flat_map(|(place, values)| {
            let section: Section = place.section();
            section
                .fields()
                .iter()
                .filter(move |field| section.requires(**field) && text(values, **field).is_empty())
                .map(move |field| api::InvoiceFieldPlace {
                    place: Some(place_to_proto(place)),
                    field: field_to_proto(*field) as i32,
                })
        })
        .collect()
}

/// Calculates a draft whose amounts can be stored and written in its currency.
pub(super) fn calculate(draft: &Draft) -> Result<Invoice, Refusal> {
    let invoice = invoice_calculation::calculate(draft)?;
    let currency = text(&invoice.header, Field::CurrencyCode);
    let money = money_from_decimal(invoice.totals.payable, currency).map_err(crate::error::internal)?;
    if money.currency().exponent > 2 || !can_pad_to_currency(&money) {
        return Err(refuse(
            InvoiceProblemKind::CurrencyPrecision,
            Some(Place::Header),
            Some(Field::CurrencyCode),
            currency,
        ));
    }
    Ok(invoice)
}

pub(super) fn calculated_to_proto(invoice: &Invoice) -> Result<api::CalculatedInvoice, Status> {
    let currency = text(&invoice.header, Field::CurrencyCode);
    let money = |amount: Decimal| -> Result<Option<Money>, Status> {
        let money = money_from_decimal(amount, currency).map_err(crate::error::internal)?;
        Ok(Some(money_to_proto(&money)))
    };
    let totals = &invoice.totals;
    Ok(api::CalculatedInvoice {
        line_amounts: invoice
            .lines
            .iter()
            .map(|line| Ok(money(line.amount)?.unwrap_or_default()))
            .collect::<Result<_, Status>>()?,
        vat: invoice
            .vat
            .iter()
            .map(|part| {
                Ok(api::InvoiceVatPart {
                    vat_category: part.category.code().to_owned(),
                    vat_rate: part.rate.map(|rate| rate.to_string()).unwrap_or_default(),
                    taxable_amount: money(part.taxable)?,
                    tax_amount: money(part.tax)?,
                    exemption_reason: part.exemption.as_ref().map(|it| it.reason.clone()).unwrap_or_default(),
                    exemption_reason_code: part
                        .exemption
                        .as_ref()
                        .and_then(|it| it.code)
                        .unwrap_or_default()
                        .to_owned(),
                })
            })
            .collect::<Result<_, Status>>()?,
        line_total: money(totals.lines)?,
        allowances: money(totals.allowances)?,
        charges: money(totals.charges)?,
        tax_exclusive_total: money(totals.tax_exclusive)?,
        tax_total: money(totals.tax)?,
        tax_inclusive_total: money(totals.tax_inclusive)?,
        payable_amount: money(totals.payable)?,
    })
}
