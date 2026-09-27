use std::collections::HashSet;

use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{MoneyCalculation, require_iso_currency_code};

use super::model::*;

pub(super) fn select_list(
    assignments: &[CustomerAssignment],
    customer: Option<RecordIdentity>,
    date: jiff::civil::Date,
    default_list: Option<i64>,
) -> Result<Option<i64>, Status> {
    if default_list.is_some_and(|id| id <= 0) {
        return Err(Status::invalid_argument(
            "Default price list must have a positive ID",
        ));
    }
    if let Some(customer) = customer {
        RecordIdentity::new(customer.table_id, customer.row_id)?;
    }
    let mut matched = None;
    for assignment in assignments {
        if assignment.id <= 0 || assignment.list_id <= 0 {
            return Err(Status::invalid_argument(
                "Customer assignments require positive IDs",
            ));
        }
        RecordIdentity::new(assignment.customer.table_id, assignment.customer.row_id)?;
        assignment.validity.validate()?;
        if Some(assignment.customer) == customer && assignment.validity.contains(date) {
            if matched.is_some() {
                return Err(Status::failed_precondition(
                    "More than one price list assignment applies to this customer and date",
                ));
            }
            matched = Some(assignment.list_id);
        }
    }
    Ok(matched.or(default_list))
}

pub(super) fn validate_revision(list: &PriceListRevision) -> Result<(), Status> {
    if list.list_id <= 0 || list.revision <= 0 {
        return Err(Status::invalid_argument(
            "Price lists require a positive ID and revision",
        ));
    }
    require_iso_currency_code(&list.currency).map_err(Status::invalid_argument)?;
    list.validity.validate()?;
    let mut ids = HashSet::new();
    for entry in &list.entries {
        if entry.id <= 0 || !ids.insert(entry.id) {
            return Err(Status::invalid_argument(
                "Price entries require distinct positive IDs",
            ));
        }
        RecordIdentity::new(entry.item.table_id, entry.item.row_id)?;
        if let Some(customer) = entry.customer {
            RecordIdentity::new(customer.table_id, customer.row_id)?;
        }
        entry.validity.validate()?;
        if entry.minimum_quantity <= Decimal::ZERO {
            return Err(Status::invalid_argument(
                "Minimum quantity must be greater than zero",
            ));
        }
        if *entry.unit_price.amount() < Decimal::ZERO {
            return Err(Status::invalid_argument("Unit price cannot be negative"));
        }
        if entry.unit_price.currency().iso_alpha_code != list.currency {
            return Err(Status::invalid_argument(
                "Entry currency must match the price list currency",
            ));
        }
        if entry.validity.intersection(list.validity).is_none() {
            return Err(Status::invalid_argument(
                "Price entry dates do not intersect the price list dates",
            ));
        }
    }
    let mut ordered: Vec<_> = list.entries.iter().collect();
    ordered.sort_by_key(|entry| {
        (
            entry.item.table_id,
            entry.item.row_id,
            entry
                .customer
                .map(|customer| (customer.table_id, customer.row_id)),
            entry.minimum_quantity,
            entry.validity.from,
            entry.id,
        )
    });
    for pair in ordered.windows(2) {
        let (left, right) = (pair[0], pair[1]);
        if left.item == right.item
            && left.customer == right.customer
            && left.minimum_quantity == right.minimum_quantity
            && left
                .validity
                .intersection(list.validity)
                .is_some_and(|left_dates| {
                    right
                        .validity
                        .intersection(list.validity)
                        .is_some_and(|right_dates| left_dates.overlaps(right_dates))
                })
        {
            return Err(Status::failed_precondition(format!(
                "Price entries {} and {} overlap for the same item, customer and minimum quantity",
                left.id, right.id,
            )));
        }
    }
    Ok(())
}

pub(super) fn select(
    list: &PriceListRevision,
    input: PricingInput,
    strategy: SelectionStrategy,
) -> Result<PriceSelection, Status> {
    input.validate()?;
    validate_revision(list)?;
    if list.publication != Publication::Published || !list.validity.contains(input.date) {
        return Ok(PriceSelection::NoMatch);
    }
    let mut selected: Option<&PriceEntry> = None;
    for entry in &list.entries {
        if entry.item != input.item
            || entry.minimum_quantity > input.quantity
            || !entry.validity.contains(input.date)
            || entry
                .customer
                .is_some_and(|customer| Some(customer) != input.customer)
        {
            continue;
        }
        let priority = |entry: &PriceEntry| match strategy {
            SelectionStrategy::CustomerThenQuantity => {
                (entry.customer.is_some(), entry.minimum_quantity)
            }
        };
        if selected.is_none_or(|previous| priority(entry) > priority(previous)) {
            selected = Some(entry);
        }
    }
    Ok(match selected {
        None => PriceSelection::NoMatch,
        Some(entry) => PriceSelection::Matched(SelectedPrice {
            list_id: list.list_id,
            list_revision: list.revision,
            entry_id: entry.id,
            customer_specific: entry.customer.is_some(),
            minimum_quantity: entry.minimum_quantity,
            unit_price: entry.unit_price,
        }),
    })
}

pub(super) fn accept(
    policy: Policy,
    suggestion: Option<crate::column_types::money::IsoMoney>,
    acceptance: Acceptance<'_>,
    currency: &str,
) -> Result<AcceptedPrice, Status> {
    require_iso_currency_code(currency).map_err(Status::invalid_argument)?;
    if suggestion.is_none() && policy.missing == MissingPricePolicy::RequireMatch {
        return Err(Status::failed_precondition(
            "A matching published price is required",
        ));
    }
    if suggestion.is_some_and(|money| money.currency().iso_alpha_code != currency) {
        return Err(Status::invalid_argument(
            "Suggested price must be converted to the sale currency before acceptance",
        ));
    }
    let (origin, money, reason) = match acceptance {
        Acceptance::Suggested => (
            PriceOrigin::Rule,
            suggestion.ok_or_else(|| {
                Status::failed_precondition("No matching price; enter an agreed price")
            })?,
            None,
        ),
        Acceptance::Manual { unit_price, reason } | Acceptance::Retain { unit_price, reason } => {
            if policy.manual == ManualPricePolicy::Forbidden {
                return Err(Status::permission_denied(
                    "This pricing policy does not allow a manual price",
                ));
            }
            let reason = reason.trim();
            if policy.require_manual_reason && reason.is_empty() {
                return Err(Status::invalid_argument("Explain the agreed price"));
            }
            if reason.len() > 2048
                || reason
                    .chars()
                    .any(|c| c.is_control() && c != '\n' && c != '\t')
            {
                return Err(Status::invalid_argument(
                    "Price reason must contain at most 2048 bytes of printable text",
                ));
            }
            let origin = match acceptance {
                Acceptance::Retain { .. } => PriceOrigin::Retained,
                _ => PriceOrigin::Manual,
            };
            (
                origin,
                unit_price,
                (!reason.is_empty()).then(|| reason.to_owned()),
            )
        }
    };
    if money.currency().iso_alpha_code != currency {
        return Err(Status::invalid_argument(
            "Accepted price currency must match the sale currency",
        ));
    }
    if *money.amount() < Decimal::ZERO {
        return Err(Status::invalid_argument(
            "Accepted unit price cannot be negative",
        ));
    }
    let unit_price = MoneyCalculation::from(money)
        .finish(policy.rounding)
        .map_err(Status::invalid_argument)?;
    if origin != PriceOrigin::Rule && unit_price.amount() != money.amount() {
        return Err(Status::invalid_argument(
            "Agreed price does not match the configured rounding; review the rounded amount",
        ));
    }
    Ok(AcceptedPrice {
        origin,
        unit_price,
        reason,
    })
}
