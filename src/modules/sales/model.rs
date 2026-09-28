use crate::column_types::money::{MoneyCalculation, money_from_decimal, parse_decimal_exact};
use common::proto::komp_ac::sales as api;
use common::proto::komp_ac::table_definition::MoneyRounding;
use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::Status;

pub(super) fn decimal(value: &str) -> Result<Decimal, Status> {
    parse_decimal_exact(value).map_err(Status::invalid_argument)
}
pub(super) fn id(value: &str) -> Result<i64, Status> {
    value
        .parse::<i64>()
        .ok()
        .filter(|v| *v > 0)
        .ok_or_else(|| Status::invalid_argument("Invalid record identity"))
}
pub(super) fn identity(value: &str) -> Result<(api::SaleKind, i64), Status> {
    let (prefix, value) = value
        .split_once(':')
        .ok_or_else(|| Status::invalid_argument("Invalid sale identity"))?;
    let kind = match prefix {
        "q" => api::SaleKind::Quote,
        "o" => api::SaleKind::Order,
        _ => return Err(Status::invalid_argument("Invalid sale kind")),
    };
    Ok((kind, id(value)?))
}
pub(super) fn table(kind: api::SaleKind) -> Result<&'static str, Status> {
    match kind {
        api::SaleKind::Quote => Ok("sales_quotes"),
        api::SaleKind::Order => Ok("sales_orders"),
        _ => Err(Status::invalid_argument("Missing sale kind")),
    }
}
pub(super) fn date(value: &str) -> Result<Date, Status> {
    let date: Date = value
        .parse()
        .map_err(|_| Status::invalid_argument("Use an ISO calendar date"))?;
    if date.to_string() != value {
        return Err(Status::invalid_argument("Use an ISO calendar date"));
    }
    Ok(date)
}
pub(super) fn kind(value: i32) -> Result<api::IntegrationKind, Status> {
    api::IntegrationKind::try_from(value)
        .ok()
        .filter(|v| *v != api::IntegrationKind::Unspecified)
        .ok_or_else(|| Status::invalid_argument("Unknown integration kind"))
}
pub(super) fn state(sale: &api::Sale) -> Result<api::SaleState, Status> {
    api::SaleState::try_from(sale.state)
        .ok()
        .filter(|v| *v != api::SaleState::Unspecified)
        .ok_or_else(|| Status::data_loss("Unknown sale state"))
}
pub(super) fn validate(quote: &mut api::Sale) -> Result<(), Status> {
    let issued = date(&quote.date)?;
    for value in [&quote.valid_until, &quote.promised_date] {
        if !value.is_empty() && date(value)? < issued {
            return Err(Status::invalid_argument(
                "Validity and delivery dates cannot precede the quote date",
            ));
        }
    }
    let customer = quote
        .customer
        .as_mut()
        .ok_or_else(|| Status::invalid_argument("Choose a customer"))?;
    customer.name = customer.name.trim().to_string();
    if customer.name.is_empty()
        || customer.name.len() > 500
        || customer.address.len() > 4000
        || quote.terms.len() > 16000
    {
        return Err(Status::invalid_argument(
            "Check the customer details and terms",
        ));
    }
    if quote.lines.is_empty() || quote.lines.len() > 500 {
        return Err(Status::invalid_argument(
            "A quote needs between 1 and 500 lines",
        ));
    }
    let mut total = MoneyCalculation::from(
        money_from_decimal(Decimal::ZERO, &quote.currency).map_err(Status::invalid_argument)?,
    );
    let mut ids = std::collections::HashSet::new();
    for line in &mut quote.lines {
        if line.id.is_empty() {
            line.id = uuid::Uuid::new_v4().to_string();
        }
        uuid::Uuid::parse_str(&line.id)
            .map_err(|_| Status::invalid_argument("Invalid line identity"))?;
        if !ids.insert(line.id.clone())
            || line.description.trim().is_empty()
            || line.description.len() > 4000
            || line.unit.len() > 50
        {
            return Err(Status::invalid_argument(
                "Lines require unique identities and a description",
            ));
        }
        let quantity = decimal(&line.quantity)?;
        let price = decimal(&line.unit_price)?;
        if quantity <= Decimal::ZERO || price < Decimal::ZERO {
            return Err(Status::invalid_argument(
                "Quantity must be positive and price cannot be negative",
            ));
        }
        let value = MoneyCalculation::from(
            money_from_decimal(price, &quote.currency).map_err(Status::invalid_argument)?,
        )
        .mul(quantity)
        .and_then(|v| v.finish(MoneyRounding::HalfUp))
        .map_err(Status::invalid_argument)?;
        line.quantity = quantity.normalize().to_string();
        line.unit_price = price.normalize().to_string();
        line.total = value.amount().normalize().to_string();
        total = total
            .add(MoneyCalculation::from(value))
            .map_err(Status::invalid_argument)?;
    }
    quote.total = total
        .finish(MoneyRounding::None)
        .map_err(Status::invalid_argument)?
        .amount()
        .normalize()
        .to_string();
    Ok(())
}
pub(super) fn ensure_transition(
    sale: &api::Sale,
    action: api::SalesAction,
    today: Date,
) -> Result<(), Status> {
    let current = state(sale)?;
    let valid = match action {
        api::SalesAction::MarkSent => current == api::SaleState::Draft,
        api::SalesAction::Revise => current == api::SaleState::Sent,
        api::SalesAction::Accept => matches!(current, api::SaleState::Draft | api::SaleState::Sent),
        api::SalesAction::Cancel => matches!(
            current,
            api::SaleState::Draft | api::SaleState::Sent | api::SaleState::Confirmed
        ),
        api::SalesAction::Deliver | api::SalesAction::Invoice => {
            current == api::SaleState::Confirmed
        }
        api::SalesAction::Return | api::SalesAction::Credit => {
            matches!(
                current,
                api::SaleState::Confirmed | api::SaleState::Cancelled
            ) && sale.kind == api::SaleKind::Order as i32
        }
        api::SalesAction::Unspecified => false,
    };
    if !valid {
        return Err(Status::failed_precondition(
            "Action is not allowed in this sale state",
        ));
    }
    if action == api::SalesAction::Accept
        && !sale.valid_until.is_empty()
        && date(&sale.valid_until)? < today
    {
        return Err(Status::failed_precondition(
            "Quote has expired; revise its validity before acceptance",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn quote() -> api::Sale {
        api::Sale {
            kind: api::SaleKind::Quote as i32,
            state: api::SaleState::Draft as i32,
            customer: Some(api::Party {
                name: "Customer".into(),
                ..Default::default()
            }),
            date: "2026-09-28".into(),
            currency: "EUR".into(),
            lines: vec![api::Line {
                description: "Service".into(),
                quantity: "3".into(),
                unit_price: "0.335".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }
    #[test]
    fn prices_round_once_per_line_and_reject_invalid_quantities() {
        let mut q = quote();
        validate(&mut q).unwrap();
        assert_eq!(q.total, "1.01");
        q.lines[0].quantity = "-1".into();
        assert!(validate(&mut q).is_err());
    }
    #[test]
    fn expired_quotes_require_revision_and_accepted_quotes_cannot_be_accepted_again() {
        let mut q = quote();
        q.valid_until = "2026-09-27".into();
        assert!(
            ensure_transition(&q, api::SalesAction::Accept, date("2026-09-28").unwrap()).is_err()
        );
        q.state = api::SaleState::Accepted as i32;
        q.valid_until.clear();
        assert!(
            ensure_transition(&q, api::SalesAction::Accept, date("2026-09-28").unwrap()).is_err()
        );
    }
    #[test]
    fn duplicated_line_identities_and_unknown_ids_are_rejected() {
        let mut q = quote();
        validate(&mut q).unwrap();
        q.lines.push(q.lines[0].clone());
        assert!(validate(&mut q).is_err());
        assert!(identity("x:1").is_err());
        assert!(identity("o:0").is_err());
    }
}
