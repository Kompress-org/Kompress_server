use common::proto::komp_ac::bank_reconciliation as api;
use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::Status;

pub(super) fn id(value: &str) -> Result<i64, Status> {
    if value.is_empty()
        || value.starts_with('0')
        || !value.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(Status::invalid_argument(
            "Expected a canonical positive identifier",
        ));
    }
    value
        .parse::<i64>()
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| Status::invalid_argument("Expected a positive record or column identifier"))
}

pub(super) fn decimal(value: &str) -> Result<Decimal, Status> {
    common::decimal::parse_decimal_exact(value).map_err(Status::invalid_argument)
}

pub(super) fn date(value: &str) -> Result<Date, Status> {
    if value.len() != 10
        || value.as_bytes()[4] != b'-'
        || value.as_bytes()[7] != b'-'
        || !value
            .bytes()
            .enumerate()
            .all(|(index, byte)| index == 4 || index == 7 || byte.is_ascii_digit())
        || value.starts_with("0000")
    {
        return Err(Status::invalid_argument("Expected an ISO calendar date"));
    }
    value
        .parse::<Date>()
        .map_err(|_| Status::invalid_argument("Expected an ISO calendar date"))
}

pub(super) fn sum(values: impl IntoIterator<Item = Decimal>) -> Result<Decimal, Status> {
    values.into_iter().try_fold(Decimal::ZERO, exact_add)
}

pub(super) fn subtract(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    exact_add(left, -right)
}

fn exact_add(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    let error = || Status::invalid_argument("Amount calculation exceeds supported precision");
    let left = left.normalize();
    let right = right.normalize();
    let mut scale = left.scale().max(right.scale());
    let scaled = |value: Decimal| {
        value
            .mantissa()
            .checked_mul(10_i128.pow(scale - value.scale()))
    };
    let mut mantissa = scaled(left)
        .ok_or_else(error)?
        .checked_add(scaled(right).ok_or_else(error)?)
        .ok_or_else(error)?;
    while scale > 0 && mantissa % 10 == 0 {
        mantissa /= 10;
        scale -= 1;
    }
    Decimal::try_from_i128_with_scale(mantissa, scale).map_err(|_| error())
}

pub(super) fn kind(value: i32) -> Result<api::SourceKind, Status> {
    match api::SourceKind::try_from(value) {
        Ok(
            kind @ (api::SourceKind::Payment | api::SourceKind::Invoice | api::SourceKind::Ledger),
        ) => Ok(kind),
        _ => Err(Status::invalid_argument(
            "Choose payment, invoice, or ledger matching",
        )),
    }
}

pub(super) fn flow(value: i32) -> Result<api::Flow, Status> {
    match api::Flow::try_from(value) {
        Ok(
            flow @ (api::Flow::Signed
            | api::Flow::Incoming
            | api::Flow::Outgoing
            | api::Flow::DebitCredit),
        ) => Ok(flow),
        _ => Err(Status::invalid_argument(
            "Choose a signed, incoming, or outgoing amount mapping",
        )),
    }
}

pub(super) fn signed(amount: Decimal, flow: api::Flow) -> Result<Decimal, Status> {
    match flow {
        api::Flow::Signed => Ok(amount),
        api::Flow::Incoming if amount >= Decimal::ZERO => Ok(amount),
        api::Flow::Outgoing if amount >= Decimal::ZERO => Ok(-amount),
        _ => Err(Status::invalid_argument(
            "Unsigned amount mapping contains a negative value",
        )),
    }
}

pub(super) fn iban(value: &str) -> Result<String, Status> {
    let normalized: String = value
        .chars()
        .filter(|ch| !ch.is_ascii_whitespace())
        .collect::<String>()
        .to_ascii_uppercase();
    normalized
        .parse::<iban_validate::Iban>()
        .map_err(|_| Status::invalid_argument("Invalid IBAN"))?;
    Ok(normalized)
}

pub(super) fn issue(
    kind: api::IssueKind,
    message: impl Into<String>,
    blocking: bool,
) -> api::Issue {
    api::Issue {
        kind: kind as i32,
        message: message.into(),
        blocking,
        ..Default::default()
    }
}

pub(super) fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

pub(super) fn allocation_total(allocations: &[api::Allocation]) -> Result<Decimal, Status> {
    sum(allocations
        .iter()
        .map(|allocation| decimal(&allocation.amount))
        .collect::<Result<Vec<_>, _>>()?)
}

pub(super) fn require_allocation(available: Decimal, amount: Decimal) -> Result<(), Status> {
    if amount <= Decimal::ZERO || amount > available {
        return Err(Status::failed_precondition(
            "Allocation exceeds the remaining amount or is not positive",
        ));
    }
    Ok(())
}

pub(super) struct Coverage {
    start: Date,
    pub covered: Option<Date>,
    pub reconciled: Option<Date>,
    blocked_from: Option<Date>,
}

impl Coverage {
    pub fn new(start: Date) -> Self {
        Self {
            start,
            covered: None,
            reconciled: None,
            blocked_from: None,
        }
    }

    pub fn expected(&self) -> Result<Date, Status> {
        self.covered
            .map(|date| date.tomorrow().map_err(crate::error::internal))
            .unwrap_or(Ok(self.start))
    }

    pub fn observe(&mut self, from: Date, to: Date, valid: bool) -> Result<(), Status> {
        let expected = self.expected()?;
        let blocked = if from > expected {
            Some(expected)
        } else if !valid {
            Some(from)
        } else {
            None
        };
        if let Some(blocked) = blocked {
            self.blocked_from = Some(
                self.blocked_from
                    .map_or(blocked, |previous| previous.min(blocked)),
            );
        }
        self.covered = Some(self.covered.map_or(to, |previous| previous.max(to)));
        if let Some(blocked) = self.blocked_from {
            if self.reconciled.is_some_and(|date| date >= blocked) {
                self.reconciled = if blocked <= self.start {
                    None
                } else {
                    Some(blocked.yesterday().map_err(crate::error::internal)?)
                };
            }
        } else {
            self.reconciled = self.covered;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocations_are_exact_and_bounded() {
        assert_eq!(
            sum([decimal("0.1").unwrap(), decimal("0.2").unwrap()]).unwrap(),
            decimal("0.3").unwrap()
        );
        assert!(require_allocation(decimal("12.50").unwrap(), decimal("12.51").unwrap()).is_err());
        assert!(require_allocation(Decimal::ONE, Decimal::ZERO).is_err());
        assert!(sum([Decimal::MAX, Decimal::ONE]).is_err());
        assert!(sum([Decimal::MAX, decimal("0.1").unwrap()]).is_err());
        assert!(subtract(Decimal::MAX, decimal("0.1").unwrap()).is_err());
        assert_eq!(
            sum([decimal("7922816251426433759354395033.5").unwrap(); 2]).unwrap(),
            decimal("15845632502852867518708790067").unwrap()
        );
        assert!(decimal("1e2").is_err());
        assert!(kind(99).is_err());
        assert!(flow(0).is_err());
        assert!(signed(-Decimal::ONE, api::Flow::Incoming).is_err());
    }

    #[test]
    fn gaps_prevent_later_balanced_statements_from_advancing_the_date() {
        let d = |day| Date::new(2026, 9, day).unwrap();
        let mut coverage = Coverage::new(d(1));
        coverage.observe(d(1), d(3), true).unwrap();
        coverage.observe(d(5), d(6), true).unwrap();
        coverage.observe(d(7), d(8), true).unwrap();
        assert_eq!(coverage.covered, Some(d(8)));
        assert_eq!(coverage.reconciled, Some(d(3)));
    }

    #[test]
    fn overlapping_conflicts_retract_previously_reconciled_dates() {
        let d = |day| Date::new(2026, 9, day).unwrap();
        let mut coverage = Coverage::new(d(1));
        coverage.observe(d(1), d(10), true).unwrap();
        coverage.observe(d(2), d(3), true).unwrap();
        assert_eq!(coverage.reconciled, Some(d(10)));
        coverage.observe(d(4), d(6), false).unwrap();
        assert_eq!(coverage.reconciled, Some(d(3)));
        coverage.observe(d(7), d(20), true).unwrap();
        assert_eq!(coverage.reconciled, Some(d(3)));
        let mut coverage = Coverage::new(d(1));
        coverage.observe(d(1), d(10), false).unwrap();
        assert_eq!(coverage.reconciled, None);
    }
}
