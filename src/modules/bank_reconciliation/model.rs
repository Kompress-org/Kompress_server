use crate::column_types::money::{IsoMoney, money_from_decimal};
use common::proto::komp_ac::bank_reconciliation as api;
use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::Status;

pub(super) fn id(value: &str) -> Result<i64, Status> {
    if value.is_empty()
        || value.starts_with('0')
        || !value.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-05a17926bb1d",
        ));
    }
    value
        .parse::<i64>()
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-59a5f931c5ca"))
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-466a497febf5",
        ));
    }
    value
        .parse::<Date>()
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-466a497febf5"))
}

pub(super) fn money(value: Decimal, currency: &str) -> Result<IsoMoney, Status> {
    money_from_decimal(value, currency).map_err(Status::invalid_argument)
}

pub(super) fn sum(
    currency: &str,
    values: impl IntoIterator<Item = Decimal>,
) -> Result<Decimal, Status> {
    let total = values
        .into_iter()
        .try_fold(money(Decimal::ZERO, currency)?, |total, value| {
            total
                .add(money(value, currency)?)
                .map_err(Status::out_of_range)
        })?;
    Ok(*total.amount())
}

pub(super) fn subtract(currency: &str, left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    Ok(*money(left, currency)?
        .sub(money(right, currency)?)
        .map_err(Status::out_of_range)?
        .amount())
}

pub(super) fn kind(value: i32) -> Result<api::SourceKind, Status> {
    match api::SourceKind::try_from(value) {
        Ok(
            kind @ (api::SourceKind::Payment | api::SourceKind::Invoice | api::SourceKind::Ledger),
        ) => Ok(kind),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b968489a344e",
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
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b7c1e29a8e67",
        )),
    }
}

pub(super) fn bank_code(value: &str) -> Result<api::Bank, Status> {
    match value {
        "vub" => Ok(api::Bank::Vub),
        "slsp" => Ok(api::Bank::Slsp),
        "tatra" => Ok(api::Bank::Tatra),
        "csob" => Ok(api::Bank::Csob),
        "unicredit" => Ok(api::Bank::Unicredit),
        "fio" => Ok(api::Bank::Fio),
        "prima" => Ok(api::Bank::Prima),
        "other" => Ok(api::Bank::Other),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-60873cd259c1",
        )),
    }
}

pub(super) fn kind_code(value: &str) -> Result<api::SourceKind, Status> {
    match value {
        "payment" => Ok(api::SourceKind::Payment),
        "invoice" => Ok(api::SourceKind::Invoice),
        "ledger" => Ok(api::SourceKind::Ledger),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b968489a344e",
        )),
    }
}

pub(super) fn flow_code(value: &str) -> Result<api::Flow, Status> {
    match value {
        "signed" => Ok(api::Flow::Signed),
        "incoming" => Ok(api::Flow::Incoming),
        "outgoing" => Ok(api::Flow::Outgoing),
        "debit_credit" => Ok(api::Flow::DebitCredit),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b7c1e29a8e67",
        )),
    }
}

pub(super) fn signed(currency: &str, amount: Decimal, flow: api::Flow) -> Result<Decimal, Status> {
    let money = money(amount, currency)?;
    match flow {
        api::Flow::Signed => Ok(amount),
        api::Flow::Incoming if !money.is_negative() => Ok(amount),
        api::Flow::Outgoing if !money.is_negative() => Ok(*money.negated().amount()),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-e0f862b4f7be",
        )),
    }
}

pub(super) fn iban(value: &str) -> Result<String, Status> {
    Ok(crate::column_types::normalize_iban(value)?.electronic)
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

pub(super) fn allocation_total(
    currency: &str,
    allocations: &[api::Allocation],
) -> Result<Decimal, Status> {
    sum(
        currency,
        allocations
            .iter()
            .map(|allocation| decimal(&allocation.amount))
            .collect::<Result<Vec<_>, _>>()?,
    )
}

pub(super) fn require_allocation(
    currency: &str,
    available: Decimal,
    amount: Decimal,
) -> Result<(), Status> {
    let amount = money(amount, currency)?;
    if !amount.is_positive()
        || amount
            .gt(&money(available, currency)?)
            .map_err(Status::out_of_range)?
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-5cc1964725cb",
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
            sum("EUR", [decimal("0.1").unwrap(), decimal("0.2").unwrap()]).unwrap(),
            decimal("0.3").unwrap()
        );
        assert!(
            require_allocation("EUR", decimal("12.50").unwrap(), decimal("12.51").unwrap())
                .is_err()
        );
        assert!(require_allocation("EUR", Decimal::ONE, Decimal::ZERO).is_err());
        assert!(sum("EUR", [Decimal::MAX, Decimal::ONE]).is_err());
        assert!(sum("AAA", [Decimal::ONE]).is_err());
        assert!(subtract("AAA", Decimal::ONE, Decimal::ZERO).is_err());
        let maximum = rusty_money::Money::from_decimal(Decimal::MAX, rusty_money::iso::EUR);
        let fraction =
            rusty_money::Money::from_decimal(decimal("0.1").unwrap(), rusty_money::iso::EUR);
        assert_eq!(
            sum("EUR", [Decimal::MAX, *fraction.amount()]).unwrap(),
            *maximum.add(fraction).unwrap().amount()
        );
        assert_eq!(
            subtract("EUR", Decimal::MAX, *fraction.amount()).unwrap(),
            *maximum.sub(fraction).unwrap().amount()
        );
        assert_eq!(
            sum(
                "EUR",
                [decimal("7922816251426433759354395033.5").unwrap(); 2]
            )
            .unwrap(),
            decimal("15845632502852867518708790067").unwrap()
        );
        assert!(decimal("1e2").is_err());
        assert!(kind(99).is_err());
        assert!(flow(0).is_err());
        assert_eq!(bank_code("tatra").unwrap(), api::Bank::Tatra);
        assert!(bank_code("Tatra").is_err());
        assert_eq!(kind_code("ledger").unwrap(), api::SourceKind::Ledger);
        assert!(kind_code("").is_err());
        assert_eq!(flow_code("debit_credit").unwrap(), api::Flow::DebitCredit);
        assert!(flow_code("credit").is_err());
        assert!(signed("EUR", -Decimal::ONE, api::Flow::Incoming).is_err());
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
