//! Reconcile the quantities to ship with actual movements on each card.
//! The caller keeps individual order lines for creating the issue records.

use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Default)]
pub struct Quantities(BTreeMap<i64, Decimal>);

#[derive(Debug, PartialEq)]
pub struct Difference {
    pub card: i64,
    pub required: Decimal,
    pub actual: Decimal,
}

#[derive(Debug, PartialEq)]
pub enum Plan {
    Issue,
    AlreadyIssued,
    Mismatch(Vec<Difference>),
    Shortage(Vec<Difference>),
}

#[derive(Debug)]
pub struct InvalidQuantity;

impl Quantities {
    pub fn add(&mut self, card: i64, quantity: Decimal) -> Result<(), InvalidQuantity> {
        if card <= 0 || quantity <= Decimal::ZERO {
            return Err(InvalidQuantity);
        }
        let total = self.0.entry(card).or_default();
        *total = total.checked_add(quantity).ok_or(InvalidQuantity)?;
        Ok(())
    }

    pub fn cards(&self, issued: &Self) -> BTreeSet<i64> {
        self.0.keys().chain(issued.0.keys()).copied().collect()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn plan(
        &self,
        issued: &Self,
        stock: &BTreeMap<i64, Decimal>,
    ) -> Result<Plan, InvalidQuantity> {
        if self.is_empty() {
            return Err(InvalidQuantity);
        }
        let mut differences = Vec::new();
        for card in self.cards(issued) {
            let required = self.0.get(&card).copied().unwrap_or_default();
            let actual = if issued.is_empty() {
                *stock.get(&card).ok_or(InvalidQuantity)?
            } else {
                issued.0.get(&card).copied().unwrap_or_default()
            };
            if actual < required || (!issued.is_empty() && actual != required) {
                differences.push(Difference {
                    card,
                    required,
                    actual,
                });
            }
        }
        Ok(match (issued.is_empty(), differences.is_empty()) {
            (true, true) => Plan::Issue,
            (true, false) => Plan::Shortage(differences),
            (false, true) => Plan::AlreadyIssued,
            (false, false) => Plan::Mismatch(differences),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_lines_exactly_and_lists_all_shortages_in_card_order() {
        let mut requested = Quantities::default();
        requested.add(2, Decimal::new(21, 1)).unwrap();
        requested.add(1, Decimal::ONE).unwrap();
        requested.add(2, Decimal::new(32, 1)).unwrap();
        let mut stock = BTreeMap::from([(1, Decimal::ZERO), (2, Decimal::from(5))]);
        let issued = Quantities::default();
        assert_eq!(
            requested.plan(&issued, &stock).unwrap(),
            Plan::Shortage(vec![
                Difference {
                    card: 1,
                    required: Decimal::ONE,
                    actual: Decimal::ZERO
                },
                Difference {
                    card: 2,
                    required: Decimal::new(53, 1),
                    actual: Decimal::from(5)
                }
            ])
        );
        stock.insert(1, Decimal::ONE);
        stock.insert(2, Decimal::new(53, 1));
        assert_eq!(requested.plan(&issued, &stock).unwrap(), Plan::Issue);
    }

    #[test]
    fn existing_issues_must_cover_exactly_the_order_even_if_stock_is_empty() {
        let mut requested = Quantities::default();
        requested.add(1, Decimal::from(2)).unwrap();
        let mut issued = Quantities::default();
        issued.add(1, Decimal::ONE).unwrap();
        assert!(matches!(
            requested.plan(&issued, &BTreeMap::new()).unwrap(),
            Plan::Mismatch(_)
        ));
        issued.add(1, Decimal::ONE).unwrap();
        assert_eq!(
            requested.plan(&issued, &BTreeMap::new()).unwrap(),
            Plan::AlreadyIssued
        );
        issued.add(2, Decimal::ONE).unwrap();
        assert_eq!(
            requested.plan(&issued, &BTreeMap::new()).unwrap(),
            Plan::Mismatch(vec![Difference {
                card: 2,
                required: Decimal::ZERO,
                actual: Decimal::ONE
            },])
        );
    }

    #[test]
    fn empty_orders_invalid_quantities_and_overflow_cannot_dispatch() {
        let mut q = Quantities::default();
        assert!(q.plan(&q, &BTreeMap::new()).is_err());
        assert!(q.add(1, Decimal::ZERO).is_err());
        assert!(q.add(1, -Decimal::ONE).is_err());
        assert!(q.add(0, Decimal::ONE).is_err());
        q.add(1, Decimal::MAX).unwrap();
        assert!(q.add(1, Decimal::ONE).is_err());
    }
}
