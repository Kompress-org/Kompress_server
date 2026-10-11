use std::collections::BTreeMap;

use common::proto::komp_ac::single_entry_accounting as api;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::journal::{self, Settlement};
use super::model::{self, Allocation, Flow, StoredChoice};
use super::storage::{self, Operation, RequestKey};

fn direction(kind: api::ObligationKind) -> Result<Decimal, Status> {
    match kind {
        api::ObligationKind::Receivable => Ok(Decimal::ONE),
        api::ObligationKind::Payable => Ok(Decimal::NEGATIVE_ONE),
        api::ObligationKind::Unspecified => {
            Err(Status::invalid_argument("Select a receivable or payable"))
        }
    }
}

fn effect(allocations: &[Allocation]) -> Result<Decimal, Status> {
    allocations.iter().try_fold(Decimal::ZERO, |sum, value| {
        model::add(sum, value.cash_effect()?)
    })
}

fn allocation_map(allocations: &[Allocation]) -> BTreeMap<api::TaxCategory, Decimal> {
    allocations
        .iter()
        .map(|value| (value.category, value.amount))
        .collect()
}

pub(super) fn statement_item(kind: api::ObligationKind, classification: api::ObligationClass, value: i32) -> Result<api::StatementItem, Status> {
    use api::StatementItem as Item;
    let item = if value == 0 {
        match (kind, classification) {
            (api::ObligationKind::Receivable, api::ObligationClass::Loan) => return Err(Status::invalid_argument("Select the statement classification of the provided loan")),
            (api::ObligationKind::Receivable, _) => Item::Receivables,
            (_, api::ObligationClass::Loan) => Item::Loans,
            _ => Item::Payables,
        }
    } else { model::choice(value, "statement classification")? };
    let valid = match kind {
        api::ObligationKind::Receivable => matches!(item, Item::Receivables | Item::FinancialAssets | Item::OtherShortTermFinancialAssets),
        api::ObligationKind::Payable => matches!(item, Item::Payables | Item::Loans),
        api::ObligationKind::Unspecified => false,
    };
    if !valid { return Err(Status::invalid_argument("The statement classification must match the obligation's asset or liability side")); }
    Ok(item)
}

pub(super) async fn save(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    request: api::SaveObligationRequest,
) -> Result<api::Obligation, Status> {
    let input = request
        .obligation
        .ok_or_else(|| Status::invalid_argument("A receivable or payable is required"))?;
    let id = model::optional_id(&input.id, "obligation")?;
    let kind: api::ObligationKind = model::choice(input.kind, "obligation kind")?;
    let classification: api::ObligationClass = model::choice(input.classification, "obligation classification")?;
    let document = model::text(&input.document_number, "document number", true, 256)?;
    let counterparty = model::text(&input.counterparty, "counterparty", true, 512)?;
    let description = model::text(&input.description, "description", false, 4096)?;
    let issued = model::date(&input.issued_on, "issue date")?;
    let due = model::date(&input.due_on, "due date")?;
    if due < issued {
        return Err(Status::invalid_argument(
            "The due date cannot precede the issue date",
        ));
    }
    let opening = model::optional_id(&input.opening_period_id, "opening period")?;
    if let Some(opening) = opening {
        let period = storage::open_period(connection, schema, opening).await?;
        let previous: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_periods WHERE schema_id = $1 AND starts_on < $2)")
            .bind(schema).bind(period.starts_on.to_sqlx()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if previous || issued >= period.starts_on {
            return Err(Status::invalid_argument("An opening obligation must predate the initial period; enter the outstanding amount and its opening EUR valuation"));
        }
    } else {
        storage::require_open_date(connection, schema, issued).await?;
    }
    let statement_item = statement_item(kind, classification, input.statement_item)?;
    let amount = model::currency_amount(&input.amount, &input.currency)?;
    let amount_eur = model::eur(&input.amount_eur)?;
    let rate = model::decimal(&input.exchange_rate, "exchange rate")?;
    let evidence = model::text(
        &input.exchange_rate_evidence,
        "exchange-rate evidence",
        input.currency != "EUR",
        4096,
    )?;
    if !model::money(amount, &input.currency)?.is_positive() || !model::money(amount_eur, "EUR")?.is_positive() {
        return Err(Status::invalid_argument(
            "A receivable or payable must have a positive amount",
        ));
    }
    if (input.currency == "EUR" && rate != Decimal::ONE)
        || !model::money(model::converted(amount, &input.currency, rate)?, "EUR")?
            .eq(&model::money(amount_eur, "EUR")?).map_err(Status::out_of_range)?
    {
        return Err(Status::invalid_argument(
            "The obligation's EUR value must match its amount and exchange rate",
        ));
    }
    let allocations = model::allocations(&input.allocations)?;
    if !model::money(effect(&allocations)?, "EUR")?
        .eq(&model::money(amount_eur, "EUR")?.mul(direction(kind)?).map_err(Status::out_of_range)?).map_err(Status::out_of_range)? {
        return Err(Status::invalid_argument(
            "Classify the full obligation value, including amounts outside the tax base",
        ));
    }
    let source = storage::validate_source(connection, schema, role, input.source.as_ref()).await?;
    let allocations = serde_json::to_value(
        allocations
            .iter()
            .map(Allocation::to_proto)
            .collect::<Vec<_>>(),
    )
    .map_err(crate::error::internal)?;
    let id = if let Some(id) = id {
        let previous = storage::obligation(connection, schema, id, None).await?;
        if model::id(&input.revision, "revision")?
            != model::id(&previous.revision, "stored revision")?
        {
            return Err(Status::aborted(
                "This obligation has changed; reload it before saving",
            ));
        }
        if previous.opening_period_id != input.opening_period_id {
            return Err(Status::failed_precondition("An obligation must retain its opening period"));
        }
        if opening.is_none() {
            storage::require_open_date(connection, schema, model::date(&previous.issued_on, "original issue date")?).await?;
        }
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_journal WHERE schema_id = $1 AND obligation_id = $2)
            OR EXISTS (SELECT 1 FROM single_entry_obligation_valuations WHERE schema_id = $1 AND obligation_id = $2)")
            .bind(schema).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if used {
            return Err(Status::failed_precondition(
                "An obligation with payment or valuation history is immutable; record a separate correcting document",
            ));
        }
        sqlx::query(
            "UPDATE single_entry_obligations SET kind = $3, document_number = $4, counterparty = $5, issued_on = $6, due_on = $7,
                description = $8, currency = $9, amount = $10, amount_eur = $11, allocations = $12, exchange_rate = $13,
                exchange_rate_evidence = $14, source_table_id = $15, source_record_id = $16, source_revision = $17, classification = $18, revision = revision + 1
             WHERE schema_id = $1 AND id = $2",
        ).bind(schema).bind(id).bind(kind.storage()).bind(document).bind(counterparty).bind(issued.to_sqlx()).bind(due.to_sqlx())
            .bind(description).bind(&input.currency).bind(amount).bind(amount_eur).bind(allocations).bind(rate).bind(evidence)
            .bind(source.map(|value| value.table)).bind(source.map(|value| value.record)).bind(source.map(|value| value.revision))
            .bind(classification.storage())
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
        id
    } else {
        if !input.revision.is_empty() {
            return Err(Status::invalid_argument(
                "A new obligation cannot specify an existing revision",
            ));
        }
        sqlx::query_scalar(
            "INSERT INTO single_entry_obligations
                (schema_id, kind, document_number, counterparty, issued_on, due_on, description, currency, amount, amount_eur,
                 allocations, exchange_rate, exchange_rate_evidence, source_table_id, source_record_id, source_revision, created_by, classification)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18) RETURNING id",
        ).bind(schema).bind(kind.storage()).bind(document).bind(counterparty).bind(issued.to_sqlx()).bind(due.to_sqlx())
            .bind(description).bind(&input.currency).bind(amount).bind(amount_eur).bind(allocations).bind(rate).bind(evidence)
            .bind(source.map(|value| value.table)).bind(source.map(|value| value.record)).bind(source.map(|value| value.revision)).bind(actor)
            .bind(classification.storage())
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?
    };
    sqlx::query("UPDATE single_entry_obligations SET statement_item = $3, opening_period_id = $4 WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).bind(statement_item as i32).bind(opening).execute(&mut *connection).await.map_err(crate::error::internal)?;
    record_revision(connection, schema, id, actor).await?;
    storage::obligation(connection, schema, id, None).await
}

pub(super) async fn record_revision(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
    actor: Uuid,
) -> Result<(), Status> {
    let current = storage::obligation(connection, schema, id, None).await?;
    sqlx::query("INSERT INTO single_entry_obligation_revisions (schema_id, obligation_id, revision, snapshot, changed_by) VALUES ($1, $2, $3, $4, $5)")
        .bind(schema).bind(id).bind(model::id(&current.revision, "revision")?).bind(serde_json::to_value(current).map_err(crate::error::internal)?).bind(actor)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(())
}

async fn remaining_allocations(
    connection: &mut PgConnection,
    schema: i64,
    obligation: &api::Obligation,
) -> Result<Vec<Allocation>, Status> {
    let mut remaining = allocation_map(&model::allocations(&obligation.allocations)?);
    let payments: Vec<serde_json::Value> = sqlx::query_scalar("SELECT obligation_allocations FROM single_entry_journal WHERE schema_id = $1 AND obligation_id = $2 ORDER BY id")
        .bind(schema).bind(model::id(&obligation.id, "obligation")?).fetch_all(connection).await.map_err(crate::error::internal)?;
    for payment in payments {
        let values: Vec<api::Allocation> =
            serde_json::from_value(payment).map_err(crate::error::internal)?;
        for value in model::allocations(&values)? {
            let amount = remaining.get_mut(&value.category).ok_or_else(|| {
                Status::data_loss("A settlement has an unknown principal classification")
            })?;
            *amount = model::subtract(*amount, value.amount)?;
        }
    }
    Ok(remaining
        .into_iter()
        .filter(|(_, amount)| !amount.is_zero())
        .map(|(category, amount)| Allocation { category, amount })
        .collect())
}

fn principal_split(
    currency: &str,
    remaining: &[Allocation],
    outstanding: Decimal,
    outstanding_eur: Decimal,
    paid: Decimal,
    kind: api::ObligationKind,
) -> Result<(Decimal, Vec<Allocation>), Status> {
    let outstanding_money = model::money(outstanding, currency)?;
    let paid_money = model::money(paid, currency)?;
    if !outstanding_money.is_positive() || !paid_money.is_positive()
        || paid_money.gt(&outstanding_money).map_err(Status::out_of_range)? {
        return Err(Status::invalid_argument(
            "The settled amount must be positive and cannot exceed the outstanding debt",
        ));
    }
    let sign = direction(kind)?;
    let principal = model::money(effect(remaining)?, "EUR")?;
    if principal.mul(sign).map_err(Status::out_of_range)?.is_negative()
        || model::money(outstanding_eur, "EUR")?.is_negative() {
        return Err(Status::data_loss(
            "The outstanding principal or classification has an invalid sign",
        ));
    }
    if paid_money.eq(&outstanding_money).map_err(Status::out_of_range)? {
        return Ok((outstanding_eur, remaining.to_vec()));
    }
    let paid_eur = model::prorate(outstanding_eur, paid, outstanding)?;
    let cash_values = remaining.iter().map(|value| model::money(value.cash_effect()?, "EUR"))
        .collect::<Result<Vec<_>, Status>>()?;
    let mut negative = model::money(Decimal::ZERO, "EUR")?;
    for value in cash_values.iter().filter(|value| value.is_negative()) {
        negative = negative.add(value.abs()).map_err(Status::out_of_range)?;
    }
    let negative_target = model::money(model::prorate(*negative.amount(), paid, outstanding)?, "EUR")?;
    let wanted = model::money(model::prorate(*principal.amount(), paid, outstanding)?, "EUR")?;
    let positive_target = wanted.add(negative_target).map_err(Status::out_of_range)?;
    let mut assigned = vec![model::money(Decimal::ZERO, "EUR")?; remaining.len()];
    for (target, negative) in [(positive_target, false), (negative_target, true)] {
        let indices = cash_values.iter().enumerate().filter(|(_, value)| !value.is_zero() && value.is_negative() == negative)
            .map(|(index, _)| index).collect::<Vec<_>>();
        if indices.is_empty() { continue; }
        let weights = indices.iter().map(|&index| *cash_values[index].abs().amount()).collect::<Vec<_>>();
        let scale = weights.iter().map(|value| value.normalize().scale()).max().unwrap_or(0);
        let weights = weights.into_iter().map(|value| {
            let mut value = value.normalize();
            value.rescale(scale);
            u32::try_from(value.mantissa()).map_err(|_| Status::out_of_range("Allocation weight exceeds rusty-money u32 range"))
        }).collect::<Result<Vec<_>, _>>()?;
        for (&index, part) in indices.iter().zip(target.allocate(weights).map_err(Status::out_of_range)?) {
            assigned[index] = if negative { part.negated() } else { part };
        }
    }
    let mut result = remaining.iter().zip(assigned).map(|(value, cash_share)| {
        let amount = if model::category_flow(value.category)? == Flow::Income { cash_share } else { cash_share.negated() };
        Ok(Allocation { category: value.category, amount: *amount.amount() })
    }).collect::<Result<Vec<_>, Status>>()?;
    result.retain(|value| !value.amount.is_zero());
    Ok((paid_eur, result))
}

pub(super) async fn settle(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    request: api::SettleObligationRequest,
) -> Result<api::JournalEntry, Status> {
    let key = RequestKey::new(
        &request.request_key,
        Operation::SettleObligation,
        &request,
        actor,
    )?;
    if let Some(id) = key.existing(connection, schema).await? {
        return storage::entry(connection, schema, id).await;
    }
    let obligation_id = model::id(&request.obligation_id, "obligation")?;
    let obligation = storage::obligation(connection, schema, obligation_id, None).await?;
    if model::id(&request.expected_revision, "revision")?
        != model::id(&obligation.revision, "stored revision")?
    {
        return Err(Status::aborted(
            "This obligation has changed; reload it before recording a payment",
        ));
    }
    let input = request
        .entry
        .ok_or_else(|| Status::invalid_argument("A payment entry is required"))?;
    if model::optional_id(&input.obligation_id, "obligation")?.is_some_and(|id| id != obligation_id)
    {
        return Err(Status::invalid_argument(
            "The payment belongs to a different obligation",
        ));
    }
    let kind: api::ObligationKind = model::choice(obligation.kind, "obligation kind")?;
    let expected_kind = if kind == api::ObligationKind::Receivable {
        api::EntryKind::Receipt
    } else {
        api::EntryKind::Payment
    };
    let noncash = model::choice::<api::EntryKind>(input.kind, "payment kind")? == api::EntryKind::NoncashSettlement;
    if !noncash && model::choice::<api::EntryKind>(input.kind, "payment kind")? != expected_kind {
        return Err(Status::invalid_argument(
            "A receivable needs a receipt; a payable needs a payment",
        ));
    }
    let date = model::date(&input.booked_on, "payment date")?;
    if date < model::date(&obligation.issued_on, "issue date")? {
        return Err(Status::invalid_argument(
            "The payment cannot precede the obligation",
        ));
    }
    let paid = model::currency_amount(&request.obligation_amount, &obligation.currency)?;
    if !noncash {
        let account = storage::cash_account(connection, schema, model::id(&input.cash_account_id, "cash account")?, None).await?;
        let cash = model::currency_amount(&input.amount, &account.currency)?;
        if account.currency == obligation.currency && !model::money(cash, &account.currency)?.abs()
            .eq(&model::money(paid, &obligation.currency)?).map_err(Status::out_of_range)? {
            return Err(Status::invalid_argument("The payment and settled amount must match when their currencies are the same"));
        }
        if input.allocations.is_empty() {
            return Err(Status::invalid_argument("Classify the actual EUR payment, including amounts outside the tax base"));
        }
    }
    let outstanding = model::currency_amount(&obligation.outstanding, &obligation.currency)?;
    let remaining = remaining_allocations(connection, schema, &obligation).await?;
    let (_, principal) = principal_split(
        &obligation.currency,
        &remaining,
        outstanding,
        model::eur(&obligation.outstanding_eur)?,
        paid,
        kind,
    )?;
    let at_payment = storage::obligation(connection, schema, obligation_id, Some(date)).await?;
    let due_at_payment = model::currency_amount(&at_payment.outstanding, &obligation.currency)?;
    if model::money(due_at_payment, &obligation.currency)?.lt(&model::money(paid, &obligation.currency)?).map_err(Status::out_of_range)? {
        return Err(Status::failed_precondition("The payment exceeds the debt outstanding on its booking date"));
    }
    let principal_eur = if model::money(paid, &obligation.currency)?.eq(&model::money(due_at_payment, &obligation.currency)?).map_err(Status::out_of_range)? { model::eur(&at_payment.outstanding_eur)? }
        else { model::prorate(model::eur(&at_payment.outstanding_eur)?, paid, due_at_payment)? };
    let mut entry = journal::prepare(connection, schema, &input).await?;
    let source = storage::validate_source(connection, schema, role, input.source.as_ref()).await?;
    // A tax effect without a cash movement is a closing operation on the
    // closing date (§ 8(4) of the decree), linked to the settlement.
    let closing = if noncash {
        std::mem::take(&mut entry.allocations)
    } else {
        Vec::new()
    };
    let settlement = Settlement {
        obligation_id: Some(obligation_id),
        amount: paid,
        amount_eur: principal_eur,
        allocations: principal.iter().map(Allocation::to_proto).collect(),
    };
    let id = journal::insert(connection, schema, actor, &entry, source, None, &settlement).await?;
    if !closing.is_empty() {
        let period = storage::open_period(connection, schema, entry.period_id).await?;
        let adjustment = model::Entry {
            booked_on: period.ends_on,
            kind: api::EntryKind::ClosingAdjustment,
            allocations: closing,
            closes_entry_id: Some(id),
            ..entry
        };
        journal::insert(connection, schema, actor, &adjustment, source, None, &Settlement::default()).await?;
    }
    key.complete(connection, schema, id).await?;
    storage::entry(connection, schema, id).await
}

pub(super) async fn guard_balance(
    connection: &mut PgConnection,
    schema: i64,
    id: i64,
) -> Result<(), Status> {
    let invalid: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM (
             SELECT obligation.amount, SUM(entry.obligation_amount) OVER (ORDER BY entry.booked_on, entry.id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS paid
             FROM single_entry_obligations obligation JOIN single_entry_journal entry ON entry.schema_id = obligation.schema_id AND entry.obligation_id = obligation.id
             WHERE obligation.schema_id = $1 AND obligation.id = $2
         ) balances WHERE paid < 0 OR paid > amount)",
    ).bind(schema).bind(id).fetch_one(connection).await.map_err(crate::error::internal)?;
    if invalid {
        return Err(Status::failed_precondition(
            "This payment date would overpay the obligation; check later payments and corrections",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn partial_payments_and_final_remainder_preserve_every_cent() {
        let remaining = vec![
            Allocation {
                category: api::TaxCategory::ProductsAndServices,
                amount: dec!(100),
            },
            Allocation {
                category: api::TaxCategory::NonTaxableIncome,
                amount: dec!(23),
            },
        ];
        let (eur, first) = principal_split(
            "EUR",
            &remaining,
            dec!(123),
            dec!(123),
            dec!(50),
            api::ObligationKind::Receivable,
        )
        .unwrap();
        assert_eq!(eur, dec!(50));
        assert_eq!(effect(&first).unwrap(), dec!(50));
        let rest: Vec<_> = remaining
            .iter()
            .map(|value| Allocation {
                category: value.category,
                amount: value.amount
                    - first
                        .iter()
                        .find(|part| part.category == value.category)
                        .unwrap()
                        .amount,
            })
            .collect();
        let (eur, last) = principal_split(
            "EUR",
            &rest,
            dec!(73),
            dec!(73),
            dec!(73),
            api::ObligationKind::Receivable,
        )
        .unwrap();
        assert_eq!(eur, dec!(73));
        for original in remaining {
            assert_eq!(
                first
                    .iter()
                    .find(|part| part.category == original.category)
                    .unwrap()
                    .amount
                    + last
                        .iter()
                        .find(|part| part.category == original.category)
                        .unwrap()
                        .amount,
                original.amount
            );
        }
    }

    #[test]
    fn payable_rounding_explains_the_exact_cash_outflow() {
        let remaining = vec![
            Allocation {
                category: api::TaxCategory::Services,
                amount: dec!(0.01),
            },
            Allocation {
                category: api::TaxCategory::NonDeductibleExpense,
                amount: dec!(0.01),
            },
        ];
        let (eur, split) = principal_split(
            "EUR",
            &remaining,
            dec!(0.02),
            dec!(0.02),
            dec!(0.01),
            api::ObligationKind::Payable,
        )
        .unwrap();
        assert_eq!(eur, dec!(0.01));
        assert_eq!(effect(&split).unwrap(), dec!(-0.01));
        assert_eq!(split.len(), 1);
    }

    #[test]
    fn foreign_principal_does_not_invent_taxable_exchange_gains() {
        let remaining = vec![Allocation {
            category: api::TaxCategory::ProductsAndServices,
            amount: dec!(90),
        }];
        let (eur, split) = principal_split(
            "EUR",
            &remaining,
            dec!(100),
            dec!(90),
            dec!(50),
            api::ObligationKind::Receivable,
        )
        .unwrap();
        assert_eq!(eur, dec!(45));
        assert_eq!(split.len(), 1);
        assert_eq!(split[0].category, api::TaxCategory::ProductsAndServices);
        assert!(
            principal_split(
            "EUR",
                &remaining,
                dec!(100),
                dec!(90),
                dec!(101),
                api::ObligationKind::Receivable
            )
            .is_err()
        );
        assert!(
            principal_split(
            "EUR",
                &remaining,
                dec!(100),
                dec!(90),
                Decimal::ZERO,
                api::ObligationKind::Receivable
            )
            .is_err()
        );
    }

    #[test]
    fn debt_revaluation_does_not_reclassify_the_original_payment_categories() {
        let remaining = vec![Allocation { category: api::TaxCategory::ProductsAndServices, amount: dec!(90) }];
        let (book_value, principal) = principal_split("EUR", &remaining, dec!(100), dec!(95), dec!(50), api::ObligationKind::Receivable).unwrap();
        assert_eq!(book_value, dec!(47.5));
        assert_eq!(principal[0].amount, dec!(45));
        assert_eq!(principal[0].category, api::TaxCategory::ProductsAndServices);
    }

    #[test]
    fn proportional_rounding_uses_native_money_precision_and_overflow_errors() {
        let denominator = dec!(2.0000000000000000000000000001);
        let native = rusty_money::Money::from_decimal(dec!(0.03), rusty_money::iso::EUR)
            .mul(Decimal::ONE).unwrap().div(denominator).unwrap().round(2, rusty_money::Round::HalfUp);
        assert_eq!(model::prorate(dec!(0.03), Decimal::ONE, denominator).unwrap(), *native.amount());
        assert!(model::prorate(Decimal::MAX, Decimal::MAX, Decimal::MAX).is_err());
        assert!(model::add(Decimal::MAX, Decimal::ONE).is_err());
    }

    #[test]
    fn rounding_never_creates_a_negative_slice_of_positive_expenses() {
        let remaining: Vec<_> = [
            api::TaxCategory::Services,
            api::TaxCategory::Wages,
            api::TaxCategory::StockPurchases,
            api::TaxCategory::InsuranceAndContributions,
            api::TaxCategory::OtherDeductibleExpense,
            api::TaxCategory::NonDeductibleExpense,
        ]
        .into_iter()
        .map(|category| Allocation {
            category,
            amount: dec!(0.01),
        })
        .collect();
        let (_, split) = principal_split(
            "EUR",
            &remaining,
            dec!(0.06),
            dec!(0.06),
            dec!(0.03),
            api::ObligationKind::Payable,
        )
        .unwrap();
        assert_eq!(effect(&split).unwrap(), dec!(-0.03));
        assert!(split.iter().all(|value| value.amount == dec!(0.01)));
    }
}
