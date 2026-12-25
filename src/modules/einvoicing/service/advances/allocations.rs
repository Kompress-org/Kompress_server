//! One row per deducted VAT base and submission. A base is identified by its
//! position in the accepted receipt, independent of later edits to the tables.
use std::collections::{BTreeMap, BTreeSet};

use common::iso_money::{IsoMoney, money_from_decimal};
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;

use super::{Base, Issue, Vat, issue, used};
use crate::column_types::money::subtract;

pub(super) struct Allocation {
    pub(super) advance: i64,
    ordinal: i32,
    limit: IsoMoney,
    net: IsoMoney,
}

#[derive(Default)]
pub(super) struct Usage(BTreeMap<(i64, i32), IsoMoney>);

impl Usage {
    /// An exact retry is allowed to see its own allocation. At reservation
    /// time begin_delivery has already marked the superseded attempt retried.
    pub(super) async fn load(
        connection: &mut PgConnection,
        schema: i64,
        advances: &[i64],
        current: Option<(i64, i64)>,
    ) -> Result<Self, Status> {
        if advances.is_empty() {
            return Ok(Self::default());
        }
        let rows = sqlx::query_as::<_, (i64, i32, Decimal, String)>(
            "SELECT a.advance_id, a.vat_ordinal, SUM(a.net), a.currency
             FROM einvoicing_advance_allocations a
             JOIN einvoicing_deliveries d ON d.id = a.delivery_id AND d.schema_id = $1
             WHERE a.advance_id = ANY($2) AND NOT d.retried AND NOT d.advance_sandbox
               AND d.status NOT IN ('rejected', 'tested')
               AND ($3::BIGINT IS NULL OR (d.source_table_id, d.record_id) <> ($3, $4))
               AND NOT EXISTS (
                   SELECT 1 FROM einvoicing_deliveries c
                   WHERE c.schema_id = d.schema_id AND c.credited_final_id = d.id
                     AND c.status = 'accepted' AND NOT c.retried AND NOT c.advance_sandbox
               )
             GROUP BY a.advance_id, a.vat_ordinal, a.currency",
        )
        .bind(schema)
        .bind(advances)
        .bind(current.map(|(table, _)| table))
        .bind(current.map(|(_, record)| record))
        .fetch_all(connection)
        .await
        .map_err(crate::error::database)?;
        let mut totals = BTreeMap::new();
        for (advance, ordinal, amount, code) in rows {
            let net = money_from_decimal(amount, &code).map_err(crate::error::data_loss)?;
            if totals.insert((advance, ordinal), net).is_some() {
                return Err(crate::error::data_loss("An advance has conflicting allocation currencies"));
            }
        }
        Ok(Self(totals))
    }

    fn remaining(&self, advance: i64, ordinal: i32, limit: IsoMoney) -> Result<IsoMoney, Issue> {
        match self.0.get(&(advance, ordinal)) {
            Some(net) => subtract(limit, *net).map_err(|_| used()),
            None => Ok(limit),
        }
    }

    pub(super) fn allocate(
        &self,
        originals: Vec<(i64, Vec<Base>)>,
        requested: Vec<Base>,
    ) -> Result<Vec<Allocation>, Issue> {
        let mut available = BTreeMap::<Vat, Vec<Allocation>>::new();
        let mut unmatched = BTreeSet::new();
        for (advance, bases) in originals {
            unmatched.insert(advance);
            for (index, base) in bases.into_iter().enumerate() {
                let ordinal = i32::try_from(index).map_err(|_| used())?;
                let net = self.remaining(advance, ordinal, base.net)?;
                if *net.amount() > Decimal::ZERO {
                    available.entry(base.vat).or_default().push(Allocation {
                        advance,
                        ordinal,
                        limit: base.net,
                        net,
                    });
                }
            }
        }
        let mut amounts = BTreeMap::<Vat, Vec<IsoMoney>>::new();
        for base in requested {
            amounts.entry(base.vat).or_default().push(base.net);
        }
        let mut allocations = Vec::new();
        for (vat, mut amounts) in amounts {
            let candidates = available.get_mut(&vat).ok_or_else(used)?;
            // Largest portions have the fewest possible receipts. If two
            // different assignments exist, never guess which balance to use.
            amounts.sort_by_key(|net| *net.amount());
            candidates.sort_by_key(|claim| *claim.net.amount());
            while let Some(&amount) = amounts.last() {
                let first = amounts.partition_point(|net| net.amount() < amount.amount());
                let start = candidates.partition_point(|claim| claim.net.amount() < amount.amount());
                let count = amounts.len() - first;
                if candidates.len() - start < count {
                    return Err(used());
                }
                if candidates.len() - start > count {
                    return Err(issue("Several advances can cover this VAT amount. Deduct them on separate final invoices."));
                }
                for mut claim in candidates.drain(start..) {
                    unmatched.remove(&claim.advance);
                    claim.net = amount;
                    allocations.push(claim);
                }
                amounts.truncate(first);
            }
        }
        if !unmatched.is_empty() {
            return Err(issue("Enter a deduction for each referenced advance using its remaining VAT base, category and rate."));
        }
        Ok(allocations)
    }
}

/// Serialize claims in receipt order. The second balance read also protects
/// transactions that prepared their plan before another send committed.
pub(super) async fn reserve(
    connection: &mut PgConnection,
    schema: i64,
    submission: i64,
    allocations: &[Allocation],
) -> Result<Option<Issue>, Status> {
    let advances = allocations.iter().map(|a| a.advance).collect::<BTreeSet<_>>()
        .into_iter().collect::<Vec<_>>();
    let locked = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM einvoicing_deliveries
         WHERE schema_id = $1 AND id = ANY($2) AND status = 'accepted'
           AND is_advance AND NOT advance_sandbox AND NOT retried
         ORDER BY id FOR UPDATE",
    )
    .bind(schema)
    .bind(&advances)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    if locked != advances {
        return Ok(Some(used()));
    }
    let spent = Usage::load(connection, schema, &advances, None).await?;
    for claim in allocations {
        let available = spent.remaining(claim.advance, claim.ordinal, claim.limit);
        if !available.is_ok_and(|amount| amount.amount() >= claim.net.amount()) {
            return Ok(Some(used()));
        }
    }
    for claim in allocations {
        sqlx::query(
            "INSERT INTO einvoicing_advance_allocations (advance_id, delivery_id, vat_ordinal, net, currency)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(claim.advance)
        .bind(submission)
        .bind(claim.ordinal)
        .bind(*claim.net.amount())
        .bind(claim.net.currency().iso_alpha_code)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::database)?;
    }
    Ok(None)
}
