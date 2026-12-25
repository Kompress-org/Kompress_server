use super::*;
use crate::{
    auth::rbac::{self, action},
    tables_data::operations::row_batch::RowBatch,
};
use rust_decimal::Decimal;
use std::collections::BTreeSet;

fn category(country: &str) -> &'static str {
    match country.trim().to_ascii_uppercase().as_str() {
        "" | "SK" => "Z",
        "AT" | "BE" | "BG" | "HR" | "CY" | "CZ" | "DK" | "EE" | "FI" | "FR" | "DE" | "GR"
        | "HU" | "IE" | "IT" | "LV" | "LT" | "LU" | "MT" | "NL" | "PL" | "PT" | "RO" | "SI"
        | "ES" | "SE" => "K",
        _ => "G",
    }
}
pub(super) fn rates(x: &Run<'_>) -> Result<Vec<api::Rate>> {
    x.rows(RULES)?
        .iter()
        .map(|r| {
            Ok(api::Rate {
                id: r.id,
                rate: x.value(r, "Rate")?.to_string(),
                category: x.value(r, "VAT category")?.to_string(),
            })
        })
        .collect()
}
pub(super) fn decimal(v: &str) -> Result<Decimal> {
    common::decimal::parse_decimal_exact(v).map_err(|_| invalid())
}
pub(super) async fn run(
    x: &mut Run<'_>,
    b: &mut RowBatch<'_>,
    who: &str,
    order: &Record,
    buyer: i64,
    label: &str,
) -> Result<api::Draft> {
    let s = need(&x.s.starter)?;
    let parent = need(&s.parent)?;
    let mut rates = BTreeSet::new();
    let table = need(&parent.table)?.id;
    let rate = need(&s.rate)?;
    for row in x.data.0.get_mut(&table).ok_or_else(invalid)? {
        if row.read(parent)?.link_id() != Some(order.id) {
            continue;
        }
        let item = row.read(need(&s.item)?)?.to_string();
        let name = if item.is_empty() { label } else { &item };
        for (c, key) in [
            (&s.price, "server-wf-price"),
            (&s.quantity, "server-wf-quantity"),
        ] {
            if row.read(need(c)?)?.is_empty() {
                return Err(problem(key, name));
            }
        }
        // An empty ERP rate shares the zero-rate question only in this snapshot.
        if row.read(rate)?.is_empty() {
            row.cells.insert(rate.id, Cell::Decimal(Decimal::ZERO));
        }
        rates.insert(decimal(&row.read(rate)?.to_string())?);
    }
    if rates.is_empty() {
        return Err(problem("server-wf-empty", label));
    }
    let mut draft = api::Draft {
        rates: rates.iter().map(|v| v.normalize().to_string()).collect(),
        ..Default::default()
    };
    let firm = x.data.row(need(&x.s.firms)?.id, buyer)?;
    draft.buyer = firm.read(need(&s.firm_name)?)?.to_string();
    let mut extras = Plan::default();
    let mut country =
        x.s.country
            .as_ref()
            .map(|c| firm.read(c))
            .transpose()?
            .unwrap_or(Cell::Empty);
    let pairing = x
        .linked(PAIRS, "Firm", buyer)?
        .first()
        .map(|p| x.value(p, "eFaktúra firm"))
        .transpose()?
        .and_then(|v| v.link_id());
    if let Some(id) = pairing {
        let row = x.row(PARTIES, id)?;
        if country.is_empty() {
            country = x.value(row, "Stat")?;
        }
        if draft.buyer.is_empty() {
            draft.buyer = x.value(row, "Nazov")?.to_string();
        }
    } else {
        let matches = firms::matches(x, firm)?;
        let party = match matches.as_slice() {
            [] => {
                draft.new_party = true;
                extras.push(x.make(PARTIES, &firms::fields(&x.s, firm)?)?, false)
            }
            [id] => link(*id),
            _ if matches.contains(&x.r.party) => link(x.r.party),
            _ => {
                x.out.parties = matches
                    .iter()
                    .map(|id| firms::choice(&x.c, x.row(PARTIES, *id)?))
                    .collect::<Result<_>>()?;
                x.plan.questions.push(Question {
                    input: draft.buyer.clone(),
                    key: "buyer".into(),
                    ..Default::default()
                });
                return Ok(draft);
            }
        };
        extras.push(
            x.make(PAIRS, &[("Firm", link(buyer)), ("eFaktúra firm", party)])?,
            false,
        );
    }
    if x.action == Action::Advance {
        for part in &x.r.parts {
            rates.insert(decimal(&part.rate)?);
        }
    }
    let rules = rates_for(x)?;
    for rate in &rates {
        if *rate > Decimal::ZERO && !rules.iter().any(|(v, _, _)| v == rate) {
            extras.push(
                x.make(
                    RULES,
                    &[
                        ("Rate", Cell::Decimal(*rate)),
                        ("Name", text(format!("{} %", rate.normalize()))),
                        ("VAT category", text("S")),
                    ],
                )?,
                false,
            );
        }
    }
    let mut reads = std::collections::HashSet::new();
    for row in &extras.rows {
        let id = need(&row.table)?.id;
        reads.insert(id);
        rbac::authorize_catalogue_on(b.connection(), who, id, action::INSERT).await?;
    }
    if !reads.is_empty() {
        extras.apply(&x.c, b, x.w, &[]).await?;
        let data = x.c.snapshot(b.connection(), who, &reads, &[]).await?;
        x.data.0.extend(data.0);
    }
    x.out.vat_rules = self::rates(x)?;
    if rates.contains(&Decimal::ZERO) {
        let preferred = category(&country.to_string());
        let chosen = rules
            .iter()
            .find(|(v, id, k)| {
                v.is_zero()
                    && if x.r.zero_rule > 0 {
                        *id == x.r.zero_rule
                    } else {
                        k == preferred
                    }
            })
            .ok_or_else(invalid)?
            .1;
        draft.zero_rule = chosen;
        let table = x.id(RULES)?;
        x.data.0.get_mut(&table).ok_or_else(invalid)?.retain(|r| {
            !rules
                .iter()
                .any(|(v, id, _)| v.is_zero() && *id == r.id && *id != chosen)
        });
    }
    Ok(draft)
}
fn rates_for(x: &Run<'_>) -> Result<Vec<(Decimal, i64, String)>> {
    rates(x)?
        .into_iter()
        .map(|r| Ok((decimal(&r.rate)?, r.id, r.category)))
        .collect()
}
