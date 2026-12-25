use super::*;
use crate::{column_types::money::*, tables_data::operations::row_batch::RowBatch};
use std::collections::BTreeSet;

pub(super) fn mapping(s: &api::Settings) -> Result<&Mapping> {
    need(
        &s.mappings
            .iter()
            .find(|m| m.purpose() == api::Purpose::Invoice)
            .ok_or_else(invalid)?
            .mapping,
    )
}
#[derive(PartialEq, Eq)]
pub(super) enum Status {
    Draft,
    Issued,
    Refused,
    Locked,
    Waiting,
    Unknown,
}
pub(super) fn status(c: Cell) -> Result<Status> {
    Ok(match c.to_string().as_str() {
        "draft" => Status::Draft,
        "accepted" | "delivered" | "undelivered" | "refused by buyer" => Status::Issued,
        "refused" => Status::Refused,
        "locked" => Status::Locked,
        "unknown" => Status::Unknown,
        "sent" => Status::Waiting,
        _ => return Err(invalid()),
    })
}
fn set(c: &Catalog, row: &mut Planned, key: &str, v: Cell) -> Result<()> {
    row.cells
        .insert(c.field(&column(need(&row.table)?, key))?.id, v);
    Ok(())
}
fn auto_pair(x: &mut Run<'_>, buyer: i64) -> Result<Option<Planned>> {
    if !x.linked(PAIRS, "Firm", buyer)?.is_empty() {
        return Ok(None);
    }
    let firm = x.data.row(need(&x.s.firms)?.id, buyer)?;
    let matches = firms::matches(x, firm)?;
    let [party] = matches.as_slice() else {
        x.out.parties = matches;
        if let Some(c) = &need(&x.s.starter)?.firm_name {
            x.out.firms.push(api::Party {
                id: buyer,
                name: firm.read(c)?.to_string(),
                paired: 0,
            });
        }
        return Ok(None);
    };
    let pair = x.make(
        PAIRS,
        &[
            ("Firm", link(buyer)),
            ("eFaktúra firm", link(*party)),
            ("Our firm", Cell::Empty),
        ],
    )?;
    let id = x.id(PAIRS)?;
    x.data.0.entry(id).or_default().push(Record {
        table: id,
        id: -1,
        cells: pair.cells.clone(),
    });
    Ok(Some(pair))
}
fn existing(x: &Run<'_>) -> Result<Vec<Record>> {
    let mut rows = vec![x.row(SENT, x.r.sent)?.clone()];
    for child in [VAT, LINES, ACCOUNTS, REFS] {
        rows.extend(x.linked(child, "Invoice", x.r.sent)?.into_iter().cloned());
    }
    Ok(rows)
}
fn add_part(x: &mut Run<'_>, vat: Planned, base: IsoMoney, deduct: bool) -> Result<()> {
    let vat = x.plan.push(vat, true);
    let n = x
        .plan
        .rows
        .iter()
        .filter(|r| r.table.as_ref().is_some_and(|t| t.name == LINES))
        .count()
        + 1;
    x.add(
        LINES,
        &[
            ("Invoice", link(-1)),
            ("Line ID", text(n)),
            ("Item", text(crate::i18n::text("server-workflow-advance"))),
            ("Unit", text(starter::unit(x.s.unit()))),
            (
                "Quantity",
                Cell::Decimal(if deduct { (-1).into() } else { 1.into() }),
            ),
            ("Unit price", Cell::Money(base)),
            ("VAT row", vat),
        ],
    )?;
    Ok(())
}
fn vat_row(x: &Run<'_>, source: &Record, rule: bool) -> Result<Planned> {
    let mut fields = vec![("Invoice", link(-1))];
    for k in [
        "VAT category",
        "VAT rate",
        "Exemption reason code",
        "Exemption reason",
    ] {
        fields.push((
            k,
            x.value(source, if rule && k == "VAT rate" { "Rate" } else { k })?,
        ));
    }
    x.make(VAT, &fields)
}
pub(super) fn document(
    c: &Catalog,
    row: &Record,
    sent: bool,
    own: i64,
    origin: &str,
) -> Result<Planned> {
    let sale = c.read(row, "Seller")?.link_id() == Some(own);
    let firm = c.read(row, if sale { "Buyer" } else { "Seller" })?;
    c.planned(
        &role(DOCS),
        &[
            (if sent { "Sent" } else { "Received" }, link(row.id)),
            ("Year", text(&c.profile)),
            ("Origin", text(origin)),
            ("Direction", text(if sale { "sale" } else { "purchase" })),
            ("Firm", firm),
            ("Currency code", c.read(row, "Currency code")?),
        ],
    )
}
pub(super) async fn run(x: &mut Run<'_>, b: &mut RowBatch<'_>, who: &str) -> Result<()> {
    let r = x.r;
    let creating = matches!(x.action, Action::Create | Action::Advance);
    let mut current = vec![];
    let mut docs = vec![];
    if !creating {
        let order = x
            .linked(ORDERS, "Sent", r.sent)?
            .first()
            .copied()
            .ok_or_else(invalid)?;
        if x.value(order, "Order")?.link_id() != Some(r.order) {
            return Err(invalid());
        }
        let doc = x
            .linked(DOCS, "Sent", r.sent)?
            .first()
            .copied()
            .ok_or_else(invalid)?;
        docs.push(doc.clone());
        current = existing(x)?;
        if x.action != Action::Differences
            && status(x.value(&current[0], "Status")?)? != Status::Draft
        {
            return Err(problem("server-wf-draft", x.value(&current[0], "Number")?));
        }
        if matches!(x.action, Action::Refill | Action::Differences)
            && x.value(order, "Final")? != Cell::Integer(1)
        {
            return Err(invalid());
        }
        if x.action == Action::Discard {
            current.push(order.clone());
            current.push(doc.clone());
            let refs = current.iter().collect::<Vec<_>>();
            return x.finish(b, &refs).await;
        }
    }
    if x.action == Action::Create
        && x.linked(ORDERS, "Order", r.order)?
            .iter()
            .any(|o| matches!(x.value(o, "Final"), Ok(Cell::Integer(1))))
    {
        return Err(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-workflow-final",
        ));
    }
    let order = x.data.row(need(&x.s.orders)?.id, r.order)?;
    let fields = need(&x.s.starter)?;
    let buyer = order
        .read(need(&fields.buyer)?)?
        .link_id()
        .ok_or_else(invalid)?;
    let origin = fields
        .sales_reference
        .as_ref()
        .map(|c| order.read(c))
        .transpose()?
        .map(|v| v.to_string())
        .unwrap_or_default();
    let origin = if origin.is_empty() {
        format!("{}/{}", r.profile, r.order)
    } else {
        origin
    };
    let auto = if creating { auto_pair(x, buyer)? } else { None };
    if !creating && x.action == Action::Refill && x.value(&current[0], "Type code")? != text("380")
    {
        return Err(invalid());
    }
    let mut m = mapping(&x.s)?.clone();
    let advance = x.action == Action::Advance;
    if advance {
        m.steps.retain(|s| s.each.is_none());
    }
    x.plan =
        x.c.evaluate(&x.data, &m, r.order, &r.answers.clone().unwrap_or_default())?;
    if !x.plan.questions.is_empty() {
        return Ok(());
    }
    let own = x.own()?;
    let seller = x.row(PARTIES, own)?;
    let iban = x.value(seller, "Ucet")?;
    let mut currency = x.value(seller, "Currency code")?.to_string();
    if currency.is_empty() {
        currency = "EUR".into()
    }
    let party = x.value(
        x.linked(PAIRS, "Firm", buyer)?
            .first()
            .copied()
            .ok_or_else(invalid)?,
        "eFaktúra firm",
    )?;
    for row in &mut x.plan.rows {
        match need(&row.table)?.name.as_str() {
            SENT => {
                set(&x.c, row, "Currency code", text(&currency))?;
                if advance {
                    set(&x.c, row, "Type code", text("388"))?;
                    set(&x.c, row, "Number", text(&r.number))?;
                }
            }
            ACCOUNTS => {
                set(&x.c, row, "IBAN", iban.clone())?;
                if advance {
                    set(&x.c, row, "Payment ID", text(&r.number))?;
                }
            }
            _ => {}
        }
    }
    if advance {
        if r.parts.is_empty() {
            return Err(invalid());
        }
        for p in &r.parts {
            let vat = vat_row(x, x.row(RULES, p.rule)?, true)?;
            add_part(
                x,
                vat,
                read_money_proto_in(p.base.as_ref(), &currency)?,
                false,
            )?;
        }
    } else {
        let mut requested = r.deduct.iter().copied().collect::<BTreeSet<_>>();
        if !creating {
            for reference in x.linked(REFS, "Invoice", r.sent)? {
                if x.value(reference, "Purpose")? == text("advance")
                    && let Some(id) = x.value(reference, "Original invoice")?.link_id()
                {
                    requested.insert(id);
                }
            }
        }
        let mut deduct = vec![];
        for d in x.rows(DOCS)? {
            if x.value(d, "Origin")? != text(&origin) {
                continue;
            }
            let Some(id) = x.value(d, "Sent")?.link_id() else {
                continue;
            };
            let a = x.row(SENT, id)?;
            if x.value(a, "Type code")? != text("388")
                || !x.value(a, "Buyer")?.same_value(&party)
                || x.value(a, "Seller")?.link_id() != Some(own)
                || status(x.value(a, "Status")?)? != Status::Issued
            {
                continue;
            }
            if x.linked(REFS, "Original invoice", id)?.iter().any(|row| {
                matches!(x.value(row,"Purpose"),Ok(v) if v==text("advance"))
                    && x.value(row, "Invoice").ok().and_then(|v| v.link_id()) != Some(r.sent)
            }) {
                continue;
            }
            let counted = match x.value(a, "Counted amount")? {
                Cell::Money(v) => Some(money_to_proto(&v)),
                _ => None,
            };
            let year = x.value(d, "Year")?.to_string();
            let same = year == r.profile
                && x.linked(ORDERS, "Sent", id)?
                    .iter()
                    .any(|o| x.value(o, "Order").ok().and_then(|v| v.link_id()) == Some(r.order));
            if creating && !r.selected && same {
                requested.insert(id);
            }
            deduct.push(api::Document {
                selected: requested.contains(&id),
                year,
                id,
                number: x.value(a, "Number")?.to_string(),
                counted,
                ..Default::default()
            });
        }
        for d in &deduct {
            if requested.remove(&d.id) {
                let mut parts = vec![];
                for v in x.linked(VAT, "Invoice", d.id)? {
                    let Cell::Money(base) = x.value(v, "Taxable amount")? else {
                        return Err(invalid());
                    };
                    parts.push((vat_row(x, v, false)?, base));
                }
                for (vat, amount) in parts {
                    add_part(x, vat, amount, true)?;
                }
                x.add(
                    REFS,
                    &[
                        ("Invoice", link(-1)),
                        ("Original invoice", link(d.id)),
                        ("Purpose", text("advance")),
                    ],
                )?;
            }
        }
        if !requested.is_empty() {
            return Err(invalid());
        }
        x.out.documents = deduct;
    }
    if let Some(pair) = auto {
        x.plan.rows.push(pair)
    }
    if creating {
        let mut values = vec![("Order", link(r.order)), ("Sent", link(-1))];
        if !advance {
            values.push(("Final", Cell::Integer(1)));
        }
        x.add(ORDERS, &values)?;
    }
    let refs = current.iter().collect::<Vec<_>>();
    x.out.preview = Some(x.plan.preview(&x.c, &refs)?);
    if !r.apply || x.action == Action::Differences {
        return Ok(());
    }
    x.out.ids = x.plan.apply(&x.c, b, x.w, &refs).await?;
    crate::tables_data::operations::live_results::settle(b.transaction(), Some(x.w.actor)).await?;
    let data =
        x.c.snapshot(b.connection(), who, &[x.id(SENT)?].into(), &[])
            .await?;
    let row = data.row(x.id(SENT)?, x.out.ids[0])?;
    let mut plan = Plan::default();
    plan.rows.push(document(&x.c, row, true, own, &origin)?);
    plan.apply(&x.c, b, x.w, &docs.iter().collect::<Vec<_>>())
        .await?;
    Ok(())
}
