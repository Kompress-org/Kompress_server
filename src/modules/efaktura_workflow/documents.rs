use super::*;
use crate::{column_types::money::*, tables_data::operations::row_batch::RowBatch};
use api::{Next, Phase, State};
use invoice::{Status, status};
fn stage(state: &mut State, p: Phase, next: Next) {
    state.phase = p.into();
    state.next = next.into();
}
pub(super) fn amount(cell: Cell) -> Option<common::proto::kompress::common::Money> {
    if let Cell::Money(m) = cell {
        Some(money_to_proto(&m))
    } else {
        None
    }
}
fn suggest(x: &Run<'_>, sent: i64) -> Result<i64> {
    for reference in x.linked(REFS, "Invoice", sent)? {
        if x.value(reference, "Purpose")? != text("change") {
            continue;
        }
        if let Some(id) = x.value(reference, "Original invoice")?.link_id()
            && let Some(order) = x.linked(ORDERS, "Sent", id)?.first()
        {
            return Ok(x.value(order, "Order")?.link_id().unwrap_or_default());
        }
    }
    Ok(0)
}
pub(super) fn dashboard(x: &mut Run<'_>) -> Result<()> {
    let mut states = Vec::new();
    let mut parties = vec![];
    let starter = need(&x.s.starter)?;
    for order in x.data.rows(need(&x.s.orders)?.id)? {
        let label = order
            .read(
                starter
                    .sales_reference
                    .as_ref()
                    .unwrap_or(need(&starter.number)?),
            )?
            .to_string();
        if !x
            .linked(ORDERS, "Order", order.id)?
            .iter()
            .any(|r| matches!(x.value(r, "Final"), Ok(Cell::Integer(1))))
        {
            states.push(State {
                order: order.id,
                label,
                phase: Phase::NewOrder.into(),
                next: Next::Make.into(),
                ..Default::default()
            });
        }
    }
    for (t, key, sent) in [(SENT, "Sent", true), (RECEIVED, "Received", false)] {
        for row in x.rows(t)? {
            let mut state = State {
                label: x.value(row, "Number")?.to_string(),
                ..Default::default()
            };
            if sent {
                state.sent = row.id;
                state.status = x.value(row, "Status")?.to_string();
                state.advance = x.value(row, "Type code")? == text("388");
                if let Some(order) = x.linked(ORDERS, "Sent", row.id)?.first() {
                    state.final_invoice = matches!(x.value(order, "Final")?, Cell::Integer(1));
                    state.order = x.value(order, "Order")?.link_id().unwrap_or_default();
                }
            } else {
                state.received = row.id;
            }
            let Some(doc) = x.linked(DOCS, key, row.id)?.first().copied() else {
                stage(&mut state, Phase::Unclaimed, Next::Claim);
                if sent {
                    state.order = suggest(x, row.id)?
                }
                states.push(state);
                continue;
            };
            state.document = doc.id;
            state.year = x.value(doc, "Year")?.to_string();
            let local = x.value(doc, "Year")? == text(&x.r.profile);
            state.unpaid = amount(x.value(doc, "Unpaid")?);
            for payment in x.linked(PAYMENTS, "Document", doc.id)? {
                let booked = x
                    .linked(BOOKINGS, "Payment", payment.id)?
                    .first()
                    .map_or(0, |r| r.id);
                let value = amount(x.value(payment, "Amount")?).ok_or_else(invalid)?;
                parties.push(api::Party {
                    id: payment.id,
                    name: format!(
                        "{}  {}  {}",
                        x.value(payment, "Date")?,
                        value.amount,
                        value.currency
                    ),
                    paired: booked,
                });
            }
            state.payments = std::mem::take(&mut parties);
            if !local {
                state.order = 0;
                stage(&mut state, Phase::Unpaid, Next::Payment);
                if matches!(x.value(doc,"Unpaid")?,Cell::Money(m) if m.amount().is_zero()) {
                    stage(&mut state, Phase::Paid, Next::Unspecified)
                }
                states.push(state);
                continue;
            }
            if !sent {
                for line in x.linked(INLINES, "Invoice", row.id)? {
                    if x.linked(GOODS, "Line", line.id)?.is_empty() {
                        state.lines.push(api::Party {
                            id: line.id,
                            name: x.value(line, "Item")?.to_string(),
                            paired: 0,
                        });
                    }
                }
            }
            state.booking = x.linked(BOOKINGS, key, row.id)?.first().map_or(0, |r| r.id);
            match if sent {
                status(x.value(row, "Status")?)?
            } else {
                Status::Issued
            } {
                Status::Draft | Status::Locked => stage(&mut state, Phase::Draft, Next::Open),
                Status::Waiting => stage(&mut state, Phase::Waiting, Next::Unspecified),
                Status::Refused => stage(&mut state, Phase::Refused, Next::Open),
                Status::Issued if state.booking == 0 => {
                    stage(&mut state, Phase::Issued, Next::Post)
                }
                Status::Issued if !state.lines.is_empty() => {
                    stage(&mut state, Phase::Unreceived, Next::Stock)
                }
                Status::Issued if matches!(x.value(doc,"Unpaid")?,Cell::Money(m) if m.amount().is_zero()) => {
                    stage(&mut state, Phase::Paid, Next::Unspecified)
                }
                Status::Issued => stage(&mut state, Phase::Unpaid, Next::Payment),
            }
            states.push(state);
        }
    }
    let mut firms = vec![];
    for f in x.data.rows(need(&x.s.firms)?.id)? {
        let paired = x
            .linked(PAIRS, "Firm", f.id)?
            .first()
            .map(|r| x.value(r, "eFaktúra firm"))
            .transpose()?
            .and_then(|v| v.link_id())
            .unwrap_or_default();
        let name = starter
            .firm_name
            .as_ref()
            .map(|col| f.read(col))
            .transpose()?
            .map_or_else(|| f.id.to_string(), |v| v.to_string());
        firms.push(api::Party {
            id: f.id,
            name,
            paired,
        });
    }
    let options = |table, key| {
        x.rows(table)?
            .iter()
            .map(|r| {
                Ok(api::Party {
                    id: r.id,
                    name: x.value(r, key)?.to_string(),
                    paired: 0,
                })
            })
            .collect::<Result<Vec<_>>>()
    };
    let rules = options(RULES, "Name")?;
    let directory = options(PARTIES, "Nazov")?;
    x.out.currency = x
        .own()
        .and_then(|id| x.value(x.row(PARTIES, id)?, "Currency code"))
        .map(|v| v.to_string())
        .unwrap_or_default();
    x.out.directory = directory;
    x.out.vat_rules = rules;
    x.out.states = states;
    x.out.firms = firms;
    Ok(())
}
pub(super) fn take(x: &mut Run<'_>) -> Result<()> {
    let r = x.r;
    let (source, id, key) = match (r.sent, r.received) {
        (id, 0) if id > 0 => (SENT, id, "Sent"),
        (0, id) if id > 0 => (RECEIVED, id, "Received"),
        _ => return Err(invalid()),
    };
    if !x.linked(DOCS, key, id)?.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-workflow-taken",
        ));
    }
    let row = x.row(source, id)?.clone();
    for k in ["Seller", "Buyer"] {
        if r.received > 0 && x.value(&row, k)?.link_id().is_none() {
            let address = x.value(&row, &format!("{k} electronic address"))?;
            let scheme = x.value(&row, &format!("{k} electronic address scheme"))?;
            let mut candidates = vec![];
            for party in x.rows(PARTIES)? {
                if !address.is_empty()
                    && !scheme.is_empty()
                    && x.value(party, "Electronic address")? == address
                    && x.value(party, "Electronic address scheme")? == scheme
                {
                    candidates.push(party.id);
                }
            }
            x.plan.questions.push(Question {
                key: k.into(),
                input: x.value(&row, &format!("{k} name"))?.to_string(),
                candidates,
                table: Some(role(PARTIES)),
                ..Default::default()
            });
        }
    }
    if !x.plan.questions.is_empty() {
        return Ok(());
    }
    let doc = invoice::document(&x.c, &row, r.sent > 0, x.own()?, "")?;
    x.plan.rows.push(doc);
    if r.sent > 0 && r.order > 0 {
        x.data.row(need(&x.s.orders)?.id, r.order)?;
        x.add(ORDERS, &[("Order", link(r.order)), ("Sent", link(r.sent))])?;
    }
    Ok(())
}
pub(super) async fn add_party(x: &mut Run<'_>, b: &mut RowBatch<'_>) -> Result<()> {
    let row = x.row(RECEIVED, x.r.received)?.clone();
    let side = if x.r.buyer { "Buyer" } else { "Seller" };
    if x.value(&row, side)?.link_id().is_some() {
        return Err(invalid());
    }
    let mut fields = vec![];
    for (out, k) in [
        ("Nazov", "name"),
        ("ICO", "registration id"),
        ("Ulica", "street"),
        ("PSC", "postal code"),
        ("Mesto", "city"),
        ("Stat", "country"),
        ("Electronic address", "electronic address"),
        ("Electronic address scheme", "electronic address scheme"),
    ] {
        fields.push((out, x.value(&row, &format!("{side} {k}"))?));
    }
    if x.r.buyer {
        fields.push(("IC DPH", x.value(&row, "Buyer vat id")?))
    } else {
        for vat in x.linked("received_seller_tax_ids", "Invoice", row.id)? {
            if x.value(vat, "Tax scheme")? == text("VAT") {
                fields.push(("IC DPH", x.value(vat, "Tax ID")?));
                break;
            }
        }
    }
    let party = if x.r.party > 0 {
        link(x.r.party)
    } else {
        x.add(PARTIES, &fields)?
    };
    x.add(RECEIVED, &[(side, party)])?;
    x.finish(b, &[&row]).await
}
pub(super) fn pay(x: &mut Run<'_>) -> Result<()> {
    let r = x.r;
    let date = r.date.parse::<jiff::civil::Date>().map_err(|_| invalid())?;
    let doc = x.row(DOCS, r.document)?;
    let currency = x.value(doc, "Currency code")?.to_string();
    let amount = read_money_proto_in(r.amount.as_ref(), &currency)?;
    let mut payments = vec![(doc.id, amount)];
    if x.action == Action::Offset {
        let other = x.row(DOCS, r.other_document)?;
        if doc.id == other.id
            || currency != x.value(other, "Currency code")?.to_string()
            || !x.value(other, "Firm")?.same_value(&x.value(doc, "Firm")?)
        {
            return Err(invalid());
        }
        payments.push((other.id, subtract(zero(&currency)?, amount)?));
    }
    for (id, m) in payments {
        let target = x.row(DOCS, id)?;
        let Cell::Money(balance) = x.value(target, "Unpaid")? else {
            return Err(invalid());
        };
        let number = if x.value(target, "Sent")?.is_empty() {
            x.value(target, "Received Number")?
        } else {
            x.value(target, "Sent Number")?
        };
        if m.amount().is_zero()
            || m.amount().is_sign_negative() != balance.amount().is_sign_negative()
        {
            return Err(problem("server-wf-sign", number));
        }
        if m.amount().abs() > balance.amount().abs() {
            return Err(problem("server-wf-balance", number));
        }
        x.add(
            PAYMENTS,
            &[
                ("Document", link(id)),
                ("Amount", Cell::Money(m)),
                ("Date", Cell::Temporal(date.to_string())),
                ("Year", text(&r.profile)),
                ("Note", text(&r.note)),
                ("Offset", Cell::Boolean(x.action == Action::Offset)),
            ],
        )?;
    }
    Ok(())
}

pub(super) fn year_view(
    c: &Catalog,
    s: &api::Settings,
    data: &Data,
    links: i64,
) -> Result<api::Result> {
    let mut out = api::Result::default();
    let starter = need(&s.starter)?;
    for order in data.rows(need(&s.orders)?.id)? {
        let mut state = State {
            order: order.id,
            label: order
                .read(
                    starter
                        .sales_reference
                        .as_ref()
                        .unwrap_or(need(&starter.number)?),
                )?
                .to_string(),
            phase: Phase::NewOrder.into(),
            ..Default::default()
        };
        for row in data.rows(links)? {
            if c.read(row, "Order")?.link_id() != Some(order.id)
                || c.read(row, "Final")? != Cell::Integer(1)
            {
                continue;
            }
            let value = c.read(row, "Status")?;
            state.status = value.to_string();
            state.phase = match status(value)? {
                Status::Draft | Status::Locked => Phase::Draft,
                Status::Waiting => Phase::Waiting,
                Status::Issued => Phase::Issued,
                Status::Refused => Phase::Refused,
            }
            .into();
            let counted = amount(c.read(row, "Counted amount")?)
                .map_or_else(String::new, |v| format!("{} {}", v.amount, v.currency));
            state.label = format!("{} · {} · {}", state.label, c.read(row, "Number")?, counted);
        }
        out.states.push(state);
    }
    Ok(out)
}
