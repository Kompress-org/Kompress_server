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
fn order_details(x: &Run<'_>, state: &mut State) -> Result<()> {
    let order = x.data.row(need(&x.s.orders)?.id, state.order)?;
    let fields = need(&x.s.starter)?;
    state.order_number = order
        .read(
            fields
                .sales_reference
                .as_ref()
                .unwrap_or(need(&fields.number)?),
        )?
        .to_string();
    state.order_date = order.read(need(&fields.date)?)?.to_string();
    if let Some(buyer) = order.read(need(&fields.buyer)?)?.link_id()
        && let Some(name) = &fields.firm_name
    {
        state.firm = x
            .data
            .row(need(&x.s.firms)?.id, buyer)?
            .read(name)?
            .to_string();
    }
    Ok(())
}
fn number(x: &Run<'_>, doc: &Record) -> Result<Cell> {
    x.value(
        doc,
        if x.value(doc, "Sent")?.is_empty() {
            "Received Number"
        } else {
            "Sent Number"
        },
    )
}
fn issued(x: &Run<'_>, doc: &Record) -> Result<bool> {
    if let Some(id) = x.value(doc, "Sent")?.link_id() {
        return Ok(status(x.value(x.row(SENT, id)?, "Status")?)? == Status::Issued);
    }
    Ok(x.value(doc, "Received")?.link_id().is_some())
}

fn can_offset(x: &Run<'_>, doc: &Record) -> Result<bool> {
    let source = if let Some(id) = x.value(doc, "Sent")?.link_id() {
        x.row(SENT, id)?
    } else {
        x.row(RECEIVED, x.value(doc, "Received")?.link_id().ok_or_else(invalid)?)?
    };
    Ok(issued(x, doc)? && x.value(source, "Type code")? != text("388"))
}

fn counterpart(x: &Run<'_>, doc: &Record, other: &Record) -> Result<bool> {
    let firm = x.value(doc, "Firm")?;
    Ok(doc.id != other.id
        && !firm.is_empty()
        && x.value(other, "Firm")?.same_value(&firm)
        && x.value(other, "Direction")? == x.value(doc, "Direction")?
        && x.value(other, "Currency code")? == x.value(doc, "Currency code")?
        && can_offset(x, other)?)
}

fn payments(x: &Run<'_>, doc: &Record, s: &mut State) -> Result<()> {
    s.payable = amount(x.value(doc, "To pay")?);
    s.paid = amount(x.value(doc, "Paid")?);
    s.unpaid = amount(x.value(doc, "Unpaid")?);
    s.book_payment = !x.s.templates.is_empty();
    for row in x.linked(PAYMENTS, "Document", doc.id)? {
        let year = x.value(row, "Year")?.to_string();
        let booking = x
            .linked(BOOKINGS, "Payment", row.id)?
            .first()
            .map_or(0, |r| r.id);
        s.payments.push(api::Payment {
            id: row.id,
            date: x.value(row, "Date")?.to_string(),
            amount: amount(x.value(row, "Amount")?),
            booking,
            bookable: year == x.r.profile
                && booking == 0
                && x.value(row, "Offset")? != Cell::Boolean(true),
            year,
        });
    }
    let Cell::Money(balance) = x.value(doc, "Unpaid")? else {
        return Ok(());
    };
    if balance.amount().is_zero() {
        return Ok(());
    }
    let today = jiff::Zoned::now()
        .in_tz(&x.w.timezone)
        .map_err(|_| invalid())?
        .date();
    s.late = s
        .due
        .parse::<jiff::civil::Date>()
        .is_ok_and(|due| due < today);
    if !can_offset(x, doc)? {
        return Ok(());
    }
    for other in x.rows(DOCS)? {
        if !counterpart(x, doc, other)? {
            continue;
        }
        let Cell::Money(remaining) = x.value(other, "Unpaid")? else {
            continue;
        };
        if remaining.currency() != balance.currency()
            || remaining.amount().is_zero()
            || remaining.amount().is_sign_negative() == balance.amount().is_sign_negative()
        {
            continue;
        }
        let signed = if balance.amount().abs() <= remaining.amount().abs() {
            balance
        } else {
            IsoMoney::from_decimal(-*remaining.amount(), remaining.currency())
        };
        s.offsets.push(api::Document {
            id: other.id,
            number: number(x, other)?.to_string(),
            year: x.value(other, "Year")?.to_string(),
            counted: Some(money_to_proto(&signed)),
            ..Default::default()
        });
    }
    Ok(())
}
pub(super) fn dashboard(x: &mut Run<'_>) -> Result<()> {
    let mut states = vec![];
    let single = x.action == Action::Order;
    for order in x.data.rows(need(&x.s.orders)?.id)? {
        if single && order.id != x.r.order {
            continue;
        }
        if x.linked(ORDERS, "Order", order.id)?
            .iter()
            .any(|r| matches!(x.value(r, "Final"), Ok(Cell::Integer(1))))
        {
            continue;
        }
        let mut state = State {
            order: order.id,
            phase: Phase::NewOrder.into(),
            next: Next::Make.into(),
            ..Default::default()
        };
        order_details(x, &mut state)?;
        states.push(state);
    }
    let own = x.own()?;
    for (t, key, sent) in [(SENT, "Sent", true), (RECEIVED, "Received", false)] {
        for row in x.rows(t)? {
            let mut s = State::default();
            if sent {
                s.sent = row.id;
                s.status = x.value(row, "Status")?.to_string();
                if let Some(order) = x.linked(ORDERS, "Sent", row.id)?.first() {
                    s.final_invoice = x.value(order, "Final")? == Cell::Integer(1);
                    s.order = x.value(order, "Order")?.link_id().unwrap_or_default();
                }
            } else {
                s.received = row.id;
            }
            if single && (!s.final_invoice || s.order != x.r.order) {
                continue;
            }
            if s.order > 0 {
                order_details(x, &mut s)?;
            }
            let code = x.value(row, "Type code")?.to_string();
            s.label = x.value(row, "Number")?.to_string();
            s.date = x.value(row, "Issue date")?.to_string();
            s.due = x.value(row, "Due date")?.to_string();
            s.tax_date = x.value(row, "Tax point date")?.to_string();
            s.advance = code == "388";
            s.credit = booking::credit(&code);
            s.correction = code == "384";
            s.debit = matches!(code.as_str(), "383" | "80");
            s.total = amount(x.value(row, "Counted amount")?)
                .or(amount(x.value(row, "Tax inclusive total")?));
            let party = if x.value(row, "Seller")?.link_id() == Some(own) {
                "Buyer"
            } else {
                "Seller"
            };
            if s.firm.is_empty() {
                s.firm = if let Some(id) = x.value(row, party)?.link_id() {
                    x.value(x.row(PARTIES, id)?, "Nazov")?.to_string()
                } else {
                    x.value(row, &format!("{party} name"))?.to_string()
                };
            }
            let Some(doc) = x.linked(DOCS, key, row.id)?.first().copied() else {
                stage(&mut s, Phase::Unclaimed, Next::Claim);
                if sent {
                    s.order = suggest(x, row.id)?;
                    if s.order > 0 {
                        order_details(x, &mut s)?;
                    }
                }
                states.push(s);
                continue;
            };
            if x.action == Action::Available {
                continue;
            }
            s.document = doc.id;
            s.year = x.value(doc, "Year")?.to_string();
            s.booking = x.linked(BOOKINGS, key, row.id)?.first().map_or(0, |b| b.id);
            let local = s.year == x.r.profile;
            let issued = if sent {
                status(x.value(row, "Status")?)?
            } else {
                Status::Issued
            };
            s.goods = local && receive::eligible(x, doc, row)? && receive::pending(x, row)?;
            if issued == Status::Issued {
                payments(x, doc, &mut s)?;
            }
            let settled = matches!(x.value(doc,"Unpaid")?,Cell::Money(m) if m.amount().is_zero());
            let empty_correction = booking::empty_correction(x, row, &code)?;
            let untaxed = issued == Status::Issued && booking::untaxed_advance(x, row, &code)?;
            let offset = !s.offsets.is_empty();
            match issued {
                Status::Draft | Status::Locked => stage(&mut s, Phase::Draft, Next::Open),
                Status::Unknown => stage(&mut s, Phase::Uncertain, Next::Open),
                Status::Waiting => stage(&mut s, Phase::Waiting, Next::Unspecified),
                Status::Refused => stage(&mut s, Phase::Refused, Next::Open),
                Status::Issued if empty_correction => stage(&mut s, Phase::Paid, Next::Unspecified),
                Status::Issued if local && s.booking == 0 && !untaxed => {
                    stage(&mut s, Phase::Issued, Next::Post)
                }
                Status::Issued if s.goods => stage(&mut s, Phase::Unreceived, Next::Stock),
                Status::Issued if settled => stage(&mut s, Phase::Paid, Next::Unspecified),
                Status::Issued if s.credit => stage(
                    &mut s,
                    Phase::CreditDue,
                    if offset { Next::SetOff } else { Next::Payment },
                ),
                Status::Issued => stage(&mut s, Phase::Unpaid, Next::Payment),
            }
            states.push(s);
        }
    }
    x.out.states = states;
    if !single {
        x.out.directory = x
            .rows(PARTIES)?
            .iter()
            .map(|r| firms::choice(&x.c, r))
            .collect::<Result<_>>()?;
        x.out.vat_rules = prepare::rates(x)?;
    }
    x.out.currency = x.value(x.row(PARTIES, own)?, "Currency code")?.to_string();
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
    if !issued(x, doc)? {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-invoice-issued-required",
        ));
    }
    let currency = x.value(doc, "Currency code")?.to_string();
    let amount = read_money_proto_in(r.amount.as_ref(), &currency)?;
    let mut payments = vec![(doc.id, amount)];
    if x.action == Action::Offset {
        let other = x.row(DOCS, r.other_document)?;
        if !can_offset(x, doc)? || !counterpart(x, doc, other)? {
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
            order_number: order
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
                Status::Unknown => Phase::Uncertain,
                Status::Issued => Phase::Issued,
                Status::Refused => Phase::Refused,
            }
            .into();
            state.total = amount(c.read(row, "Counted amount")?);
            state.label = c.read(row, "Number")?.to_string();
        }
        out.states.push(state);
    }
    Ok(out)
}
