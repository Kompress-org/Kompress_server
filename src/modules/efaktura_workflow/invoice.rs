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
fn normalize_vat(c: &Catalog, row: &mut Planned, category: i64, currency: &str) -> Result<()> {
    if row.cells.get(&category) == Some(&text("O")) {
        set(c, row, "VAT rate", Cell::Empty)?;
        // An absent rate suppresses the formula. Its tax is still a known zero.
        set(c, row, "Tax amount", Cell::Money(zero(currency)?))?;
    }
    Ok(())
}

fn add_part(x: &mut Run<'_>, mut vat: Planned, base: IsoMoney, deduct: bool) -> Result<()> {
    let category = x.c.field(&column(&role(VAT), "VAT category"))?.id;
    normalize_vat(&x.c, &mut vat, category, &x.out.currency)?;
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
pub(super) async fn run(
    x: &mut Run<'_>,
    b: &mut RowBatch<'_>,
    who: &str,
    children: &[draft::Child],
) -> Result<()> {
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
        current = if x.action == Action::Discard {
            draft::family(x, children)?
        } else {
            draft::mapped(x)?
        };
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
            if !creating {
        draft::preserve(x, &current)?;
    }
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
    let order = x.data.row(need(&x.s.orders)?.id, r.order)?.clone();
    let fields = need(&x.s.starter)?;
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
    let buyer = order
        .read(need(&fields.buyer)?)?
        .link_id()
        .ok_or_else(|| problem("server-wf-buyer", &origin))?;
    let number_column = need(&fields.number)?.clone();
    let stored = order.read(&number_column)?;
    let fill = stored.is_empty() && x.action == Action::Create;
    if fill {
        crate::auth::rbac::authorize_catalogue_on(
            b.connection(),
            who,
            order.table,
            crate::auth::rbac::action::UPDATE,
        )
        .await?;
    }
    let mut draft = prepare::run(x, b, who, &order, buyer, &origin).await?;
    if !x.plan.questions.is_empty() {
        x.out.draft = Some(draft);
        return Ok(());
    }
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
    let iban = r.iban.clone().or_else(|| starter::iban(&x.s))
        .map(text)
        .unwrap_or(x.value(seller, "Ucet")?);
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
    x.out.currency = currency.clone();
    let mut sequence = Sequence::default();
    let mut used = BTreeSet::new();
    for row in x.rows(SENT)? {
        if x.value(row, "Seller")?.link_id() == Some(own) {
            let number = x.value(row, "Number")?.to_string();
            sequence.see(&number);
            if creating || row.id != r.sent {
                used.insert(number);
            }
        }
    }
    let number = if !r.number.is_empty() {
        r.number.clone()
    } else if !creating {
        x.value(&current[0], "Number")?.to_string()
    } else if advance || stored.is_empty() {
        sequence.next()?
    } else {
        stored.to_string()
    };
    if used.contains(&number) && x.action != Action::Differences {
        return Err(problem("server-wf-number", number));
    }
    let date = if r.date.is_empty() {
        order.read(need(&need(&x.s.starter)?.date)?)?.to_string()
    } else {
        r.date.clone()
    };
    let date = if date.is_empty() {
        jiff::Zoned::now().date()
    } else {
        date.parse::<jiff::civil::Date>().map_err(|_| invalid())?
    };
    let delivery = if r.delivery.is_empty() {
        date
    } else {
        r.delivery.parse().map_err(|_| invalid())?
    };
    use jiff::ToSpan;
    let due = if r.due.is_empty() {
        date.checked_add(i64::from(x.s.due_days).days())
            .map_err(|_| invalid())?
    } else {
        r.due.parse().map_err(|_| invalid())?
    };
    let tax_date = match r.tax_date.as_deref() {
        Some(date) => date.parse().map_err(|_| invalid())?,
        None => delivery,
    };
    draft.number = number.clone();
    draft.date = date.to_string();
    draft.delivery = delivery.to_string();
    draft.due = due.to_string();
    let category = x.c.field(&column(&role(VAT), "VAT category"))?.id;
    for row in &mut x.plan.rows {
        normalize_vat(&x.c, row, category, &currency)?;
        match need(&row.table)?.name.as_str() {
            SENT => {
                set(&x.c, row, "Currency code", text(&currency))?;
                set(&x.c, row, "Number", text(&number))?;
                for (field, v) in [
                    ("Issue date", date),
                    ("Delivery date", delivery),
                    ("Tax point date", tax_date),
                    ("Due date", due),
                ] {
                    set(&x.c, row, field, Cell::Temporal(v.to_string()))?;
                }
                if advance {
                    set(&x.c, row, "Type code", text("388"))?;
                }
            }
            ACCOUNTS => {
                set(&x.c, row, "IBAN", iban.clone())?;
                set(&x.c, row, "Payment ID", text(&number))?;
            }
            _ => {}
        }
    }
    if advance {
        if r.parts.is_empty() {
            if r.apply {
                return Err(invalid());
            }
            x.out.draft = Some(draft);
            x.plan.rows.clear();
            return Ok(());
        }
        use rust_decimal::Decimal;
        for p in &r.parts {
            let rate = prepare::decimal(&p.rate)?;
            let rule = x
                .rows(RULES)?
                .iter()
                .find(|row| matches!(x.value(row,"Rate"),Ok(Cell::Decimal(v)) if v==rate))
                .ok_or_else(invalid)?;
            let vat = vat_row(x, rule, true)?;
            let gross = read_money_proto_in(p.gross.as_ref(), &currency)?;
            let factor = rate
                .checked_div(Decimal::from(100))
                .and_then(|v| v.checked_add(Decimal::ONE))
                .ok_or_else(invalid)?;
            let base = IsoMoney::from_decimal(
                gross.amount().checked_div(factor).ok_or_else(invalid)?,
                gross.currency(),
            );
            add_part(
                x,
                vat,
                round_money(
                    base,
                    common::proto::kompress::table_definition::MoneyRounding::HalfUp,
                ),
                false,
            )?;
        }
    } else {
        let mut requested = r.deduct.iter().copied().collect::<BTreeSet<_>>();
        let mut retained = BTreeSet::new();
        if !creating {
            for reference in x.linked(REFS, "Invoice", r.sent)? {
                if x.value(reference, "Purpose")? == text("advance")
                    && let Some(id) = x.value(reference, "Original invoice")?.link_id()
                {
                    retained.insert(id);
                    requested.insert(id);
                }
            }
        }
        let mut deduct = vec![];
        for d in x.rows(DOCS)? {
            let Some(id) = x.value(d, "Sent")?.link_id() else {
                continue;
            };
            let a = x.row(SENT, id)?;
            if !retained.contains(&id)
                && (x.value(d, "Origin")? != text(&origin)
                    || !x.value(a, "Buyer")?.same_value(&party))
            {
                continue;
            }
            if x.value(a, "Type code")? != text("388")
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
    if creating {
        let mut values = vec![("Order", link(r.order)), ("Sent", link(-1))];
        if !advance {
            values.push(("Final", Cell::Integer(1)));
        }
        x.add(ORDERS, &values)?;
    }
    let refs = current.iter().collect::<Vec<_>>();
    let mut preview = x.plan.preview(&x.c, &refs)?;
    preview.rows.retain(|row| {
        !row.changes.is_empty() && row.table.as_ref().is_some_and(|t| t.name != ORDERS)
    });
    x.out.preview = Some(preview);
    if x.action == Action::Differences || (!creating && !r.apply) {
        return Ok(());
    }
    if !creating {
        use common::proto::kompress::{common::CellWrite, tables_data::PutTableDataRequest};
        let vat = x.id(VAT)?;
        let rows = current.iter().filter(|r| r.table == vat);
        for (old, new) in rows.zip(
            x.plan
                .rows
                .iter()
                .filter(|r| r.cells.contains_key(&category)),
        ) {
            if old.cells.get(&category) == Some(&text("O"))
                && new.cells.get(&category) != Some(&text("O"))
            {
                let expected_revision = revision(b, old).await?;
                b.update(
                    PutTableDataRequest {
                        profile_name: "global".into(),
                        table_name: VAT.into(),
                        id: old.id,
                        expected_revision,
                        data: [("Tax amount".into(), CellWrite::automatic())].into(),
                    },
                    x.w.actor,
                    &x.w.timezone,
                    x.w.country.as_deref(),
                    false,
                    &[],
                )
                .await?;
            }
        }
    }
    let ids = x.plan.apply(&x.c, b, x.w, &refs).await?;
    crate::tables_data::operations::live_results::settle(b.transaction(), Some(x.w.actor)).await?;
    let data =
        x.c.snapshot(
            b.connection(),
            who,
            &[x.id(SENT)?, x.id(LINES)?, x.id(VAT)?].into(),
            &[],
        )
        .await?;
    let row = data.row(x.id(SENT)?, ids[0])?;
    let mut plan = Plan::default();
    plan.rows.push(document(&x.c, row, true, own, &origin)?);
    plan.apply(&x.c, b, x.w, &docs.iter().collect::<Vec<_>>())
        .await?;
    if fill {
        let mut edit = Plan::default();
        edit.rows
            .push(x.c.planned(need(&x.s.orders)?, &[(&number_column.name, text(&number))])?);
        edit.apply(&x.c, b, x.w, &[&order]).await?;
    }
    draft.payable = documents::amount(x.value(row, "Payable amount")?);
    for line in data.rows(x.id(LINES)?)? {
        if x.value(line, "Invoice")?.link_id() != Some(row.id) {
            continue;
        }
        draft.lines.push(api::Line {
            name: x.value(line, "Item")?.to_string(),
            quantity: x.value(line, "Quantity")?.to_string(),
            price: documents::amount(x.value(line, "Unit price")?),
            rate: x.value(line, "VAT rate")?.to_string(),
            total: documents::amount(x.value(line, "Line amount")?),
        });
    }
    for line in data.rows(x.id(VAT)?)? {
        if x.value(line, "Invoice")?.link_id() != Some(row.id) {
            continue;
        }
        draft.taxes.push(api::Tax {
            rate: x.value(line, "VAT rate")?.to_string(),
            base: documents::amount(x.value(line, "Taxable amount")?),
            tax: documents::amount(x.value(line, "Tax amount")?),
        });
    }
    x.out.draft = Some(draft);
    if r.apply {
        x.out.ids = ids;
    }
    Ok(())
}
