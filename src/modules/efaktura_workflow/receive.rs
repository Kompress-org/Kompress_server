use super::*;
use crate::column_types::money::IsoMoney;
use starter::{assign, val};
pub(super) fn build(s: &mut api::Settings) -> Result<()> {
    let Some(h) = &s.warehouse else { return Ok(()) };
    let line = role(INLINES);
    let ask = |key: &str| val(value::Kind::Ask(key.into()));
    let mut card = Step {
        target: need(&h.card_item)?.table.clone(),
        assignments: vec![assign(need(&h.card_item)?.clone(), ask("item"))],
        ..Default::default()
    };
    let mut receipt = Step {
        target: s.receipts.clone(),
        assignments: vec![
            assign(
                need(&h.receipt_card)?.clone(),
                val(value::Kind::EarlierStep(0)),
            ),
            assign(need(&h.receipt_quantity)?.clone(), ask("quantity")),
        ],
        ..Default::default()
    };
    for (field, input) in [
        (&h.card_date, "date"),
        (&h.card_rate, "rate"),
        (&h.card_supplier, "supplier"),
        (&h.card_number, "card"),
    ] {
        if let Some(c) = field {
            card.assignments.push(assign(c.clone(), ask(input)));
        }
    }
    if let Some(c) = &h.receipt_date {
        receipt.assignments.push(assign(c.clone(), ask("date")));
    }
    if let Some(c) = &h.receipt_price {
        receipt.assignments.push(assign(c.clone(), ask("price")));
    }
    if let Some(c) = &h.receipt_number {
        receipt.assignments.push(assign(c.clone(), ask("number")));
    }
    s.mappings.push(api::NamedMapping {
        name: "Stock".into(),
        purpose: api::Purpose::Goods.into(),
        mapping: Some(Mapping {
            source: Some(line),
            steps: vec![card, receipt],
        }),
    });
    Ok(())
}
fn key(x: &Run<'_>, line: &Record) -> Result<Cell> {
    let id = x.value(line, "Seller item ID")?;
    if id.is_empty() {
        x.value(line, "Item")
    } else {
        Ok(id)
    }
}
fn remembered<'a>(x: &'a Run<'_>, supplier: i64, line: &Record) -> Result<Option<&'a Record>> {
    let id = key(x, line)?;
    for item in x.linked(ITEMS, "Supplier", supplier)? {
        if x.value(item, "Supplier item")? == id {
            return Ok(Some(item));
        }
    }
    Ok(None)
}
pub(super) fn eligible(x: &Run<'_>, doc: &Record, source: &Record) -> Result<bool> {
    Ok(source.table == x.id(RECEIVED)?
        && x.value(doc, "Direction")? == text("purchase")
        && booking::ordinary(&x.value(source, "Type code")?.to_string()))
}

pub(super) fn pending(x: &Run<'_>, document: &Record) -> Result<bool> {
    let Some(supplier) = x.value(document, "Seller")?.link_id() else {
        return Ok(false);
    };
    for line in x.linked(INLINES, "Invoice", document.id)? {
        if !x.linked(GOODS, "Line", line.id)?.is_empty() {
            continue;
        }
        if let Some(item) = remembered(x, supplier, line)?
            && x.value(item, "Item")?.is_empty()
        {
            continue;
        }
        return Ok(true);
    }
    Ok(false)
}
pub(super) fn run(x: &mut Run<'_>) -> Result<()> {
    let r = x.r;
    let doc = x.row(DOCS, r.document)?.clone();
    if x.value(&doc, "Year")? != text(&r.profile) {
        return Err(invalid());
    }
    let id = x.value(&doc, "Received")?.link_id().ok_or_else(invalid)?;
    let source = x.row(RECEIVED, id)?.clone();
    if !eligible(x, &doc, &source)? {
        return Err(invalid());
    }
    let supplier = x.value(&source, "Seller")?.link_id().ok_or_else(invalid)?;
    let mut firm = x
        .linked(PAIRS, "eFaktúra firm", supplier)?
        .first()
        .and_then(|row| x.value(row, "Firm").ok()?.link_id());
    let paired = firm.is_some();
    let h = need(&x.s.warehouse)?.clone();
    if !paired && h.card_supplier.is_some() {
        let mut matches = vec![];
        let mut firms = vec![];
        for row in x.data.rows(need(&x.s.firms)?.id)? {
            if !x.linked(PAIRS, "Firm", row.id)?.is_empty() {
                continue;
            }
            if firms::matches(x, row)?.contains(&supplier) {
                matches.push(row.id);
            }
            firms.push(api::Party {
                id: row.id,
                name: row.read(need(&need(&x.s.starter)?.firm_name)?)?.to_string(),
                ..Default::default()
            });
        }
        if r.party > 0 && firms.iter().any(|f| f.id == r.party) {
            firm = Some(r.party);
        } else if let [only] = matches.as_slice() {
            firm = Some(*only);
        }
        if firm.is_none() {
            x.out.parties = firms;
        }
    }
    let mut numbers = Sequence::default();
    let mut used = std::collections::BTreeSet::new();
    if let Some(column) = &h.card_number {
        for row in x.data.rows(need(&column.table)?.id)? {
            let number = row.read(column)?.to_string();
            numbers.see(&number);
            used.insert(number);
        }
    }
    for pick in &r.goods {
        if !pick.service && pick.item > 0 && !pick.card.is_empty()
            && !used.insert(pick.card.clone())
        {
            return Err(problem("server-wf-card-used", &pick.card));
        }
    }
    for item in x.data.rows(need(&x.s.items)?.id)? {
        x.out.items.push(api::Party {
            id: item.id,
            name: item.read(need(&h.item_name)?)?.to_string(),
            ..Default::default()
        });
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut added = std::collections::BTreeMap::new();
    let lines = x
        .linked(INLINES, "Invoice", id)?
        .into_iter()
        .cloned()
        .collect::<Vec<_>>();
    let mut made_card = false;
    for line in lines {
        if !x.linked(GOODS, "Line", line.id)?.is_empty() {
            continue;
        }
        let name = x.value(&line, "Item")?.to_string();
        let qty = x.value(&line, "Quantity")?;
        let known = remembered(x, supplier, &line)?;
        let mut row = api::Goods {
            line: line.id,
            name: name.clone(),
            quantity: qty.to_string(),
            units: "1".into(),
            ..Default::default()
        };
        if let Some(k) = known {
            row.item = x.value(k, "Item")?.link_id().unwrap_or_default();
            row.service = row.item == 0;
            if let Cell::Decimal(n) = x.value(k, "Quantity in one piece")? {
                row.units = n.to_string();
            }
        } else if let Some(item) = x
            .out
            .items
            .iter()
            .find(|i| i.name.eq_ignore_ascii_case(&name))
        {
            row.item = item.id;
        }
        let remember = known.is_none();
        if let Some(pick) = r.goods.iter().find(|g| g.line == line.id) {
            seen.insert(line.id);
            row.item = pick.item;
            row.service = pick.service;
            row.units = pick.units.clone();
            row.card = pick.card.clone();
        } else if r.apply {
            continue;
        }
        if !row.service && row.card.is_empty() {
            loop {
                row.card = numbers.next()?;
                if used.insert(row.card.clone()) {
                    break;
                }
            }
        }
        x.out.goods.push(row.clone());
        if !r.apply || (!row.service && row.item == 0) {
            continue;
        }
        let code = key(x, &line)?;
        let mut receipt = Cell::Empty;
        let mut units = rust_decimal::Decimal::ONE;
        if !row.service {
            units = common::decimal::parse_decimal_exact(&row.units).map_err(|_| invalid())?;
            if !units.is_sign_positive()
                || units.is_zero()
                || !x.out.items.iter().any(|i| i.id == row.item)
            {
                return Err(invalid());
            }
            let Cell::Decimal(q) = qty else {
                return Err(invalid());
            };
            let Cell::Money(price) = x.value(&line, "Unit price")? else {
                return Err(invalid());
            };
            let base = match x.value(&line, "Price base quantity")? {
                Cell::Decimal(q) => q,
                _ => 1.into(),
            };
            let price = IsoMoney::from_decimal(
                price
                    .amount()
                    .checked_div(units.checked_mul(base).ok_or_else(invalid)?)
                    .ok_or_else(invalid)?,
                price.currency(),
            );
            let mut answers = Answers::default();
            for (k, v) in [
                (
                    "quantity",
                    Cell::Decimal(q.checked_mul(units).ok_or_else(invalid)?),
                ),
                ("price", Cell::Money(price)),
                ("date", x.value(&source, "Issue date")?),
                ("number", x.value(&source, "Number")?),
                ("item", link(row.item)),
                ("card", text(&row.card)),
                ("rate", x.value(&line, "VAT rate")?),
                ("supplier", firm.map_or(Cell::Empty, link)),
            ] {
                answers.values.insert(k.into(), v.to_proto());
            }
            let m = need(
                &x.s.mappings
                    .iter()
                    .find(|m| m.purpose() == api::Purpose::Goods)
                    .ok_or_else(invalid)?
                    .mapping,
            )?;
            let plan = x.c.evaluate(&x.data, m, line.id, &answers)?;
            if !plan.questions.is_empty() {
                return Err(invalid());
            }
            let first = x.plan.rows.len() as i64;
            for mut part in plan.rows {
                for v in part.cells.values_mut() {
                    if let Some(i) = v.link_id().filter(|n| *n < 0) {
                        *v = link(i - first);
                    }
                }
                receipt = x.plan.push(part, false);
            }
            made_card = true;
        }
        let choice = if row.service {
            Cell::Empty
        } else {
            link(row.item)
        };
        if remember {
            if let Some(previous) = added.insert(code.to_string(), choice.clone()) {
                if previous != choice {
                    return Err(invalid());
                }
            } else {
                x.add(
                    ITEMS,
                    &[
                        ("Supplier", link(supplier)),
                        ("Supplier item", code),
                        ("Item", choice),
                        ("Quantity in one piece", Cell::Decimal(units)),
                    ],
                )?;
            }
        }
        x.add(GOODS, &[("Line", link(line.id)), ("Goods row", receipt)])?;
    }
    if seen.len() != r.goods.len() {
        return Err(invalid());
    }
    if made_card
        && !paired
        && let Some(id) = firm
    {
        x.add(
            PAIRS,
            &[("Firm", link(id)), ("eFaktúra firm", link(supplier))],
        )?;
    }
    Ok(())
}
