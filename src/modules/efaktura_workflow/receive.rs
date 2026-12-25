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
    for (step, field, input) in [
        (&mut card, &h.card_date, "date"),
        (&mut receipt, &h.receipt_date, "date"),
    ] {
        if let Some(c) = field {
            step.assignments.push(assign(c.clone(), ask(input)));
        }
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
pub(super) fn run(x: &mut Run<'_>) -> Result<()> {
    let r = x.r;
    let line = x.row(INLINES, r.line)?;
    let id = x.value(line, "Invoice")?.link_id().ok_or_else(invalid)?;
    let doc = x
        .linked(DOCS, "Received", id)?
        .first()
        .copied()
        .ok_or_else(invalid)?;
    if x.value(doc, "Year")? != text(&r.profile) || !x.linked(GOODS, "Line", r.line)?.is_empty() {
        return Err(invalid());
    }
    let source = x.row(RECEIVED, id)?;
    let supplier = x.value(source, "Seller")?.link_id().ok_or_else(invalid)?;
    let mut key = x.value(line, "Seller item ID")?;
    if key.is_empty() {
        key = x.value(line, "Item")?
    }
    let mut item = r.item;
    let mut units = if r.units.is_empty() {
        rust_decimal::Decimal::ONE
    } else {
        common::decimal::parse_decimal_exact(&r.units).map_err(|_| invalid())?
    };
    let mut known = false;
    for row in x.linked(ITEMS, "Supplier", supplier)? {
        if x.value(row, "Supplier item")? == key {
            item = x.value(row, "Item")?.link_id().ok_or_else(invalid)?;
            if let Cell::Decimal(n) = x.value(row, "Quantity in one piece")? {
                units = n
            }
            known = true;
            break;
        }
    }
    let h = need(&x.s.warehouse)?;
    let items = x.data.rows(need(&x.s.items)?.id)?;
    let mut choices = vec![];
    for row in items {
        let label = row.read(need(&h.item_name)?)?.to_string();
        choices.push(api::Party {
            id: row.id,
            name: label,
            paired: 0,
        });
    }
    let name = x.value(line, "Item")?.to_string();
    if item == 0 && !r.apply {
        item = choices
            .iter()
            .find(|p| p.name.eq_ignore_ascii_case(&name))
            .map_or(0, |p| p.id);
    }
    if item == 0 {
        x.out.firms = choices;
        x.out.units = units.to_string();
        x.plan.questions.push(Question {
            input: name,
            key: "item".into(),
            ..Default::default()
        });
        return Ok(());
    }
    if units <= rust_decimal::Decimal::ZERO || !items.iter().any(|v| v.id == item) {
        return Err(invalid());
    }
    let Cell::Decimal(q) = x.value(line, "Quantity")? else {
        return Err(invalid());
    };
    let Cell::Money(price) = x.value(line, "Unit price")? else {
        return Err(invalid());
    };
    let base = match x.value(line, "Price base quantity")? {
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
        ("date", x.value(source, "Issue date")?),
        ("number", x.value(source, "Number")?),
        ("item", link(item)),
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
    x.plan = x.c.evaluate(&x.data, m, r.line, &answers)?;
    x.out.item = item;
    x.out.units = units.to_string();
    x.out.firms = choices;
    if !known {
        x.add(
            ITEMS,
            &[
                ("Supplier", link(supplier)),
                ("Supplier item", key),
                ("Item", link(item)),
                ("Quantity in one piece", Cell::Decimal(units)),
            ],
        )?;
    }
    x.add(GOODS, &[("Line", link(r.line)), ("Goods row", link(-2))])?;
    Ok(())
}
