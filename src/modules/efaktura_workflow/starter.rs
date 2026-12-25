use super::*;
use value::Kind;
pub(super) fn val(k: Kind) -> Value {
    Value { kind: Some(k) }
}
pub(super) fn read(c: &Column) -> Value {
    val(Kind::Read(Read {
        column: Some(c.clone()),
        ..Default::default()
    }))
}
pub(super) fn fixed(c: Cell) -> Value {
    val(Kind::Fixed(c.to_proto()))
}
pub(super) fn assign(c: Column, v: Value) -> Assignment {
    Assignment {
        column: Some(c),
        value: Some(v),
        ..Default::default()
    }
}
fn step(t: &str, fields: Vec<(&str, Value)>, each: Option<Path>, distinct: bool) -> Step {
    Step {
        target: Some(role(t)),
        assignments: fields
            .into_iter()
            .map(|(k, v)| assign(column(&role(t), k), v))
            .collect(),
        each,
        distinct,
    }
}
fn find(t: &str, key: &str, v: Value, out: &str) -> Value {
    val(Kind::Find(Find {
        table: Some(role(t)),
        conditions: vec![Test {
            column: Some(column(&role(t), key)),
            equals: Some(v),
        }],
        result: Some(column(&role(t), out)),
    }))
}
pub(super) fn build(catalog: &Catalog, s: &mut api::Settings, iban: Option<&str>) -> Result<()> {
    let x = need(&s.starter)?;
    let number = read(need(&x.number)?);
    let date = read(need(&x.date)?);
    let own = find(PAIRS, "Our firm", fixed(Cell::Integer(1)), "eFaktúra firm");
    let mut header = vec![
        ("Number", number.clone()),
        ("Type code", fixed(text("380"))),
        ("Seller", own.clone()),
        (
            "Buyer",
            find(PAIRS, "Firm", read(need(&x.buyer)?), "eFaktúra firm"),
        ),
        ("Issue date", date.clone()),
        (
            "Due date",
            val(Kind::Offset(Box::new(Offset {
                date: Some(Box::new(date.clone())),
                days: s.due_days,
            }))),
        ),
        ("Delivery date", date.clone()),
        ("Tax point date", date),
    ];
    for (k, c) in [
        ("Order reference", &x.order_reference),
        ("Delivery note", &x.delivery_note),
        ("Sales order reference", &x.sales_reference),
    ] {
        if let Some(c) = c {
            header.push((k, read(c)))
        }
    }
    let path = Some(Path {
        links: vec![need(&x.parent)?.clone()],
    });
    let parent = val(Kind::EarlierStep(0));
    let mut vat = vec![("Invoice", parent.clone())];
    for k in [
        "VAT category",
        "VAT rate",
        "Exemption reason code",
        "Exemption reason",
    ] {
        vat.push((
            k,
            find(
                RULES,
                "Rate",
                read(need(&x.rate)?),
                if k == "VAT rate" { "Rate" } else { k },
            ),
        ));
    }
    let mut lines = vec![
        ("Invoice", parent.clone()),
        ("Line ID", val(Kind::Counter(true))),
        ("Item", read(need(&x.item)?)),
        ("Unit", fixed(text(unit(s.unit())))),
        ("Quantity", read(need(&x.quantity)?)),
        ("Unit price", read(need(&x.price)?)),
        ("VAT row", val(Kind::EarlierStep(1))),
    ];
    if let Some(c) = &x.item_id {
        // The preset's item number is a link. Follow it to the catalogue
        // number instead of printing the internal link ID on the document.
        let items = need(&s.items)?;
        let value = if catalog.links.get(&c.id) == Some(&items.id) {
            let code = need(&need(&s.warehouse)?.item_number)?;
            if need(&code.table)?.id != items.id {
                return Err(invalid());
            }
            val(Kind::Read(Read {
                path: Some(Path {
                    links: vec![c.clone()],
                }),
                column: Some(code.clone()),
                ..Default::default()
            }))
        } else {
            read(c)
        };
        lines.push(("Seller item ID", value))
    }
    let mut accounts = vec![
        ("Invoice", parent),
        ("Payment means", fixed(text("30"))),
        ("Payment ID", number),
    ];
    if let Some(value) = iban {
        accounts.push(("IBAN", fixed(text(value))));
    }
    let account = step(ACCOUNTS, accounts, None, false);
    s.mappings.push(api::NamedMapping {
        name: "eFaktúra".into(),
        purpose: api::Purpose::Invoice as i32,
        mapping: Some(Mapping {
            source: s.orders.clone(),
            steps: vec![
                step(SENT, header, None, false),
                step(VAT, vat, path.clone(), true),
                step(LINES, lines, path, false),
                account,
            ],
        }),
    });
    Ok(())
}
pub(super) fn unit(unit: api::Unit) -> &'static str {
    match unit {
        api::Unit::Piece => "C62",
        api::Unit::Kg => "KGM",
        api::Unit::Metre => "MTR",
        api::Unit::Litre => "LTR",
        api::Unit::Hour => "HUR",
    }
}
pub(super) fn iban(s: &api::Settings) -> Option<String> {
    let assignments = &invoice::mapping(s).ok()?.steps.last()?.assignments;
    let field = assignments
        .iter()
        .find(|a| a.column.as_ref().is_some_and(|c| c.name == "IBAN"))?;
    let Kind::Fixed(value) = field.value.as_ref()?.kind.as_ref()? else {
        return None;
    };
    Some(Cell::from_request(value.clone(), "IBAN").ok()?.to_string())
}
