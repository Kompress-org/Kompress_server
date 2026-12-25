use super::*;
pub(super) fn matches(x: &Run<'_>, firm: &Record) -> Result<Vec<i64>> {
    for (source, key) in [
        (&x.s.register, "Firma"),
        (&x.s.tax_id, "DIC"),
        (&x.s.registration_id, "ICO"),
    ] {
        let Some(c) = source else { continue };
        let v = firm.read(c)?;
        if v.is_empty() {
            continue;
        }
        let mut found = vec![];
        for row in x.rows(PARTIES)? {
            if x.value(row, key)?.same_value(&v) {
                found.push(row.id)
            }
        }
        if !found.is_empty() {
            return Ok(found);
        }
    }
    Ok(vec![])
}
pub(super) fn pair(x: &mut Run<'_>) -> Result<()> {
    let r = x.r;
    let firm = if r.firm > 0 {
        Some(x.data.row(need(&x.s.firms)?.id, r.firm)?)
    } else {
        None
    };
    if let Some(f) = firm {
        x.out.parties = matches(x, f)?;
    }
    let party = if r.party > 0 {
        x.row(PARTIES, r.party)?;
        link(r.party)
    } else if let [id] = x.out.parties.as_slice() {
        link(*id)
    } else {
        let f = firm.ok_or_else(invalid)?;
        let mut fields = vec![];
        for (target, column) in [
            ("Firma", &x.s.register),
            ("DIC", &x.s.tax_id),
            ("ICO", &x.s.registration_id),
            ("Nazov", &need(&x.s.starter)?.firm_name),
            ("Ucet", &x.s.bank_account),
        ] {
            if let Some(c) = column {
                let value = f.read(c)?;
                if !value.is_empty() {
                    fields.push((target, value));
                }
            }
        }
        x.add(PARTIES, &fields)?
    };
    let mut fields = vec![("eFaktúra firm", party)];
    if r.firm > 0 {
        fields.push(("Firm", link(r.firm)))
    }
    if r.own {
        fields.push(("Our firm", Cell::Boolean(true)))
    }
    x.add(PAIRS, &fields)?;
    Ok(())
}
