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
pub(super) fn fields(s: &api::Settings, f: &Record) -> Result<Vec<(&'static str, Cell)>> {
    let mut fields = vec![];
    for (target, column) in [
        ("Firma", &s.register),
        ("DIC", &s.tax_id),
        ("ICO", &s.registration_id),
        ("Nazov", &need(&s.starter)?.firm_name),
        ("Ucet", &s.bank_account),
        ("Stat", &s.country),
    ] {
        if let Some(c) = column {
            let value = f.read(c)?;
            if !value.is_empty() {
                fields.push((target, value));
            }
        }
    }
    Ok(fields)
}
pub(super) fn choice(c: &Catalog, row: &Record) -> Result<api::Party> {
    Ok(api::Party {
        id: row.id,
        name: c.read(row, "Nazov")?.to_string(),
        iban: c.read(row, "Ucet")?.to_string(),
    })
}
