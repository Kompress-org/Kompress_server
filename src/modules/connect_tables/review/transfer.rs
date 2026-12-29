//! Direct column mappings for module-owned writes. A transfer has no review
//! history, row choices, or ownership of the destination records.

use super::{Cell, Result, api, evaluate::fit, invalid, link, need};
use crate::catalog::shared::row_data::PhysicalRow;

pub(in crate::modules) use super::super::setup::{
    resolve_transfer as resolve, visit_transfer as visit,
};
pub(in crate::modules) use super::{
    data::{Filter, Record, Store},
    write::revision,
};

pub(in crate::modules) fn direct_row(
    target: &api::Target,
    relation: &super::data::Relation,
    parent: &Record,
    line: &Record,
) -> Result<PhysicalRow<Cell>> {
    use api::value::Kind;
    let mut cells = std::collections::HashMap::new();
    for pair in &target.pairs {
        let column = relation.column(need(&pair.column)?.id)?;
        let value = need(&pair.value)?;
        if !value.only_when.is_empty() {
            return Err(invalid());
        }
        let cell = match need(&value.kind)? {
            Kind::SourceRecord(_) => link(parent.id),
            Kind::Source(c) if need(&c.table)?.id == parent.table => parent.read(c)?,
            Kind::Source(c) => line.read(c)?,
            _ => return Err(invalid()),
        };
        // Explicit blanks on copied columns must override the default too.
        cells.insert(column.physical_name.clone(), fit(cell, column)?);
    }
    Ok(PhysicalRow::from_storage(cells))
}
