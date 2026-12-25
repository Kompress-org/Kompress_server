use super::*;
use crate::{
    catalog::shared::row_data::PhysicalRow,
    tables_data::operations::{
        post_table_data::{IncomingRow, TransactionalInsert},
        row_batch::RowBatch,
    },
};
use common::proto::kompress::tables_data::{DeleteTableDataRequest, PutTableDataRequest};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;
pub(crate) struct Writer {
    pub actor: Uuid,
    pub timezone: String,
    pub country: Option<String>,
}
fn local(c: &Cell) -> Option<usize> {
    c.link_id().filter(|n| *n < 0).map(|n| (-1 - n) as usize)
}
// Earlier writes in this serializable batch can refresh a related row's totals.
pub(crate) async fn revision(batch: &mut RowBatch<'_>, row: &Record) -> Result<i64> {
    let source = crate::catalog::shared::table_source::load(batch.connection(), row.table).await?;
    if source.storage.is_some() {
        return Ok(0);
    }
    let sql = format!(
        "SELECT row_revision FROM {} WHERE id = $1",
        source.read_sql()
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(row.id)
        .fetch_one(batch.connection())
        .await
        .map_err(crate::error::database)
}
impl Catalog {
    pub fn planned(&self, t: &Table, fields: &[(&str, Cell)]) -> Result<Planned> {
        let table = self.get(t)?.clone();
        let mut cells = BTreeMap::new();
        for (k, v) in fields {
            cells.insert(self.field(&column(&table, k))?.id, v.clone());
        }
        Ok(Planned {
            table: Some(table),
            cells,
            ..Default::default()
        })
    }
    pub fn read(&self, r: &Record, k: &str) -> Result<Cell> {
        let c = self.field(&column(self.tables.get(&r.table).ok_or_else(invalid)?, k))?;
        r.cells.get(&c.id).cloned().ok_or_else(invalid)
    }
    pub async fn delete(&self, batch: &mut RowBatch<'_>, actor: Uuid, r: &Record) -> Result<()> {
        let t = self.tables.get(&r.table).ok_or_else(invalid)?;
        let expected_revision = revision(batch, r).await?;
        batch
            .delete(
                DeleteTableDataRequest {
                    profile_name: self.profile_of(t),
                    table_name: t.name.clone(),
                    record_id: r.id,
                    expected_revision,
                },
                actor,
            )
            .await
    }
}
impl Plan {
    /// Existing rows are paired in target order, with children after their parents.
    fn pair<'a>(&self, existing: &[&'a Record]) -> (Vec<Option<&'a Record>>, Vec<&'a Record>) {
        let mut left = existing.to_vec();
        let mut paired = vec![None; self.rows.len()];
        // Reserve exact matches before a new or changed row can take one.
        for (i, row) in self.rows.iter().enumerate() {
            let Some(t) = &row.table else { continue };
            let Some(keys) = self.match_columns.get(&t.id) else { continue };
            let matched = left.iter().position(|old| {
                old.table == t.id && keys.iter().all(|id| {
                    let before = old.cells.get(id).unwrap_or(&Cell::Empty);
                    before.same_value(row.cells.get(id).unwrap_or(&Cell::Empty))
                })
            });
            if let Some(pos) = matched {
                paired[i] = Some(left.remove(pos));
            }
        }
        for (slot, row) in paired.iter_mut().zip(&self.rows) {
            if slot.is_none()
                && let Some(t) = &row.table
                && let Some(pos) = left.iter().position(|old| old.table == t.id)
            {
                *slot = Some(left.remove(pos));
            }
        }
        (paired, left)
    }
    pub fn preview(&self, catalog: &Catalog, existing: &[&Record]) -> Result<Preview> {
        let (paired, left) = self.pair(existing);
        let mut rows = vec![];
        for (item, old) in self.rows.iter().zip(&paired) {
            let mut output = Output {
                table: item.table.clone(),
                existing: old.map_or(0, |x| x.id),
                changes: vec![],
            };
            for (k, v) in &item.inputs {
                output.changes.push(Change {
                    field: k.clone(),
                    after: Some(v.to_proto()),
                    ..Default::default()
                });
            }
            if let Some(t) = &item.table {
                for (id, v) in &item.cells {
                    let col = catalog.columns[&t.id]
                        .iter()
                        .find(|x| x.id == *id)
                        .ok_or_else(invalid)?;
                    let before = old.and_then(|r| r.cells.get(id));
                    let target = local(v);
                    let after = match target {
                        Some(i) => paired.get(i).and_then(|o| o.map(|r| link(r.id))),
                        None => Some(v.clone()),
                    };
                    if before.is_some_and(|x| after.as_ref().is_some_and(|y| x.same_value(y))) {
                        continue;
                    }
                    output.changes.push(Change {
                        field: col.display_name.clone(),
                        before: before.map(Cell::to_proto),
                        after: after.map(|c| c.to_proto()),
                        linked_row: target.map(|i| i as u32),
                    });
                }
            }
            rows.push(output);
        }
        for old in left {
            rows.push(Output {
                table: catalog.tables.get(&old.table).cloned(),
                existing: old.id,
                changes: catalog.columns[&old.table]
                    .iter()
                    .filter_map(|c| {
                        Some(Change {
                            field: c.display_name.clone(),
                            before: Some(old.cells.get(&c.id)?.to_proto()),
                            ..Default::default()
                        })
                    })
                    .collect(),
            });
        }
        Ok(Preview {
            rows,
            questions: self.questions.clone(),
        })
    }
    pub async fn apply(
        &self,
        catalog: &Catalog,
        batch: &mut RowBatch<'_>,
        writer: &Writer,
        existing: &[&Record],
    ) -> Result<Vec<i64>> {
        if !self.questions.is_empty() {
            return Err(invalid());
        }
        let (paired, left) = self.pair(existing);
        let mut ids = Vec::new();
        for (item, old) in self.rows.iter().zip(paired) {
            let t = need(&item.table)?;
            let mut data = HashMap::new();
            let mut changes = HashMap::new();
            for (&id, value) in &item.cells {
                let col = catalog.columns[&t.id]
                    .iter()
                    .find(|x| x.id == id)
                    .ok_or_else(invalid)?;
                let mut v = value.clone();
                if let Some(i) = local(&v) {
                    let target = need(&self.rows.get(i).ok_or_else(invalid)?.table)?.id;
                    if catalog.links.get(&id) != Some(&target) {
                        return Err(invalid());
                    }
                    v = link(*ids.get(i).ok_or_else(invalid)?);
                }
                if let Some(old) = old {
                    if !old.cells.get(&id).is_some_and(|x| x.same_value(&v)) {
                        changes.insert(col.display_name.clone(), v.to_proto().into());
                    }
                } else {
                    data.insert(col.physical_name.clone(), v);
                }
            }
            let profile_name = catalog.profile_of(t);
            let table_name = t.name.clone();
            let id = if let Some(old) = old {
                if !changes.is_empty() {
                    let expected_revision = revision(batch, old).await?;
                    batch
                        .update(
                            PutTableDataRequest {
                                profile_name,
                                table_name,
                                id: old.id,
                                expected_revision,
                                data: changes,
                            },
                            writer.actor,
                            &writer.timezone,
                            writer.country.as_deref(),
                            false,
                            &[],
                        )
                        .await?;
                }
                old.id
            } else {
                batch
                    .insert(TransactionalInsert {
                        profile_name,
                        table_name,
                        row: IncomingRow::MappedInputs(PhysicalRow::from_storage(data)),
                        actor: writer.actor,
                        user_timezone: writer.timezone.clone(),
                        phone_country: writer.country.clone(),
                    })
                    .await?
            };
            ids.push(id);
        }
        for r in left.into_iter().rev() {
            catalog.delete(batch, writer.actor, r).await?;
        }
        Ok(ids)
    }
}
