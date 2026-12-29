//! Examples for the mapping use the same suggestions as a new record.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::common::CellValue;
use sqlx::{Acquire, PgConnection, Postgres, Transaction};

use super::plan::{Plan, certain::Wanted};
use super::sources::Scope;
use super::{OpenRows, Person, Result, missing};

#[derive(Default)]
pub(in crate::modules::connect_tables) struct Examples {
    pub source: BTreeMap<i64, CellValue>,
    pub calculated: BTreeMap<(i64, i64), (CellValue, String)>,
}

impl Examples {
    pub async fn read(
        tx: &mut Transaction<'_, Postgres>,
        person: &Person<'_>,
        profile: &str,
        rows: &OpenRows,
        names: &BTreeSet<String>,
    ) -> Self {
        let mut examples = Self::default();
        let mut first = BTreeMap::from([rows.source]);
        for &(table, id) in &rows.all {
            first.entry(table).or_insert(id);
        }
        // An unavailable example must not spoil the rest of the page.
        for (&table, &id) in &first {
            if let Ok(mut part) = tx.begin().await {
                let _ = examples.record(&mut part, person, table, id).await;
                let _ = part.rollback().await;
            }
        }
        for name in names {
            if let Ok(mut part) = tx.begin().await {
                let _ =
                    Box::pin(examples.form(&mut part, person, profile, name, rows, &first)).await;
                let _ = part.rollback().await;
            }
        }
        examples
    }

    async fn record(
        &mut self,
        db: &mut PgConnection,
        person: &Person<'_>,
        table: i64,
        id: i64,
    ) -> Result<()> {
        let mut store = person.store(db)?;
        let record = store
            .get_by_id(table, id, false)
            .await?
            .ok_or_else(missing)?;
        let relation = store.relation(table).await?;
        for (id, value) in record.cells {
            if !value.is_empty()
                && let Ok(column) = relation.column(id)
            {
                self.source.insert(id, column.preview_value(&value));
            }
        }
        Ok(())
    }

    async fn form(
        &mut self,
        db: &mut PgConnection,
        person: &Person<'_>,
        profile: &str,
        name: &str,
        rows: &OpenRows,
        first: &BTreeMap<i64, i64>,
    ) -> Result<()> {
        let mut store = person.store(db)?;
        let scope = Scope::load(&mut store, profile, name).await?;
        let root = store
            .get_by_id(rows.source.0, rows.source.1, false)
            .await?
            .ok_or_else(missing)?;
        let mut doc = scope.document(&mut store, &root, false, None).await?;
        doc.for_example();
        let wanted = Wanted {
            forms: true,
            open: &rows.all,
            doubts: &rows.all.iter().map(|row| (*row, String::new())).collect(),
            packed: &rows.packed,
            measured: &rows.measured,
            measures: &rows.measures,
            units: &rows.units,
            number: rows.number,
            unconfirmed: &rows.unconfirmed,
            refused: &BTreeMap::new(),
            forget: true,
        };
        let certain = Plan::certain(&mut store, &scope, &root, &doc, &wanted).await?;
        for verdict in certain.verdicts {
            if first.get(&verdict.row.0) == Some(&verdict.row.1) {
                for filled in verdict.values {
                    self.calculated.insert(
                        (verdict.back, filled.column),
                        (filled.value.to_proto(), filled.display),
                    );
                }
            }
        }
        Ok(())
    }
}
