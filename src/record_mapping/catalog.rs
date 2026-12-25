use super::*;
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    row_data::{ColumnNames, read_stored_row, stored_row_select},
    table_source,
};
use sqlx::{PgConnection, Row};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Default)]
pub(crate) struct Catalog {
    pub tables: BTreeMap<i64, Table>,
    pub columns: HashMap<i64, Vec<TableColumnMapping>>,
    pub links: HashMap<i64, i64>,
    pub profile: String,
}
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Mode {
    Resolve,
    Portable,
}
#[derive(Default)]
pub(crate) struct References {
    pub tables: HashSet<i64>,
    pub columns: HashSet<i64>,
    pub targets: HashSet<i64>,
}
pub(crate) struct Binder<'a> {
    pub catalog: &'a Catalog,
    pub mode: Mode,
    pub refs: References,
}
impl Catalog {
    pub async fn load(c: &mut PgConnection, profile: &str) -> Result<Self> {
        let mut catalog = Self {
            profile: profile.into(),
            ..Default::default()
        };
        let rows: Vec<(i64, String, bool)> = sqlx::query_as(
            "SELECT t.id, t.table_name, t.is_global
             FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
             WHERE NOT t.deleted AND s.name IN ($1, 'global')",
        )
        .bind(profile)
        .fetch_all(&mut *c)
        .await
        .map_err(crate::error::database)?;
        for (id, name, global) in rows {
            catalog.tables.insert(id, Table { id, name, global });
        }
        let ids = catalog.tables.keys().copied().collect::<Vec<_>>();
        for id in &ids {
            catalog.columns.insert(
                *id,
                load_table_column_mappings(&mut *c, *id, &[])
                    .await
                    .map_err(crate::error::database)?,
            );
        }
        catalog.links = sqlx::query_as::<_, (i64, i64)>(
            "SELECT l.column_id, l.linked_table_id FROM table_definition_links l
             JOIN table_definition_columns c ON c.id = l.column_id
             WHERE c.table_definition_id = ANY($1)",
        )
        .bind(ids)
        .fetch_all(c)
        .await
        .map_err(crate::error::database)?
        .into_iter()
        .collect();
        Ok(catalog)
    }
    pub fn binder(&self, mode: Mode) -> Binder<'_> {
        Binder {
            catalog: self,
            mode,
            refs: References::default(),
        }
    }
    pub fn get(&self, t: &Table) -> Result<&Table> {
        if t.id != 0 {
            return self.tables.get(&t.id).ok_or_else(invalid);
        }
        self.tables
            .values()
            .find(|x| {
                x.global == t.global
                    && common::alias::canonical_table_name(&x.name)
                        == common::alias::canonical_table_name(&t.name)
            })
            .ok_or_else(invalid)
    }
    pub fn field(&self, col: &Column) -> Result<&TableColumnMapping> {
        let table = self.get(need(&col.table)?)?;
        let fields = self.columns.get(&table.id).ok_or_else(invalid)?;
        if col.id != 0 {
            return fields.iter().find(|x| x.id == col.id).ok_or_else(invalid);
        }
        let names = ColumnNames::from_mappings(fields)?;
        let physical = names.physical(&col.name)?;
        fields
            .iter()
            .find(|x| x.physical_name == physical)
            .ok_or_else(invalid)
    }
    pub fn profile_of(&self, t: &Table) -> String {
        if t.global {
            "global".into()
        } else {
            self.profile.clone()
        }
    }
    pub async fn snapshot(
        &self,
        c: &mut PgConnection,
        role: &str,
        reads: &HashSet<i64>,
        writes: &[(i64, &str)],
    ) -> Result<Data> {
        for (id, op) in reads
            .iter()
            .map(|id| (*id, action::READ))
            .chain(writes.iter().copied())
        {
            if !self.tables.contains_key(&id) {
                return Err(invalid());
            }
            rbac::authorize_catalogue_on(c, role, id, op).await?;
        }
        let mut data = Data::default();
        for &id in reads {
            let source = table_source::load(&mut *c, id).await?;
            let cols = &self.columns[&id];
            let types = cols
                .iter()
                .filter(|x| crate::column_types::storage::Storage::of(&x.field_type).is_some())
                .map(|x| (x.physical_name.clone(), x.field_type.clone()))
                .collect::<HashMap<_, _>>();
            let fields = types.keys().cloned().collect();
            let select = stored_row_select(c, id, &fields, &types, cols, "r.").await?;
            let live = if source
                .storage
                .as_ref()
                .is_none_or(|s| s.deletion.is_soft_delete())
            {
                "NOT r.deleted"
            } else {
                "TRUE"
            };
            let rev = if source.storage.is_none() {
                "r.row_revision"
            } else {
                "0::bigint"
            };
            let sql = format!(
                "SELECT r.id,{rev} AS rev,{select} FROM {} r WHERE {live} ORDER BY r.id",
                source.read_sql()
            );
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .fetch_all(&mut *c)
                .await
                .map_err(crate::error::database)?;
            let dest = data.0.entry(id).or_default();
            for r in rows {
                let values = read_stored_row(&r, &fields, &types, cols)?;
                dest.push(Record {
                    table: id,
                    id: r.try_get("id").map_err(crate::error::internal)?,
                    revision: r.try_get("rev").map_err(crate::error::internal)?,
                    cells: cols
                        .iter()
                        .filter_map(|x| values.get(&x.physical_name).map(|v| (x.id, v.clone())))
                        .collect(),
                });
            }
        }
        Ok(data)
    }
}
impl Binder<'_> {
    pub fn table(&mut self, t: &mut Table) -> Result<i64> {
        *t = self.catalog.get(t)?.clone();
        let id = t.id;
        self.refs.tables.insert(id);
        if self.mode == Mode::Portable {
            t.id = 0;
        }
        Ok(id)
    }
    pub fn column(&mut self, c: &mut Column) -> Result<i64> {
        let field = self.catalog.field(c)?;
        self.refs.columns.insert(field.id);
        c.id = if self.mode == Mode::Portable {
            0
        } else {
            field.id
        };
        c.name = field.display_name.clone();
        self.table(c.table.as_mut().ok_or_else(invalid)?)
    }
    fn path(&mut self, path: &mut Option<Path>) -> Result<()> {
        for c in path.iter_mut().flat_map(|p| &mut p.links) {
            let target = *self
                .catalog
                .links
                .get(&self.catalog.field(c)?.id)
                .ok_or_else(invalid)?;
            self.refs.tables.insert(target);
            self.column(c)?;
        }
        Ok(())
    }
    fn tests(&mut self, tests: &mut [Test], depth: usize) -> Result<()> {
        for test in tests {
            self.column(test.column.as_mut().ok_or_else(invalid)?)?;
            self.value(test.equals.as_mut().ok_or_else(invalid)?, depth + 1)?;
        }
        Ok(())
    }
    fn value(&mut self, v: &mut Value, depth: usize) -> Result<()> {
        if depth > 32 {
            return Err(invalid());
        }
        use value::Kind::*;
        match v.kind.as_mut().ok_or_else(invalid)? {
            Read(r) => {
                self.path(&mut r.path)?;
                if let Some(c) = &mut r.column {
                    self.column(c)?;
                }
            }
            Join(j) => {
                for part in &mut j.parts {
                    self.value(part, depth + 1)?
                }
            }
            Negative(v) => self.value(v, depth + 1)?,
            Offset(o) => self.value(o.date.as_mut().ok_or_else(invalid)?, depth + 1)?,
            Find(f) => {
                self.table(f.table.as_mut().ok_or_else(invalid)?)?;
                self.tests(&mut f.conditions, depth)?;
                if let Some(c) = &mut f.result {
                    self.column(c)?;
                }
            }
            Sum(s) => {
                self.path(&mut s.path)?;
                self.tests(&mut s.conditions, depth)?;
                self.column(s.column.as_mut().ok_or_else(invalid)?)?;
            }
            Fixed(x) => {
                Cell::from_request(x.clone(), "")?;
            }
            Counter(_) | Ask(_) | EarlierStep(_) => {}
        }
        Ok(())
    }
    pub fn mapping(&mut self, m: &mut Mapping) -> Result<()> {
        self.table(m.source.as_mut().ok_or_else(invalid)?)?;
        for s in &mut m.steps {
            self.path(&mut s.each)?;
            let target = s.target.as_mut().map(|t| self.table(t)).transpose()?;
            if let Some(id) = target {
                self.refs.targets.insert(id);
            }
            for a in &mut s.assignments {
                if a.column.as_mut().map(|c| self.column(c)).transpose()? != target
                    || target.is_some() != a.input.is_empty()
                {
                    return Err(invalid());
                }
                self.value(a.value.as_mut().ok_or_else(invalid)?, 0)?;
            }
        }
        Ok(())
    }
}
#[derive(Default)]
pub(crate) struct Data(pub BTreeMap<i64, Vec<Record>>);
#[derive(Default, Clone)]
pub(crate) struct Record {
    pub table: i64,
    pub id: i64,
    pub revision: i64,
    pub cells: BTreeMap<i64, Cell>,
}
impl Record {
    pub fn read(&self, c: &Column) -> Result<Cell> {
        if need(&c.table)?.id != self.table {
            return Err(invalid());
        }
        self.cells.get(&c.id).cloned().ok_or_else(invalid)
    }
}
impl Data {
    pub fn rows(&self, table: i64) -> Result<&[Record]> {
        self.0.get(&table).map(Vec::as_slice).ok_or_else(invalid)
    }
    pub fn row(&self, table: i64, id: i64) -> Result<&Record> {
        self.rows(table)?
            .iter()
            .find(|r| r.id == id)
            .ok_or_else(invalid)
    }
}
