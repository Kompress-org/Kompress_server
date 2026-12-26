use super::{data::{Record, Store}, evaluate::input, sources::Scope, *};

use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, types::Json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Taken {
    pub source: i64,
    pub rows: Vec<Line>,
    pub created: BTreeSet<(String,i64)>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Line {
    pub group: String,
    pub source: i64,
    pub table: i64,
    pub targets: BTreeMap<String, i64>,
    pub offered: BTreeMap<i64, api::Field>,
}

impl Line {
    // Capture source inputs even when the answer overrides the suggested cell.
    // For a link, its match keys are what came from the source, not the picked id.
    pub fn read(group: &api::Group, root: &Record, row: &Record) -> Result<Self> {
        use api::value::Kind;
        let mut line = Self { group:group.key.clone(), source:row.id, table:row.table, ..Default::default() };
        for pair in group.targets.iter().flat_map(|t| &t.pairs) {
            let column = need(&pair.column)?;
            let mut pending = vec![need(&pair.value)?];
            while let Some(expr) = pending.pop() {
                match need(&expr.kind)? {
                    Kind::Source(c) => {
                        let value = if need(&c.table)?.id == root.table { root } else { row }.read(c)?;
                        line.offered.insert(column.id, api::Field { name: c.name.clone(), value:Some(value.to_proto()) });
                        break;
                    }
                    Kind::Ask(a) => pending.extend(a.initial.as_deref()),
                    Kind::First(list) => pending.extend(list.values.iter().rev()),
                    Kind::Row(key) => {
                        if let Some(target) = group.targets.iter().find(|t| &t.key == key) {
                            pending.extend(target.find.iter().flat_map(|m| &m.pairs).filter_map(|p| p.value.as_ref()));
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(line)
    }

    pub fn changed(&self, prior:&Self, id:i64) -> Result<bool> {
        let Some(now) = self.offered.get(&id) else {return Ok(false)};
        let Some(old) = prior.offered.get(&id) else {return Ok(true)};
        Ok(!input(need(&now.value)?,None)?.same_value(&input(need(&old.value)?,None)?))
    }

    pub fn select(&self, prior:&Self, group:&api::Group, answer:&mut api::Answer) -> Result<()> {
        answer.choice=api::Choice::Link.into();
        answer.main_rows=vec![*prior.targets.get(&group.main).ok_or_else(invalid)?];
        for t in &group.targets {
            if t.key==group.main {continue}
            let mut rematch=false;
            for pair in group.targets.iter().flat_map(|t| &t.pairs) {
                if matches!(&need(&pair.value)?.kind,Some(api::value::Kind::Row(k)) if k==&t.key)
                    && self.changed(prior,need(&pair.column)?.id)? {rematch=true;}
            }
            if !rematch && let Some(&id)=prior.targets.get(&t.key) {
                if t.can_create {answer.rows.insert(t.key.clone(),id);}
                else {answer.rows.entry(t.key.clone()).or_insert(id);}
            }
        }
        Ok(())
    }
}

impl Taken {
    pub async fn load(store:&mut Store<'_>, scope:&Scope, source:i64, ) -> Result<Self> {
        let saved:Option<(i64,i64,Json<Self>)>=sqlx::query_as(
            "SELECT r.target_table, r.target_id, r.taken FROM table_connection_reviews r
             JOIN table_connections c ON c.id = r.connection_id
             WHERE c.schema_id = $1 AND c.revision = $2 AND r.source_id = $3")
            .bind(scope.schema).bind(scope.definition.revision).bind(source)
            .fetch_optional(&mut *store.db).await.map_err(crate::error::database)?;
        let Some((table,id,Json(taken)))=saved else {return Ok(Self::default())};
        {
            let schema=store.relation(table).await?.source.schema_id;
            let locks=crate::tables_data::row_locks::list_row_locks(store.db,schema,table,id).await?;
            crate::tables_data::row_locks::reject_frozen(&locks)?;
        }
        Ok(taken)
    }

    pub fn removals(&self,next:&Self,definition:&api::Connection)->Result<Vec<(api::Table,i64)>> {
        let mut removed=vec![];
        for group in definition.groups.iter().rev(){
            for t in group.targets.iter().rev().filter(|t|t.can_create){
                for id in self.rows.iter().filter_map(|r|r.targets.get(&t.key)){
                    if self.created.contains(&(t.key.clone(), *id)) && !next.rows.iter().any(|r|r.targets.get(&t.key)==Some(id)){
                        let item=(need(&t.table)?.clone(),*id);
                        if !removed.contains(&item){removed.push(item);}
                    }
                }
            }
        }
        Ok(removed)
    }

    pub async fn save(mut self, db:&mut PgConnection, schema:i64, name:&str, main:&str, table:i64, allowed:&api::Allowed) -> Result<()> {
        for line in &mut self.rows {
            for (key,id) in &mut line.targets {
                if *id<0 { *id=allowed.rows.get((-1-*id) as usize).ok_or_else(invalid)?.row; self.created.insert((key.clone(), *id)); }
            }
        }
        self.created.retain(|(key,id)| self.rows.iter().any(|r| r.targets.get(key)==Some(id)));
        let target=*self.rows.first().and_then(|r|r.targets.get(main)).ok_or_else(invalid)?;
        sqlx::query("INSERT INTO table_connection_reviews (connection_id, source_id, target_table, target_id, taken)
            VALUES ((SELECT id FROM table_connections WHERE schema_id = $1 AND name = $2), $3, $4, $5, $6)
            ON CONFLICT (connection_id, source_id) DO UPDATE SET taken = excluded.taken")
            .bind(schema).bind(name).bind(self.source).bind(table).bind(target).bind(Json(self))
            .execute(db).await.map_err(crate::error::database)?;
        Ok(())
    }
}
