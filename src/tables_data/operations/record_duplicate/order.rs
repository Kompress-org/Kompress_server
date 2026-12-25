use super::{PlannedRow, Status, table_source};
use crate::tables_data::row_locks::{owner_link, stored_parent};
use sqlx::{Postgres, Transaction};
use std::collections::{BTreeSet, HashMap, HashSet};

pub(super) type Key = (i64, i64);

#[derive(Default)]
pub(super) struct Copies {
    // None includes skipped postings and rows still waiting for insertion.
    pub ids: HashMap<Key, Option<i64>>,
    pub rows: Vec<PlannedRow>,
}

impl Copies {
    // A skipped posting's children were never selected. Follow only references
    // we actually need, without reading the whole omitted branch.
    pub async fn include_omitted_targets(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), Status> {
        let mut outside = HashSet::new();
        for row in &self.rows {
            for &target in row.targets.values() {
                let mut key = target;
                let mut path = HashSet::new();
                while !self.ids.contains_key(&key) && !outside.contains(&key) && path.insert(key) {
                    let Some((parent, column)) = owner_link(tx, key.0).await? else {
                        break;
                    };
                    let source = table_source::load(&mut **tx, key.0).await?;
                    let Some(id) = stored_parent(tx, &source, &column, key.1).await? else {
                        break;
                    };
                    key = (parent, id);
                }
                if self.ids.contains_key(&key) {
                    self.ids.extend(path.into_iter().map(|id| (id, None)));
                } else {
                    outside.extend(path);
                }
            }
        }
        Ok(())
    }

    pub fn ordered(&mut self) -> Vec<PlannedRow> {
        let index = self
            .rows
            .iter()
            .enumerate()
            .map(|(i, row)| (row.key, i))
            .collect::<HashMap<_, _>>();
        let mut waiting = vec![0; self.rows.len()];
        let mut users = vec![Vec::new(); self.rows.len()];
        for (i, row) in self.rows.iter().enumerate() {
            for target in row.targets.values() {
                if let Some(&j) = index.get(target) {
                    users[j].push(i);
                    waiting[i] += 1;
                }
            }
        }
        let mut rows = self.rows.drain(..).map(Some).collect::<Vec<_>>();
        let mut ready = (0..rows.len())
            .filter(|&i| waiting[i] == 0)
            .collect::<BTreeSet<_>>();
        let mut result = Vec::new();
        while result.len() < rows.len() {
            if let Some(i) = ready.pop_first() {
                result.push(rows[i].take().unwrap());
                for &user in &users[i] {
                    if rows[user].is_some() {
                        waiting[user] -= 1;
                        if waiting[user] == 0 {
                            ready.insert(user);
                        }
                    }
                }
                continue;
            }
            // Only cycles and their dependants remain. Break reference edges
            // inside cycles, never ownership or an unrelated dependency.
            let mut broken = Vec::new();
            for i in 0..rows.len() {
                let Some(row) = &mut rows[i] else { continue };
                let mut reachable = HashSet::new();
                let mut stack = vec![i];
                while let Some(j) = stack.pop() {
                    if reachable.insert(j) {
                        stack.extend(users[j].iter().copied());
                    }
                }
                for (column, target) in &row.targets {
                    if row.owner.as_ref() != Some(column)
                        && let Some(&j) = index.get(target)
                        && reachable.contains(&j)
                    {
                        row.circular.insert(column.clone());
                        broken.push((j, i));
                        waiting[i] -= 1;
                    }
                }
                if waiting[i] == 0 {
                    ready.insert(i);
                }
            }
            for (target, user) in broken {
                let edge = users[target].iter().position(|&i| i == user).unwrap();
                users[target].swap_remove(edge);
            }
        }
        result
    }
}
