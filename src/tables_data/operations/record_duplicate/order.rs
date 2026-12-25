use super::{PlannedRow, Status, table_source};
use crate::tables_data::row_locks::{owner_link, stored_parent};
use sqlx::{Postgres, Transaction};
use std::collections::{HashMap, HashSet};

pub(super) type Key = (i64, i64);

#[derive(Default)]
pub(super) struct Copies {
    // None includes skipped postings and rows still waiting for insertion.
    pub ids: HashMap<Key, Option<i64>>,
    pub rows: Vec<PlannedRow>,
}

impl Copies {
    // Deleted rows and descendants of skipped postings were never selected.
    // Follow only the owner chains needed to distinguish them from outside links.
    pub async fn include_omitted_targets(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), Status> {
        let mut outside = HashSet::new();
        let mut owners = HashMap::new();
        for row in &self.rows {
            for &target in row.targets.values() {
                let mut key = target;
                let mut path = HashSet::new();
                while !self.ids.contains_key(&key) && !outside.contains(&key) && path.insert(key) {
                    if let std::collections::hash_map::Entry::Vacant(entry) = owners.entry(key.0) {
                        let owner = match table_source::load(&mut **tx, key.0).await {
                            Ok(source) => owner_link(tx, key.0).await?
                                .map(|(parent, column)| (parent, column, source)),
                            // An archived table cannot belong to this live tree.
                            Err(error) if error.code() == tonic::Code::NotFound => None,
                            Err(error) => return Err(error),
                        };
                        entry.insert(owner);
                    }
                    let Some((parent, column, source)) = &owners[&key.0] else { break };
                    let Some(id) = stored_parent(tx, source, column, key.1).await? else {
                        break;
                    };
                    key = (*parent, id);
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
        let mut children = vec![Vec::new(); self.rows.len()];
        for (i, row) in self.rows.iter().enumerate() {
            for (column, target) in &row.targets {
                if let Some(&j) = index.get(target) {
                    if row.owner.as_ref() == Some(column) {
                        children[j].push(i);
                    }
                    users[j].push(i);
                    waiting[i] += 1;
                }
            }
        }
        let mut rows = self.rows.drain(..).map(Some).collect::<Vec<_>>();
        let mut result = Vec::new();
        let mut ownership_only = true;
        while result.len() < rows.len() {
            // Finish a target table before starting its dependants. If the
            // tables depend on one another, follow individual row links.
            let blocked = rows
                .iter()
                .enumerate()
                .filter_map(|(i, row)| {
                    let row = row.as_ref()?;
                    (waiting[i] > 0).then_some(row.key.0)
                })
                .collect::<HashSet<_>>();
            let ready = rows
                .iter()
                .position(|row| {
                    row.as_ref()
                        .is_some_and(|row| !blocked.contains(&row.key.0))
                })
                .or_else(|| (0..rows.len()).find(|&i| rows[i].is_some() && waiting[i] == 0));
            if let Some(i) = ready {
                result.push(rows[i].take().unwrap());
                for &user in &users[i] {
                    waiting[user] -= 1;
                }
                continue;
            }
            // A reference to oneself or an owned descendant is impossible.
            // Remove those first so a root back-link cannot break sibling links.
            let edges = if ownership_only { &children } else { &users };
            let mut broken = Vec::new();
            for i in 0..rows.len() {
                let Some(row) = &mut rows[i] else { continue };
                let mut reachable = HashSet::new();
                let mut stack = vec![i];
                while let Some(j) = stack.pop() {
                    if reachable.insert(j) {
                        stack.extend(edges[j].iter().copied());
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
            }
            ownership_only = false;
            for (target, user) in broken {
                let edge = users[target].iter().position(|&i| i == user).unwrap();
                users[target].swap_remove(edge);
            }
        }
        result
    }
}
