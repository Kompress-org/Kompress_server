//! Which records still wait in some reviews, for a list kept by another module.

use std::collections::BTreeSet;

use super::{Result, data::Store, need, sources::Scope};

pub(crate) struct Waiting<'a> {
    store: Store<'a>,
    scopes: Vec<Scope>,
}

impl<'a> Waiting<'a> {
    /// Needs the same rights as `ListSources` for every one of the connections.
    pub async fn open(
        db: &'a mut sqlx::PgConnection,
        role: &'a str,
        profile: &str,
        connections: &[String],
    ) -> Result<Self> {
        let mut store = Store::new(db, role);
        let mut scopes = Vec::with_capacity(connections.len());
        for connection in connections {
            scopes.push(Scope::review(&mut store, profile, connection).await?);
        }
        Ok(Self { store, scopes })
    }

    /// Those of the given records, by table and row, that wait in at least one
    /// of the connections by the rule of `waiting_only`, but in any year. An
    /// inbox shows what is still to be taken over, not where it belongs.
    pub async fn of(&mut self, records: &[(i64, i64)]) -> Result<BTreeSet<(i64, i64)>> {
        let mut waiting = BTreeSet::new();
        for scope in &self.scopes {
            let source = need(&scope.definition.source)?.id;
            let rows = records
                .iter()
                .filter(|record| record.0 == source && !waiting.contains(*record))
                .map(|record| record.1)
                .collect::<Vec<_>>();
            let rows = scope.waiting(&mut self.store, &rows).await?;
            waiting.extend(rows.into_iter().map(|row| (source, row)));
        }
        Ok(waiting)
    }
}
