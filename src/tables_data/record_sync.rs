//! One PostgreSQL listener per database. Only committed identifiers reach the
//! listener. Each stream filters them by active profile, actor and read grant.
use common::proto::kompress::tables_data::{
    RecordChange, RecordChangeKind, WatchRecordChangesRequest,
};
use sqlx::PgPool;
use sqlx::postgres::{PgListener, PgPoolOptions};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::{Mutex, broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Status};
use uuid::Uuid;

use super::data_menu;
use crate::auth::{middleware, rbac};
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::db::DatabaseContext;
use crate::error::internal;

const CHANNEL: &str = "kompress_record_change";
const CAPACITY: usize = 512;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Notice {
    Resync,
    Row { table: i64, row: i64 },
    Menu { actor: Uuid, profile: i64, table: i64 },
}

fn parse(channel: &str, payload: &str) -> Option<Notice> {
    let (first, rest) = payload.split_once(':')?;
    let positive = |s: &str| s.parse::<i64>().ok().filter(|n| *n > 0);
    match channel {
        CHANNEL => Some(Notice::Row {
            table: positive(first)?,
            row: rest.parse::<i64>().ok().filter(|row| *row >= 0)?,
        }),
        data_menu::CHANNEL => {
            let (profile, table) = rest.split_once(':')?;
            Some(Notice::Menu {
                actor: first.parse().ok()?,
                profile: positive(profile)?,
                table: positive(table)?,
            })
        }
        _ => None,
    }
}

#[derive(Default)]
pub(crate) struct RecordChanges(Mutex<Option<broadcast::WeakSender<Notice>>>);

impl RecordChanges {
    async fn subscribe(&self, db: &PgPool) -> Result<broadcast::Receiver<Notice>, Status> {
        let mut current = self.0.lock().await;
        if let Some(sender) = current.as_ref().and_then(broadcast::WeakSender::upgrade) {
            return Ok(sender.subscribe());
        }
        // LISTEN holds a connection for its lifetime. Keep even a single-slot
        // application pool available to service the reads that notices trigger.
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy_with((*db.connect_options()).clone());
        let mut listener = PgListener::connect_with(&pool).await.map_err(internal)?;
        listener.listen(CHANNEL).await.map_err(internal)?;
        listener.listen(data_menu::CHANNEL).await.map_err(internal)?;
        let (sender, receiver) = broadcast::channel(CAPACITY);
        *current = Some(sender.downgrade());
        let closed = db.close_event();
        tokio::spawn(async move {
            tokio::pin!(closed);
            loop {
                let result = tokio::select! {
                    _ = &mut closed => break,
                    _ = sender.closed() => break,
                    result = listener.try_recv() => result,
                };
                let notice = match result {
                    Ok(Some(event)) => parse(event.channel(), event.payload()),
                    // PgListener re-LISTENs before reporting the gap.
                    Ok(None) => Some(Notice::Resync),
                    Err(error) => {
                        // Closing the broadcast ends all streams. A reconnect
                        // creates a new listener before sending its first resync.
                        tracing::warn!(%error, "Lost record change listener");
                        break;
                    }
                };
                if let Some(notice) = notice {
                    let _ = sender.send(notice);
                }
            }
        });
        Ok(receiver)
    }
}

#[derive(Default)]
struct Pending {
    row: Option<i64>,
    menu: bool,
}

impl Pending {
    // Repeated writes to one row stay targeted. A burst across several rows
    // needs just one table invalidation.
    fn add_row(&mut self, row: i64) {
        self.row = Some(match self.row {
            Some(previous) if previous != row => 0,
            _ => row,
        });
    }
}

fn resync() -> RecordChange {
    RecordChange { kind: RecordChangeKind::Resync.into(), ..Default::default() }
}

fn collect(
    actor: Uuid,
    profile: i64,
    changes: &mut broadcast::Receiver<Notice>,
    first: Notice,
) -> Option<BTreeMap<i64, Pending>> {
    let mut pending = BTreeMap::<i64, Pending>::new();
    let notices = std::iter::once(first).chain(std::iter::from_fn(|| match changes.try_recv() {
        Ok(notice) => Some(notice),
        Err(broadcast::error::TryRecvError::Lagged(_)) => Some(Notice::Resync),
        Err(_) => None,
    }));
    for notice in notices.take(CAPACITY) {
        match notice {
            Notice::Resync => return None,
            Notice::Row { table, row } => pending.entry(table).or_default().add_row(row),
            Notice::Menu { actor: user, profile: selected, table } => {
                if actor == user && selected == profile {
                    pending.entry(table).or_default().menu = true;
                }
            }
        }
    }
    Some(pending)
}

async fn batch(
    pool: &PgPool,
    request: &mut Request<WatchRecordChangesRequest>,
    profile: i64,
    changes: &mut broadcast::Receiver<Notice>,
    first: Notice,
) -> Result<Vec<RecordChange>, Status> {
    let actor = rbac::claims(request)?.sub;
    tokio::time::sleep(Duration::from_millis(40)).await;
    let Some(pending) = collect(actor, profile, changes, first) else {
        *changes = changes.resubscribe();
        middleware::authenticate(pool, request).await?;
        return Ok(vec![resync()]);
    };
    if pending.is_empty() {
        return Ok(Vec::new());
    }

    let ids = pending.keys().copied().collect::<Vec<_>>();
    let tables: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, table_name FROM active_table_definitions
         WHERE id = ANY($1) AND (schema_id = $2 OR is_global)",
    )
    .bind(ids)
    .bind(profile)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    if tables.is_empty() {
        return Ok(Vec::new());
    }
    middleware::authenticate(pool, request).await?;
    let role = rbac::role_of(pool, request).await?;
    let mut visible = Vec::new();
    for (id, table_name) in tables {
        if !rbac::may_read_table_definition(pool, &role, id).await? {
            continue;
        }
        let change = &pending[&id];
        if let Some(row_id) = change.row {
            visible.push(RecordChange {
                kind: RecordChangeKind::Row.into(),
                table_name: table_name.clone(),
                row_id,
            });
        }
        if change.menu {
            visible.push(RecordChange {
                kind: RecordChangeKind::DataMenu.into(),
                table_name,
                row_id: 0,
            });
        }
    }
    Ok(visible)
}

pub(super) async fn watch(
    db: &DatabaseContext,
    mut request: Request<WatchRecordChangesRequest>,
) -> Result<ReceiverStream<Result<RecordChange, Status>>, Status> {
    rbac::claims(&request)?;
    let profile = require_data_scope(db.pool(), &request.get_ref().profile_name).await?;
    let mut changes = db.record_changes.subscribe(db.pool()).await?;
    let pool = db.pool().clone();
    let (sender, receiver) = mpsc::channel(16);
    tokio::spawn(async move {
        if sender.send(Ok(resync())).await.is_err() {
            return;
        }
        loop {
            let first = tokio::select! {
                _ = sender.closed() => return,
                result = changes.recv() => match result {
                    Ok(notice) => notice,
                    Err(broadcast::error::RecvError::Lagged(_)) => Notice::Resync,
                    Err(broadcast::error::RecvError::Closed) => return,
                },
            };
            match batch(&pool, &mut request, profile, &mut changes, first).await {
                Ok(events) => {
                    for event in events {
                        if sender.send(Ok(event)).await.is_err() {
                            return;
                        }
                    }
                }
                Err(error) => {
                    let _ = sender.send(Err(error)).await;
                    return;
                }
            }
        }
    });
    Ok(ReceiverStream::new(receiver))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_valid_invalidation_ids_cross_the_channel() {
        assert_eq!(parse(CHANNEL, "2:0"), Some(Notice::Row { table: 2, row: 0 }));
        for payload in ["0:1", "-1:2", "2:-1", "3:1:4", "2:", "2:row"] {
            assert_eq!(parse(CHANNEL, payload), None);
        }
        let actor = Uuid::nil();
        assert_eq!(
            parse(data_menu::CHANNEL, &format!("{actor}:3:7")),
            Some(Notice::Menu { actor, profile: 3, table: 7 })
        );
        assert_eq!(parse(data_menu::CHANNEL, "2:1"), None);
    }

    #[test]
    fn only_the_same_user_and_active_profile_receive_preference_changes() {
        let (sender, mut changes) = broadcast::channel(4);
        let actor = Uuid::nil();
        let other = Uuid::from_u128(1);
        let mine = Notice::Menu { actor, profile: 4, table: 1 };
        sender.send(Notice::Menu { actor: other, profile: 4, table: 2 }).unwrap();
        sender.send(Notice::Menu { actor, profile: 7, table: 3 }).unwrap();
        let pending = collect(actor, 4, &mut changes, mine).unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[&1].menu);
    }

    #[test]
    fn lag_or_listener_reconnect_demands_a_full_refresh() {
        let (sender, mut changes) = broadcast::channel(2);
        let row = Notice::Row { table: 2, row: 1 };
        sender.send(Notice::Resync).unwrap();
        assert!(collect(Uuid::nil(), 1, &mut changes, row).is_none());
        for _ in 0..3 {
            sender.send(row).unwrap();
        }
        assert!(collect(Uuid::nil(), 1, &mut changes, row).is_none());
    }

    #[test]
    fn coalescing_preserves_whole_table_invalidation() {
        let mut pending = Pending::default();
        pending.add_row(12);
        pending.add_row(12);
        assert_eq!(pending.row, Some(12));
        pending.add_row(6);
        pending.add_row(7);
        assert_eq!(pending.row, Some(0));
    }
}
