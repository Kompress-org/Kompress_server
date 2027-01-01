//! One PostgreSQL listener per database. Only committed identifiers reach the
//! listener. Each stream filters them by active profile, actor and read grant.
use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::{
    RecordChange, RecordChangeKind, WatchRecordChangesRequest,
};
use sqlx::PgPool;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::time::Duration;
use tokio::sync::{Mutex, broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Status};
use uuid::Uuid;

use super::data_menu;
use crate::auth::{middleware, rbac};
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::db::{DatabaseContext, notices::Notices};
use crate::error::internal;

const CHANNEL: &str = "kompress_record_change";
/// The search indexer names the profile whose index caught up and the table, or
/// sends nothing when searches are ready after a start.
pub(crate) const SEARCH_CHANNEL: &str = "kompress_search_index";
const CAPACITY: usize = 512;
/// How long it tries to listen again. Then the streams end, which shows the
/// clients that they are disconnected.
const RECONNECT_LIMIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Notice {
    Resync,
    Records { table: i64, scope: ChangeScope },
    Menu { actor: Uuid, profile: i64, table: i64 },
    Indexed { profile: i64, table: i64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChangeScope {
    Row(i64),
    Table,
}

fn parse(channel: &str, payload: &str) -> Option<Notice> {
    if channel == SEARCH_CHANNEL && payload.is_empty() {
        return Some(Notice::Resync);
    }
    let (first, rest) = payload.split_once(':')?;
    let positive = |s: &str| s.parse::<i64>().ok().filter(|n| *n > 0);
    match channel {
        CHANNEL => Some(Notice::Records {
            table: positive(first)?,
            scope: if rest == "0" { ChangeScope::Table } else { ChangeScope::Row(positive(rest)?) },
        }),
        data_menu::CHANNEL => {
            let (profile, table) = rest.split_once(':')?;
            Some(Notice::Menu {
                actor: first.parse().ok()?,
                profile: positive(profile)?,
                table: positive(table)?,
            })
        }
        SEARCH_CHANNEL => Some(Notice::Indexed { profile: positive(first)?, table: positive(rest)? }),
        _ => None,
    }
}

#[derive(Default)]
pub(crate) struct RecordChanges {
    sender: Mutex<Option<broadcast::WeakSender<Notice>>>,
    stopped: CancellationToken,
}

impl RecordChanges {
    /// Ends every stream. A client can follow changes for as long as it likes,
    /// and the server could not stop until it leaves.
    pub(crate) fn stop(&self) {
        self.stopped.cancel();
    }

    async fn subscribe(&self, db: &PgPool) -> Result<broadcast::Receiver<Notice>, Status> {
        let mut current = self.sender.lock().await;
        if let Some(sender) = current.as_ref().and_then(broadcast::WeakSender::upgrade) {
            return Ok(sender.subscribe());
        }
        let mut notices = Notices::new(db, &[CHANNEL, data_menu::CHANNEL, SEARCH_CHANNEL]);
        notices.connect().await.map_err(internal)?;
        let (sender, receiver) = broadcast::channel(CAPACITY);
        *current = Some(sender.downgrade());
        let closed = db.close_event();
        tokio::spawn(async move {
            tokio::pin!(closed);
            loop {
                let next = async {
                    match notices.next().await {
                        Some(event) => Ok(parse(event.channel(), event.payload())),
                        // Listen again before reporting the gap.
                        None => tokio::time::timeout(RECONNECT_LIMIT, notices.reconnect())
                            .await
                            .map(|()| Some(Notice::Resync)),
                    }
                };
                let result = tokio::select! {
                    _ = &mut closed => break,
                    _ = sender.closed() => break,
                    result = next => result,
                };
                let Ok(notice) = result else {
                    // Closing the broadcast ends all streams. A reconnect
                    // creates a new listener before sending its first resync.
                    tracing::warn!("Record changes are not followed until a client asks again");
                    break;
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
    records: Option<ChangeScope>,
    menu: bool,
    indexed: bool,
}

impl Pending {
    // Repeated writes to one row stay targeted. A burst across several rows
    // needs just one table invalidation.
    fn add(&mut self, change: ChangeScope) {
        self.records = Some(match self.records {
            Some(previous) if previous != change => ChangeScope::Table,
            _ => change,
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
            Notice::Records { table, scope } => pending.entry(table).or_default().add(scope),
            Notice::Menu { actor: user, profile: selected, table } => {
                if actor == user && selected == profile {
                    pending.entry(table).or_default().menu = true;
                }
            }
            // Every profile has its own index, also of the shared tables.
            Notice::Indexed { profile: caught_up, table } => {
                if caught_up == profile {
                    pending.entry(table).or_default().indexed = true;
                }
            }
        }
    }
    Some(pending)
}

// A row can change what another record displays or whether it is editable
// without writing that record. Only follow readable edges, once per table.
// A child count is a display dependency, not a change to the parent's values.
// The parent can also be searched by its children, so it follows their index too.
fn expand(
    pending: &mut BTreeMap<i64, Pending>,
    readable: &HashSet<i64>,
    links: &[(i64, i64, bool)],
) {
    pending.retain(|id, _| readable.contains(id));
    let mut queue = pending.iter().filter_map(|(&id, p)| p.records.map(|_| id)).collect::<VecDeque<_>>();
    let mut outgoing = BTreeMap::<i64, Vec<i64>>::new();
    let mut counts = Vec::new();
    for &(source, target, follows) in links {
        if !readable.contains(&source) || !readable.contains(&target) { continue }
        if follows {
            outgoing.entry(source).or_default().push(target);
        } else if let Some(child) = pending.get(&source) {
            counts.push((target, child.records.is_some(), child.indexed));
        }
    }
    while let Some(source) = queue.pop_front() {
        for target in outgoing.remove(&source).unwrap_or_default() {
            let change = pending.entry(target).or_default();
            if change.records.is_none() {
                queue.push_back(target);
            }
            change.add(ChangeScope::Table);
        }
    }
    for (target, records, indexed) in counts {
        let change = pending.entry(target).or_default();
        if records { change.add(ChangeScope::Table) }
        change.indexed |= indexed;
    }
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
    let Some(mut pending) = collect(actor, profile, changes, first) else {
        *changes = changes.resubscribe();
        middleware::authenticate(pool, request).await?;
        return Ok(vec![resync()]);
    };
    if pending.is_empty() {
        return Ok(Vec::new());
    }

    let ids = pending.keys().copied().collect::<Vec<_>>();
    let changed = pending.iter().filter_map(|(&id, p)| p.records.map(|_| id)).collect::<Vec<_>>();
    // Keep the walk in the active profile. Ownership affects restrictions even
    // when an owner link is COPIED. An ordinary COPIED link ends the walk.
    // UNION deduplicates edges in cyclic LOOKUP graphs.
    let tables: Vec<(i64, String, Option<i64>, bool)> = sqlx::query_as(
        "WITH RECURSIVE direct AS (
             SELECT id FROM active_table_definitions
             WHERE id = ANY($1) AND (schema_id = $2 OR is_global)
         ), affected(id, via) AS (
             SELECT id, NULL::bigint FROM direct WHERE id = ANY($3)
             UNION
             SELECT child.id, parent.id
             FROM affected parent
             JOIN table_definition_links link ON link.linked_table_id = parent.id
             JOIN active_table_definitions child ON child.id = link.source_table_id
             JOIN table_definition_columns col ON col.id = link.column_id
             WHERE (child.schema_id = $2 OR child.is_global)
               AND (link.mode = $4 OR col.physical_name = child.lifecycle_policy->>'owner_link_column')
         ), events(id, via, follows) AS (
             SELECT id, NULL::bigint, FALSE FROM direct
             UNION ALL
             SELECT id, via, TRUE FROM affected WHERE via IS NOT NULL
             UNION ALL
             SELECT DISTINCT count_col.table_definition_id, child.id, FALSE
             FROM direct child
             JOIN table_definition_links link ON link.source_table_id = child.id
             JOIN table_definition_columns count_col ON count_col.child_link_column_id = link.column_id
             WHERE count_col.scope_schema_id IS NULL OR count_col.scope_schema_id = $2
         )
         SELECT t.id, t.table_name, e.via, e.follows
         FROM events e JOIN active_table_definitions t ON t.id = e.id
         WHERE t.schema_id = $2 OR t.is_global",
    )
    .bind(ids)
    .bind(profile)
    .bind(changed)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    if tables.is_empty() {
        return Ok(Vec::new());
    }
    middleware::authenticate(pool, request).await?;
    let role = rbac::role_of(pool, request).await?;
    let mut names = BTreeMap::new();
    let mut links = Vec::new();
    for (id, name, via, follows) in tables {
        names.insert(id, name);
        if let Some(source) = via { links.push((source, id, follows)); }
    }
    let ids = names.keys().copied().collect::<Vec<_>>();
    let readable = rbac::guard::readable_table_definitions(pool, &role, &ids).await?;
    expand(&mut pending, &readable, &links);
    let mut visible = Vec::new();
    for (id, change) in pending {
        let Some(table_name) = names.remove(&id) else { continue };
        if let Some(scope) = change.records {
            let (kind, row_id) = match scope {
                ChangeScope::Row(row) => (RecordChangeKind::Row, Some(row)),
                ChangeScope::Table => (RecordChangeKind::Table, None),
            };
            visible.push(RecordChange {
                kind: kind.into(),
                table_name: table_name.clone(),
                row_id,
            });
        }
        if change.indexed {
            visible.push(RecordChange {
                kind: RecordChangeKind::SearchIndex.into(),
                table_name: table_name.clone(),
                row_id: None,
            });
        }
        if change.menu {
            visible.push(RecordChange {
                kind: RecordChangeKind::DataMenu.into(),
                table_name,
                row_id: None,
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
    let stopped = db.record_changes.stopped.clone();
    tokio::spawn(stopped.run_until_cancelled_owned(async move {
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
    }));
    Ok(ReceiverStream::new(receiver))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::jwt::Claims;
    use crate::db::notices::break_listeners;
    use crate::tables_data::grpc::TablesDataService;
    use common::proto::kompress::tables_data::{
        tables_data_client::TablesDataClient, tables_data_server::TablesDataServer,
    };
    use tokio::time::timeout;
    use tonic::transport::{Server, server::TcpIncoming};

    const SOON: Duration = Duration::from_secs(10);

    #[sqlx::test(migrations = false)]
    async fn watchers_start_over_after_the_listener_reconnects(pool: PgPool) {
        let changes = RecordChanges::default();
        let mut watcher = changes.subscribe(&pool).await.unwrap();
        break_listeners(&pool).await;
        assert_eq!(timeout(SOON, watcher.recv()).await.unwrap(), Ok(Notice::Resync));

        sqlx::query("SELECT pg_notify($1, '2:0')").bind(CHANNEL).execute(&pool).await.unwrap();
        let change = Notice::Records { table: 2, scope: ChangeScope::Table };
        assert_eq!(timeout(SOON, watcher.recv()).await.unwrap(), Ok(change));
    }

    #[sqlx::test(migrations = false)]
    async fn an_open_stream_ends_and_lets_the_server_stop(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool).await.unwrap();
        let db = DatabaseContext::uncached(pool);
        let (indexer_tx, _commands) = mpsc::channel(1);
        let service = TablesDataServer::with_interceptor(
            TablesDataService { db_pool: db.clone(), indexer_tx },
            move |mut request: Request<()>| -> Result<Request<()>, Status> {
                request.extensions_mut().insert(Claims { sub: actor, exp: i64::MAX, iat: 0, epoch: 0 });
                Ok(request)
            },
        );
        let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let address = incoming.local_addr().unwrap();
        let stopped = db.record_changes.stopped.clone();
        let server = tokio::spawn(
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(incoming, stopped.cancelled_owned()),
        );
        let mut client = TablesDataClient::connect(format!("http://{address}")).await.unwrap();
        let request = WatchRecordChangesRequest { profile_name: "global".into() };
        let mut stream = client.watch_record_changes(request).await.unwrap().into_inner();
        let first = timeout(SOON, stream.message()).await.unwrap().unwrap().unwrap();
        assert_eq!(first.kind(), RecordChangeKind::Resync);

        db.record_changes.stop();
        assert!(timeout(SOON, stream.message()).await.unwrap().unwrap().is_none());
        timeout(SOON, server).await.unwrap().unwrap().unwrap();
    }

    #[test]
    fn only_valid_invalidation_ids_cross_the_channel() {
        assert_eq!(parse(CHANNEL, "2:0"), Some(Notice::Records { table: 2, scope: ChangeScope::Table }));
        assert_eq!(parse(CHANNEL, "2:9223372036854775807"),
            Some(Notice::Records { table: 2, scope: ChangeScope::Row(i64::MAX) }));
        for payload in ["0:1", "-1:2", "2:-1", "3:1:4", "2:", "2:row"] {
            assert_eq!(parse(CHANNEL, payload), None);
        }
        let actor = Uuid::nil();
        assert_eq!(
            parse(data_menu::CHANNEL, &format!("{actor}:3:7")),
            Some(Notice::Menu { actor, profile: 3, table: 7 })
        );
        assert_eq!(parse(data_menu::CHANNEL, "2:1"), None);
        assert_eq!(parse(SEARCH_CHANNEL, "3:7"), Some(Notice::Indexed { profile: 3, table: 7 }));
        assert_eq!(parse(SEARCH_CHANNEL, ""), Some(Notice::Resync));
        for payload in ["7", "0:7", "3:0", "3:7:1"] {
            assert_eq!(parse(SEARCH_CHANNEL, payload), None);
        }
        assert_eq!(parse(CHANNEL, ""), None);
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
    fn a_shared_table_is_searched_again_only_when_the_index_of_the_active_profile_caught_up() {
        let (sender, mut changes) = broadcast::channel(4);
        let other = Notice::Indexed { profile: 7, table: 1 };
        assert!(collect(Uuid::nil(), 4, &mut changes, other).unwrap().is_empty());
        sender.send(other).unwrap();
        sender.send(Notice::Indexed { profile: 4, table: 1 }).unwrap();
        let pending = collect(Uuid::nil(), 4, &mut changes, other).unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[&1].indexed);
        assert_eq!(pending[&1].records, None);
    }

    #[test]
    fn lag_or_listener_reconnect_demands_a_full_refresh() {
        let (sender, mut changes) = broadcast::channel(2);
        let row = Notice::Records { table: 2, scope: ChangeScope::Row(1) };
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
        pending.add(ChangeScope::Row(12));
        pending.add(ChangeScope::Row(12));
        assert_eq!(pending.records, Some(ChangeScope::Row(12)));
        pending.add(ChangeScope::Row(6));
        pending.add(ChangeScope::Row(7));
        assert_eq!(pending.records, Some(ChangeScope::Table));
    }

    #[test]
    fn ownership_and_lookup_refresh_is_recursive_and_stops_at_unreadable_tables() {
        let mut pending = BTreeMap::<i64, Pending>::new();
        pending.entry(1).or_default().add(ChangeScope::Row(45));
        pending.entry(2).or_default().menu = true;
        pending.entry(6).or_default().menu = true;
        let links = [
            (1, 2, true), (2, 3, true), (3, 2, true), // Live links may form a cycle.
            (1, 4, true), (4, 5, true), (6, 7, true),
        ];
        expand(&mut pending, &HashSet::from([1, 2, 3, 5, 6, 7]), &links);
        assert_eq!(pending.keys().copied().collect::<Vec<_>>(), [1, 2, 3, 6]);
        assert_eq!(pending[&1].records, Some(ChangeScope::Row(45)));
        assert_eq!(pending[&2].records, Some(ChangeScope::Table));
        assert!(pending[&2].menu);
        assert_eq!(pending[&3].records, Some(ChangeScope::Table));
        assert_eq!(pending[&6].records, None);
    }

    #[test]
    fn refreshing_a_parent_count_does_not_reload_siblings_or_block_a_live_path() {
        let mut pending = BTreeMap::<i64, Pending>::new();
        pending.entry(1).or_default().add(ChangeScope::Row(4));
        let links = [(1, 2, false), (2, 3, true), (1, 4, false), (1, 4, true), (4, 5, true)];
        expand(&mut pending, &HashSet::from([1, 2, 3, 4, 5]), &links);
        assert_eq!(pending.keys().copied().collect::<Vec<_>>(), [1, 2, 4, 5]);
        assert_eq!(pending[&2].records, Some(ChangeScope::Table));
        assert_eq!(pending[&5].records, Some(ChangeScope::Table));
        assert!(pending.values().all(|change| !change.indexed));
    }

    #[test]
    fn an_index_that_caught_up_reaches_the_counting_parent_and_reloads_no_record() {
        let mut pending = BTreeMap::<i64, Pending>::new();
        pending.entry(1).or_default().indexed = true;
        pending.entry(6).or_default().indexed = true;
        // Dependents that read this table live are indexed, and announced, on their own.
        let links = [(1, 2, false), (1, 3, true), (1, 4, false), (6, 2, false)];
        expand(&mut pending, &HashSet::from([1, 2, 3]), &links);
        assert_eq!(pending.keys().copied().collect::<Vec<_>>(), [1, 2]);
        assert!(pending.values().all(|change| change.indexed && change.records.is_none()));
    }
}
