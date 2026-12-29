# Table read-plan cache

The server retains up to 256 table read plans for its database pool. A plan holds
column mappings, temporal types, display columns, linked-table identities,
accounting bindings, option aliases and compiled live/frozen SQL sources from
`catalog::shared::link_paths`. Linked values need no stored views or functions.
Row values, linked-row versions,
permissions and timezone-formatted output are still read or computed per request.

`run_server` constructs one `DatabaseContext` owning the SQL pool and read-plan
cache, then clones it into the table-data and table-definition services. Clones
share the same cache and schema gate. There is no global cache registry, pool
lookup, or dependency on connection-options pointer identity.

Row-read and schema-write operation APIs take `&DatabaseContext`. Construct the
context once per database and pass clones to all such callers. SQL-only services
can borrow `context.pool()` or clone that raw pool. Creating a second context
around the same pool creates independent coordination state and must not be
used to split readers from schema writers.

This implementation assumes one server process and one authoritative context
for schema writes. External schema writers, migrations on a live database, or
multiple server processes are not coordinated by this cache. Use
`DatabaseContext::uncached(pool)` for callers that cannot satisfy that assumption.
Test fixtures that directly mutate schema metadata use uncached contexts; cache
regression tests explicitly construct cached contexts.

## Reads and capacity

Direct, historical, last-row, adjacent-row and positional reads acquire the
shared schema gate before resolving table names. They retain it through plan
construction and row loading, including linked rows. A plan is shared through
`Arc`; concurrent misses for a retained entry share one `OnceCell` initializer.
No cache-map lock is held during database queries.

When full, the cache evicts the least recently used idle entry. If every entry
is in use, an additional read builds its plan without retaining it. This bounds
retained entries without blocking unrelated tables behind a slow initializer.
Failed builds are not retained; cancellation releases the initializer for retry.

## Schema writes

Every transaction that changes plan metadata must:

1. Call `begin_schema_change(&pool)` before starting its SQL transaction.
2. Perform the transaction's metadata and physical schema changes.
3. Commit with `schema_change.commit(tx)` instead of `tx.commit()`.

## Blueprint imports and profile copies

After authorization and input validation, a setup takes its turn and announces
the pause to open windows. The server queues new requests before authentication,
so they hold no connections. Sign-in, session management, health, reflection and
notification streams remain available. Running requests finish first so they can
still use background workers. Then background workers finish their current step.
If draining both takes more than two minutes, the setup ends before changing data.
Time spent waiting for a previous setup does not count towards this limit.

The pause covers module migrations and all transaction attempts. Each attempt
takes the plan gate in `begin_setup(db, &working)` before `setup.transaction()`.
Ordinary saves and reads use the same `read(db)` guard. The usual five-second
lock limit applies until `wait_long_for_locks` allows up to fifteen minutes per
lock for a backup or another server. `commit_setup` settles live results and
commits under the gate already held.

If the setup is abandoned, the server asks PostgreSQL to cancel its transaction
every second until it disappears or the pool closes. Cancellation can keep the
server paused for at most a minute. Once commit starts, the commit task keeps
the pause until it finishes, even if the request goes away.

## Invalidation

The write guard excludes plan readers. Commit clears all entries, including
plans referencing renamed or otherwise changed target tables. Since old reads
and builders have already finished, they cannot repopulate stale entries.
Rollback before committing leaves cached plans intact.

Commit runs in a task that retains the guard even if its caller disconnects.
Invalidation happens before sending COMMIT while readers are excluded. If commit
fails or panics, its outcome may be ambiguous; retention is disabled for the
remaining context lifetime and reads continue uncached. A restart creates
a fresh cache. This deliberately also invalidates on a failed commit attempt.

The integrated boundaries include table creation/deletion, column addition and
removal, table/column renaming, display and option-alias changes, requiredness,
visibility, indexes, linked projections, managed table creation, profile copy
and deletion, and blueprint import. Accounting and other managed metadata are
created inside these guarded table-definition transactions. New mutation paths
must follow the same protocol, including callers of transaction-level helpers.

## Verification

Trace logs report cache hits/misses; debug logs report plan build duration and
schema invalidation. These allow comparison of metadata query activity and warm
navigation latency without caching user data.

The new unit tests are in `catalog::shared::read_plan_cache::tests`. Database regression
coverage was added to:

- `changes_row_display_columns_after_rows_have_been_stored`: warm reads,
  committed display changes, and rejection of a stale edit.
- `profile_table_links_are_versioned_and_require_archiving_too`: sharing plans
  across unrestricted/restricted reads, target display changes, and continued
  access to the correct saved/current row versions.

Run these with the existing cached server test package, features, profile and
target directory. No tests or builds were run during implementation because
reuse of that exact artifact configuration was not established.
