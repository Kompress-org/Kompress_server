# Future multi-client computed refresh

## Current boundary

The server is authoritative when a mutation recomputes stored script columns. The client uses
`HydrateScriptDependencies` to fetch a complete dependency snapshot: related columns and related
aggregates are read through SQLx in one read-only PostgreSQL snapshot. The client then runs the
same Steel expression for the displayed form. There is intentionally no polling.

Insert, update and delete responses include every row changed by backend script propagation and
its committed `row_revision`. The initiating client passes those identities and revisions to
`schedule_recomputed_row_refreshes`, which refreshes matching open editor instances immediately.
Multi-client delivery should reuse that client entry point.

## Add server-pushed invalidation later

Add a server-streaming subscription for row changes. The event should invalidate a row; it should
not carry aggregate values or duplicate the SQLx/Steel calculation.

Suggested event payload:

```text
profile_name
table_name
row_id
revision
```

Publish events only after the database transaction commits. Include the directly mutated row and
every `ChangedRow` returned by `propagate_derived_changes`, then deduplicate by
`(profile_name, table_name, row_id)`. Publishing before commit can make a client hydrate data that
is later rolled back.

The subscription must apply the same profile/table authorization as normal reads.

## Client handling

Keep one subscription per server connection. When an event identifies the row currently displayed
by an editor:

1. Coalesce duplicate events for that row during a short UI-cycle window.
2. Ignore an event when its revision is not newer than the last applied revision for that row.
3. Pass the event row to `schedule_recomputed_row_refreshes`, which calls the existing
   `schedule_full_computed_refresh_for_instance_with_revision` path for matching editors.
4. That path calls `HydrateScriptDependencies`, replaces the typed dependency cache, reruns Steel
   and redraws only if the displayed values changed.

An event for a related row does not need graph information. Backend propagation already identifies
and recomputes every affected owner row, so the server publishes those owner row identities too.

On subscription start or reconnect, rehydrate every currently displayed scripted form once. This
closes the gap where events may have occurred while the client was disconnected.

## Delivery levels

The first implementation can use an in-memory broadcast channel after commit. It provides live
updates while clients are connected; reconnect hydration restores current displayed values after a
disconnect.

If guaranteed replay becomes necessary, replace the publisher with a transactional outbox:

1. Insert the row-change event in the same database transaction as the mutation.
2. A dispatcher publishes committed outbox rows to subscribers.
3. Clients resume from their last acknowledged revision.
4. Retain events until the required replay window has passed.

The client refresh path and `HydrateScriptDependencies` do not change when moving from broadcast
to an outbox.
