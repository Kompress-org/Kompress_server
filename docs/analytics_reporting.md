# Configurable analytics reporting

## Scope and implementation status

The intended product is an administrator-configurable reporting framework embedded in
`client-gui2`. Administrators maintain datasets, dashboard layouts, filters and actions
in the database. Published dashboards run without changing application
source or recompiling the client. New framework capabilities still require development.

The current implementation includes:

- Typed reporting protobuf contracts and generated Rust bindings/descriptors.
- Profile-scoped draft storage, immutable publication versions, dataset snapshots,
  optimistic revisions, retire/restore operations, and per-user personal views.
- An authenticated reporting service registered beside the existing analytics service.
- DataFusion named parameter binding, schema validation, source-table authorization,
  lookup validation, and bounded streaming results.
- Shared authenticated client methods and Tauri commands for reporting operations.
- Typed query results preserving nulls, integer strings, decimal strings and column types.
- An ECharts adapter and a React report panel with chart/table switching, KPI display,
  row selection for actions, pagination, loading/error states and truncation notices.
- A mounted dashboard library and viewer with profile/user/server isolation, typed
  filter inputs, lookup choices, personal layouts/views, refresh, row actions and CSV export.
- Exact decimal display/sorting helpers and task-specific unit tests.

The `client-gui2` report designer provides SQL, Charts and User controls
tabs, complete definition text editing/import/export, duplication and history.
Reports can own named queries through `ReportDashboardDefinition.queries`; these
queries are saved and published atomically with the report. See
[`client-gui2/docs/report-authoring.md`](../../client-gui2/docs/report-authoring.md).

`Validate` checks a saved draft and plans its SQL against the authorized catalog
without starting a physical query or fetching result rows. Publication repeats
these checks. Only an explicit preview or viewer execution starts the query.
Draft saving accepts incomplete SQL and bindings but enforces the typed envelope,
size limit and domain enums. Strict validation remains mandatory for publication.

Build, mounted UI and server integration verification remain outstanding under
the repository's execution restrictions. Schema validation cannot establish
business correctness, row-dependent chart constraints or another user's access.

## Data and version model

`common/proto/analytics.proto` defines `ReportingService`. Definitions use schema
version 1 and contain either a dataset or a dashboard. Persisted definitions use
protobuf-generated Rust serde shapes: for example, `content: { "Dataset": ... }`,
`value: { "Decimal": "123.45" }`, and `subject: { "Role": "accountant" }`.
Enum fields use their protobuf integer discriminants. Unknown and unspecified enum
values are rejected at the boundary.

Migration `20261017213457_create_analytics_reports.sql` adds:

- `analytics_report_assets`: editable drafts, revision counters and publication pointers.
- `analytics_report_versions`: immutable definitions and dataset snapshots.
- `analytics_report_personal_views`: owner-scoped filter/layout preferences and revisions.

Draft changes do not alter the current publication. Publishing a dashboard snapshots
each referenced dataset version. An explicit version pins that dataset; version zero
selects its latest publication at dashboard publish time. Restoring an old dashboard
copies its pinned dataset versions into the new draft so that republishing retains
its original queries.

An execution names one `source`, and each has its own purposes. Any other pair
is refused:

| Source | Purposes |
| --- | --- |
| `draft_revision` | `PREVIEW`, and it requires permission to edit the report |
| `published_version` | `VIEW`, `EXPORT`, `DRILL` |
| `inline_definition` | `PREVIEW`, `EXPORT`, and it is never saved |

A changed publication requires a refresh instead of mixing an old layout with a
new definition. A draft that was saved since is refused in the same way.

`SetRetired` takes a report out of active use or back. The stored column is
`archived`. Retired reports keep their published versions.

## Query parameters and precision

Dataset SQL uses existing analytics table and column aliases. Values are supplied
through DataFusion's named parameter API, never through SQL text substitution.
Declare each placeholder and cast parameters when SQL needs an explicit type:

```sql
SELECT customer, SUM(amount) AS total
FROM invoices
WHERE invoice_date >= CAST($from_date AS DATE)
GROUP BY customer
```

This example assumes those public aliases exist in the selected profile. `from_date`
is a Date parameter. Result columns must match the dataset's declared names and types.
Chart aggregation belongs in the query; duplicate category/series rows are rejected
by the adapter instead of being silently combined or overwritten.

Integer values cross native IPC as strings. Decimal results retain their server
representation and Arrow column metadata. Only chart coordinates use approximate
JavaScript numbers. Table values, numeric sorting and exact tooltips avoid converting
exact decimals through JavaScript floating point. Display rounding does not change
source values. Currency columns require a denomination, either fixed or supplied by
another result column.

Queries retain existing analytics concurrency, timeout and row limits. The native
collector additionally limits accumulated results to 10,000 rows and 32 MiB and
requires the final stream completion message. Truncated results must remain visibly
incomplete. A KPI or gauge cannot present a truncated result as a single total.

## Authorization

Management uses `struct:analytics` / `manage`. Structural administrators create,
edit and publish reports. There are no report-specific grants or capabilities.

Published report listing and opening plan the charts' and filter lookups' queries
against the caller's readable catalog without scanning rows. Reports whose required
sources are unavailable are omitted from ordinary users' lists and cannot be opened.
Filtering, detail actions and personal layouts need no separate report permission.
Execution rechecks source access; export queries restrict the catalog to exportable
tables, and destination records retain their existing data authorization.

Viewer documents omit embedded query definitions and dataset SQL. Personal views
remain scoped to their authenticated owner and never grant management or data access.

Without DataFusion, administrators can still manage draft metadata; source access
verification, publishing and execution return an unsupported-feature response.

## Verification

The newly written artifact-free client tests can be run with:

```sh
node --test --experimental-strip-types client-gui2/src/lib/reporting/charts.test.ts client-gui2/src/lib/reporting/numbers.test.ts client-gui2/src/lib/reporting/runtime.test.ts
```

They cover exact amounts, formatting and sorting, chart families, original row
identity after sorting, null policy, duplicate categories, signed-value handling,
incomplete gauge results, exact filter/action identities, timezone defaults, obsolete
request suppression and CSV handling. They do not cover mounted React UI or server behavior.

Rust tests were added in `kompress-app/src/analytics.rs` and `server/src/reporting/`.
They have not been run: repository instructions prohibit builds and pre-existing
checks, and cache reuse for these targets/features has not been established.
The relevant test filters are `analytics::tests` for package `kompress-app` and
`reporting::` for package `server`; execution/parameter binding tests require the
existing DataFusion-enabled configuration. Use the project's existing cached
feature, profile and target selections when running them.

Database integration coverage, client type validation and end-to-end UI verification
remain necessary before completion. No migration, server, watcher or application
instance has been started by this implementation work.
