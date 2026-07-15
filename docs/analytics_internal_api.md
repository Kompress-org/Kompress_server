# Future internal analytics API

> **Status:** design marker only. The facade and domain error described below are
> not implemented. Analytics is currently exposed through gRPC.

## Why this boundary exists

The current analytics path is:

```text
AnalyticsServiceImpl
    -> load_profile_catalog
    -> AnalyticsEngine::prepare_query
    -> Arrow RecordBatch stream
    -> gRPC protobuf batches
```

DataFusion is already isolated from the gRPC serialization step. The useful
internal result is `PreparedAnalyticsQuery`, which contains a
`SendableRecordBatchStream`. An in-process report, export, scheduled job, or
HTTP handler should consume that Arrow stream directly. It should not create a
generated gRPC client or convert the data to protobuf and back.

## Proposed shape

Add an application-level facade, for example
`src/analytics/runtime.rs`, which owns a `PgPool` and an `AnalyticsEngine`.
Names below are illustrative and deliberately do not exist yet:

```rust,ignore
pub struct AnalyticsRuntime {
    pool: PgPool,
    engine: AnalyticsEngine,
}

impl AnalyticsRuntime {
    pub async fn execute(
        &self,
        profile_name: &str,
        sql: &str,
        requested_max_rows: u32,
    ) -> Result<PreparedAnalyticsQuery, AnalyticsError>;
}
```

`execute` should load the runtime table catalog with
`load_profile_catalog`, then delegate to `AnalyticsEngine::prepare_query`.
The two calls at the start of
`AnalyticsServiceImpl::execute_analytics_query` show the orchestration that
should move into this facade; the authorization and protobuf streaming stay in
the gRPC adapter.
The facade is the internal application API; `SessionContext`, the PostgreSQL
table factory, and physical table names should remain implementation details.

For small, bounded results, a separate convenience method may collect record
batches. The streaming method should remain the default for exports and large
reports so that the application does not load an entire result into memory.

## Required refactor before exposing it

`load_profile_catalog` and `AnalyticsEngine::prepare_query` currently return
`tonic::Status`. Move those failures to an analytics-domain error such as
`AnalyticsError`. Then:

- the internal facade returns `AnalyticsError`;
- `AnalyticsServiceImpl` maps `AnalyticsError` to `tonic::Status`;
- another transport, background job, or report runner can map the same error
  without depending on tonic.

Keep SQL validation, maximum-row enforcement, timeout handling, and the shared
query semaphore inside the engine/facade. Internal entry points must not bypass
those controls by exposing a raw DataFusion `SessionContext`.

## Startup and sharing

Construct one `AnalyticsEngine` during server startup in `src/server/run.rs`.
Clone the engine into both `AnalyticsServiceImpl` and any future internal
facade. Its clone shares the DataFusion runtime, PostgreSQL factory, and query
semaphore; do not construct a new engine for every request or job.

`PreparedAnalyticsQuery` owns the semaphore permit for the lifetime of its
stream. An internal consumer must keep the prepared query alive until it has
finished reading or deliberately abandoned the stream.

## Authorization boundary

Calling the facade in-process does not pass through the gRPC interceptor.
User-triggered internal calls must therefore authorize the requested profile
and any applicable table or column scope before calling `execute`. Trusted
system jobs should carry an explicit system-job context rather than implicitly
behaving as an end user.

Alias rewriting and the logical `0..n` column layout remain inside the existing
catalog/engine path. Internal callers should submit the same public alias-based
SQL as gRPC callers and must not depend on physical column names.

## Intended consumers

- server-side exports and generated reports;
- scheduled analytics jobs;
- an HTTP/REST adapter in addition to gRPC;
- application features that need Arrow `RecordBatch` values directly.

The gRPC service remains a transport adapter over the same engine. Its protobuf
row conversion should stay in the gRPC layer unless a transport-neutral result
conversion is later needed by more than one adapter.
