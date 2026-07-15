# Internal analytics API

Analytics can be accessed either through the existing protobuf `AnalyticsService`
or directly inside the server through `server::analytics::AnalyticsRuntime`.
Both paths use the same catalog loader, DataFusion engine, limits, and query
stream. Internal code should call `AnalyticsRuntime`; it should not create a
generated gRPC client inside the server process.

## Construct and share the runtime

Construct one engine and one runtime at the application boundary:

```rust,ignore
use server::analytics::{AnalyticsEngine, AnalyticsRuntime};

let engine = AnalyticsEngine::new(&database_config).await?;
let analytics = AnalyticsRuntime::new(db_pool.clone(), engine);

let grpc_service = AnalyticsServiceImpl::new(analytics.clone());
let report_runner = ReportRunner::new(analytics.clone());
```

Clones share the DataFusion runtime environment, PostgreSQL table factory,
memory and spill configuration, and query semaphore. Do not construct a new
engine for each query.

`src/server/run.rs` follows this pattern for the protobuf service. New internal
consumers should receive a clone of that runtime from their constructor or
application state.

## Discover the SQL catalog

The catalog contains the public table and column names accepted by analytics
SQL:

```rust,ignore
let tables = analytics.catalog("default").await?;

for table in tables {
    println!("table: {}", table.table_name);
    for column in table.columns {
        println!("  {} ({})", column.display_name, column.field_type);
    }
}
```

Available system columns are `id`, `created_at`, and link columns named
`<linked_table>_id`. The engine hides physical ordinal column names and rows
whose `deleted` flag is set. Callers should only build SQL from the public
aliases returned by the catalog.

## Execute and consume Arrow batches

`execute` returns `PreparedAnalyticsQuery`, which asynchronously yields Arrow
`RecordBatch` values:

```rust,ignore
use server::analytics::{AnalyticsError, AnalyticsRuntime};

async fn totals(
    analytics: &AnalyticsRuntime,
) -> Result<(), AnalyticsError> {
    let mut query = analytics
        .execute(
            "default",
            r#"
                SELECT customer, SUM(invoice_total) AS total
                FROM invoices
                GROUP BY customer
                ORDER BY customer
            "#,
            5_000,
        )
        .await?;

    for (name, arrow_type) in query.columns() {
        println!("{name}: {arrow_type}");
    }

    while let Some(batch) = query.next_batch().await? {
        consume_batch(batch);
    }

    if query.truncated() {
        println!("the result exceeded the requested row limit");
    }
    Ok(())
}
```

The query object owns the shared query permit, so keep it alive until
consumption finishes and drop it to abandon a query. `truncated()` is
definitive after `next_batch()` returns `None`. `row_count()` reports how many
rows the caller has received.

## Controls applied to both access paths

The internal API does not expose DataFusion `SessionContext`. Every internal
and protobuf query therefore passes through the same controls:

- exactly one SQL statement;
- `SELECT`/query statements only;
- a 64 KiB SQL size limit;
- 1,000 rows when `max_rows` is zero;
- a requested maximum of 10,000 rows;
- a 30-second catalog, planning, startup, and streamed-execution timeout;
- four concurrently prepared or executing queries per shared engine;
- deleted-row filtering and public alias projection.

The stream itself enforces the row and execution limits. An internal caller
cannot accidentally bypass them by forgetting to wrap or truncate DataFusion's
raw stream.

## Errors

Catalog lookup, validation, planning, startup, and streamed execution return
`AnalyticsError`. Its variants distinguish invalid input, denied write SQL,
missing profiles, invalid catalog state, shutdown, deadlines, and internal
failures.

The internal API has no protobuf or `tonic::Status` in its return types. The
gRPC adapter maps `AnalyticsError` to the corresponding gRPC status code at the
transport boundary. Arrow batches are converted to protobuf values only in
`src/analytics/service.rs`.

## Authorization

`AnalyticsRuntime` deliberately does not authenticate or authorize. It is an
in-process application API and does not pass through the gRPC interceptor.

Code acting on behalf of a user must authorize analytics read access and any
future profile, table, or column scope before calling `catalog` or `execute`.
Trusted scheduled jobs should carry an explicit system-job context. The gRPC
adapter continues to enforce the existing analytics RBAC check before it calls
the runtime.

## Choosing an access path

Use protobuf/gRPC when the caller is another process or already communicates
through the public service. Its endpoint and messages remain unchanged.

Use `AnalyticsRuntime` for reports, exports, scheduled jobs, HTTP adapters, and
other code running in this server. This avoids a loopback network call and
avoids converting Arrow data to protobuf and back.
