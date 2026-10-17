# Exchange rates

```text
exchange_rates/
├── rates/          Quotes, conversion rules, source registry, and observation lookup
├── application/    APIs, profile configuration, persistence, and capability integration
├── ecb/            ECB publication calendar, ingestion, observations, and provider
├── mod.rs
└── README.md
```

## Rates

The rate layer does not import application services, capability selection, or
ECB implementation code. It defines `DirectRateSource`; startup installs the
compiled providers through `install_sources`.

| File | Responsibility |
| --- | --- |
| `currency.rs` | Validated ISO currency codes |
| `quote.rs` | Bilateral quote validation and exact arithmetic |
| `models.rs` | Conversion contexts, observations, results, and errors |
| `source.rs` | Direct source interface and request type |
| `registry.rs` | Installed providers and deterministic discovery |
| `selection.rs` | Resolve API selection rules using the basis date |
| `conversion.rs` | Obtain and validate an official observation, then convert |
| `custom.rs` | Resolve physical custom-rate columns, load saved observations, and convert |

Observation lookup uses the caller's database connection. There are no chained
rates, pivot currencies, or triangulation rules.

## Application

`capability.rs` connects module lifecycle hooks to profile and custom-table
handling. `service.rs` implements the platform's `CurrencyConversion` interface.
`conversion.rs` coordinates profile currency/source lookup and delegates to the
rate engines. It also owns the public conversion wrappers and their module
availability checks.

`options.rs` translates posting options or closing policy into the existing
protocol selection. `rates/selection.rs` applies the conversion's basis date and
selection rules. Their parsing, validation order, accepted inputs, and diagnostic
messages are preserved from before the directory reorganization.

`settings.rs` prepares profile source configuration for profile creation and
blueprints. `currency_sources.rs` validates ordinary record writes to
`currency_rate_sources`: the source must be registered and publish a direct quote
for the profile's accounting currency, and every currency with active sources keeps
exactly one default. The first source of a currency becomes its default, marking
another source as default releases the previous one, and the default cannot be
removed while other sources for its currency remain. Enabled sources are the
distinct sources of active rows. Conversions store the source they used, so editing
sources never changes recorded history.
`settings_read.rs` resolves effective sources, checks currency coverage, and reads
settings. Profile settings load currency sources and coverage in one batched query,
preserving currency/source ordering.
`profile.rs` handles copy and provisioning; `blueprint.rs` handles
portable settings. `availability.rs` contains module availability checks.

`create_table.rs` creates the managed custom-rate table. `custom_table.rs` owns
its constraints and input validation. Public aliases still resolve to physical
row keys through `ColumnNames` before validation. `storage.rs` persists conversion
history, and `evidence.rs` reads that history. `grpc.rs` and `preview.rs` expose the
request endpoints.

## Storage and catalog

| Category | Tables |
| --- | --- |
| Migration-backed editable exposure | `custom_exchange_rates`, `currency_rate_sources`, shared storage scoped to each profile |
| Shared migrations with profile-scoped, read-only catalog exposure | `currency_conversions`, `currency_conversion_metadata` |
| Shared migrations with global read-only catalog exposure | `official_direct_rate_observations`, `exchange_rate_import_batches` |
| Internal migrations only | `exchange_rate_coverage` |

`application/tables.rs` declares the exposed columns. Startup registers the global
library once; profile activation registers custom rates, currency sources and the
two conversion catalogs. All four tables store `schema_id`, and catalog sources
filter on the owning profile. The custom-rate creation endpoint returns the registered catalog
ID and reports `created: false` when it already exists. The conversion-to-metadata link resolves through the same profile's
catalog and ordinary table permissions. Raw import payloads remain internal.

The conversion service inserts both records in its caller's transaction. Actor
IDs are stored as UUIDs; amounts retain unconstrained NUMERIC precision, and usage,
selection, and provider evidence are stored as JSONB. Generic catalog reads expose
UUID and JSON values as text. Conversion records and metadata are immutable.
Catalog search tracking schedules indexing automatically on module writes.

The original reference-rate migration now creates these conversion tables instead
of the unused `exchange_rate_conversion_evidence` table. There is no compatibility
or data-transfer layer for existing per-profile conversion storage; this migration
layout requires a fresh database. Settings APIs, custom-rate writes, and rate
calculation continue to use their existing workflows.

Old saved blueprints containing the six dynamic custom-rate columns are converted
at the import boundary to module-table configuration. Presentation, option aliases,
and validation settings are retained. Scripts and custom storage changes require a
field-specific guided transition; the original blueprint is never rewritten. This
does not migrate data from existing per-profile SQL tables.

## ECB

The existing flat ECB layout keeps fetching, parsing, observation storage,
publication calendars, scheduling, status, and provider behavior in separate
files. Provider registration remains the application's startup responsibility.

## Verification

Run `make test_unit` and `make test` from the server directory with the configured
test environment. Relevant coverage includes the exchange-rate library tests,
`tests/exchange_rates`, `tests/ecb`, capability configuration and blueprint tests,
and accounting posting/valuation tests. The existing option tests cover protocol validation and closing-policy translation.
The architecture checks also enforce the dependency boundary around `rates/`.

The regression `exchange_rate_catalogs_scope_conversions_and_expose_global_rates`
in `tests/module_table_registration.rs` covers production conversion recording,
profile isolation, metadata-link reads, grants, transaction rollback, global
observations and import status, rejected generic writes, and stable catalog IDs
across startup. Also run `capabilities::storage_contract_tests::exchange_rates`,
`capabilities::configuration_tests`, `catalog::module_tables::exposure::tests`, and
`db::migrations::tests` against a fresh test database.
