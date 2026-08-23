# ECB reference rates and conversion evidence

## Purpose

This subsystem imports official ECB euro reference rates into PostgreSQL and
uses only the local immutable observations when converting foreign money to
EUR. Transaction processing never calls ECB over the network.

The ECB API exists for manual visual verification before and after posting. A
client can preview the exact conversion the backend would currently perform,
then later inspect the immutable evidence recorded for a committed money cell.

## Stored data

`exchange_rate_import_batches` is the provider-neutral audit record for synchronization attempts. An
successful batch proves that the complete requested range was fetched and
validated through `verified_through_date`. A failed request or invalid payload
creates a failed batch and never advances coverage.

`official_direct_rate_observations` stores immutable normalized ECB observations as:

```text
publication date + currency + exact units per EUR
```

For example, `USD = 1.18` means `1 EUR = 1.18 USD`. Values use exact decimal
storage, not binary floating point. Identical observations are skipped.
Genuine ECB corrections create new observations; old observations remain
available to evidence that already references them.

Currency text is parsed at the API, ECB payload, and PostgreSQL boundaries.
Inside the ECB domain, currencies are represented by
`rusty_money::iso::Currency`. Codes missing from that ISO table are rejected;
arbitrary three-letter strings cannot enter conversion logic. Unsupported
series in an otherwise valid ECB fixture are not imported. API currency codes
must use their canonical uppercase ISO spelling and are never normalized.

`ecb_conversion_evidence` connects a conversion to:

- its original amount and currency;
- its unrounded EUR result;
- the conversion context and accounting date;
- the exact immutable ECB observation;
- the dynamic table definition, record id, committed row revision, and stable
  physical money column.

Evidence is append-only. A EUR input can be recorded with
`determination_method = already_eur` and no rate observation.

## Synchronization

Server startup launches a background synchronization. On a new database it
loads only the recent 90-day window. Existing installations re-download a
90-day overlap so that ECB corrections can be detected. It retries transient
failures and runs daily after the 17:00 `Europe/Bratislava` cutoff.

Manual recent synchronization:

```bash
cargo run -- sync-ecb
```

Manual full history from 4 January 1999:

```bash
cargo run -- backfill-ecb
```

Both commands use the same parser, advisory lock, transaction, correction,
and idempotency rules as the background importer.

## Rate selection

An ordinary transaction dated `D` requires the currency observation from the
exact latest TARGET publication date before `D`. Monday normally uses Friday.
If Friday is a TARGET closing day, the calendar selects the exact preceding
TARGET publication day. A successful import batch must explicitly cover that
publication date. A later disjoint batch does not count as coverage. Missing
coverage or a currency missing from the expected fixture stops the conversion;
no older currency observation is used.

A financial-statement or decisive-date conversion requires the exact latest
TARGET publication date on or before `D`.

## Custom rates

A profile may convert a posting at a rate it enters itself instead of the
official one. Those rates live in `custom_exchange_rates`, a per-profile table
provisioned with the accounting bundle and written through the ordinary data
API. Its columns are
`rate_date`, `currency`, `units_per_eur` and `note`, quoted exactly the way an
ECB observation is: `USD = 1.10` means `1 EUR = 1.10 USD`.

### Entering a rate does not apply it

A rate in the table is *available*, not *in force*. `PostJournal` converts at the
ECB reference rate unless it sets `use_custom_rate`, and so does
`PreviewEcbConversion`. Entering a rate therefore never re-prices a posting that
did not ask for it, and several accounting cases on the same day can be
converted differently on purpose: one at the official rate, the next at the
profile's own.

The default is the official rate in every direction. A conversion that requests
nothing needs no rate table and no configured profile at all.

### Which day a request may ask for

Selection happens at the publication date derived above, and only there. A row
entered for Friday therefore serves Monday's accounting cases. A Tuesday case is
entitled to Monday's publication, so it cannot reach back to that Friday row; a
profile that wants Tuesday converted by hand enters a Monday row. A rate entered
for a day that is not a TARGET publication date can never be asked for.

Asking for the profile's rate has three outcomes:

- a row exists for the required date and currency, and is used without consulting
  ECB at all;
- no row exists for that date and currency, which is refused;
- the profile does not exist, or exists without a rate table, which is reported
  as a configuration fault.

The second and third are deliberately not fallbacks. Quietly converting at the
official rate after a posting asked for a different one would produce a figure
nobody can distinguish from an intended one, and would hide both a missing rate
and a missing table.

A custom rate does not require ECB coverage of that date, because the user
supplied the figure themselves. Euro amounts are exempt from all of this: they
are not converted, so neither the request nor the configuration can change their
outcome, and neither may make them fail.

At most one active row may exist per date and currency. Soft-deleting a row
withdraws it from what a posting may ask for; it does not disturb conversions
already posted.

Evidence records `determination_method = custom_rate` together with the applied
`rate_date` and `units_per_eur`, and identifies the row through
`custom_rate_table_definition_id`, `custom_rate_record_id`,
`custom_rate_row_revision`, and a copy of its note. The row itself stays
editable, so the applied figures are copied into evidence rather than followed by
reference: editing a rate never rewrites what was already posted.

The table is a system table, so it cannot be dropped, renamed, or given extra
columns, and scripts and validation rules cannot target it. Its rows, however,
are ordinary user data.

Foreign-to-EUR arithmetic uses checked exact-decimal division:

```text
foreign amount / units per EUR = EUR amount
```

The conversion subsystem does not round. User-selected money-column rounding,
when configured, remains a later and separate operation.

## ECB client API

The contract lives in `common/proto/ecb.proto`, separate from table row APIs.
Both endpoints are authenticated and read local data only. They do not import
rates, trigger synchronization, or change table data.

### Preview before commit

The preview endpoint is:

```text
komp_ac.ecb.EcbService/PreviewEcbConversion
```

It accepts an exact decimal amount, a three-letter currency code, accounting
context, conversion basis date, the profile whose rates apply, and which rate to use. It
calls the ECB-only `convert_to_eur` path by default and the separate
`convert_to_eur_with_custom_rate` path only when requested. It performs no
rounding and writes no conversion evidence. Preview with the same
`use_custom_rate` the posting will send, or it describes a conversion that will
not happen.

Example ordinary-transaction preview:

```bash
grpcurl -plaintext \
  -H 'authorization: Bearer TOKEN' \
  -d '{
    "profileName": "default",
    "useCustomRate": false,
    "originalAmount": "100",
    "originalCurrency": "USD",
    "conversionContext": "ECB_CONVERSION_CONTEXT_ORDINARY_TRANSACTION",
    "anchorDate": "2026-07-06"
  }' \
  localhost:50051 \
  komp_ac.ecb.EcbService/PreviewEcbConversion
```

The response contains the unrounded EUR result and the exact observation that
would be used now: publication date, units per EUR, observation ID and hashes,
fetch time, import batch, and ECB endpoint. For EUR input, the amount passes
through unchanged and observation fields are empty.

A preview is not a reservation. Posting must run the same conversion again in
its database transaction and save its returned evidence. With unchanged inputs
and local observations the result is identical; if an ECB correction is
imported between preview and commit, the committed evidence truthfully records
the observation actually used.

### Inspect committed history

The history endpoint is:

```text
komp_ac.ecb.EcbService/ListEcbConversionEvidence
```

It accepts the logical profile, table, row id, and current display name of a
money column. The server resolves the display name to the stable physical
column name used by evidence, then returns immutable evidence newest first.

Example request:

```bash
grpcurl -plaintext \
  -H 'authorization: Bearer TOKEN' \
  -d '{
    "profileName": "default",
    "tableName": "invoice",
    "recordId": "42",
    "columnName": "total_eur",
    "limit": 100
  }' \
  localhost:50051 \
  komp_ac.ecb.EcbService/ListEcbConversionEvidence
```

`has_exchange` is true when at least one evidence row for that cell used an
ECB observation. `evidence` contains the original and EUR amounts, context,
conversion basis date, committed `row_revision`, rate date, units per EUR, observation
and payload hashes, import batch, ECB endpoint, and timestamps. Decimal amounts
and dates are returned as strings to preserve their exact representation.

The default page size is 100 and the maximum is 500. When `has_more` is true,
send the last returned `evidence_id` as `before_evidence_id`.

An empty response does not cause a conversion to be inferred or reconstructed.
Evidence must be written by the conversion-producing backend workflow using
`save_conversion_evidence_in_transaction` in the same transaction as the
posted value. This is especially important for script integrations: the script
execution path must explicitly persist the returned `EurConversion`; this read
API only exposes evidence that was actually recorded.
