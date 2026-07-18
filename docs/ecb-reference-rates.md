# ECB reference rates and conversion evidence

## Purpose

This subsystem imports official ECB euro reference rates into PostgreSQL and
uses only the local immutable observations when converting foreign money to
EUR. Transaction processing never calls ECB over the network.

The conversion-evidence API exists for manual visual verification. It lets a
client show whether a particular money cell has recorded ECB conversion
history and show the exact observation selected for each recorded conversion.
The API does not calculate, repeat, or validate the monetary conversion.

## Stored data

`ecb_import_batches` is the audit record for synchronization attempts. A
successful batch proves that the complete requested range was fetched and
validated through `verified_through_date`. A failed request or invalid payload
creates a failed batch and never advances coverage.

`ecb_reference_rate_observations` stores immutable ECB observations as:

```text
publication date + currency + exact units per EUR
```

For example, `USD = 1.18` means `1 EUR = 1.18 USD`. Values use exact decimal
storage, not binary floating point. Identical observations are skipped.
Genuine ECB corrections create new observations; old observations remain
available to evidence that already references them.

`ecb_conversion_evidence` connects a conversion to:

- its original amount and currency;
- its unrounded EUR result;
- the conversion context and accounting date;
- the exact immutable ECB observation;
- the dynamic table definition, record id, and stable physical money column.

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
TARGET publication day. Missing coverage or a currency missing from that
expected fixture stops the conversion; no older currency observation is used.

A financial-statement or decisive-date conversion requires the exact latest
TARGET publication date on or before `D`.

Foreign-to-EUR arithmetic is performed through `rusty_money::Money::div`:

```text
foreign amount / units per EUR = EUR amount
```

The conversion subsystem does not round. User-selected money-column rounding,
when configured, remains a later and separate operation.

## Conversion evidence API

The authenticated gRPC endpoint is:

```text
komp_ac.ecb.EcbService/ListEcbConversionEvidence
```

Its contract lives in `common/proto/ecb.proto`, separate from table row APIs.
This is a read-only audit service; it does not import rates, trigger a sync, or
change table data.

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
anchor date, rate date, units per EUR, observation and payload hashes, import
batch, ECB endpoint, and timestamps. Decimal amounts and dates are returned as
strings to preserve their exact representation.

The default page size is 100 and the maximum is 500. When `has_more` is true,
send the last returned `evidence_id` as `before_evidence_id`.

An empty response does not cause a conversion to be inferred or reconstructed.
Evidence must be written by the conversion-producing backend workflow using
`save_conversion_evidence_in_transaction` in the same transaction as the
posted value. This is especially important for script integrations: the script
execution path must explicitly persist the returned `EurConversion`; this read
API only exposes evidence that was actually recorded.
