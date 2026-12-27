# Direct exchange rates and ECB observations

## Architecture

The accounting application depends on the provider-neutral `exchange_rates`
module. A compiled provider implements `DirectRateSource` and owns its network
client, parser, publication calendar, importer, observation validation, and
status reporting in its own directory. ECB is the first implementation under
`exchange_rates/ecb`.

A provider declares support for an exact accounting/foreign currency pair.
The core never assumes EUR, an ECB publication calendar, or a daily publication
frequency. A future provider that publishes a rare African currency once per
month implements its monthly date rule and repository in its own provider
directory; accounting posting does not change.

Every conversion uses exactly one bilateral observation:

```text
accounting amount = foreign amount * accounting units / foreign units
```

For the ECB quote `1 EUR = 24.153 CZK`, the stored sides are
`accounting_units = 1` and `foreign_units = 24.153`; therefore
`2415.30 CZK = 100 EUR`. There is no pivot, triangulation, route search, or
rate chaining, and the conversion subsystem performs no rounding.

## Profile configuration

`schemas.accounting_currency` is an immutable profile fundamental. Rate
providers are not stored as a single profile field. Configuration uses three
append-only relations:

- `profile_enabled_rate_sources` records every provider enabled for a profile;
- `profile_foreign_currency_sources` binds any number of providers to each
  foreign currency;
- `profile_foreign_currency_source_defaults` records the default-provider
  selection history. The newest row is the current default.

This permits one profile to use ECB for ordinary EUR/USD conversion and a
different provider for EUR/XOF, or to retain both providers for EUR/USD. Adding
the first provider for a currency makes it the default. Adding another provider
does not change the default unless `make_default` is requested. Neither a
binding nor a default-history row is updated or deleted.

Direct mutation of these configuration rows is rejected by database triggers.
They may be removed only by the foreign-key cascade of an authorized profile
deletion. The table-definition service permits that final profile cleanup only
for the superadmin; deleting the final user table as another structural user
leaves the empty profile and its rate configuration in place.

An account may use the accounting currency without a rate binding. A foreign
currency must have at least one valid direct provider binding. Posting uses the
current default unless `ExchangeRateSelection.rate_source_id` selects
another enabled provider for that currency. A non-default selection requires a
reason, and the selected provider, reason, and user are copied into immutable
conversion evidence.

Copying a profile copies its accounting currency, enabled providers, currency
bindings, and default history, but no accounting data.

## Coverage and importing

Coverage is tracked by `(source_id, accounting_currency, foreign_currency)`.
Adding a new binding creates a pending coverage request. The provider's own
importer is responsible for completing it according to that provider's history
and publication rules. Existing complete shared coverage makes a binding
available immediately; otherwise posting refuses to use it until coverage is
complete.

`rate_imports` is the provider-neutral immutable audit record
for synchronization attempts. `official_rates` stores
normalized, immutable two-sided quotes. Identical observations are skipped;
an official correction appends a new observation and never changes evidence
that already references an older one.

The ECB importer fetches and validates the complete official fixture but only
retains observations for pairs currently bound to ECB. ECB publishes EUR-based
quotes, so the ECB implementation accepts only an EUR accounting side. That
constraint exists inside `exchange_rates/ecb`, not in the generic core or SQL
migrations.

ECB startup synchronization loads recent history and refreshes an overlap so
corrections can be detected. The importer also runs daily at 17:00 Bratislava
time, and right after a currency is added or the module is switched on. Manual
commands remain available:

```bash
cargo run -- sync-ecb
cargo run -- backfill-ecb
```

## Provider-specific date rules

The selected provider derives the required observation date. ECB applies these
rules:

- ordinary transaction: latest ECB publication strictly before the basis date;
- closing valuation: latest ECB publication on or before the basis date;
- explicit publication date: the requested publication date, with a reason.

ECB's TARGET calendar handles weekends and closing days. Another provider may
implement weekly or monthly publication dates without adding a branch to the
generic selection or accounting code.

Saved custom and manual rates remain exceptional per-event choices. They use
the selected direct pair and its provider's required date semantics. A missing
requested custom rate never silently falls back to an official observation.

## API and evidence

The provider-neutral contract is `common/proto/exchange_rates.proto`:

- `GetProfileExchangeRateSettings` lists the immutable accounting currency,
  enabled providers, each foreign currency's bindings, its default, and
  provider-specific coverage;
- `AddProfileCurrencySource` appends a currency/provider binding and can append
  a new default selection;
- `PreviewDirectConversion` previews the exact unrounded result without writing
  evidence;
- `ListConversionEvidence` retrieves committed immutable evidence.

Profile creation still accepts one initial provider plus a list of initial
currencies as a convenience. It creates ordinary bindings; it does not create a
single-provider profile restriction. More providers and currencies can be
appended afterward.

One converted posting creates one evidence row in the same transaction as the
journal line. It records original and accounting amounts and currencies, both
exact quote sides, rate date, provider ID, official/custom/manual provenance,
date rule or override, selection reason, and selecting user. Same-currency
postings are unchanged and create no conversion evidence.
