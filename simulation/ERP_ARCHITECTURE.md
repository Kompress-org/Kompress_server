# Compact ERP architecture

The simulation demonstrates the three table capabilities needed for a small
accounting ERP:

| Table | Important field | Purpose |
| --- | --- | --- |
| `accounts` | `account` (`ACCOUNT`) | Creates paths such as `1000/1` and `4000/1`. |
| `accounting` | `accounting` (`ACCOUNTING`) | Turns each row into one journal line. |
| `transactions` | ordinary fields | Keeps simple operational records. |

`accounts` is created first. The server then provisions its managed ledger tables,
which allows `accounting` to reference account paths. The bulk loader commits the
account catalogue first, then imports `accounting` and `transactions` atomically;
the API resolves accounting references against committed account rows.

Each pair of accounting rows shares a journal name. The first row posts a debit to an
`1000/*` account and the second posts an equal credit to a `4000/*` account, producing
500 balanced journals from the default 1,000 base rows. The fixture also adds
`J-LONG-30`, a single 30-line journal with 15 matching debit/credit pairs, so the
accounting table contains 1,030 rows by default. Account balances and journal data
remain server-owned; the scripts only use the public table-definition and table-data
APIs.

The profile uses EUR and the `ecb` rate source, although this compact example only
posts EUR values. `simulate_activity.sh` remains as a compatibility alias for
`seed_demo_data.sh`.
