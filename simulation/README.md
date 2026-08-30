# Compact ERP simulation

This fixture creates three user tables in the `slovakia_demo` profile:

- `accounts` — an `account` column plus a label and category;
- `accounting` — an `accounting` column plus a document type and note;
- `transactions` — ordinary date, text, money, and status fields.

Run it with the server running on `localhost:50051`:

```bash
bash simulation/run_simulation.sh
```

The loader creates 1,000 base rows in each table, then adds a marked 30-line
`J-LONG-30` journal to `accounting` (1,030 accounting rows total). It commits the
account catalogue first so accounting references resolve, then imports the
accounting and ordinary rows together in one atomic table-data import. The base
accounting rows are paired into 500 balanced journals; the long journal has 15
debits and 15 matching credits.
Set `ERP_ROW_COUNT` to another positive even number up to 10,000 when needed:

```bash
ERP_ROW_COUNT=2000 bash simulation/run_simulation.sh
```

`ERP_PROFILE`, `ERP_AUTH_SERVER`, and `ERP_TOKEN_DIR` can also be overridden. The
loader skips a completed import, resumes after a completed account phase, and
rejects other partial states; use a fresh profile when changing the requested row count.
Table bootstrapping is also idempotent: a rerun keeps existing definitions and
creates only tables that are missing.
It uses the same gRPC staging API as the import page. If the process or server
disconnects while an import is staged, the next run starts a fresh import for the
same profile and importer, which discards the abandoned staging session before
retrying. Normal script failures also make a best-effort `AbortTableDataImport`
call.

The scripts require `grpcurl` and `jq`. The authentication helper uses the
passwordless built-in `admin` account (or `superadmin` for older local databases),
creates `filipko` with an empty password when needed, assigns it the `accountant`
role, and grants that role read/import access to the profile data plus read access
to its journal. Existing `filipko` credentials are never reset or changed. The
passwordless `superadmin` token is used only for the fixture's bulk import.

Useful checks:

```bash
bash -n simulation/bootstrap_erp.sh
bash -n simulation/seed_demo_data.sh
bash -n simulation/simulate_activity.sh
bash -n simulation/run_simulation.sh
```
