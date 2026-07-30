# Scripts

Run commands from the `server` directory, preferably inside `nix develop`.
`.env_test` must contain `TEST_DATABASE_URL` for a dedicated test database.

## Database fixtures

These commands modify the database. `reset_test_db.sh` drops and recreates it
without confirmation.

```sh
# Drop, recreate, and migrate the test database
./scripts/reset_test_db.sh

# Create the search-test profile and its empty test_me table
set -a; source .env_test; set +a
psql "$TEST_DATABASE_URL" -v ON_ERROR_STOP=1 \
  -f scripts/create_me_2026_test_me.sql

# Create the comprehensive field-validation profile
psql "$TEST_DATABASE_URL" -v ON_ERROR_STOP=1 \
  -f scripts/create_validation_test_profile_0.sql
```

`create_me_2026_test_me.sql` supports manual search/import testing.
`create_validation_test_profile_0.sql` creates tables covering field limits,
patterns, allowed values, masks, required/locked fields, and links. Both expect
their profile not to exist yet; reset the test database before recreating them.

## Search CSV

Generates deterministic import data plus a JSON checklist of manual search
cases. It does not connect to the database.

```sh
python3 scripts/generate_search_test_csv.py

# Smaller/custom run
python3 scripts/generate_search_test_csv.py \
  --rows 1000 --output /tmp/search.csv --seed 20260709
```

The default outputs are `/tmp/search_test_2026_test_me_import.csv` and the
adjacent `.search-plan.json`. Create the `search_test_2026` fixture above, then
import the CSV into its `test_me` table through the application.

## Small-company demo

With the server running on `[::1]:50051`, this creates and verifies a
deterministic five-person-company profile over gRPC:

```sh
python3 scripts/bootstrap_small_company.py \
  --admin-user admin --admin-password '<password>' \
  --accountant-user filipko --accountant-password '<password>'
```

Use `--dry-run` to inspect its size without API calls. If interrupted, rerun
with the same arguments plus `--resume`; the state file prevents duplicate
rows. Use `--server host:port`, `--profile NAME`, or `--state-file PATH` to
override defaults. Requires `grpcurl`.

Performance tooling and reporting live in [`../benchmarks`](../benchmarks/README.md).
