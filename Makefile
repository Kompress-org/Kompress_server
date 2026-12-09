# Makefile

PGBACKREST ?= pgbackrest
PGBACKREST_CONFIG ?= /etc/pgbackrest/pgbackrest.conf
PGBACKREST_STANZA ?= kompress
PGBACKREST_ARGS := --config="$(PGBACKREST_CONFIG)" --stanza="$(PGBACKREST_STANZA)"
TEST_ENV_FILE ?= .env_test
ACTIVE_ENV_FILE ?= ../.env
SERVER_TEST_FEATURES ?= full

test: reset_db
	@echo "Running integration tests..."
	@set -a; . ./$(TEST_ENV_FILE); set +a; \
	DATABASE_URL="$$TEST_DATABASE_URL" \
	RUST_MIN_STACK=16777216 \
	cargo test -p server --test '*' --features "$(SERVER_TEST_FEATURES)"

backup: backup-incr

backup-stanza-create:
	@$(PGBACKREST) $(PGBACKREST_ARGS) stanza-create

backup-full:
	@$(PGBACKREST) $(PGBACKREST_ARGS) --type=full backup

backup-diff:
	@$(PGBACKREST) $(PGBACKREST_ARGS) --type=diff backup

backup-incr:
	@$(PGBACKREST) $(PGBACKREST_ARGS) --type=incr backup

backup-check:
	@$(PGBACKREST) $(PGBACKREST_ARGS) check

backup-info:
	@$(PGBACKREST) $(PGBACKREST_ARGS) info

reset_db:
	@echo "Resetting test database..."
	@TEST_ENV_FILE="$(TEST_ENV_FILE)" bash ./scripts/reset_test_db.sh

test_unit:
	@echo "Running unit tests..."
	@set -a; . "$(ACTIVE_ENV_FILE)"; . "./$(TEST_ENV_FILE)"; set +a; \
	ERP_TOTP_ENCRYPTION_KEY="$${ERP_TOTP_ENCRYPTION_KEY:-$$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')}" \
	DATABASE_URL="$$TEST_DATABASE_URL" \
	RUST_MIN_STACK=16777216 \
	cargo test -p server --lib --features "$(SERVER_TEST_FEATURES)" -- --test-threads=1

# Resumable mutation run. Completed outcomes are checkpointed, so interrupting
# with Ctrl-C and running `make mutants` again continues the same mutation plan.
MUTANTS_MEMORY_HIGH ?= 23G
MUTANTS_MEMORY_MAX ?= 25G
MUTANTS_SWAP_MAX ?= 0

mutants:
	@systemd-run --user --scope --collect --quiet --same-dir \
		--property=MemoryHigh=$(MUTANTS_MEMORY_HIGH) \
		--property=MemoryMax=$(MUTANTS_MEMORY_MAX) \
		--property=MemorySwapMax=$(MUTANTS_SWAP_MAX) \
		./scripts/mutants_resume.sh

.PHONY: test test_unit reset_db backup backup-stanza-create backup-full backup-diff backup-incr backup-check backup-info mutants
