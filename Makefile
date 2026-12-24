# Makefile

PGBACKREST ?= pgbackrest
PGBACKREST_CONFIG ?= /etc/pgbackrest/pgbackrest.conf
PGBACKREST_STANZA ?= kompress
PGBACKREST_ARGS := --config="$(PGBACKREST_CONFIG)" --stanza="$(PGBACKREST_STANZA)"
TEST_ENV_FILE ?= .env_test
ACTIVE_ENV_FILE ?= ../.env
SERVER_TEST_FEATURES ?= full

TEST_MEMORY_HIGH ?= 14G
TEST_MEMORY_MAX ?= 18G
TEST_CPU_QUOTA ?= 900%
INTEGRATION_TEST = cargo test -p server --test '*' --features "$(SERVER_TEST_FEATURES)"

test test_ci: export RUST_MIN_STACK := 16777216

# Keep cleanup outside the scope so it survives a group OOM kill.
test:
	@set -eu; tmp=$$(mktemp -d /tmp/kompress-test.XXXXXXXX); \
	trap 'rm -rf -- "$$tmp"' EXIT; \
	systemd-run --user --scope --collect --quiet --same-dir --unit=kompress-server-test \
		--property=MemoryHigh=$(TEST_MEMORY_HIGH) --property=MemoryMax=$(TEST_MEMORY_MAX) \
		--property=MemorySwapMax=0 --property=OOMPolicy=kill --property=CPUQuota=$(TEST_CPU_QUOTA) \
		bash ./scripts/test_isolated.sh "$$tmp" $(INTEGRATION_TEST)

.PHONY: test_ipostar
test_ipostar:
	@bash ./scripts/test_ipostar.sh

# CI already provisions a disposable cluster for both test suites.
test_ci: TEST_ENV_FILE := .env_test.ci
test_ci: reset_db
	@echo "Running integration tests..."
	@set -a; . ./$(TEST_ENV_FILE); set +a; \
	DATABASE_URL="$$TEST_DATABASE_URL" $(INTEGRATION_TEST)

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

.PHONY: test test_ci test_unit reset_db backup backup-stanza-create backup-full backup-diff backup-incr backup-check backup-info mutants
