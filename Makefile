# Makefile

PGBACKREST ?= pgbackrest
PGBACKREST_CONFIG ?= /etc/pgbackrest/pgbackrest.conf
PGBACKREST_STANZA ?= komp_ac
PGBACKREST_ARGS := --config="$(PGBACKREST_CONFIG)" --stanza="$(PGBACKREST_STANZA)"

test: reset_db run_tests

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

restore-latest:
ifneq ($(CONFIRM_RESTORE),YES)
	$(error restore-latest requires CONFIRM_RESTORE=YES)
endif
	@$(PGBACKREST) $(PGBACKREST_ARGS) restore

restore-target:
ifneq ($(CONFIRM_RESTORE),YES)
	$(error restore-target requires CONFIRM_RESTORE=YES)
endif
ifeq ($(TYPE),)
	$(error restore-target requires TYPE, for example TYPE=time)
endif
ifeq ($(TARGET),)
	$(error restore-target requires TARGET)
endif
	@$(PGBACKREST) $(PGBACKREST_ARGS) --type="$(TYPE)" --target="$(TARGET)" restore

reset_db:
	@echo "Resetting test database..."
	@./scripts/reset_test_db.sh

run_tests:
	@echo "Running tests..."
	@RUST_MIN_STACK=16777216 cargo test --test mod

# Default scope: the whole package except the ecb module.
# Paths are workspace-relative (server/src/...), so the glob is server/src/ecb/*.
# Narrow the run with MUTANTS_ARGS, e.g.:
#   make mutants MUTANTS_ARGS="--file 'server/src/shared/*' --exclude 'server/src/ecb/*'"
#   make mutants MUTANTS_ARGS="--file 'server/src/accounting/*' --exclude 'server/src/ecb/*'"
# Full run is long; shard it: MUTANTS_ARGS="--exclude 'server/src/ecb/*' --shard 1/4"
MUTANTS_ARGS ?= --exclude 'server/src/ecb/*'
# Skip flaky tests from the baseline and every mutant run (--skip is a libtest arg).
SKIP_TESTS ?= --skip test_delete_table_data_already_deleted

mutants: reset_db
	@echo "Running mutation tests with args: $(MUTANTS_ARGS)"
	@RUST_MIN_STACK=16777216 cargo mutants $(MUTANTS_ARGS) -- --lib --test mod -- $(SKIP_TESTS)

# Resumable file-by-file run (see scripts/mutants_resume.sh).
# Run in the background with: nohup make mutants-resume &
mutants-resume:
	@./scripts/mutants_resume.sh

.PHONY: test backup backup-stanza-create backup-full backup-diff backup-incr backup-check backup-info restore-latest restore-target mutants mutants-resume
