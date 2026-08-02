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

.PHONY: test backup backup-stanza-create backup-full backup-diff backup-incr backup-check backup-info restore-latest restore-target mutants
