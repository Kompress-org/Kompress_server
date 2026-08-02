#!/usr/bin/env bash
# Resumable cargo-mutants runner for the server crate.
#
# Every mutant that reached a final outcome is recorded, and the next run skips
# it. If a run is interrupted, only the mutant that was in flight is repeated.
#
# Usage (from server/):
#   make mutants
#
# Background usage:
#   mkdir -p .mutants-run
#   nohup make mutants > .mutants-run/run.log 2>&1 &
#
# Options (environment variables):
#   SESSION_MINUTES  request a graceful stop after this many minutes (default 0,
#                    which runs until completion or Ctrl-C)
#   MUTANTS_JOBS     concurrent cargo-mutants jobs (default: 3)
#   MUTANTS_TIMEOUT  max seconds for each mutant test run (default: 600)
#   MUTANTS_RESET    set to 1 to archive saved progress and start from zero
#   SKIP_TEST_NAMES  space-separated libtest test-name substrings to skip

set -uo pipefail

SERVER_DIR="$(cd "$(dirname "$0")/.." && pwd)"
WORKSPACE_DIR="$(cd "$SERVER_DIR/.." && pwd)"
STATE_DIR="$SERVER_DIR/.mutants-run"
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$$"
RUN_LOG_DIR="$STATE_DIR/log/$RUN_ID"
PLAN_LIST_TMP="$STATE_DIR/mutants.$$.tmp"
PLAN_LIST_LOG="$RUN_LOG_DIR/mutant-list.log"
LATEST_PLAN_FILE="$STATE_DIR/latest-plan"

mkdir -p "$RUN_LOG_DIR" "$STATE_DIR/plans"

for required_command in cargo comm flock rg sha256sum sort tee; do
  if ! command -v "$required_command" >/dev/null 2>&1; then
    echo "[mutants-resume] required command not found: $required_command" >&2
    exit 1
  fi
done

# Do not allow two runners to update the same mutation plan concurrently.
exec 9>"$STATE_DIR/runner.lock"
if ! flock -n 9; then
  echo "[mutants-resume] another runner is already active" >&2
  exit 1
fi

# sqlx needs DATABASE_URL at compile time; tests read .env_test themselves.
if [[ -f "$WORKSPACE_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  . "$WORKSPACE_DIR/.env"
  set +a
fi
export RUST_MIN_STACK=16777216

SESSION_MINUTES="${SESSION_MINUTES:-0}"
MUTANTS_JOBS="${MUTANTS_JOBS:-3}"
MUTANTS_TIMEOUT="${MUTANTS_TIMEOUT:-600}"
MUTANTS_RESET="${MUTANTS_RESET:-0}"
SKIP_TEST_NAMES="${SKIP_TEST_NAMES:-test_delete_table_data_already_deleted test_performance_with_complex_nested_expressions}"
read -r -a skip_test_names <<< "$SKIP_TEST_NAMES"

if ! [[ "$SESSION_MINUTES" =~ ^[0-9]+$ ]]; then
  echo "[mutants-resume] SESSION_MINUTES must be a non-negative integer" >&2
  exit 1
fi
if ! [[ "$MUTANTS_JOBS" =~ ^[1-9][0-9]*$ ]]; then
  echo "[mutants-resume] MUTANTS_JOBS must be a positive integer" >&2
  exit 1
fi
if ! [[ "$MUTANTS_TIMEOUT" =~ ^[1-9][0-9]*$ ]]; then
  echo "[mutants-resume] MUTANTS_TIMEOUT must be a positive integer" >&2
  exit 1
fi
if [[ "$MUTANTS_RESET" != "0" && "$MUTANTS_RESET" != "1" ]]; then
  echo "[mutants-resume] MUTANTS_RESET must be 0 or 1" >&2
  exit 1
fi

ACTIVE_PID=""
ACTIVE_TASK=""
TIMER_PID=""
PROGRESS_PID=""
STOP_REQUESTED=0
STOP_REASON=""

stop_child_and_exit() {
  local signal="$1"
  local exit_code=130
  [[ "$signal" == "TERM" ]] && exit_code=143
  [[ "$signal" == "HUP" ]] && exit_code=129

  trap - INT TERM HUP USR1
  echo "[mutants-resume] received $signal; stopping${ACTIVE_TASK:+ $ACTIVE_TASK}" >&2
  if [[ -n "$ACTIVE_PID" ]] && kill -0 "$ACTIVE_PID" 2>/dev/null; then
    kill -TERM "$ACTIVE_PID" 2>/dev/null || true
    wait "$ACTIVE_PID" 2>/dev/null || true
  fi
  [[ -n "$TIMER_PID" ]] && kill "$TIMER_PID" 2>/dev/null || true
  exit "$exit_code"
}

request_cargo_stop() {
  local reason="$1"
  if ((STOP_REQUESTED != 0)); then
    echo "[mutants-resume] stop already requested; terminating the active cargo-mutants process" >&2
    [[ -n "$ACTIVE_PID" ]] && kill -TERM "$ACTIVE_PID" 2>/dev/null || true
    return 0
  fi
  STOP_REQUESTED=1
  STOP_REASON="$reason"
  echo "[mutants-resume] $reason; asking cargo-mutants to stop cleanly" >&2
  if [[ -n "$ACTIVE_PID" ]] && kill -0 "$ACTIVE_PID" 2>/dev/null; then
    kill -INT "$ACTIVE_PID" 2>/dev/null || true
  fi
}

handle_signal() {
  local signal="$1"
  if [[ "$ACTIVE_TASK" == "cargo-mutants" ]]; then
    request_cargo_stop "received $signal"
  else
    stop_child_and_exit "$signal"
  fi
}

trap 'handle_signal INT' INT
trap 'handle_signal TERM' TERM
trap 'handle_signal HUP' HUP
trap 'request_cargo_stop "session time limit reached"' USR1

run_foreground_task() {
  local task="$1"
  local log="$2"
  shift 2

  ACTIVE_TASK="$task"
  (
    trap - INT TERM HUP USR1
    cd "$SERVER_DIR" && exec "$@"
  ) >"$log" 2>&1 &
  ACTIVE_PID=$!
  wait "$ACTIVE_PID"
  local rc=$?
  ACTIVE_PID=""
  ACTIVE_TASK=""
  return "$rc"
}

# Generate the exact ordered mutation plan. Its hash selects an independent
# checkpoint, so a changed mutation set cannot accidentally reuse stale state.
echo "[mutants-resume] discovering mutation plan"
if ! run_foreground_task "mutation-plan discovery" "$PLAN_LIST_LOG" \
  cargo mutants --list \
    --exclude 'server/src/ecb/*' \
    --exclude 'server/src/main.rs'; then
  echo "[mutants-resume] could not discover mutants; see $PLAN_LIST_LOG" >&2
  exit 1
fi

# cargo-mutants writes the list to stdout, which run_foreground_task logged.
# Separate stderr is not available through that helper, so copy only mutation
# description lines into the plan file.
rg '^server/src/.*:[0-9]+:[0-9]+: ' "$PLAN_LIST_LOG" > "$PLAN_LIST_TMP" || true
if [[ ! -s "$PLAN_LIST_TMP" ]]; then
  echo "[mutants-resume] cargo-mutants found no mutants; see $PLAN_LIST_LOG" >&2
  exit 1
fi

mapfile -t FINGERPRINT_FILES < <(
  cd "$WORKSPACE_DIR" &&
    {
      rg --files server/src server/tests
      for file in Cargo.lock server/Cargo.toml server/.cargo/mutants.toml; do
        [[ -f "$file" ]] && printf '%s\n' "$file"
      done
    } | sort -u
)
read -r SOURCE_HASH _ < <(
  cd "$WORKSPACE_DIR" && sha256sum "${FINGERPRINT_FILES[@]}" | sha256sum
)
read -r PLAN_HASH _ < <(
  {
    printf 'source=%s\nskip_tests=%s\ntimeout=%s\ncargo_test_args=--lib --test mod\n' \
      "$SOURCE_HASH" "$SKIP_TEST_NAMES" "$MUTANTS_TIMEOUT"
    command cat "$PLAN_LIST_TMP"
  } | sha256sum
)
PLAN_DIR="$STATE_DIR/plans/$PLAN_HASH"
PLAN_FILE="$PLAN_DIR/mutants.txt"
COMPLETED_FILE="$PLAN_DIR/completed.txt"
CAUGHT_FILE="$PLAN_DIR/caught.txt"
MISSED_FILE="$PLAN_DIR/missed.txt"
TIMEOUT_FILE="$PLAN_DIR/timeout.txt"
UNVIABLE_FILE="$PLAN_DIR/unviable.txt"
OUTPUT_PARENT="$PLAN_DIR/output"
SESSION_LOG="$RUN_LOG_DIR/cargo-mutants.log"

PREVIOUS_PLAN_DIR=""
if [[ -f "$LATEST_PLAN_FILE" ]]; then
  read -r previous_plan_hash < "$LATEST_PLAN_FILE" || true
  if [[ "$previous_plan_hash" =~ ^[0-9a-f]{64}$ && "$previous_plan_hash" != "$PLAN_HASH" && \
        -d "$STATE_DIR/plans/$previous_plan_hash" ]]; then
    PREVIOUS_PLAN_DIR="$STATE_DIR/plans/$previous_plan_hash"
  fi
fi

if ((MUTANTS_RESET != 0)) && [[ -d "$PLAN_DIR" ]]; then
  ARCHIVE_DIR="$STATE_DIR/archive/$PLAN_HASH-$RUN_ID"
  mkdir -p "$STATE_DIR/archive"
  mv "$PLAN_DIR" "$ARCHIVE_DIR"
  echo "[mutants-resume] archived previous checkpoint: $ARCHIVE_DIR"
fi

PLAN_IS_NEW=0
mkdir -p "$PLAN_DIR" "$OUTPUT_PARENT"
if [[ ! -f "$PLAN_FILE" ]]; then
  PLAN_IS_NEW=1
  mv "$PLAN_LIST_TMP" "$PLAN_FILE"
else
  rm -f "$PLAN_LIST_TMP"
fi

merge_unique() {
  local destination="$1"
  shift
  local temporary="$destination.tmp.$$"
  local -a readable_sources=()
  local source

  [[ -f "$destination" ]] && readable_sources+=("$destination")
  for source in "$@"; do
    [[ -s "$source" ]] && readable_sources+=("$source")
  done
  ((${#readable_sources[@]} > 0)) || return 0

  sort -u "${readable_sources[@]}" > "$temporary"
  mv "$temporary" "$destination"
}

harvest_output() {
  local output_dir="$1"
  [[ -d "$output_dir" ]] || return 0

  merge_unique "$CAUGHT_FILE" "$output_dir/caught.txt"
  merge_unique "$MISSED_FILE" "$output_dir/missed.txt"
  merge_unique "$TIMEOUT_FILE" "$output_dir/timeout.txt"
  merge_unique "$UNVIABLE_FILE" "$output_dir/unviable.txt"
}

rebuild_completed() {
  merge_unique "$COMPLETED_FILE" \
    "$CAUGHT_FILE" "$MISSED_FILE" "$TIMEOUT_FILE" "$UNVIABLE_FILE"
}

seed_preserved_outcomes() {
  local source_file="$1"
  local destination="$2"
  local temporary="$destination.tmp.$$"

  [[ -s "$source_file" ]] || return 0
  comm -12 \
    <(sort -u "$source_file") \
    <(sort -u "$PLAN_FILE") > "$temporary"
  if [[ -s "$temporary" ]]; then
    mv "$temporary" "$destination"
  else
    rm -f "$temporary"
  fi
}

# Across changed plans, preserve only exact mutants that were already caught.
# Unviable, missed, and timed-out mutants are rerun because dependency, test, or
# environment changes can affect them. A reset never imports another plan.
if ((PLAN_IS_NEW != 0 && MUTANTS_RESET == 0)) && [[ -n "$PREVIOUS_PLAN_DIR" ]]; then
  seed_preserved_outcomes "$PREVIOUS_PLAN_DIR/caught.txt" "$CAUGHT_FILE"
  PRESERVED_MUTANTS=0
  [[ -f "$CAUGHT_FILE" ]] && PRESERVED_MUTANTS=$((PRESERVED_MUTANTS + $(wc -l < "$CAUGHT_FILE")))
  echo "[mutants-resume] preserved $PRESERVED_MUTANTS caught mutants from the previous plan"
fi

LATEST_PLAN_TMP="$LATEST_PLAN_FILE.tmp.$$"
printf '%s\n' "$PLAN_HASH" > "$LATEST_PLAN_TMP"
mv "$LATEST_PLAN_TMP" "$LATEST_PLAN_FILE"

# Harvest before cargo-mutants rotates its output. missed and timeout outcomes
# are deliberately included in completed.txt so --iterate will not rerun them.
harvest_output "$OUTPUT_PARENT/mutants.out"
harvest_output "$OUTPUT_PARENT/mutants.out.old"
rebuild_completed

TOTAL_MUTANTS=$(wc -l < "$PLAN_FILE")
COMPLETED_MUTANTS=0
[[ -f "$COMPLETED_FILE" ]] && COMPLETED_MUTANTS=$(wc -l < "$COMPLETED_FILE")

echo "[mutants-resume] plan ${PLAN_HASH:0:12}: $COMPLETED_MUTANTS/$TOTAL_MUTANTS mutants completed"
if ((COMPLETED_MUTANTS >= TOTAL_MUTANTS)); then
  echo "[mutants-resume] mutation plan is already complete"
  echo "[mutants-resume] findings: $PLAN_DIR"
  exit 0
fi

# cargo-mutants --iterate reads this file before rotating mutants.out. Feeding it
# every final outcome makes it skip caught, missed, timed-out, and unviable
# mutants from previous sessions.
CURRENT_OUTPUT="$OUTPUT_PARENT/mutants.out"
if [[ -f "$COMPLETED_FILE" ]]; then
  mkdir -p "$CURRENT_OUTPUT"
  cp "$COMPLETED_FILE" "$CURRENT_OUTPUT/previously_caught.txt"
fi

report_live_progress() {
  local -a outcome_files=()
  local outcome_file
  local live_completed=0

  [[ -s "$COMPLETED_FILE" ]] && outcome_files+=("$COMPLETED_FILE")
  for outcome_file in caught.txt missed.txt timeout.txt unviable.txt; do
    [[ -s "$CURRENT_OUTPUT/$outcome_file" ]] && outcome_files+=("$CURRENT_OUTPUT/$outcome_file")
  done
  if ((${#outcome_files[@]} > 0)); then
    live_completed=$(sort -u "${outcome_files[@]}" | wc -l)
  fi
  echo "[mutants-resume] live progress: $live_completed/$TOTAL_MUTANTS mutants completed"
}

RESET_LOG="$RUN_LOG_DIR/reset-start.log"
echo "[mutants-resume] resetting test database"
if ! run_foreground_task "database reset" "$RESET_LOG" ./scripts/reset_test_db.sh; then
  echo "[mutants-resume] database reset failed; see $RESET_LOG" >&2
  exit 1
fi

cargo_test_args=(--lib --test mod)
if ((${#skip_test_names[@]} > 0)); then
  cargo_test_args+=(--)
  for skip_test_name in "${skip_test_names[@]}"; do
    cargo_test_args+=(--skip "$skip_test_name")
  done
fi

if ((SESSION_MINUTES > 0)); then
  RUNNER_PID=$BASHPID
  (
    sleep "$((SESSION_MINUTES * 60))"
    kill -USR1 "$RUNNER_PID" 2>/dev/null || true
  ) &
  TIMER_PID=$!
  echo "[mutants-resume] running for up to about $SESSION_MINUTES minutes (Ctrl-C is safe)"
else
  echo "[mutants-resume] running until complete (Ctrl-C is safe; run make mutants again to continue)"
fi
ACTIVE_TASK="cargo-mutants"
(
  trap - INT TERM HUP USR1
  cd "$SERVER_DIR" || exit 1
  exec cargo mutants --iterate \
    --config "$SERVER_DIR/.cargo/mutants.toml" \
    --jobs "$MUTANTS_JOBS" \
    --timeout "$MUTANTS_TIMEOUT" \
    --output "$OUTPUT_PARENT" \
    --exclude 'server/src/ecb/*' \
    --exclude 'server/src/main.rs' \
    -- "${cargo_test_args[@]}"
) > >(tee "$SESSION_LOG") 2>&1 &
ACTIVE_PID=$!
CARGO_PID=$ACTIVE_PID
(
  trap - INT TERM HUP USR1
  while kill -0 "$CARGO_PID" 2>/dev/null; do
    sleep 30
    kill -0 "$CARGO_PID" 2>/dev/null || break
    report_live_progress
  done
) &
PROGRESS_PID=$!
wait "$CARGO_PID"
CARGO_RC=$?
if kill -0 "$CARGO_PID" 2>/dev/null; then
  wait "$CARGO_PID"
  CARGO_RC=$?
fi
ACTIVE_PID=""
ACTIVE_TASK=""
if [[ -n "$PROGRESS_PID" ]]; then
  kill "$PROGRESS_PID" 2>/dev/null || true
  wait "$PROGRESS_PID" 2>/dev/null || true
fi
PROGRESS_PID=""
if [[ -n "$TIMER_PID" ]]; then
  kill "$TIMER_PID" 2>/dev/null || true
  wait "$TIMER_PID" 2>/dev/null || true
fi
TIMER_PID=""

if rg -q 'No space left on device' "$SESSION_LOG"; then
  FAILED_OUTPUT="$RUN_LOG_DIR/failed-mutants.out"
  if [[ -d "$OUTPUT_PARENT/mutants.out" ]]; then
    mv "$OUTPUT_PARENT/mutants.out" "$FAILED_OUTPUT"
  fi
  echo "[mutants-resume] disk-full results were not checkpointed: $FAILED_OUTPUT" >&2
fi

harvest_output "$OUTPUT_PARENT/mutants.out"
harvest_output "$OUTPUT_PARENT/mutants.out.old"
rebuild_completed
COMPLETED_MUTANTS=0
[[ -f "$COMPLETED_FILE" ]] && COMPLETED_MUTANTS=$(wc -l < "$COMPLETED_FILE")

echo "[mutants-resume] progress: $COMPLETED_MUTANTS/$TOTAL_MUTANTS mutants completed"
echo "[mutants-resume] findings: $PLAN_DIR"
echo "[mutants-resume] session log: $SESSION_LOG"

if ((STOP_REQUESTED != 0)); then
  echo "[mutants-resume] paused: $STOP_REASON; run the script again to continue"
  exit 0
fi

case "$CARGO_RC" in
  0|2|3)
    if ((COMPLETED_MUTANTS >= TOTAL_MUTANTS)); then
      echo "[mutants-resume] mutation plan complete"
      exit 0
    fi
    echo "[mutants-resume] cargo-mutants stopped with work remaining; run again to continue"
    exit 0
    ;;
  4)
    echo "[mutants-resume] baseline tests failed; no incomplete mutant was checkpointed" >&2
    exit 4
    ;;
  *)
    echo "[mutants-resume] cargo-mutants failed with exit $CARGO_RC; run again to retry" >&2
    exit "$CARGO_RC"
    ;;
esac
