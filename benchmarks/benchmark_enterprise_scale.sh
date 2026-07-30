#!/usr/bin/env bash

set -eu
set -o pipefail

BENCHMARK_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
SERVER_DIR="$(cd -- "$BENCHMARK_DIR/.." && pwd)"
WORKSPACE_DIR="$(cd -- "$SERVER_DIR/.." && pwd)"
BINARY="${ENTERPRISE_BENCH_SERVER_BINARY:-$WORKSPACE_DIR/target/release/server}"
TARGET="${ENTERPRISE_BENCH_TARGET:-[::1]:50053}"
LISTEN_ADDRESS="${ENTERPRISE_BENCH_LISTEN_ADDRESS:-[::1]:50053}"
DURATION="${ENTERPRISE_BENCH_DURATION:-3s}"
CONCURRENCIES="${ENTERPRISE_BENCH_CONCURRENCIES:-8 64}"
CONNECTIONS="${ENTERPRISE_BENCH_CONNECTIONS:-8}"
REPETITIONS="${ENTERPRISE_BENCH_REPETITIONS:-1}"
WARMUP_REQUESTS="${ENTERPRISE_BENCH_WARMUP_REQUESTS:-10}"
CUSTOMER_ROWS="${ENTERPRISE_CUSTOMER_ROWS:-250000}"
PRODUCT_ROWS="${ENTERPRISE_PRODUCT_ROWS:-100000}"
ORDER_ROWS="${ENTERPRISE_ORDER_ROWS:-500000}"
ORDER_LINE_ROWS="${ENTERPRISE_ORDER_LINE_ROWS:-2000000}"
HARD_TOTAL_ROW_CAP=10000000
HARD_DATABASE_BYTE_CAP=$((8 * 1024 * 1024 * 1024))
MINIMUM_FREE_BYTES=$((12 * 1024 * 1024 * 1024))
RUN_ID="$(date +%Y%m%d%H%M%S)"
PROFILE_NAME="enterprise_scale_$RUN_ID"
RESULT_DIR="$SERVER_DIR/benchmark-results/enterprise-$RUN_ID"
SUMMARY_FILE="$RESULT_DIR/summary.tsv"
LOAD_FILE="$RESULT_DIR/load.tsv"
VERIFICATION_FILE="$RESULT_DIR/verification.tsv"
SIZE_FILE="$RESULT_DIR/sizes.tsv"
REPORT_FILE="$RESULT_DIR/report.txt"
SERVER_LOG="$RESULT_DIR/server.log"
METADATA_DIR="$(mktemp -d /tmp/komp-ac-enterprise-benchmark.XXXXXX)"
ADMIN_METADATA_FILE="$METADATA_DIR/admin.json"
ACCOUNTANT_METADATA_FILE="$METADATA_DIR/accountant.json"
RESET_LOG="$METADATA_DIR/database-reset.log"
CLEANUP_LOG="$METADATA_DIR/database-cleanup.log"
SERVER_PID=""
DATABASE_WAS_RESET=0
BENCHMARK_FAILURES=0

require_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "Missing command: $1"
        echo "Enter the project Nix environment first: nix develop"
        exit 1
    fi
}

cleanup() {
    local exit_code=$?
    trap - EXIT INT TERM

    if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi

    if [[ "$DATABASE_WAS_RESET" == "1" && "${ENTERPRISE_BENCH_KEEP_TEST_DB:-0}" != "1" ]]; then
        echo "Cleaning the dedicated enterprise benchmark database ..."
        for cleanup_attempt in {1..5}; do
            if "$SERVER_DIR/scripts/reset_test_db.sh" >"$CLEANUP_LOG" 2>&1; then
                break
            fi
            if [[ "$cleanup_attempt" == "5" ]]; then
                echo "Warning: test database cleanup failed."
            else
                sleep 0.5
            fi
        done
    fi

    rm -rf -- "$METADATA_DIR"
    rm -rf -- "$SERVER_DIR/tantivy_indexes/$PROFILE_NAME"
    exit "$exit_code"
}

trap cleanup EXIT
trap 'exit 130' INT TERM

for command in ghz grpcurl jq psql python3 sqlx; do
    require_command "$command"
done

for value_name in CUSTOMER_ROWS PRODUCT_ROWS ORDER_ROWS ORDER_LINE_ROWS REPETITIONS; do
    value="${!value_name}"
    case "$value" in
        ''|*[!0-9]*)
            echo "$value_name must be a positive integer"
            exit 1
            ;;
    esac
    if (( value < 1 )); then
        echo "$value_name must be a positive integer"
        exit 1
    fi
done

case "$WARMUP_REQUESTS" in
    ''|*[!0-9]*)
        echo "ENTERPRISE_BENCH_WARMUP_REQUESTS must be a non-negative integer"
        exit 1
        ;;
esac

TOTAL_ROWS=$((CUSTOMER_ROWS + PRODUCT_ROWS + ORDER_ROWS + ORDER_LINE_ROWS))
if (( TOTAL_ROWS > HARD_TOTAL_ROW_CAP )); then
    echo "Refusing to generate $TOTAL_ROWS rows; hard cap is $HARD_TOTAL_ROW_CAP."
    exit 1
fi

AVAILABLE_BYTES="$(
    df -Pk "$SERVER_DIR" |
        awk 'NR == 2 { printf "%.0f", $4 * 1024 }'
)"
if (( AVAILABLE_BYTES < MINIMUM_FREE_BYTES )); then
    echo "Refusing to run with less than 12 GiB free."
    exit 1
fi

mkdir -p "$RESULT_DIR"
printf 'stage\trows\telapsed_ms\trows_per_second\n' >"$LOAD_FILE"
printf 'check\texpected\tactual\tstatus\n' >"$VERIFICATION_FILE"
printf 'object\tbytes\tpretty\n' >"$SIZE_FILE"

if [[ ! -f "$SERVER_DIR/.env_test" ]]; then
    echo "Missing $SERVER_DIR/.env_test"
    exit 1
fi

set -a
source "$SERVER_DIR/.env_test"
set +a

if [[ -z "${TEST_DATABASE_URL:-}" ]]; then
    echo "TEST_DATABASE_URL is not set in .env_test"
    exit 1
fi

TEST_URL_WITHOUT_QUERY="${TEST_DATABASE_URL%%\?*}"
TEST_DB_NAME="${TEST_URL_WITHOUT_QUERY##*/}"
if [[ "$TEST_DB_NAME" != *test* && "$TEST_DB_NAME" != benchmark_* ]]; then
    echo "Refusing to reset database '$TEST_DB_NAME'."
    exit 1
fi

if [[ ! -x "$BINARY" ]]; then
    echo "Release server binary not found at $BINARY"
    echo "Run: cargo build --release -p server"
    exit 1
fi

if grpcurl -plaintext "$TARGET" list >/dev/null 2>&1; then
    echo "Another gRPC server is already listening at $TARGET"
    exit 1
fi

echo "Enterprise-scale benchmark: $TOTAL_ROWS rows"
echo "Disk safety cap: 8 GiB database; available before run: $((AVAILABLE_BYTES / 1024 / 1024 / 1024)) GiB"
echo "Resetting dedicated test database '$TEST_DB_NAME' ..."
if ! "$SERVER_DIR/scripts/reset_test_db.sh" >"$RESET_LOG" 2>&1; then
    echo "Test database reset failed."
    sed -E 's#(://[^:]+:)[^@]+@#\1***@#' "$RESET_LOG" | tail -40
    exit 1
fi
DATABASE_WAS_RESET=1

DB_AUTHORITY_AND_PATH="${TEST_URL_WITHOUT_QUERY#*://}"
DB_CREDENTIALS="${DB_AUTHORITY_AND_PATH%%@*}"
DB_HOST_PORT_AND_NAME="${DB_AUTHORITY_AND_PATH#*@}"
RUST_DB_USER="${DB_CREDENTIALS%%:*}"
RUST_DB_PASSWORD="${DB_CREDENTIALS#*:}"
DB_HOST_AND_PORT="${DB_HOST_PORT_AND_NAME%%/*}"
RUST_DB_NAME="${DB_HOST_PORT_AND_NAME#*/}"
RUST_DB_HOST="${DB_HOST_AND_PORT%%:*}"
RUST_DB_PORT="${DB_HOST_AND_PORT##*:}"

echo "Starting isolated benchmark server at $TARGET ..."
RUST_DB_USER="$RUST_DB_USER" \
RUST_DB_PASSWORD="$RUST_DB_PASSWORD" \
RUST_DB_HOST="$RUST_DB_HOST" \
RUST_DB_PORT="$RUST_DB_PORT" \
RUST_DB_NAME="$RUST_DB_NAME" \
JWT_SECRET="enterprise-benchmark-only-$RUN_ID" \
GRPC_LISTEN_ADDRESS="$LISTEN_ADDRESS" \
ANALYTICS_GRPC_ENDPOINT="http://$TARGET" \
LISTEN_ADDRESS="127.0.0.1:0" \
DISABLE_ECB_IMPORTER=1 \
RUST_LOG=warn \
"$BINARY" server >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

SERVER_READY=0
for _ in {1..80}; do
    if grpcurl -plaintext "$TARGET" list >/dev/null 2>&1; then
        SERVER_READY=1
        break
    fi
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then
        break
    fi
    sleep 0.25
done
if [[ "$SERVER_READY" != "1" ]]; then
    echo "Benchmark server did not start."
    tail -40 "$SERVER_LOG"
    exit 1
fi

grpc_request() {
    local call="$1"
    local data="$2"
    local token="${3:-}"
    local -a auth_options=()

    if [[ -n "$token" ]]; then
        auth_options=(-H "authorization: Bearer $token")
    fi

    printf '%s' "$data" | grpcurl \
        -plaintext \
        "${auth_options[@]}" \
        -d @ \
        "$TARGET" \
        "$call"
}

required_request() {
    local description="$1"
    local call="$2"
    local data="$3"
    local token="${4:-}"
    local response

    if ! response="$(grpc_request "$call" "$data" "$token" 2>&1)"; then
        echo "Setup failed while $description:" >&2
        echo "$response" >&2
        exit 1
    fi
    printf '%s' "$response"
}

BENCH_PASSWORD="Enterprise-Benchmark-2026!"
ADMIN_USERNAME="enterprise_admin_$RUN_ID"
ACCOUNTANT_USERNAME="enterprise_accountant_$RUN_ID"

echo "Creating benchmark users ..."
for role in admin accountant; do
    if [[ "$role" == "admin" ]]; then
        username="$ADMIN_USERNAME"
    else
        username="$ACCOUNTANT_USERNAME"
    fi
    register_json="$(
        jq -cn \
            --arg username "$username" \
            --arg password "$BENCH_PASSWORD" \
            --arg role "$role" \
            '{
                username: $username,
                email: ($username + "@example.invalid"),
                password: $password,
                passwordConfirmation: $password,
                role: $role,
                timezone: "Europe/Bratislava",
                phoneCountry: "SK"
            }'
    )"
    required_request \
        "registering $role" \
        komp_ac.auth.AuthService/Register \
        "$register_json" >/dev/null
done

login_user() {
    local username="$1"
    local login_json

    login_json="$(
        jq -cn \
            --arg identifier "$username" \
            --arg password "$BENCH_PASSWORD" \
            '{identifier: $identifier, password: $password}'
    )"
    required_request \
        "logging in $username" \
        komp_ac.auth.AuthService/Login \
        "$login_json" |
        jq -r '.accessToken // empty'
}

ADMIN_TOKEN="$(login_user "$ADMIN_USERNAME")"
ACCOUNTANT_TOKEN="$(login_user "$ACCOUNTANT_USERNAME")"
if [[ -z "$ADMIN_TOKEN" || -z "$ACCOUNTANT_TOKEN" ]]; then
    echo "Failed to extract benchmark tokens."
    exit 1
fi

jq -cn --arg token "$ADMIN_TOKEN" '{authorization: ("Bearer " + $token)}' \
    >"$ADMIN_METADATA_FILE"
jq -cn --arg token "$ACCOUNTANT_TOKEN" '{authorization: ("Bearer " + $token)}' \
    >"$ACCOUNTANT_METADATA_FILE"
chmod 600 "$ADMIN_METADATA_FILE" "$ACCOUNTANT_METADATA_FILE"
unset BENCH_PASSWORD

create_table() {
    local table_name="$1"
    local columns="$2"
    local links="$3"
    local indexes="$4"
    local display_column="$5"
    local request

    request="$(
        jq -cn \
            --arg profile "$PROFILE_NAME" \
            --arg table "$table_name" \
            --argjson columns "$columns" \
            --argjson links "$links" \
            --argjson indexes "$indexes" \
            --arg display "$display_column" \
            '{
                profileName: $profile,
                tableName: $table,
                columns: $columns,
                links: $links,
                indexes: $indexes,
                rowDisplayColumns: (if $display == "id" then [] else [$display] end),
                baseCurrency: (if any($columns[]; .fieldType == "MONEY") then "EUR" else "" end),
                accountingCurrency: "EUR"
            }'
    )"
    required_request \
        "creating $table_name" \
        komp_ac.table_definition.TableDefinition/PostTableDefinition \
        "$request" \
        "$ADMIN_TOKEN" >/dev/null
}

echo "Creating enterprise-shaped dynamic tables ..."
create_table \
    enterprise_customers \
    '[{"name":"name","fieldType":"TEXT"},{"name":"country","fieldType":"TEXT"},{"name":"vat_number","fieldType":"TEXT"},{"name":"active","fieldType":"BOOLEAN"}]' \
    '[]' \
    '["name","country","vat_number"]' \
    name
create_table \
    enterprise_products \
    '[{"name":"sku","fieldType":"TEXT"},{"name":"category","fieldType":"TEXT"},{"name":"unit_price","fieldType":"MONEY"},{"name":"active","fieldType":"BOOLEAN"}]' \
    '[]' \
    '["sku","category"]' \
    sku
create_table \
    enterprise_orders \
    '[{"name":"order_number","fieldType":"TEXT"},{"name":"status","fieldType":"TEXT"},{"name":"ordered_at","fieldType":"INSTANT"},{"name":"total","fieldType":"MONEY"}]' \
    '[{"linkedTableName":"enterprise_customers","required":true}]' \
    '["order_number","status","ordered_at"]' \
    order_number
create_table \
    enterprise_order_lines \
    '[{"name":"quantity","fieldType":"INT"},{"name":"description","fieldType":"TEXT"},{"name":"unit_price","fieldType":"MONEY"},{"name":"line_total","fieldType":"MONEY"}]' \
    '[{"linkedTableName":"enterprise_orders","required":true},{"linkedTableName":"enterprise_products","required":true}]' \
    '["quantity"]' \
    id

db_value() {
    psql "$TEST_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 -c "$1"
}

physical_column() {
    local table_name="$1"
    local display_name="$2"
    local column

    column="$(
        db_value \
            "SELECT columns.physical_name
               FROM table_definition_columns columns
               JOIN table_definitions definitions
                 ON definitions.id = columns.table_definition_id
               JOIN schemas profiles ON profiles.id = definitions.schema_id
              WHERE profiles.name = '$PROFILE_NAME'
                AND definitions.table_name = '$table_name'
                AND columns.display_name = '$display_name'"
    )"
    if [[ ! "$column" =~ ^[a-zA-Z0-9_]+$ ]]; then
        echo "Unexpected physical column name for $table_name.$display_name" >&2
        exit 1
    fi
    printf '%s' "$column"
}

CUSTOMER_NAME_COLUMN="$(physical_column enterprise_customers name)"
CUSTOMER_COUNTRY_COLUMN="$(physical_column enterprise_customers country)"
CUSTOMER_VAT_COLUMN="$(physical_column enterprise_customers vat_number)"
CUSTOMER_ACTIVE_COLUMN="$(physical_column enterprise_customers active)"
PRODUCT_SKU_COLUMN="$(physical_column enterprise_products sku)"
PRODUCT_CATEGORY_COLUMN="$(physical_column enterprise_products category)"
PRODUCT_PRICE_COLUMN="$(physical_column enterprise_products unit_price)"
PRODUCT_ACTIVE_COLUMN="$(physical_column enterprise_products active)"
ORDER_NUMBER_COLUMN="$(physical_column enterprise_orders order_number)"
ORDER_STATUS_COLUMN="$(physical_column enterprise_orders status)"
ORDER_DATE_COLUMN="$(physical_column enterprise_orders ordered_at)"
ORDER_TOTAL_COLUMN="$(physical_column enterprise_orders total)"
LINE_QUANTITY_COLUMN="$(physical_column enterprise_order_lines quantity)"
LINE_DESCRIPTION_COLUMN="$(physical_column enterprise_order_lines description)"
LINE_UNIT_PRICE_COLUMN="$(physical_column enterprise_order_lines unit_price)"
LINE_TOTAL_COLUMN="$(physical_column enterprise_order_lines line_total)"

check_database_cap() {
    local stage="$1"
    local bytes

    bytes="$(db_value "SELECT pg_database_size(current_database())")"
    printf '%s\t%s\t%s\n' \
        "$stage" \
        "$bytes" \
        "$(db_value "SELECT pg_size_pretty($bytes::BIGINT)")" >>"$SIZE_FILE"
    if (( bytes > HARD_DATABASE_BYTE_CAP )); then
        echo "Database exceeded the hard 8 GiB cap after $stage."
        exit 1
    fi
}

run_load() {
    local stage="$1"
    local rows="$2"
    local sql="$3"
    local started_ns
    local finished_ns
    local elapsed_ms
    local rows_per_second

    echo "LOAD $stage: $rows rows ..."
    started_ns="$(date +%s%N)"
    db_value "$sql" >/dev/null
    finished_ns="$(date +%s%N)"
    elapsed_ms=$(((finished_ns - started_ns) / 1000000))
    rows_per_second="$(
        awk -v rows="$rows" -v elapsed="$elapsed_ms" \
            'BEGIN { if (elapsed == 0) print rows; else printf "%.2f", rows * 1000 / elapsed }'
    )"
    printf '%s\t%s\t%s\t%s\n' \
        "$stage" "$rows" "$elapsed_ms" "$rows_per_second" >>"$LOAD_FILE"
    check_database_cap "$stage"
}

run_load \
    customers \
    "$CUSTOMER_ROWS" \
    "INSERT INTO \"$PROFILE_NAME\".enterprise_customers
        (\"$CUSTOMER_NAME_COLUMN\", \"$CUSTOMER_COUNTRY_COLUMN\",
         \"$CUSTOMER_VAT_COLUMN\", \"$CUSTOMER_ACTIVE_COLUMN\")
     SELECT
        'Enterprise Customer ' || value,
        (ARRAY['SK','CZ','DE','AT','PL','HU','FR','IT','ES','NL'])[1 + (value % 10)],
        'EU' || lpad(value::TEXT, 12, '0'),
        value % 20 <> 0
       FROM generate_series(1, $CUSTOMER_ROWS) value"

run_load \
    products \
    "$PRODUCT_ROWS" \
    "INSERT INTO \"$PROFILE_NAME\".enterprise_products
        (\"$PRODUCT_SKU_COLUMN\", \"$PRODUCT_CATEGORY_COLUMN\",
         \"$PRODUCT_PRICE_COLUMN\", \"$PRODUCT_ACTIVE_COLUMN\")
     SELECT
        'SKU-' || lpad(value::TEXT, 10, '0'),
        'CATEGORY-' || (value % 100),
        ((value % 100000) + 100)::NUMERIC / 100,
        value % 50 <> 0
       FROM generate_series(1, $PRODUCT_ROWS) value"

run_load \
    orders \
    "$ORDER_ROWS" \
    "INSERT INTO \"$PROFILE_NAME\".enterprise_orders
        (\"$ORDER_NUMBER_COLUMN\", \"$ORDER_STATUS_COLUMN\",
         \"$ORDER_DATE_COLUMN\", \"$ORDER_TOTAL_COLUMN\",
         enterprise_customers_id)
     SELECT
        'ORD-' || lpad(value::TEXT, 12, '0'),
        (ARRAY['open','paid','shipped','closed','cancelled'])[1 + (value % 5)],
        TIMESTAMPTZ '2020-01-01 00:00:00+00'
            + ((value % 2200) * INTERVAL '1 day')
            + ((value % 86400) * INTERVAL '1 second'),
        ((value % 500000) + 100)::NUMERIC / 100,
        1 + (value % $CUSTOMER_ROWS)
       FROM generate_series(1, $ORDER_ROWS) value"

run_load \
    order_lines \
    "$ORDER_LINE_ROWS" \
    "INSERT INTO \"$PROFILE_NAME\".enterprise_order_lines
        (\"$LINE_QUANTITY_COLUMN\", \"$LINE_DESCRIPTION_COLUMN\", \"$LINE_UNIT_PRICE_COLUMN\",
         \"$LINE_TOTAL_COLUMN\", enterprise_orders_id,
         enterprise_products_id)
     SELECT
        1 + (value % 20),
        'Enterprise line class ' || (value % 1000),
        ((value % 100000) + 100)::NUMERIC / 100,
        (1 + (value % 20)) * (((value % 100000) + 100)::NUMERIC / 100),
        1 + (value % $ORDER_ROWS),
        1 + (value % $PRODUCT_ROWS)
       FROM generate_series(1, $ORDER_LINE_ROWS) value"

echo "Analyzing loaded relations ..."
db_value \
    "ANALYZE \"$PROFILE_NAME\".enterprise_customers;
     ANALYZE \"$PROFILE_NAME\".enterprise_products;
     ANALYZE \"$PROFILE_NAME\".enterprise_orders;
     ANALYZE \"$PROFILE_NAME\".enterprise_order_lines;" >/dev/null
check_database_cap analyzed

verify_count() {
    local name="$1"
    local expected="$2"
    local table_name="$3"
    local actual
    local status=PASS

    actual="$(db_value "SELECT COUNT(*) FROM \"$PROFILE_NAME\".$table_name WHERE deleted = FALSE")"
    if [[ "$actual" != "$expected" ]]; then
        status=FAIL
        BENCHMARK_FAILURES=$((BENCHMARK_FAILURES + 1))
    fi
    printf '%s\t%s\t%s\t%s\n' "$name" "$expected" "$actual" "$status" >>"$VERIFICATION_FILE"
}

verify_count customer_rows "$CUSTOMER_ROWS" enterprise_customers
verify_count product_rows "$PRODUCT_ROWS" enterprise_products
verify_count order_rows "$ORDER_ROWS" enterprise_orders
verify_count order_line_rows "$ORDER_LINE_ROWS" enterprise_order_lines

printf 'case\trepetition\tconcurrency\trequests\trps\taverage_ms\tp50_ms\tp95_ms\tp99_ms\tok\terrors\n' \
    >"$SUMMARY_FILE"

run_case() {
    local name="$1"
    local call="$2"
    local data="$3"
    local concurrency
    local errors
    local ghz_failed
    local output
    local repetition

    for concurrency in $CONCURRENCIES; do
        for (( repetition = 1; repetition <= REPETITIONS; repetition++ )); do
            output="$RESULT_DIR/${name}-r${repetition}-c${concurrency}.json"
            ghz_failed=0
            echo "RUN $name, repetition=$repetition/$REPETITIONS, concurrency=$concurrency, duration=$DURATION"
            if ! ghz \
                --insecure \
                --call "$call" \
                --data "$data" \
                --metadata-file "$ACCOUNTANT_METADATA_FILE" \
                --connections "$CONNECTIONS" \
                --concurrency "$concurrency" \
                --duration "$DURATION" \
                --duration-stop wait \
                --skipFirst "$WARMUP_REQUESTS" \
                --timeout 15s \
                --count-errors \
                --format json \
                --output "$output" \
                "$TARGET"; then
                echo "FAIL $name at repetition $repetition, concurrency $concurrency; result retained"
                ghz_failed=1
            fi

            if [[ -f "$output" ]]; then
                errors="$(
                    jq -r '.count - (.statusCodeDistribution.OK // 0)' "$output"
                )"
                if (( errors > 0 )); then
                    BENCHMARK_FAILURES=$((BENCHMARK_FAILURES + errors))
                fi
                jq -r \
                    --arg case_name "$name" \
                    --arg repetition "$repetition" \
                    --arg concurrency "$concurrency" \
                    '[
                        $case_name,
                        $repetition,
                        $concurrency,
                        .count,
                        .rps,
                        (.average / 1000000),
                        (([.latencyDistribution[] | select(.percentage == 50) | .latency][0] // 0) / 1000000),
                        (([.latencyDistribution[] | select(.percentage == 95) | .latency][0] // 0) / 1000000),
                        (([.latencyDistribution[] | select(.percentage == 99) | .latency][0] // 0) / 1000000),
                        (.statusCodeDistribution.OK // 0),
                        (.count - (.statusCodeDistribution.OK // 0))
                    ] | @tsv' \
                    "$output" >>"$SUMMARY_FILE"
            elif (( ghz_failed > 0 )); then
                BENCHMARK_FAILURES=$((BENCHMARK_FAILURES + 1))
            fi
        done
    done
}

customers_json="$(jq -cn --arg profile "$PROFILE_NAME" '{profileName:$profile,tableName:"enterprise_customers"}')"
orders_json="$(jq -cn --arg profile "$PROFILE_NAME" '{profileName:$profile,tableName:"enterprise_orders"}')"
lines_json="$(jq -cn --arg profile "$PROFILE_NAME" '{profileName:$profile,tableName:"enterprise_order_lines"}')"
customer_row_json="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        --argjson id "$((CUSTOMER_ROWS / 2))" \
        '{profileName:$profile,tableName:"enterprise_customers",id:$id}'
)"
line_row_json="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        --argjson id "$((ORDER_LINE_ROWS / 2))" \
        '{profileName:$profile,tableName:"enterprise_order_lines",id:$id}'
)"
order_search_json="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        --arg order "ORD-$(printf '%012d' "$((ORDER_ROWS / 2))")" \
        '{profileName:$profile,tableName:"enterprise_orders",columnFilters:[{columnName:"order_number",filterType:"EQUALS",value:$order}],limit:20}'
)"
line_scan_json="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        '{profileName:$profile,tableName:"enterprise_order_lines",columnFilters:[{columnName:"description",filterType:"EQUALS",value:"description-never-present"}],limit:20}'
)"

echo "Running enterprise-scale API benchmarks ..."
run_case customer-count komp_ac.tables_data.TablesData.GetTableDataCount "$customers_json"
run_case order-count komp_ac.tables_data.TablesData.GetTableDataCount "$orders_json"
run_case order-line-count komp_ac.tables_data.TablesData.GetTableDataCount "$lines_json"
run_case customer-by-id komp_ac.tables_data.TablesData.GetTableData "$customer_row_json"
run_case order-line-by-id komp_ac.tables_data.TablesData.GetTableData "$line_row_json"
run_case indexed-order-search komp_ac.search2.Search2.SearchTable "$order_search_json"
run_case unindexed-line-search komp_ac.search2.Search2.SearchTable "$line_scan_json"

{
    echo "Enterprise-scale backend benchmark"
    echo "Run: $RUN_ID"
    echo "Profile: $PROFILE_NAME"
    echo "Rows: customers=$CUSTOMER_ROWS products=$PRODUCT_ROWS orders=$ORDER_ROWS order_lines=$ORDER_LINE_ROWS total=$TOTAL_ROWS"
    echo "Hard limits: total_rows=$HARD_TOTAL_ROW_CAP database_bytes=$HARD_DATABASE_BYTE_CAP"
    echo "Load method: table definitions through gRPC, deterministic bulk seed through PostgreSQL, reads through gRPC"
    echo "Failed checks or RPCs: $BENCHMARK_FAILURES"
    echo
    echo "Load results"
    column -t -s $'\t' "$LOAD_FILE" 2>/dev/null || sed -n '1,120p' "$LOAD_FILE"
    echo
    echo "API results"
    column -t -s $'\t' "$SUMMARY_FILE" 2>/dev/null || sed -n '1,160p' "$SUMMARY_FILE"
    echo
    echo "Verification"
    column -t -s $'\t' "$VERIFICATION_FILE" 2>/dev/null || sed -n '1,80p' "$VERIFICATION_FILE"
    echo
    echo "Sizes"
    column -t -s $'\t' "$SIZE_FILE" 2>/dev/null || sed -n '1,80p' "$SIZE_FILE"
} >"$REPORT_FILE"

echo
sed -n '1,260p' "$REPORT_FILE"
echo
echo "Saved enterprise benchmark report:"
echo "$REPORT_FILE"
echo "Raw JSON and TSV results:"
echo "$RESULT_DIR"

REPORT_CONFIG="$RESULT_DIR/config.json"
jq -n \
    --arg suite "enterprise-scale" \
    --arg run_id "$RUN_ID" \
    --arg profile "$PROFILE_NAME" \
    --arg duration "$DURATION" \
    --arg concurrencies "$CONCURRENCIES" \
    --argjson connections "$CONNECTIONS" \
    --argjson repetitions "$REPETITIONS" \
    --argjson warmup_requests "$WARMUP_REQUESTS" \
    --argjson customer_rows "$CUSTOMER_ROWS" \
    --argjson product_rows "$PRODUCT_ROWS" \
    --argjson order_rows "$ORDER_ROWS" \
    --argjson order_line_rows "$ORDER_LINE_ROWS" \
    --argjson total_rows "$TOTAL_ROWS" \
    '{
        suite: $suite,
        run_id: $run_id,
        profile: $profile,
        duration: $duration,
        concurrencies: $concurrencies,
        connections: $connections,
        repetitions: $repetitions,
        warmup_requests: $warmup_requests,
        dataset: {
            customers: $customer_rows,
            products: $product_rows,
            orders: $order_rows,
            order_lines: $order_line_rows,
            total: $total_rows
        }
    }' >"$REPORT_CONFIG"

REPORT_OPTIONS=(--kind enterprise --config "$REPORT_CONFIG")
if [[ -n "${ENTERPRISE_BENCH_BASELINE:-}" ]]; then
    REPORT_OPTIONS+=(--baseline "$ENTERPRISE_BENCH_BASELINE")
fi
if ! python3 "$BENCHMARK_DIR/generate_report.py" "${REPORT_OPTIONS[@]}" "$RESULT_DIR"; then
    echo "Warning: benchmark report generation failed; raw results were retained."
fi

if (( BENCHMARK_FAILURES > 0 )); then
    echo "Enterprise benchmark completed with $BENCHMARK_FAILURES failed checks or RPCs."
    exit 1
fi
