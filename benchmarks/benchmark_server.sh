#!/usr/bin/env bash

set -eu
set -o pipefail

BENCHMARK_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
SERVER_DIR="$(cd -- "$BENCHMARK_DIR/.." && pwd)"
WORKSPACE_DIR="$(cd -- "$SERVER_DIR/.." && pwd)"
BINARY="${BENCH_SERVER_BINARY:-$WORKSPACE_DIR/target/release/server}"
TARGET="${BENCH_TARGET:-[::1]:50052}"
LISTEN_ADDRESS="${BENCH_LISTEN_ADDRESS:-[::1]:50052}"
DURATION="${BENCH_DURATION:-3s}"
CONCURRENCIES="${BENCH_CONCURRENCIES:-8 128}"
CONNECTIONS="${BENCH_CONNECTIONS:-8}"
REPETITIONS="${BENCH_REPETITIONS:-1}"
WARMUP_REQUESTS="${BENCH_WARMUP_REQUESTS:-10}"
DISTRIBUTED_PRODUCT_COUNT="${BENCH_DISTRIBUTED_PRODUCT_COUNT:-128}"
RUN_ID="$(date +%Y%m%d%H%M%S)"
PROFILE_NAME="benchmark_erp_$RUN_ID"
RESULT_DIR="$SERVER_DIR/benchmark-results/server-$RUN_ID"
SUMMARY_FILE="$RESULT_DIR/summary.tsv"
VERIFICATION_FILE="$RESULT_DIR/verification.txt"
SERVER_LOG="$RESULT_DIR/server.log"
METADATA_DIR="$(mktemp -d /tmp/komp-ac-benchmark-metadata.XXXXXX)"
RESET_LOG="$METADATA_DIR/database-reset.log"
CLEANUP_LOG="$METADATA_DIR/database-cleanup.log"
ADMIN_METADATA_FILE="$METADATA_DIR/admin.json"
ACCOUNTANT_METADATA_FILE="$METADATA_DIR/accountant.json"
SERVER_PID=""
DATABASE_WAS_RESET=0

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

    if [[ "$DATABASE_WAS_RESET" == "1" && "${BENCH_KEEP_TEST_DB:-0}" != "1" ]]; then
        echo "Cleaning the dedicated test database ..."
        if ! "$SERVER_DIR/scripts/reset_test_db.sh" \
            >"$CLEANUP_LOG" 2>&1; then
            echo "Warning: test database cleanup failed."
        fi
    fi

    rm -rf -- "$METADATA_DIR"
    rm -rf -- "$SERVER_DIR/tantivy_indexes/$PROFILE_NAME"

    exit "$exit_code"
}

trap cleanup EXIT
trap 'exit 130' INT TERM

require_command ghz
require_command grpcurl
require_command jq
require_command psql
require_command python3
require_command sqlx

for positive_integer_name in DISTRIBUTED_PRODUCT_COUNT REPETITIONS; do
    positive_integer_value="${!positive_integer_name}"
    case "$positive_integer_value" in
        ''|*[!0-9]*)
            echo "$positive_integer_name must be a positive integer"
            exit 1
            ;;
    esac
    if (( positive_integer_value < 1 )); then
        echo "$positive_integer_name must be a positive integer"
        exit 1
    fi
done

case "$WARMUP_REQUESTS" in
    ''|*[!0-9]*)
        echo "BENCH_WARMUP_REQUESTS must be a non-negative integer"
        exit 1
        ;;
esac

mkdir -p "$RESULT_DIR"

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
    echo "Refusing to reset database '$TEST_DB_NAME': its name does not identify it as a test database."
    exit 1
fi

if [[ ! -x "$BINARY" ]]; then
    echo "Release server binary not found at $BINARY"
    echo "Run: cargo build --release -p server"
    exit 1
fi

if [[ "$SERVER_DIR/src/server/run.rs" -nt "$BINARY" ]]; then
    echo "The release server binary is older than the benchmark server changes."
    echo "Run: cargo build --release -p server"
    exit 1
fi

if grpcurl -plaintext "$TARGET" list >/dev/null 2>&1; then
    echo "Another gRPC server is already listening at $TARGET"
    exit 1
fi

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
JWT_SECRET="benchmark-only-$RUN_ID" \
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
    echo "Benchmark server did not start. Last server log lines:"
    tail -40 "$SERVER_LOG"
    exit 1
fi

grpc_request() {
    local call="$1"
    local data="$2"
    local token="${3:-}"
    local -a auth_options=()
    local -a operation_options=()

    if [[ -n "$token" ]]; then
        auth_options=(-H "authorization: Bearer $token")
    fi
    if [[ "$call" == "komp_ac.tables_data.TablesData/PostTableData" ]]; then
        operation_options=(
            -H "idempotency-key: $(</proc/sys/kernel/random/uuid)"
            -H "operation-created-at: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        )
    fi

    printf '%s' "$data" | grpcurl \
        -plaintext \
        "${auth_options[@]}" \
        "${operation_options[@]}" \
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

BENCH_PASSWORD="Benchmark-Only-2026!"
ADMIN_USERNAME="benchmark_admin_$RUN_ID"
ACCOUNTANT_USERNAME="benchmark_accountant_$RUN_ID"

echo "Creating temporary admin and accountant users ..."
ADMIN_REGISTER_JSON="$(
    jq -cn \
        --arg username "$ADMIN_USERNAME" \
        --arg email "$ADMIN_USERNAME@example.invalid" \
        --arg password "$BENCH_PASSWORD" \
        '{
            username: $username,
            email: $email,
            password: $password,
            passwordConfirmation: $password,
            role: "admin",
            timezone: "Europe/Bratislava",
            phoneCountry: "SK"
        }'
)"
ACCOUNTANT_REGISTER_JSON="$(
    jq -cn \
        --arg username "$ACCOUNTANT_USERNAME" \
        --arg email "$ACCOUNTANT_USERNAME@example.invalid" \
        --arg password "$BENCH_PASSWORD" \
        '{
            username: $username,
            email: $email,
            password: $password,
            passwordConfirmation: $password,
            role: "accountant",
            timezone: "Europe/Bratislava",
            phoneCountry: "SK"
        }'
)"

required_request \
    "registering the admin" \
    komp_ac.auth.AuthService/Register \
    "$ADMIN_REGISTER_JSON" >/dev/null
required_request \
    "registering the accountant" \
    komp_ac.auth.AuthService/Register \
    "$ACCOUNTANT_REGISTER_JSON" >/dev/null

ADMIN_LOGIN_JSON="$(
    jq -cn --arg identifier "$ADMIN_USERNAME" --arg password "$BENCH_PASSWORD" \
        '{identifier: $identifier, password: $password}'
)"
ACCOUNTANT_LOGIN_JSON="$(
    jq -cn --arg identifier "$ACCOUNTANT_USERNAME" --arg password "$BENCH_PASSWORD" \
        '{identifier: $identifier, password: $password}'
)"
ADMIN_LOGIN_RESPONSE="$(
    required_request \
        "logging in the admin" \
        komp_ac.auth.AuthService/Login \
        "$ADMIN_LOGIN_JSON"
)"
ACCOUNTANT_LOGIN_RESPONSE="$(
    required_request \
        "logging in the accountant" \
        komp_ac.auth.AuthService/Login \
        "$ACCOUNTANT_LOGIN_JSON"
)"
ADMIN_TOKEN="$(jq -r '.accessToken // empty' <<<"$ADMIN_LOGIN_RESPONSE")"
ACCOUNTANT_TOKEN="$(jq -r '.accessToken // empty' <<<"$ACCOUNTANT_LOGIN_RESPONSE")"

if [[ -z "$ADMIN_TOKEN" || -z "$ACCOUNTANT_TOKEN" ]]; then
    echo "Failed to extract temporary JWT tokens."
    exit 1
fi

jq -cn --arg token "$ADMIN_TOKEN" '{authorization: ("Bearer " + $token)}' \
    >"$ADMIN_METADATA_FILE"
jq -cn --arg token "$ACCOUNTANT_TOKEN" '{authorization: ("Bearer " + $token)}' \
    >"$ACCOUNTANT_METADATA_FILE"
chmod 600 "$ADMIN_METADATA_FILE" "$ACCOUNTANT_METADATA_FILE"
unset BENCH_PASSWORD ADMIN_LOGIN_RESPONSE ACCOUNTANT_LOGIN_RESPONSE

create_table() {
    local table_name="$1"
    local columns="$2"
    local links="$3"
    local indexes="$4"
    local row_display_column="$5"
    local request

    request="$(
        jq -cn \
            --arg profile "$PROFILE_NAME" \
            --arg table "$table_name" \
            --argjson columns "$columns" \
            --argjson links "$links" \
            --argjson indexes "$indexes" \
            --arg display "$row_display_column" \
            '{
                profileName: $profile,
                tableName: $table,
                columns: [$columns[] | if .fieldType == "MONEY" then . + {currency: "EUR"} else . end],
                links: $links,
                indexes: $indexes,
                rowDisplayColumns: (if $display == "id" then [] else [$display] end),
                accountingCurrency: "EUR"
            }'
    )"

    required_request \
        "creating $table_name" \
        komp_ac.table_definition.TableDefinition/PostTableDefinition \
        "$request" \
        "$ADMIN_TOKEN" >/dev/null
}

echo "Provisioning temporary ERP/CRM profile '$PROFILE_NAME' ..."
create_table \
    customers \
    '[{"name":"name","fieldType":"TEXT"},{"name":"email","fieldType":"TEXT"},{"name":"phone","fieldType":"PHONE"},{"name":"country","fieldType":"TEXT"},{"name":"credit_limit","fieldType":"MONEY"},{"name":"active","fieldType":"BOOLEAN"}]' \
    '[]' \
    '["name","email"]' \
    name \
    EUR
create_table \
    products \
    '[{"name":"sku","fieldType":"TEXT"},{"name":"name","fieldType":"TEXT"},{"name":"unit_price","fieldType":"MONEY"},{"name":"stock","fieldType":"INT","quantityLedger":true},{"name":"active","fieldType":"BOOLEAN"}]' \
    '[]' \
    '["sku","name"]' \
    name \
    EUR
create_table \
    sales_orders \
    '[{"name":"order_number","fieldType":"TEXT"},{"name":"status","fieldType":"TEXT"},{"name":"ordered_at","fieldType":"INSTANT"},{"name":"total","fieldType":"MONEY"}]' \
    '[{"linkedTableName":"customers","required":true}]' \
    '["order_number","status"]' \
    order_number \
    EUR
create_table \
    sales_order_lines \
    '[{"name":"quantity","fieldType":"INT"},{"name":"unit_price","fieldType":"MONEY"},{"name":"line_total","fieldType":"MONEY"},{"name":"processed","fieldType":"INT"}]' \
    '[{"linkedTableName":"sales_orders","required":true},{"linkedTableName":"products","required":true}]' \
    '[]' \
    id \
    EUR
create_table \
    invoices \
    '[{"name":"invoice_number","fieldType":"TEXT"},{"name":"issued_on","fieldType":"DATE"},{"name":"due_on","fieldType":"DATE"},{"name":"total","fieldType":"MONEY"},{"name":"paid","fieldType":"BOOLEAN"}]' \
    '[{"linkedTableName":"customers","required":true},{"linkedTableName":"sales_orders","required":true}]' \
    '["invoice_number"]' \
    invoice_number \
    EUR
create_table \
    activities \
    '[{"name":"kind","fieldType":"TEXT"},{"name":"note","fieldType":"TEXT"},{"name":"occurred_at","fieldType":"INSTANT"}]' \
    '[{"linkedTableName":"customers","required":true}]' \
    '["kind"]' \
    id \
    ''

PROFILE_TREE="$(
    required_request \
        "reading the provisioned profile" \
        komp_ac.table_definition.TableDefinition/GetProfileTree \
        '{}'
)"
LINE_TABLE_ID="$(
    jq -r \
        --arg profile "$PROFILE_NAME" \
        '.profiles[] | select(.name == $profile) | .tables[] | select(.name == "sales_order_lines") | .id' \
        <<<"$PROFILE_TREE"
)"
CUSTOMER_TABLE_ID="$(
    jq -r \
        --arg profile "$PROFILE_NAME" \
        '.profiles[] | select(.name == $profile) | .tables[] | select(.name == "customers") | .id' \
        <<<"$PROFILE_TREE"
)"
PRODUCT_TABLE_ID="$(
    jq -r \
        --arg profile "$PROFILE_NAME" \
        '.profiles[] | select(.name == $profile) | .tables[] | select(.name == "products") | .id' \
        <<<"$PROFILE_TREE"
)"
SCRIPT_JSON="$(
    jq -cn \
        --argjson table_id "$LINE_TABLE_ID" \
        '{
            tableDefinitionId: $table_id,
            targetColumn: "line_total",
            script: "(money-mul (steel_get_column \"sales_order_lines\" \"unit_price\") (steel_get_column \"sales_order_lines\" \"quantity\"))",
            description: "Quantity multiplied by unit price"
        }'
)"
required_request \
    "creating the order-line calculation" \
    komp_ac.table_script.TableScript/PostTableScript \
    "$SCRIPT_JSON" \
    "$ADMIN_TOKEN" >/dev/null
QUANTITY_SCRIPT_JSON="$(
    jq -cn \
        --argjson table_id "$LINE_TABLE_ID" \
        '{
            tableDefinitionId: $table_id,
            targetColumn: "processed",
            script: "(quantity-add \"products\" \"stock\" (steel_get_column \"sales_order_lines\" \"quantity\"))",
            description: "Project order-line quantities into product stock"
        }'
)"
required_request \
    "creating the quantity-ledger projection" \
    komp_ac.table_script.TableScript/PostTableScript \
    "$QUANTITY_SCRIPT_JSON" \
    "$ADMIN_TOKEN" >/dev/null

post_fixture_row() {
    local table_name="$1"
    local data="$2"
    local request

    request="$(
        jq -cn \
            --arg profile "$PROFILE_NAME" \
            --arg table "$table_name" \
            --argjson data "$data" \
            '{profileName: $profile, tableName: $table, data: $data}'
    )"
    required_request \
        "inserting a fixture into $table_name" \
        komp_ac.tables_data.TablesData/PostTableData \
        "$request" \
        "$ACCOUNTANT_TOKEN"
}

echo "Creating linked seed records ..."
CUSTOMER_RESPONSE="$(
    post_fixture_row customers \
        '{"name":"Benchmark Customer","email":"customer@example.invalid","phone":"+421901123456","country":"SK","credit_limit":"10000.00","active":true}'
)"
PRODUCT_RESPONSE="$(
    post_fixture_row products \
        '{"sku":"BENCH-001","name":"Benchmark Product","unit_price":"19.99","active":true}'
)"
CUSTOMER_ID="$(jq -r '.insertedId' <<<"$CUSTOMER_RESPONSE")"
PRODUCT_ID="$(jq -r '.insertedId' <<<"$PRODUCT_RESPONSE")"
DISTRIBUTED_PRODUCT_IDS_JSON='[]'
DISTRIBUTED_PRODUCT_IDS_CSV=''
distributed_product_index=1
echo "Creating $DISTRIBUTED_PRODUCT_COUNT distributed benchmark products ..."
while (( distributed_product_index <= DISTRIBUTED_PRODUCT_COUNT )); do
    DISTRIBUTED_PRODUCT_DATA="$(
        jq -cn \
            --arg sku "BENCH-DIST-$distributed_product_index" \
            --arg name "Benchmark Distributed Product $distributed_product_index" \
            '{
                sku: $sku,
                name: $name,
                unit_price: "19.99",
                active: true
            }'
    )"
    DISTRIBUTED_PRODUCT_RESPONSE="$(
        post_fixture_row products "$DISTRIBUTED_PRODUCT_DATA"
    )"
    DISTRIBUTED_PRODUCT_ID="$(
        jq -r '.insertedId' <<<"$DISTRIBUTED_PRODUCT_RESPONSE"
    )"
    DISTRIBUTED_PRODUCT_IDS_JSON="$(
        jq -cn \
            --argjson ids "$DISTRIBUTED_PRODUCT_IDS_JSON" \
            --argjson id "$DISTRIBUTED_PRODUCT_ID" \
            '$ids + [$id]'
    )"
    if [[ -n "$DISTRIBUTED_PRODUCT_IDS_CSV" ]]; then
        DISTRIBUTED_PRODUCT_IDS_CSV+=,
    fi
    DISTRIBUTED_PRODUCT_IDS_CSV+="$DISTRIBUTED_PRODUCT_ID"
    distributed_product_index=$((distributed_product_index + 1))
done
ORDER_DATA="$(
    jq -cn \
        --argjson customer_id "$CUSTOMER_ID" \
        '{
            order_number: "BENCH-ORDER-1",
            status: "open",
            ordered_at: "2026-07-20T12:00:00",
            total: "39.98",
            customers_id: $customer_id
        }'
)"
ORDER_RESPONSE="$(post_fixture_row sales_orders "$ORDER_DATA")"
ORDER_ID="$(jq -r '.insertedId' <<<"$ORDER_RESPONSE")"
LINE_DATA="$(
    jq -cn \
        --argjson order_id "$ORDER_ID" \
        --argjson product_id "$PRODUCT_ID" \
        '{
            quantity: 2,
            unit_price: "19.99",
            line_total: "39.98",
            processed: 2,
            sales_orders_id: $order_id,
            products_id: $product_id
        }'
)"
LINE_RESPONSE="$(post_fixture_row sales_order_lines "$LINE_DATA")"
LINE_ID="$(jq -r '.insertedId' <<<"$LINE_RESPONSE")"
INVOICE_DATA="$(
    jq -cn \
        --argjson customer_id "$CUSTOMER_ID" \
        --argjson order_id "$ORDER_ID" \
        '{
            invoice_number: "BENCH-INV-1",
            issued_on: "2026-07-20",
            due_on: "2026-08-03",
            total: "39.98",
            paid: false,
            customers_id: $customer_id,
            sales_orders_id: $order_id
        }'
)"
post_fixture_row invoices "$INVOICE_DATA" >/dev/null

JOURNAL_SETUP_JSON="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        '{
            profileName: $profile,
            currency: "EUR",
            description: "Benchmark journal",
            journalName: "BENCHJOUR",
            lines: [{side: "JOURNAL_SIDE_DEBIT", accountCode: "311", amount: "10.00", description: "Benchmark line"}]
        }'
)"
JOURNAL_SETUP_RESPONSE="$(
    required_request \
        "creating the benchmark journal" \
        komp_ac.accounting.Accounting/PostJournal \
        "$JOURNAL_SETUP_JSON" \
        "$ACCOUNTANT_TOKEN"
)"
JOURNAL_ID="$(jq -r '.id' <<<"$JOURNAL_SETUP_RESPONSE")"

declare -a RESULT_FILES=()
BENCHMARK_CASE_COUNT=0

run_case() {
    local name="$1"
    local call="$2"
    local data="$3"
    local role="$4"
    local concurrency
    local output
    local repetition
    local metadata_file
    local -a metadata_options=()
    local -a warmup_options=()

    BENCHMARK_CASE_COUNT=$((BENCHMARK_CASE_COUNT + 1))

    case "$role" in
        admin) metadata_file="$ADMIN_METADATA_FILE" ;;
        accountant) metadata_file="$ACCOUNTANT_METADATA_FILE" ;;
        none) ;;
        *) echo "Unknown benchmark role: $role"; exit 1 ;;
    esac
    if [[ -n "${metadata_file:-}" ]]; then
        if [[ "$call" == "komp_ac.tables_data.TablesData.PostTableData" ]]; then
            local post_metadata_file="$METADATA_DIR/${name}-post.json"
            jq \
                '. + {
                    "idempotency-key": "{{.UUID}}",
                    "operation-created-at": "{{.Timestamp}}"
                }' \
                "$metadata_file" >"$post_metadata_file"
            metadata_options=(--metadata-file "$post_metadata_file")
        else
            metadata_options=(--metadata-file "$metadata_file")
        fi
    fi
    case "$call" in
        komp_ac.tables_data.TablesData.PostTableData|\
        komp_ac.accounting.Accounting.PostJournal|\
        komp_ac.document_data.DocumentDataService.SaveDocument)
            ;;
        *)
            warmup_options=(--skipFirst "$WARMUP_REQUESTS")
            ;;
    esac

    for concurrency in $CONCURRENCIES; do
        for (( repetition = 1; repetition <= REPETITIONS; repetition++ )); do
            output="$RESULT_DIR/${name}-r${repetition}-c${concurrency}.json"
            echo "RUN  $name, repetition=$repetition/$REPETITIONS, concurrency=$concurrency, duration=$DURATION"

            if ghz \
                --insecure \
                --call "$call" \
                --data "$data" \
                --connections "$CONNECTIONS" \
                --concurrency "$concurrency" \
                --duration "$DURATION" \
                --duration-stop wait \
                "${warmup_options[@]}" \
                --timeout 5s \
                --count-errors \
                --format json \
                --output "$output" \
                "${metadata_options[@]}" \
                "$TARGET"; then
                RESULT_FILES+=("$output")
            else
                echo "FAIL $name at repetition $repetition, concurrency $concurrency; continuing"
            fi
        done
    done
}

PROFILE_JSON="$(jq -cn --arg profile "$PROFILE_NAME" '{profileName: $profile}')"
CUSTOMERS_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{profileName: $profile, tableName: "customers"}'
)"
CUSTOMER_POSITION_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{profileName: $profile, tableName: "customers", position: 1}'
)"
CUSTOMER_ROW_JSON="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        --argjson customer_id "$CUSTOMER_ID" \
        '{profileName: $profile, tableName: "customers", id: $customer_id}'
)"
STRUCTURE_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{profileName: $profile, tableNames: ["customers", "products", "sales_orders", "sales_order_lines", "invoices", "activities"]}'
)"
VALIDATION_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{profileName: $profile, tableName: "customers"}'
)"
SEARCH_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{profileName: $profile, tableName: "customers", freeQuery: "Benchmark", limit: 20}'
)"
SEARCH2_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{profileName: $profile, tableName: "customers", textQuery: "Benchmark", limit: 20}'
)"
ACCOUNTING_QUEUE_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{profileName: $profile, pageSize: 20}'
)"
RENAME_HISTORY_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" '{profileName: $profile}'
)"
HYDRATE_SCRIPT_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{
            profileName: $profile,
            tableName: "sales_order_lines",
            rowId: 0,
            rowData: {quantity: "2", unit_price: "19.99", line_total: "39.98", processed: "2"}
        }'
)"
ANALYTICS_QUERY_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{profileName: $profile, sql: "SELECT id, name FROM customers ORDER BY id LIMIT 100", maxRows: 100}'
)"
ECB_PREVIEW_JSON='{"originalAmount":"100.00","originalCurrency":"EUR","conversionContext":"ECB_CONVERSION_CONTEXT_ORDINARY_TRANSACTION","conversionBasisDate":"2026-07-20"}'
DOCUMENT_LIST_JSON='{"limit":20}'
CUSTOMER_WRITE_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{
            profileName: $profile,
            tableName: "customers",
            data: {
                name: "Benchmark Load Customer",
                email: "load@example.invalid",
                phone: "+421901123456",
                country: "SK",
                credit_limit: "1000.00",
                active: true
            }
        }'
)"
ORDER_LINE_WRITE_JSON="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        --argjson order_id "$ORDER_ID" \
        --argjson product_id "$PRODUCT_ID" \
        '{
            profileName: $profile,
            tableName: "sales_order_lines",
            data: {
                quantity: 2,
                unit_price: "19.99",
                line_total: "39.98",
                processed: 2,
                sales_orders_id: $order_id,
                products_id: $product_id
            }
        }'
)"
DISTRIBUTED_ORDER_LINE_WRITE_JSON="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        --argjson order_id "$ORDER_ID" \
        --argjson product_ids "$DISTRIBUTED_PRODUCT_IDS_JSON" \
        '$product_ids | map({
            profileName: $profile,
            tableName: "sales_order_lines",
            data: {
                quantity: 2,
                unit_price: "19.99",
                line_total: "39.98",
                processed: 2,
                sales_orders_id: $order_id,
                products_id: .
            }
        })'
)"
JOURNAL_WRITE_JSON="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        --argjson journal_id "$JOURNAL_ID" \
        '{
            profileName: $profile,
            journalId: $journal_id,
            lines: [{side: "JOURNAL_SIDE_DEBIT", accountCode: "311", amount: "10.00", description: "Benchmark line"}]
        }'
)"
DOCUMENT_WRITE_JSON="$(
    jq -cn \
        --arg profile "$PROFILE_NAME" \
        --argjson customer_id "$CUSTOMER_ID" \
        --argjson customer_table_id "$CUSTOMER_TABLE_ID" \
        '{
            sourceRecords: [{profileName: $profile, tableName: "customers", tableDefId: $customer_table_id, recordId: $customer_id}],
            templateName: "benchmark-invoice",
            templateKind: "invoice",
            dataJson: "{\"benchmark\":true}"
        }'
)"

echo
echo "Running the short full-stack benchmark suite ..."
echo "Results: $RESULT_DIR"

run_case customer-insert komp_ac.tables_data.TablesData.PostTableData "$CUSTOMER_WRITE_JSON" accountant
run_case order-line-insert komp_ac.tables_data.TablesData.PostTableData "$ORDER_LINE_WRITE_JSON" accountant
run_case order-line-distributed komp_ac.tables_data.TablesData.PostTableData "$DISTRIBUTED_ORDER_LINE_WRITE_JSON" accountant
run_case journal-insert komp_ac.accounting.Accounting.PostJournal "$JOURNAL_WRITE_JSON" accountant
run_case document-insert komp_ac.document_data.DocumentDataService.SaveDocument "$DOCUMENT_WRITE_JSON" accountant
run_case column-types komp_ac.table_definition.TableDefinition.ListColumnTypes '{}' none
run_case profile-tree komp_ac.table_definition.TableDefinition.GetProfileTree '{}' none
run_case profile-details komp_ac.table_definition.TableDefinition.GetProfileDetails "$PROFILE_JSON" none
run_case rename-history komp_ac.table_definition.TableDefinition.GetColumnAliasRenameHistory "$RENAME_HISTORY_JSON" none
run_case table-structure komp_ac.table_structure.TableStructureService.GetTableStructure "$STRUCTURE_JSON" none
run_case table-validation komp_ac.table_validation.TableValidationService.GetTableValidation "$VALIDATION_JSON" none
run_case table-scripts komp_ac.table_script.TableScript.GetTableScripts "$CUSTOMERS_JSON" none
run_case hydrate-script komp_ac.table_script.TableScript.HydrateScriptDependencies "$HYDRATE_SCRIPT_JSON" none
run_case table-count komp_ac.tables_data.TablesData.GetTableDataCount "$CUSTOMERS_JSON" accountant
run_case table-row komp_ac.tables_data.TablesData.GetTableData "$CUSTOMER_ROW_JSON" accountant
run_case table-first-row komp_ac.tables_data.TablesData.GetTableDataByPosition "$CUSTOMER_POSITION_JSON" accountant
run_case search komp_ac.search.Searcher.Search "$SEARCH_JSON" none
run_case search2 komp_ac.search2.Search2.SearchTable "$SEARCH2_JSON" none
run_case authorization komp_ac.auth.AuthService.GetAuthorization '{}' accountant
run_case accounting-status komp_ac.accounting.Accounting.GetAccountingStatus "$PROFILE_JSON" accountant
run_case accounting-queue komp_ac.accounting.Accounting.ListUnbalancedJournals "$ACCOUNTING_QUEUE_JSON" accountant
run_case analytics-catalog komp_ac.analytics.AnalyticsService.GetAnalyticsCatalog "$PROFILE_JSON" accountant
run_case analytics-query komp_ac.analytics.AnalyticsService.ExecuteAnalyticsQuery "$ANALYTICS_QUERY_JSON" accountant
run_case ecb-preview komp_ac.ecb.EcbService.PreviewEcbConversion "$ECB_PREVIEW_JSON" accountant
run_case document-list komp_ac.document_data.DocumentDataService.GetDocuments "$DOCUMENT_LIST_JSON" accountant

VERIFICATION_FAILURES=0

verification_pass() {
    printf 'PASS\t%s\t%s\n' "$1" "$2" >>"$VERIFICATION_FILE"
}

verification_fail() {
    printf 'FAIL\t%s\t%s\n' "$1" "$2" >>"$VERIFICATION_FILE"
    VERIFICATION_FAILURES=$((VERIFICATION_FAILURES + 1))
}

verify_equal() {
    local name="$1"
    local expected="$2"
    local actual="$3"

    if [[ "$actual" == "$expected" ]]; then
        verification_pass "$name" "expected=$expected actual=$actual"
    else
        verification_fail "$name" "expected=$expected actual=$actual"
    fi
}

db_value() {
    psql "$TEST_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 -c "$1"
}

verify_sql_equal() {
    local name="$1"
    local expected="$2"
    local query="$3"
    local actual

    if actual="$(db_value "$query" 2>>"$VERIFICATION_FILE")"; then
        actual="${actual//$'\n'/ }"
        verify_equal "$name" "$expected" "$actual"
    else
        verification_fail "$name" "database query failed"
    fi
}

case_ok_sum() {
    local case_name="$1"
    local total=0
    local output
    local filename

    for output in "${RESULT_FILES[@]}"; do
        filename="$(basename -- "$output")"
        if [[ "$filename" == "$case_name-r"*-c*.json ]]; then
            total=$((total + $(jq -r '.statusCodeDistribution.OK // 0' "$output")))
        fi
    done
    printf '%s' "$total"
}

printf 'status\tcheck\tdetails\n' >"$VERIFICATION_FILE"
echo
echo "Verifying benchmark data and indexing ..."

CUSTOMER_WRITE_OK="$(case_ok_sum customer-insert)"
ORDER_LINE_WRITE_OK="$(case_ok_sum order-line-insert)"
DISTRIBUTED_ORDER_LINE_WRITE_OK="$(case_ok_sum order-line-distributed)"
JOURNAL_WRITE_OK="$(case_ok_sum journal-insert)"
DOCUMENT_WRITE_OK="$(case_ok_sum document-insert)"
EXPECTED_CUSTOMERS=$((CUSTOMER_WRITE_OK + 1))
EXPECTED_PRODUCT_STOCK=$((2 + ORDER_LINE_WRITE_OK * 2))
EXPECTED_QUANTITY_LEDGER_ENTRIES=$((ORDER_LINE_WRITE_OK + 1))
CONCURRENCY_COUNT=0
for _ in $CONCURRENCIES; do
    CONCURRENCY_COUNT=$((CONCURRENCY_COUNT + 1))
done
EXPECTED_RESULT_FILES=$((BENCHMARK_CASE_COUNT * CONCURRENCY_COUNT * REPETITIONS))
RESULT_ERROR_TOTAL=0
for output in "${RESULT_FILES[@]}"; do
    RESULT_ERROR_TOTAL=$((
        RESULT_ERROR_TOTAL
        + $(jq -r '.count - (.statusCodeDistribution.OK // 0)' "$output")
    ))
done

verify_equal benchmark-result-file-count "$EXPECTED_RESULT_FILES" "${#RESULT_FILES[@]}"
verify_equal benchmark-rpc-error-count 0 "$RESULT_ERROR_TOTAL"

verify_sql_equal \
    customer-row-count \
    "$EXPECTED_CUSTOMERS" \
    "SELECT COUNT(*) FROM \"$PROFILE_NAME\".customers WHERE deleted = FALSE"
verify_sql_equal \
    customer-load-row-count \
    "$CUSTOMER_WRITE_OK" \
    "SELECT COUNT(*)
       FROM \"$PROFILE_NAME\".customers row_data
      WHERE row_data.deleted = FALSE
        AND to_jsonb(row_data) ->> (
            SELECT columns.physical_name
              FROM table_definition_columns columns
              JOIN table_definitions definitions
                ON definitions.id = columns.table_definition_id
              JOIN schemas profiles ON profiles.id = definitions.schema_id
             WHERE profiles.name = '$PROFILE_NAME'
               AND definitions.table_name = 'customers'
               AND columns.display_name = 'name'
        ) = 'Benchmark Load Customer'"
verify_sql_equal \
    product-stock \
    "$EXPECTED_PRODUCT_STOCK" \
    "SELECT to_jsonb(row_data) ->> (
            SELECT columns.physical_name
              FROM table_definition_columns columns
              JOIN table_definitions definitions
                ON definitions.id = columns.table_definition_id
              JOIN schemas profiles ON profiles.id = definitions.schema_id
             WHERE profiles.name = '$PROFILE_NAME'
               AND definitions.table_name = 'products'
               AND columns.display_name = 'stock'
        )
       FROM \"$PROFILE_NAME\".products row_data
      WHERE row_data.id = $PRODUCT_ID
        AND row_data.deleted = FALSE"
verify_sql_equal \
    quantity-ledger-entry-count \
    "$EXPECTED_QUANTITY_LEDGER_ENTRIES" \
    "SELECT COUNT(*)
       FROM \"$PROFILE_NAME\".quantity_ledger
      WHERE name LIKE 'column:$PRODUCT_TABLE_ID:$PRODUCT_ID:%'"
verify_sql_equal \
    quantity-ledger-contribution-count \
    "$EXPECTED_QUANTITY_LEDGER_ENTRIES" \
    "SELECT COUNT(*)
       FROM quantity_ledger_script_contributions
      WHERE source_table_definition_id = $LINE_TABLE_ID
        AND target_table_definition_id = $PRODUCT_TABLE_ID
        AND target_row_id = $PRODUCT_ID"
verify_sql_equal \
    distributed-product-row-count \
    "$DISTRIBUTED_PRODUCT_COUNT" \
    "SELECT COUNT(*)
       FROM \"$PROFILE_NAME\".products
      WHERE id IN ($DISTRIBUTED_PRODUCT_IDS_CSV)
        AND deleted = FALSE"
verify_sql_equal \
    distributed-product-stock \
    "$((DISTRIBUTED_ORDER_LINE_WRITE_OK * 2))" \
    "SELECT COALESCE(SUM(COALESCE((
            to_jsonb(row_data) ->> (
                SELECT columns.physical_name
                  FROM table_definition_columns columns
                  JOIN table_definitions definitions
                    ON definitions.id = columns.table_definition_id
                  JOIN schemas profiles ON profiles.id = definitions.schema_id
                 WHERE profiles.name = '$PROFILE_NAME'
                   AND definitions.table_name = 'products'
                   AND columns.display_name = 'stock'
            )
        )::BIGINT, 0)), 0)
       FROM \"$PROFILE_NAME\".products row_data
      WHERE row_data.id IN ($DISTRIBUTED_PRODUCT_IDS_CSV)
        AND row_data.deleted = FALSE"
verify_sql_equal \
    distributed-quantity-ledger-entry-count \
    "$DISTRIBUTED_ORDER_LINE_WRITE_OK" \
    "SELECT COUNT(*)
       FROM \"$PROFILE_NAME\".quantity_ledger
      WHERE name LIKE 'column:$PRODUCT_TABLE_ID:%'
        AND split_part(name, ':', 3)::BIGINT
            IN ($DISTRIBUTED_PRODUCT_IDS_CSV)"
verify_sql_equal \
    distributed-quantity-ledger-contribution-count \
    "$DISTRIBUTED_ORDER_LINE_WRITE_OK" \
    "SELECT COUNT(*)
       FROM quantity_ledger_script_contributions
      WHERE source_table_definition_id = $LINE_TABLE_ID
        AND target_table_definition_id = $PRODUCT_TABLE_ID
        AND target_row_id IN ($DISTRIBUTED_PRODUCT_IDS_CSV)"
verify_sql_equal \
    seed-order-line-total \
    39.98 \
    "SELECT to_jsonb(row_data) ->> (
            SELECT columns.physical_name
              FROM table_definition_columns columns
              JOIN table_definitions definitions
                ON definitions.id = columns.table_definition_id
              JOIN schemas profiles ON profiles.id = definitions.schema_id
             WHERE profiles.name = '$PROFILE_NAME'
               AND definitions.table_name = 'sales_order_lines'
               AND columns.display_name = 'line_total'
        )
       FROM \"$PROFILE_NAME\".sales_order_lines row_data
      WHERE row_data.id = $LINE_ID"
verify_sql_equal \
    seed-order-line-links \
    1 \
    "SELECT COUNT(*)
       FROM \"$PROFILE_NAME\".sales_order_lines
      WHERE id = $LINE_ID
        AND sales_orders_id = $ORDER_ID
        AND products_id = $PRODUCT_ID
        AND deleted = FALSE"
verify_sql_equal \
    journal-entry-count \
    1 \
    "SELECT COUNT(*) FROM \"$PROFILE_NAME\".general_ledger"
verify_sql_equal \
    journal-line-count \
    "$((JOURNAL_WRITE_OK + 1))" \
    "SELECT COUNT(*) FROM \"$PROFILE_NAME\".journal_lines"
verify_sql_equal \
    invalid-journal-count \
    0 \
    "SELECT COUNT(*)
       FROM \"$PROFILE_NAME\".general_ledger journals
      WHERE (
            journals.journal_name <> 'BENCHJOUR'
            OR
            journals.currency <> 'EUR'
            OR journals.description <> 'Benchmark journal'
            OR journals.total_debit <> $((JOURNAL_WRITE_OK + 1)) * 10.00
            OR journals.total_credit <> 0
            OR journals.balance <> -$((JOURNAL_WRITE_OK + 1)) * 10.00
            OR journals.active_line_count <> $((JOURNAL_WRITE_OK + 1))
        )"
verify_sql_equal \
    document-run-count \
    "$DOCUMENT_WRITE_OK" \
    "SELECT COUNT(*) FROM document_data_runs"
verify_sql_equal \
    document-snapshot-count \
    "$DOCUMENT_WRITE_OK" \
    "SELECT COUNT(*) FROM document_data_snapshots"
verify_sql_equal \
    invalid-document-snapshot-count \
    0 \
    "SELECT COUNT(*)
       FROM document_data_snapshots snapshots
      WHERE snapshots.template_name IS DISTINCT FROM 'benchmark-invoice'
         OR snapshots.template_kind IS DISTINCT FROM 'invoice'
         OR snapshots.data <> '{\"benchmark\":true}'::jsonb
         OR snapshots.version_number <> 1"

OUTBOX_PENDING=""
OUTBOX_QUERY="SELECT COUNT(*) FROM search_index_outbox WHERE profile_name = '$PROFILE_NAME'"
OUTBOX_DEADLINE=$((SECONDS + 10))
while (( SECONDS < OUTBOX_DEADLINE )); do
    if ! OUTBOX_PENDING="$(db_value "$OUTBOX_QUERY" 2>>"$VERIFICATION_FILE")"; then
        break
    fi
    if [[ "$OUTBOX_PENDING" == "0" ]]; then
        break
    fi
    sleep 0.1
done
if [[ "$OUTBOX_PENDING" == "0" ]]; then
    verification_pass search-index-outbox "pending=0"
else
    verification_fail search-index-outbox "pending=${OUTBOX_PENDING:-query-failed}"
    db_value \
        "SELECT id, table_name, row_id, operation, attempts, COALESCE(last_error, '')
           FROM search_index_outbox
          WHERE profile_name = '$PROFILE_NAME'
          ORDER BY id
          LIMIT 20" >>"$VERIFICATION_FILE" 2>&1 || true
fi

VERIFY_SEARCH_JSON="$(
    jq -cn --arg profile "$PROFILE_NAME" \
        '{profileName: $profile, tableName: "customers", freeQuery: "Benchmark Load Customer", limit: 1}'
)"
if VERIFY_SEARCH_RESPONSE="$(
    grpc_request \
        komp_ac.search.Searcher/Search \
        "$VERIFY_SEARCH_JSON" 2>>"$VERIFICATION_FILE"
)"; then
    VERIFY_SEARCH_HITS="$(jq -r '.hits | length' <<<"$VERIFY_SEARCH_RESPONSE")"
    if (( VERIFY_SEARCH_HITS > 0 )); then
        verification_pass representative-search "hits=$VERIFY_SEARCH_HITS"
    else
        verification_fail representative-search "hits=0"
    fi
else
    verification_fail representative-search "RPC failed"
fi

if [[ -s "$SERVER_LOG" ]] && awk '
    /ERROR|panicked|Search indexing job failed|Failed to drain durable search-index outbox/ {
        found = 1
    }
    END { exit found ? 0 : 1 }
' "$SERVER_LOG"; then
    verification_fail server-error-log "error-level server messages found"
    awk '
        /ERROR|panicked|Search indexing job failed|Failed to drain durable search-index outbox/
    ' "$SERVER_LOG" | tail -20 >>"$VERIFICATION_FILE"
else
    verification_pass server-error-log "no error-level server messages"
fi

printf 'case\trepetition\tconcurrency\trequests\trps\taverage_ms\tp50_ms\tp95_ms\tp99_ms\tok\terrors\n' \
    >"$SUMMARY_FILE"

for output in "${RESULT_FILES[@]}"; do
    filename="$(basename -- "$output" .json)"
    concurrency="${filename##*-c}"
    case_and_repetition="${filename%-c*}"
    repetition="${case_and_repetition##*-r}"
    case_name="${case_and_repetition%-r*}"

    jq -r \
        --arg case_name "$case_name" \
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
done

echo
echo "Finished. Summary:"
column -t -s $'\t' "$SUMMARY_FILE" 2>/dev/null || sed -n '1,260p' "$SUMMARY_FILE"
echo
echo "Data verification:"
column -t -s $'\t' "$VERIFICATION_FILE" 2>/dev/null || sed -n '1,260p' "$VERIFICATION_FILE"
echo
echo "Complete JSON results, logs, and summary:"
echo "$RESULT_DIR"
echo
echo "The dedicated test database and temporary search index will now be cleaned."
echo "Bulk import, backup/restore, and destructive production operations are excluded."

REPORT_CONFIG="$RESULT_DIR/config.json"
jq -n \
    --arg suite "full-stack" \
    --arg run_id "$RUN_ID" \
    --arg profile "$PROFILE_NAME" \
    --arg duration "$DURATION" \
    --arg concurrencies "$CONCURRENCIES" \
    --argjson connections "$CONNECTIONS" \
    --argjson repetitions "$REPETITIONS" \
    --argjson warmup_requests "$WARMUP_REQUESTS" \
    --argjson distributed_product_count "$DISTRIBUTED_PRODUCT_COUNT" \
    '{
        suite: $suite,
        run_id: $run_id,
        profile: $profile,
        duration: $duration,
        concurrencies: $concurrencies,
        connections: $connections,
        repetitions: $repetitions,
        warmup_requests: $warmup_requests,
        distributed_product_count: $distributed_product_count
    }' >"$REPORT_CONFIG"

REPORT_OPTIONS=(--kind server --config "$REPORT_CONFIG")
if [[ -n "${BENCH_BASELINE:-}" ]]; then
    REPORT_OPTIONS+=(--baseline "$BENCH_BASELINE")
fi
if ! python3 "$BENCHMARK_DIR/generate_report.py" "${REPORT_OPTIONS[@]}" "$RESULT_DIR"; then
    echo "Warning: benchmark report generation failed; raw results were retained."
fi

if (( VERIFICATION_FAILURES > 0 )); then
    echo
    echo "Benchmark data verification failed with $VERIFICATION_FAILURES problem(s)."
    exit 1
fi
