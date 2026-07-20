#!/usr/bin/env bash

set -u
set -o pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
SERVER_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"

TARGET="${BENCH_TARGET:-[::1]:50051}"
DURATION="${BENCH_DURATION:-5s}"
CONCURRENCIES="${BENCH_CONCURRENCIES:-8 128}"
CONNECTIONS="${BENCH_CONNECTIONS:-8}"
TOKEN="${BENCH_TOKEN:-}"
PROFILE_NAME="${BENCH_PROFILE:-}"
TABLE_NAME="${BENCH_TABLE:-}"
ROW_ID="${BENCH_ROW_ID:-}"
SEARCH_QUERY="${BENCH_SEARCH_QUERY:-a}"
RUN_ID="$(date +%Y%m%d-%H%M%S)"
RESULT_DIR="$SERVER_DIR/benchmark-results/server-$RUN_ID"
DISCOVERY_FILE="$RESULT_DIR/profile-tree.json"
SUMMARY_FILE="$RESULT_DIR/summary.tsv"

require_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "Missing command: $1"
        echo "Enter the project Nix environment first: nix develop"
        exit 1
    fi
}

require_command ghz
require_command grpcurl
require_command jq

mkdir -p "$RESULT_DIR"

echo "Checking gRPC server at $TARGET ..."
if ! grpcurl -plaintext "$TARGET" list >/dev/null; then
    echo "Cannot reach the reflected gRPC server at $TARGET."
    echo "Start target/release/server and run this script again."
    exit 1
fi

if ! grpcurl \
    -plaintext \
    -d '{}' \
    "$TARGET" \
    komp_ac.table_definition.TableDefinition/GetProfileTree \
    >"$DISCOVERY_FILE"; then
    echo "Could not retrieve the profile tree."
    exit 1
fi

if [[ -z "$PROFILE_NAME" ]]; then
    PROFILE_NAME="$(
        jq -r \
            '[.profiles[] | select((((.tables // []) | length) > 0)) | .name][0] // empty' \
            "$DISCOVERY_FILE"
    )"
fi

if [[ -z "$TABLE_NAME" && -n "$PROFILE_NAME" ]]; then
    TABLE_NAME="$(
        jq -r \
            --arg profile "$PROFILE_NAME" \
            '.profiles[] | select(.name == $profile) | .tables[0].name // empty' \
            "$DISCOVERY_FILE"
    )"
fi

if [[ -z "$TOKEN" && -t 0 ]]; then
    echo
    read -r -p "Login identifier (required for the complete read-only suite): " LOGIN_IDENTIFIER
    if [[ -n "$LOGIN_IDENTIFIER" ]]; then
        read -r -s -p "Password: " LOGIN_PASSWORD
        echo
        LOGIN_JSON="$(
            jq -cn \
                --arg identifier "$LOGIN_IDENTIFIER" \
                --arg password "$LOGIN_PASSWORD" \
                '{identifier: $identifier, password: $password}'
        )"
        LOGIN_RESPONSE="$(
            printf '%s' "$LOGIN_JSON" | grpcurl \
                -plaintext \
                -d @ \
                "$TARGET" \
                komp_ac.auth.AuthService/Login \
                2>/dev/null
        )"
        TOKEN="$(jq -r '.accessToken // empty' <<<"$LOGIN_RESPONSE")"
        unset LOGIN_PASSWORD LOGIN_JSON LOGIN_RESPONSE

    fi
fi

if [[ -z "$TOKEN" ]]; then
    echo "Authentication is required; refusing to produce a partial benchmark."
    echo "Run interactively and enter your login, or set BENCH_TOKEN."
    exit 1
fi

if [[ -z "$PROFILE_NAME" || -z "$TABLE_NAME" ]]; then
    echo "No profile containing a table was discovered."
    echo "Create benchmark fixtures or set BENCH_PROFILE and BENCH_TABLE."
    exit 1
fi

if [[ -n "${LOGIN_IDENTIFIER:-}" && -z "$TOKEN" ]]; then
    echo "Login failed."
    exit 1
fi

AUTH_METADATA=""
if [[ -n "$TOKEN" ]]; then
    AUTH_METADATA="$(jq -cn --arg token "$TOKEN" '{authorization: ("Bearer " + $token)}')"
fi

declare -a RESULT_FILES=()

run_case() {
    local name="$1"
    local call="$2"
    local data="$3"
    local needs_auth="$4"
    local concurrency
    local output
    local -a auth_options=()

    if [[ "$needs_auth" == "yes" ]]; then
        if [[ -z "$AUTH_METADATA" ]]; then
            echo "SKIP $name: set BENCH_TOKEN to include authenticated routes"
            return
        fi
        auth_options=(--metadata "$AUTH_METADATA")
    fi

    for concurrency in $CONCURRENCIES; do
        output="$RESULT_DIR/${name}-c${concurrency}.json"
        echo "RUN  $name, concurrency=$concurrency, duration=$DURATION"

        if ghz \
            --insecure \
            --call "$call" \
            --data "$data" \
            --connections "$CONNECTIONS" \
            --concurrency "$concurrency" \
            --duration "$DURATION" \
            --timeout 5s \
            --count-errors \
            --format json \
            --output "$output" \
            "${auth_options[@]}" \
            "$TARGET"; then
            RESULT_FILES+=("$output")
        else
            echo "FAIL $name at concurrency $concurrency; continuing with the suite"
        fi
    done
}

echo
echo "Benchmark configuration"
echo "  target:        $TARGET"
echo "  profile:       ${PROFILE_NAME:-not discovered}"
echo "  table:         ${TABLE_NAME:-not discovered}"
echo "  duration:      $DURATION per load level"
echo "  concurrencies: $CONCURRENCIES"
echo "  results:       $RESULT_DIR"
echo

run_case \
    profile-tree \
    komp_ac.table_definition.TableDefinition.GetProfileTree \
    '{}' \
    no

if [[ -n "$PROFILE_NAME" ]]; then
    PROFILE_JSON="$(jq -cn --arg profile "$PROFILE_NAME" '{profile_name: $profile}')"

    run_case \
        profile-details \
        komp_ac.table_definition.TableDefinition.GetProfileDetails \
        "$PROFILE_JSON" \
        no

    SEARCH_JSON="$(
        jq -cn \
            --arg profile "$PROFILE_NAME" \
            --arg query "$SEARCH_QUERY" \
            '{profile_name: $profile, free_query: $query, limit: 20}'
    )"
    run_case \
        search \
        komp_ac.search.Searcher.Search \
        "$SEARCH_JSON" \
        no

    run_case \
        authorization \
        komp_ac.auth.AuthService.GetAuthorization \
        '{}' \
        yes

    run_case \
        accounting-status \
        komp_ac.accounting.Accounting.GetAccountingStatus \
        "$PROFILE_JSON" \
        yes

    ACCOUNTING_QUEUE_JSON="$(
        jq -cn --arg profile "$PROFILE_NAME" \
            '{profile_name: $profile, page_size: 20}'
    )"
    run_case \
        accounting-queue \
        komp_ac.accounting.Accounting.ListUnbalancedJournals \
        "$ACCOUNTING_QUEUE_JSON" \
        yes

    run_case \
        analytics-catalog \
        komp_ac.analytics.AnalyticsService.GetAnalyticsCatalog \
        "$PROFILE_JSON" \
        yes

    run_case \
        document-list \
        komp_ac.document_data.DocumentDataService.GetDocuments \
        '{"limit":20}' \
        yes
else
    echo "SKIP profile-specific routes: no profile was discovered"
fi

if [[ -n "$PROFILE_NAME" && -n "$TABLE_NAME" ]]; then
    TABLE_JSON="$(
        jq -cn \
            --arg profile "$PROFILE_NAME" \
            --arg table "$TABLE_NAME" \
            '{profile_name: $profile, table_name: $table}'
    )"
    STRUCTURE_JSON="$(
        jq -cn \
            --arg profile "$PROFILE_NAME" \
            --arg table "$TABLE_NAME" \
            '{profile_name: $profile, table_names: [$table]}'
    )"
    VALIDATION_JSON="$(
        jq -cn \
            --arg profile "$PROFILE_NAME" \
            --arg table "$TABLE_NAME" \
            '{profileName: $profile, tableName: $table}'
    )"
    SEARCH2_JSON="$(
        jq -cn \
            --arg profile "$PROFILE_NAME" \
            --arg table "$TABLE_NAME" \
            --arg query "$SEARCH_QUERY" \
            '{profile_name: $profile, table_name: $table, text_query: $query, limit: 20}'
    )"

    run_case \
        table-structure \
        komp_ac.table_structure.TableStructureService.GetTableStructure \
        "$STRUCTURE_JSON" \
        no

    run_case \
        table-validation \
        komp_ac.table_validation.TableValidationService.GetTableValidation \
        "$VALIDATION_JSON" \
        no

    run_case \
        table-scripts \
        komp_ac.table_script.TableScript.GetTableScripts \
        "$TABLE_JSON" \
        no

    run_case \
        search2 \
        komp_ac.search2.Search2.SearchTable \
        "$SEARCH2_JSON" \
        no

    run_case \
        table-count \
        komp_ac.tables_data.TablesData.GetTableDataCount \
        "$TABLE_JSON" \
        yes

    TABLE_POSITION_JSON="$(
        jq -cn \
            --arg profile "$PROFILE_NAME" \
            --arg table "$TABLE_NAME" \
            '{profile_name: $profile, table_name: $table, position: 1}'
    )"
    run_case \
        table-first-row \
        komp_ac.tables_data.TablesData.GetTableDataByPosition \
        "$TABLE_POSITION_JSON" \
        yes

    if [[ -n "$ROW_ID" && "$ROW_ID" =~ ^[0-9]+$ ]]; then
        ROW_JSON="$(
            jq -cn \
                --arg profile "$PROFILE_NAME" \
                --arg table "$TABLE_NAME" \
                --argjson id "$ROW_ID" \
                '{profile_name: $profile, table_name: $table, id: $id}'
        )"
        run_case \
            table-row \
            komp_ac.tables_data.TablesData.GetTableData \
            "$ROW_JSON" \
            yes
    elif [[ -n "$ROW_ID" ]]; then
        echo "SKIP table-row: BENCH_ROW_ID must be a positive numeric ID"
    else
        echo "SKIP table-row: set BENCH_ROW_ID to an existing row ID"
    fi
else
    echo "SKIP table-specific routes: no profile/table was discovered"
fi

run_case \
    adresar-count \
    komp_ac.adresar.Adresar.GetAdresarCount \
    '{}' \
    no

run_case \
    uctovnictvo-count \
    komp_ac.uctovnictvo.Uctovnictvo.GetUctovnictvoCount \
    '{}' \
    no

printf 'case\tconcurrency\trequests\trps\taverage_ms\tp50_ms\tp95_ms\tp99_ms\tok\terrors\n' \
    >"$SUMMARY_FILE"

for output in "${RESULT_FILES[@]}"; do
    filename="$(basename -- "$output" .json)"
    concurrency="${filename##*-c}"
    case_name="${filename%-c*}"

    jq -r \
        --arg case_name "$case_name" \
        --arg concurrency "$concurrency" \
        '[
            $case_name,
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
column -t -s $'\t' "$SUMMARY_FILE" 2>/dev/null || sed -n '1,240p' "$SUMMARY_FILE"
echo
echo "All JSON results and the summary are stored in:"
echo "$RESULT_DIR"
echo
echo "This suite is read-only and intentionally excludes bulk import and every mutating RPC."
