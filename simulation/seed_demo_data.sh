#!/usr/bin/env bash
set -euo pipefail

# Loads 1,000 base rows per table plus a marked 30-line journal. The account
# catalogue is committed first because accounting rows must resolve accounts
# that already exist; the accounting and ordinary rows then share one import.

PROFILE="${ERP_PROFILE:-slovakia_demo}"
SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
ROW_COUNT="${ERP_ROW_COUNT:-1000}"
LONG_JOURNAL_ROWS=30
ACCOUNTING_ROW_COUNT=$((ROW_COUNT + LONG_JOURNAL_ROWS))
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
grant_erp_data_permissions
IMPORTER_BEARER="$(cat "$ERP_TOKEN_DIR/importer.bearer")"
import_id=""

abort_import() {
  local active_import_id="${import_id:-}"
  if [[ -z "$active_import_id" ]]; then
    return 0
  fi
  import_id=""
  grpcurl -plaintext -max-time 5 \
    -H "authorization: $IMPORTER_BEARER" \
    -d "{\"import_id\":\"$active_import_id\"}" \
    "$SERVER" komp_ac.tables_data.TablesData/AbortTableDataImport \
    >/dev/null 2>&1 || true
}

trap abort_import EXIT

if ! [[ "$ROW_COUNT" =~ ^[1-9][0-9]*$ ]]; then
  printf 'ERP_ROW_COUNT must be a positive integer.\n' >&2
  exit 1
fi
if (( ROW_COUNT % 2 != 0 )); then
  printf 'ERP_ROW_COUNT must be even so accounting rows can form balanced pairs.\n' >&2
  exit 1
fi
if (( ROW_COUNT > 10000 )); then
  printf 'ERP_ROW_COUNT cannot exceed the import chunk limit of 10,000.\n' >&2
  exit 1
fi

count_rows() {
  local table_name="$1"
  grpcurl -plaintext -emit-defaults \
    -H "authorization: $IMPORTER_BEARER" \
    -d "{\"profile_name\":\"$PROFILE\",\"table_name\":\"$table_name\"}" \
    "$SERVER" komp_ac.tables_data.TablesData/GetTableDataCount \
    | jq -er '.count'
}

accounts_count="$(count_rows accounts)"
accounting_count="$(count_rows accounting)"
transactions_count="$(count_rows transactions)"
if (( accounts_count == ROW_COUNT && accounting_count == ACCOUNTING_ROW_COUNT && transactions_count == ROW_COUNT )); then
  printf 'Compact ERP already contains %s rows in each table; nothing to import.\n' "$ROW_COUNT"
  exit 0
fi
valid_state=false
if (( accounts_count == 0 && accounting_count == 0 && transactions_count == 0 )); then
  valid_state=true
elif (( accounts_count == ROW_COUNT && accounting_count == 0 && transactions_count == 0 )); then
  valid_state=true
elif (( accounts_count == ROW_COUNT && accounting_count == ROW_COUNT && transactions_count == ROW_COUNT )); then
  valid_state=true
fi
if [[ "$valid_state" != true ]]; then
  printf 'Compact ERP is partially populated (accounts=%s, accounting=%s, transactions=%s); reset the profile before reseeding.\n' \
    "$accounts_count" "$accounting_count" "$transactions_count" >&2
  exit 1
fi

account_rows="$(jq -cn --argjson n "$ROW_COUNT" '
  [range(1; $n + 1) as $i |
   (if $i <= ($n / 2)
    then "1000/" + ($i | tostring)
    else "4000/" + (($i - ($n / 2)) | tostring)
    end) as $account |
   {data:{
     account:$account,
     label:("Demo account " + $account),
     category:(if $i <= ($n / 2) then "asset" else "revenue" end)
   }}]
')"

accounting_rows="$(jq -cn --argjson n "$ROW_COUNT" '
  [range(1; $n + 1) as $i |
   ((($i + 1) / 2) | floor) as $journal |
   (($journal * 100 + 25) / 100 | tostring) as $amount |
   {data:(
     {
       name:("J-" + ($journal | tostring)),
       tax_point_date:"2026-08-01",
       account:(if ($i % 2) == 1
                then "1000/" + ($journal | tostring)
                else "4000/" + ($journal | tostring)
                end),
       document_type:"sale",
       note:("Demo accounting row " + ($i | tostring))
     } +
     (if ($i % 2) == 1 then {debit:$amount} else {credit:$amount} end)
   )}]
')"

transaction_rows="$(jq -cn --argjson n "$ROW_COUNT" '
  [range(1; $n + 1) as $i |
   {data:{
     reference:("TX-" + ($i | tostring)),
     transaction_date:"2026-08-01",
     description:("Demo transaction " + ($i | tostring)),
     amount:((($i * 125 + 99) / 100) | tostring),
     status:(if ($i % 3) == 0 then "paid" elif ($i % 3) == 1 then "open" else "pending" end)
   }}]
')"

long_journal_rows="$(jq -cn --argjson n "$LONG_JOURNAL_ROWS" '
  [range(1; $n + 1) as $i |
   (($i + 1) / 2 | floor) as $account_index |
   {data:({
      name:"J-LONG-30",
      tax_point_date:"2026-08-01",
      account:(if ($i % 2) == 1
               then "1000/" + ($account_index | tostring)
               else "4000/" + ($account_index | tostring)
               end),
      document_type:"long-journal",
      note:("Long journal row " + ($i | tostring))
    } +
    (if ($i % 2) == 1 then {debit:"10.00"} else {credit:"10.00"} end))}]
')"

begin_import() {
  import_id="$(grpcurl -plaintext \
    -H "authorization: $IMPORTER_BEARER" \
    -d "{\"profile_name\":\"$PROFILE\"}" \
    "$SERVER" komp_ac.tables_data.TablesData/BeginTableDataImport \
    | jq -er '.importId')"
}

stage_table() {
  local table_name="$1"
  local rows="$2"
  local revision
  revision="$(grpcurl -plaintext \
    -H "authorization: $IMPORTER_BEARER" \
    -d "{\"profile_name\":\"$PROFILE\",\"table_name\":\"$table_name\"}" \
    "$SERVER" komp_ac.table_structure.TableStructureService/GetTableImportDescriptor \
    | jq -er '.tableRevision')"

  printf '%s' "$rows" \
    | jq -cn \
        --arg import_id "$import_id" \
        --arg table_name "$table_name" \
        --argjson revision "$revision" \
        '{import_id:$import_id, table_name:$table_name, expected_table_revision:$revision, rows:input}' \
    | grpcurl -plaintext \
        -H "authorization: $IMPORTER_BEARER" \
        -d @ "$SERVER" komp_ac.tables_data.TablesData/StageTableDataImport \
        >/dev/null
}

commit_import() {
  grpcurl -plaintext \
    -H "authorization: $IMPORTER_BEARER" \
    -d "{\"import_id\":\"$import_id\"}" \
    "$SERVER" komp_ac.tables_data.TablesData/CommitTableDataImport \
    | jq -er '.insertedRows'
}

if (( accounts_count == 0 )); then
  begin_import
  stage_table accounts "$account_rows"
  inserted_rows="$(commit_import)"
  if (( inserted_rows != ROW_COUNT )); then
    printf 'Account import committed %s rows; expected %s.\n' "$inserted_rows" "$ROW_COUNT" >&2
    exit 1
  fi
  import_id=""
fi

if (( accounting_count == 0 && transactions_count == 0 )); then
  begin_import
  stage_table accounting "$accounting_rows"
  stage_table accounting "$long_journal_rows"
  stage_table transactions "$transaction_rows"
  inserted_rows="$(commit_import)"
  expected_rows=$((ACCOUNTING_ROW_COUNT + ROW_COUNT))
  if (( inserted_rows != expected_rows )); then
    printf 'Accounting import committed %s rows; expected %s.\n' "$inserted_rows" "$expected_rows" >&2
    exit 1
  fi
  import_id=""
elif (( accounting_count == ROW_COUNT && transactions_count == ROW_COUNT )); then
  begin_import
  stage_table accounting "$long_journal_rows"
  inserted_rows="$(commit_import)"
  if (( inserted_rows != LONG_JOURNAL_ROWS )); then
    printf 'Long-journal import committed %s rows; expected %s.\n' "$inserted_rows" "$LONG_JOURNAL_ROWS" >&2
    exit 1
  fi
  import_id=""
fi

printf 'Imported %s base rows per table plus a %s-line J-LONG-30 journal.\n' "$ROW_COUNT" "$LONG_JOURNAL_ROWS"
