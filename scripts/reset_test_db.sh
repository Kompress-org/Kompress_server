#!/usr/bin/env bash
# scripts/reset_test_db.sh

set -euo pipefail

TEST_ENV_FILE=${TEST_ENV_FILE:-.env_test}
if [[ ! -f "$TEST_ENV_FILE" ]]; then
    echo "Test environment file not found: $TEST_ENV_FILE" >&2
    exit 1
fi

set -a
# shellcheck disable=SC1090
source "$TEST_ENV_FILE"
set +a

if [[ -z "${TEST_DATABASE_URL:-}" ]]; then
    echo "TEST_DATABASE_URL must be set in $TEST_ENV_FILE" >&2
    exit 1
fi
DATABASE_URL=$TEST_DATABASE_URL

# Check if database exists and who owns it
BASE_URL=${DATABASE_URL%%\?*}
DB_NAME=${BASE_URL##*/}
if [[ ! "$DB_NAME" =~ ^[a-z][a-z0-9_]{0,54}$ || "$DB_NAME" == *_archive ]]; then
    echo "Expected a test accounting database name in TEST_DATABASE_URL" >&2
    exit 1
fi
echo "Resetting test DB $DB_NAME"
ADMIN_URL="${BASE_URL%/*}/postgres${DATABASE_URL#"$BASE_URL"}"
ARCHIVE_URL="${BASE_URL%/*}/${DB_NAME}_archive${DATABASE_URL#"$BASE_URL"}"

# Startup can leave an empty companion before creating either pair row. Reuse
# it on the next startup. Only drop an archive whose pair matches the test DB.
HAS_ARCHIVE=$(psql "$ADMIN_URL" -XAt -c "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = '${DB_NAME}_archive')")
if [[ "$HAS_ARCHIVE" == t ]]; then
    ARCHIVE_STATE=$(psql "$ARCHIVE_URL" -XqAt -v ON_ERROR_STOP=1 -v expected="${DB_NAME}_archive" <<'SQL'
SELECT current_database() = :'expected' AS selected,
       to_regclass('public.legal_archive_pair') IS NOT NULL
       AND to_regclass('public.legal_archive') IS NOT NULL
       AND to_regclass('public.legal_archive_pending') IS NULL AS installed
\gset
\if :selected
    \if :installed
        SELECT CASE
            WHEN EXISTS (SELECT 1 FROM public.legal_archive_pair) THEN
                (SELECT identity_id::text FROM public.legal_archive_pair)
            WHEN NOT EXISTS (SELECT 1 FROM public.legal_archive) THEN 'empty'
        END;
    \else
        SELECT 'empty' WHERE NOT EXISTS (
            SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname <> 'information_schema' AND NOT starts_with(n.nspname, 'pg_')
              AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
              AND NOT (n.nspname = 'public' AND c.relname = '_sqlx_migrations')
        );
    \endif
\endif
SQL
)
    if [[ "$ARCHIVE_STATE" == empty ]]; then
        echo "Keeping empty, unpaired ${DB_NAME}_archive for the next startup"
    else
        PAIR=$(psql "$DATABASE_URL" -XqAt -v ON_ERROR_STOP=1 -v expected="$DB_NAME" <<'SQL'
SELECT current_database() = :'expected' AND to_regclass('public.legal_archive_pair') IS NOT NULL AS installed
\gset
\if :installed
    SELECT identity_id FROM public.legal_archive_pair;
\endif
SQL
)
        if [[ -z "$PAIR" || "$PAIR" != "$ARCHIVE_STATE" ]]; then
            echo "Refusing to reset mismatched test databases $DB_NAME and ${DB_NAME}_archive" >&2
            exit 1
        fi
        psql "$ADMIN_URL" -X -v ON_ERROR_STOP=1 -c "DROP DATABASE \"${DB_NAME}_archive\";"
    fi
fi

# Check database owner (optional info)
DB_OWNER=$(psql "$DATABASE_URL" -t -c "SELECT pg_catalog.pg_get_userbyid(d.datdba) FROM pg_catalog.pg_database d WHERE d.datname = '$DB_NAME';" 2>/dev/null | xargs || true)
if [ ! -z "$DB_OWNER" ]; then
    echo "Database owner: $DB_OWNER"
fi

# Force drop database without confirmation
echo "Dropping database..."
sqlx database drop --database-url "$DATABASE_URL" -y -f || {
    # Fallback: use psql to force drop (reuse the full credentials, only swap the DB name)
    psql "$ADMIN_URL" -c "DROP DATABASE IF EXISTS \"$DB_NAME\" WITH (FORCE);" || {
        echo "❌ Failed to drop $DB_NAME" >&2
        exit 1
    }
}

# Create database
echo "Creating database..."
sqlx database create --database-url "$DATABASE_URL"

# Apply migrations
echo "Applying migrations..."
sqlx migrate run --database-url "$DATABASE_URL"

echo "✅ Test database reset and migrated."
