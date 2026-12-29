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

# Only reset an archive proven to belong to this test database.
HAS_ARCHIVE=$(psql "$ADMIN_URL" -XAt -c "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = '${DB_NAME}_archive')")
if [[ "$HAS_ARCHIVE" == t ]]; then
    PAIR=$(psql "$DATABASE_URL" -XAt -c "SELECT identity_id FROM public.legal_archive_pair WHERE current_database() = '$DB_NAME'")
    ARCHIVE_PAIR=$(psql "$ARCHIVE_URL" -XAt -c "SELECT identity_id FROM public.legal_archive_pair WHERE current_database() = '${DB_NAME}_archive'")
    if [[ -z "$PAIR" || "$PAIR" != "$ARCHIVE_PAIR" ]]; then
        echo "Refusing to reset mismatched test databases $DB_NAME and ${DB_NAME}_archive" >&2
        exit 1
    fi
    psql "$ADMIN_URL" -X -v ON_ERROR_STOP=1 -c "DROP DATABASE \"${DB_NAME}_archive\" WITH (FORCE);"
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
