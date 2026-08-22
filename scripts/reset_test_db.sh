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
echo "Resetting test DB at $DATABASE_URL"

# Check if database exists and who owns it
DB_NAME=$(echo "$DATABASE_URL" | sed 's|.*/||')
DB_HOST=$(echo "$DATABASE_URL" | sed 's|.*@||' | sed 's|:.*||')
DB_PORT=$(echo "$DATABASE_URL" | sed 's|.*:||' | sed 's|/.*||')
DB_USER=$(echo "$DATABASE_URL" | sed 's|.*://||' | sed 's|:.*||')

# Check database owner (optional info)
DB_OWNER=$(psql "$DATABASE_URL" -t -c "SELECT pg_catalog.pg_get_userbyid(d.datdba) FROM pg_catalog.pg_database d WHERE d.datname = '$DB_NAME';" 2>/dev/null | xargs || true)
if [ ! -z "$DB_OWNER" ]; then
    echo "Database owner: $DB_OWNER"
fi

# Force drop database without confirmation
echo "Dropping database..."
sqlx database drop --database-url "$DATABASE_URL" -y -f || {
    # Fallback: use psql to force drop (reuse the full credentials, only swap the DB name)
    ADMIN_URL=$(echo "$DATABASE_URL" | sed "s|/$DB_NAME\$|/postgres|")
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
