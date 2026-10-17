DROP TABLE profile_foreign_currency_source_defaults;
DROP TABLE profile_foreign_currency_sources;
DROP TABLE profile_enabled_rate_sources;
DROP FUNCTION prevent_profile_rate_configuration_mutation();

CREATE TABLE currency_rate_sources (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    foreign_currency TEXT NOT NULL,
    source_id TEXT NOT NULL,
    is_default BOOLEAN NOT NULL DEFAULT FALSE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Uniqueness must hold under concurrent writers and for the blueprint and
-- profile-copy SQL paths, so PostgreSQL enforces it.
CREATE UNIQUE INDEX currency_rate_sources_active_source
    ON currency_rate_sources (schema_id, foreign_currency, source_id)
    WHERE deleted = FALSE;
CREATE UNIQUE INDEX currency_rate_sources_active_default
    ON currency_rate_sources (schema_id, foreign_currency)
    WHERE is_default AND deleted = FALSE;
