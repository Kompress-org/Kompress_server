CREATE TABLE sk_cz_registry_companies (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source INTEGER NOT NULL,
    source_id TEXT NOT NULL,
    name TEXT NOT NULL,
    registration_number TEXT NOT NULL,
    country_code TEXT NOT NULL,
    address TEXT NOT NULL,
    payload JSONB NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, source_id)
);

CREATE INDEX sk_cz_registry_companies_registration ON sk_cz_registry_companies (registration_number);

CREATE TABLE sk_cz_manual_companies (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    registration_number TEXT DEFAULT '',
    country_code TEXT NOT NULL,
    address TEXT DEFAULT ''
);

CREATE INDEX sk_cz_manual_companies_profile ON sk_cz_manual_companies (schema_id);

-- Immutable references let both sources use the ordinary table link machinery.
CREATE TABLE sk_cz_company_selections (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    source INTEGER NOT NULL,
    source_id TEXT NOT NULL,
    name TEXT NOT NULL,
    registration_number TEXT NOT NULL,
    country_code TEXT NOT NULL,
    address TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    content_hash TEXT NOT NULL,
    UNIQUE (schema_id, source, source_id, content_hash)
);
