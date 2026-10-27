CREATE TABLE skcz_registry (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source INTEGER NOT NULL,
    source_id TEXT NOT NULL,
    name TEXT NOT NULL,
    registration_number TEXT NOT NULL,
    country_code TEXT NOT NULL,
    address TEXT NOT NULL,
    street TEXT NOT NULL DEFAULT '',
    postal_code TEXT NOT NULL DEFAULT '',
    city TEXT NOT NULL DEFAULT '',
    vat_id TEXT NOT NULL DEFAULT '',
    legal_form TEXT NOT NULL DEFAULT '',
    status INTEGER NOT NULL DEFAULT 0,
    established_on DATE,
    terminated_on DATE,
    headquarters_address TEXT NOT NULL DEFAULT '',
    registration_authority TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, source_id)
);

CREATE INDEX sk_cz_registry_companies_registration ON skcz_registry (registration_number);
