CREATE TABLE registry (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source INTEGER NOT NULL,
    source_id TEXT NOT NULL,
    name TEXT NOT NULL,
    -- Folded name the company field searches (see company_search_fold).
    name_search TEXT GENERATED ALWAYS AS (company_search_fold(name)) STORED,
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

CREATE INDEX registry_companies_registration ON registry (registration_number);
