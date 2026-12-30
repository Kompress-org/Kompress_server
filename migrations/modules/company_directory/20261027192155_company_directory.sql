CREATE TABLE company_directory (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    source INTEGER DEFAULT 2,
    source_id TEXT DEFAULT '',
    name TEXT NOT NULL,
    -- Folded name the company field searches (see company_search_fold).
    name_search TEXT GENERATED ALWAYS AS (company_search_fold(name)) STORED,
    registration_number TEXT DEFAULT '',
    country_code TEXT NOT NULL,
    address TEXT DEFAULT '',
    street TEXT DEFAULT '',
    postal_code TEXT DEFAULT '',
    city TEXT DEFAULT '',
    vat_id TEXT DEFAULT '',
    tax_id TEXT DEFAULT '',
    legal_form TEXT DEFAULT '',
    status INTEGER DEFAULT 0,
    established_on DATE,
    terminated_on DATE,
    headquarters_address TEXT DEFAULT '',
    registration_authority TEXT DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    -- A temporary registry outage must not create a new update offer.
    registry_details_revision BIGINT,
    -- Last confirmed absence. An unreachable registry leaves this unchanged.
    registry_missing BOOLEAN NOT NULL DEFAULT FALSE
);

-- Database uniqueness arbitrates concurrent SelectCompany requests; manual rows are independent.
CREATE UNIQUE INDEX company_directory_identity ON company_directory (schema_id, source, source_id)
    WHERE source <> 2;

CREATE INDEX company_directory_profile ON company_directory (schema_id);

-- A refusal applies to this reference and offer only. A later change may be reviewed again.
CREATE TABLE company_update_refusals (
    column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    company_id BIGINT NOT NULL REFERENCES company_directory(id) ON DELETE CASCADE,
    accepted_version BIGINT NOT NULL,
    proposed_version BIGINT NOT NULL,
    PRIMARY KEY (column_id, row_id)
);
