-- The data database: big downloaded data, kept beside the accounting database and never dumped.

CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- Same definition as the core migration company_search_fold; a test keeps them identical.
CREATE FUNCTION company_search_fold(text) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
RETURN btrim(regexp_replace(
    regexp_replace(
        translate(lower($1), 'áäàâãåčćçďéěëèêíìîïĺľłňńñóôöőòõŕřšśťúůüűùûýÿžźż', 'aaaaaacccdeeeeeiiiilllnnnoooooorrsstuuuuuuyyzzz'),
        '[^[:alnum:][:space:]]', '', 'g'
    ),
    '[[:space:]]+', ' ', 'g'
));

-- Slovak RPO, mirrored from the official MV SR export (rpo.minv.sk, CC BY 4.0).
-- Every record is kept whole in `payload`; the other columns are read from it for lookup.
CREATE TABLE sk_registry (
    rpo_id BIGINT PRIMARY KEY,
    -- NULL when RPO lists no current name or IČO; such records are kept but never suggested.
    ico TEXT,
    name TEXT,
    -- Folded name the company field searches (see company_search_fold).
    name_search TEXT GENERATED ALWAYS AS (company_search_fold(name)) STORED,
    address TEXT NOT NULL,
    street TEXT NOT NULL,
    postal_code TEXT NOT NULL,
    city TEXT NOT NULL,
    legal_form TEXT NOT NULL,
    established_on DATE,
    terminated_on DATE,
    registration_authority TEXT NOT NULL,
    -- Export date of the file that last wrote this row.
    exported_on DATE NOT NULL,
    -- Date of the first full export that no longer contained this record; it is kept but not suggested.
    removed_on DATE,
    -- Why the record could not be read, NULL when it could. Such a record is kept but not suggested,
    -- shown in server operations, and read again on every sync until it succeeds.
    parse_error TEXT,
    payload JSONB NOT NULL
);

CREATE INDEX sk_registry_ico ON sk_registry (ico text_pattern_ops);
CREATE INDEX sk_registry_name ON sk_registry USING gin (name_search gin_trgm_ops);
-- Short queries match only the start of the name.
CREATE INDEX sk_registry_name_prefix ON sk_registry (name_search text_pattern_ops);

-- Finančná správa lists, replaced whole whenever a new publication appears.
-- Every published item with all its fields, exactly as listed.
CREATE TABLE sk_vat_items (
    item JSONB NOT NULL
);

CREATE TABLE sk_tax_items (
    item JSONB NOT NULL
);

-- Lookup chosen from the items: valid IČO and number, and one number per IČO.
CREATE TABLE sk_vat (
    ico TEXT PRIMARY KEY,
    vat_id TEXT NOT NULL
);

CREATE TABLE sk_tax (
    ico TEXT PRIMARY KEY,
    tax_id TEXT NOT NULL
);

-- One row per feed: how far it is applied and how the last attempt went.
CREATE TABLE sk_sync (
    feed TEXT PRIMARY KEY,
    full_export_on DATE,
    applied_through DATE,
    source_version TEXT NOT NULL DEFAULT '',
    succeeded_at TIMESTAMPTZ,
    failed_at TIMESTAMPTZ,
    -- Stored records (RPO) or published items (tax).
    records BIGINT NOT NULL DEFAULT 0,
    -- Companies offered in search or tax lookup rows.
    lookup_rows BIGINT NOT NULL DEFAULT 0,
    -- RPO records removed from the export.
    removed BIGINT NOT NULL DEFAULT 0,
    -- RPO records without a name.
    unnamed BIGINT NOT NULL DEFAULT 0,
    -- RPO records that could not be read.
    unreadable BIGINT NOT NULL DEFAULT 0,
    -- Invalid tax items.
    invalid BIGINT NOT NULL DEFAULT 0,
    -- Conflicting tax lookup keys.
    ambiguous BIGINT NOT NULL DEFAULT 0,
    -- Start of the attempt in progress.
    started_at TIMESTAMPTZ,
    -- Last progress of the attempt in progress; a long silence means it is stuck.
    progress_at TIMESTAMPTZ,
    -- Current operation, NULL while idle.
    progress_step TEXT,
    -- Completed parts, files or items.
    progress_done INTEGER NOT NULL DEFAULT 0,
    -- Planned work; zero means unknown.
    progress_total INTEGER NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT ''
);
