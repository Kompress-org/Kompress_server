-- Czech RES companies mirrored from ČSÚ files and ARES notifications.
CREATE TABLE cz_registry (
    -- Eight-digit IČO, including leading zeros.
    ico TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    -- Folded name used by company lookup.
    name_search TEXT GENERATED ALWAYS AS (company_search_fold(name)) STORED,
    -- RES legal form code; its Czech name lives in cz_legal_forms.
    legal_form TEXT NOT NULL DEFAULT '',
    address TEXT NOT NULL DEFAULT '',
    street TEXT NOT NULL DEFAULT '',
    postal_code TEXT NOT NULL DEFAULT '',
    city TEXT NOT NULL DEFAULT '',
    established_on DATE,
    terminated_on DATE,
    -- Original CSV row (header to value) or ARES response.
    payload JSONB NOT NULL,
    -- File data date or notification batch release date.
    updated_on DATE NOT NULL,
    -- First newer source that removed this company; retained but never suggested.
    removed_on DATE
);
CREATE INDEX cz_registry_name ON cz_registry USING gin (name_search gin_trgm_ops);
CREATE INDEX cz_registry_name_prefix ON cz_registry (name_search text_pattern_ops);
CREATE INDEX cz_registry_ico ON cz_registry (ico text_pattern_ops);

-- Czech names of RES legal form codes, replaced from ARES.
CREATE TABLE cz_legal_forms (
    code TEXT PRIMARY KEY,
    name TEXT NOT NULL
);

-- One row per feed: how far it is applied and how the last attempt went.
CREATE TABLE cz_sync (
    -- file, changes, or legal_forms.
    feed TEXT PRIMARY KEY,
    -- File data date or last applied ARES batch date.
    applied_through DATE,
    -- Last applied ARES notification batch; reset after loading a file.
    last_batch INTEGER,
    -- ČSÚ file ETag, empty for the other feeds.
    source_version TEXT NOT NULL DEFAULT '',
    succeeded_at TIMESTAMPTZ,
    failed_at TIMESTAMPTZ,
    -- Stored companies or legal forms.
    records BIGINT NOT NULL DEFAULT 0,
    -- Active companies offered in search.
    lookup_rows BIGINT NOT NULL DEFAULT 0,
    -- Companies removed from the source.
    removed BIGINT NOT NULL DEFAULT 0,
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
