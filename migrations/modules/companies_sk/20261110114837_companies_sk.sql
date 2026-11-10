CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- Slovak RPO, mirrored from the official MV SR export (rpo.minv.sk, CC BY 4.0).
CREATE TABLE sk_registry (
    rpo_id BIGINT PRIMARY KEY,
    ico TEXT NOT NULL,
    name TEXT NOT NULL,
    address TEXT NOT NULL,
    street TEXT NOT NULL,
    postal_code TEXT NOT NULL,
    city TEXT NOT NULL,
    legal_form TEXT NOT NULL,
    established_on DATE,
    terminated_on DATE,
    registration_authority TEXT NOT NULL,
    -- Export date of the file that last wrote this row; a full export removes rows it no longer contains.
    exported_on DATE NOT NULL
);

CREATE INDEX sk_registry_ico ON sk_registry (ico text_pattern_ops);
CREATE INDEX sk_registry_name ON sk_registry USING gin (name gin_trgm_ops);

-- Finančná správa lists, replaced whole whenever a new publication appears.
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
    error TEXT NOT NULL DEFAULT ''
);
