-- The paired working database assigns ids and owns profile and user identities.
CREATE TABLE legal_archive (
    id BIGINT PRIMARY KEY,
    schema_id BIGINT NOT NULL,
    kind TEXT NOT NULL,
    title TEXT NOT NULL,
    media_type TEXT NOT NULL,
    content BYTEA NOT NULL,
    content_sha256 TEXT NOT NULL,
    prev_entry_sha256 TEXT,
    chain_sha256 TEXT NOT NULL,
    -- The formula chain_sha256 was computed with; see chain.rs.
    chain_version SMALLINT NOT NULL DEFAULT 1,
    retain_until DATE,
    byte_size BIGINT NOT NULL,
    search_text TEXT NOT NULL DEFAULT '',
    -- The business record, by table identity; no foreign key, so deleting
    -- the table or the row leaves the archive intact.
    source_table_id BIGINT,
    source_record_id BIGINT,
    metadata JSONB NOT NULL DEFAULT '{}',
    archived_by UUID,
    archived_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- The application validates first; these hold for every writer.
    CONSTRAINT legal_archive_kind_valid CHECK (kind IN ('file', 'document', 'xml')),
    CONSTRAINT legal_archive_title_nonempty CHECK (btrim(title) <> ''),
    -- A type and a subtype around the first '/'; parameters may follow.
    CONSTRAINT legal_archive_media_type_valid
        CHECK (strpos(media_type, '/') > 1 AND strpos(media_type, '/') < char_length(media_type)),
    CONSTRAINT legal_archive_byte_size_matches
        CHECK (byte_size > 0 AND byte_size = octet_length(content)),
    CONSTRAINT legal_archive_content_sha256_valid CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT legal_archive_chain_sha256_valid CHECK (chain_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT legal_archive_chain_version_valid CHECK (chain_version = 1),
    CONSTRAINT legal_archive_prev_entry_sha256_valid
        CHECK (prev_entry_sha256 IS NULL OR prev_entry_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT legal_archive_metadata_object CHECK (jsonb_typeof(metadata) = 'object'),
    CONSTRAINT legal_archive_source_pair CHECK (
        (source_table_id IS NULL) = (source_record_id IS NULL)
        AND (source_record_id IS NULL OR source_record_id > 0)
    )
);

CREATE INDEX legal_archive_profile ON legal_archive (schema_id, id DESC);
-- A transaction with an older snapshot must fail instead of adding a second
-- successor to the same entry.
CREATE UNIQUE INDEX legal_archive_chain_successor
    ON legal_archive (schema_id, COALESCE(prev_entry_sha256, 'GENESIS'));

CREATE INDEX legal_archive_source ON legal_archive (schema_id, source_table_id, source_record_id);
-- One archived copy per document revision; a retry returns the stored one.
CREATE UNIQUE INDEX legal_archive_document_snapshot
    ON legal_archive (schema_id, (metadata->>'document_id'), (metadata->>'snapshot_id'))
    WHERE kind = 'document'
      AND metadata->>'document_id' IS NOT NULL
      AND metadata->>'snapshot_id' IS NOT NULL;

CREATE FUNCTION reject_legal_archive_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Archived records are immutable';
END;
$$;

CREATE TRIGGER legal_archive_immutable
BEFORE UPDATE OR DELETE ON legal_archive
FOR EACH ROW EXECUTE FUNCTION reject_legal_archive_mutation();

CREATE TRIGGER legal_archive_no_truncate
BEFORE TRUNCATE ON legal_archive
FOR EACH STATEMENT EXECUTE FUNCTION reject_legal_archive_mutation();

CREATE TABLE legal_archive_pair (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    identity_id UUID NOT NULL
);

CREATE TRIGGER legal_archive_pair_immutable
BEFORE UPDATE OR DELETE ON legal_archive_pair
FOR EACH ROW EXECUTE FUNCTION reject_legal_archive_mutation();

CREATE TRIGGER legal_archive_pair_no_truncate
BEFORE TRUNCATE ON legal_archive_pair
FOR EACH STATEMENT EXECUTE FUNCTION reject_legal_archive_mutation();
