CREATE TABLE IF NOT EXISTS {runs} (
    id BIGINT PRIMARY KEY DEFAULT nextval('{control}.document_run_ids'),
    created_by UUID REFERENCES {control}.users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    archive_id BIGINT REFERENCES {control}.document_archive(id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS {snapshots} (
    id BIGINT PRIMARY KEY DEFAULT nextval('{control}.document_snapshot_ids'),
    document_run_id BIGINT NOT NULL REFERENCES {runs}(id) ON DELETE RESTRICT,
    template_version_id BIGINT NOT NULL REFERENCES {control}.document_template_versions(id) ON DELETE RESTRICT,
    source_records JSONB NOT NULL,
    data JSONB NOT NULL,
    data_sha256 TEXT NOT NULL,
    change_kind TEXT NOT NULL,
    version_number INTEGER NOT NULL,
    created_by UUID REFERENCES {control}.users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (document_run_id, version_number)
);
