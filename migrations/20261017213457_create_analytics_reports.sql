CREATE TABLE analytics_report_assets (
    id UUID PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    kind INTEGER NOT NULL,
    draft JSONB NOT NULL,
    draft_revision BIGINT NOT NULL,
    published_version BIGINT NOT NULL DEFAULT 0,
    archived BOOLEAN NOT NULL DEFAULT FALSE,
    created_by UUID NOT NULL REFERENCES users(id),
    updated_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX analytics_report_assets_profile ON analytics_report_assets(schema_id, kind);

CREATE TABLE analytics_report_versions (
    asset_id UUID NOT NULL REFERENCES analytics_report_assets(id) ON DELETE CASCADE,
    version BIGINT NOT NULL,
    definition JSONB NOT NULL,
    datasets JSONB NOT NULL,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, version)
);

CREATE TABLE analytics_report_personal_views (
    id UUID PRIMARY KEY,
    asset_id UUID NOT NULL REFERENCES analytics_report_assets(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    definition JSONB NOT NULL,
    revision BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX analytics_report_personal_views_owner ON analytics_report_personal_views(asset_id, user_id);
