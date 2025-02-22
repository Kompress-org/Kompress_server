-- Add migration script here
CREATE TABLE uctovnictvo (
    id BIGSERIAL PRIMARY KEY,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    adresar_id BIGINT NOT NULL REFERENCES adresar(id),  -- Link to adresar table
    c_dokladu TEXT NOT NULL,
    datum DATE NOT NULL,
    c_faktury TEXT NOT NULL,
    obsah TEXT,
    stredisko TEXT,
    c_uctu TEXT,
    md TEXT,
    identif TEXT,
    poznanka TEXT,
    firma TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_uctovnictvo_adresar_id ON uctovnictvo (adresar_id);
CREATE INDEX idx_uctovnictvo_firma ON uctovnictvo (firma);
CREATE INDEX idx_uctovnictvo_c_dokladu ON uctovnictvo (c_dokladu);
CREATE INDEX idx_uctovnictvo_poznanka ON uctovnictvo (poznanka);
