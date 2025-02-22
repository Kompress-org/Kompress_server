-- Add migration script here
CREATE TABLE adresar (
    id BIGSERIAL PRIMARY KEY,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    firma TEXT NOT NULL,
    kz TEXT,
    drc TEXT,
    ulica TEXT,
    psc TEXT,
    mesto TEXT,
    stat TEXT,
    banka TEXT,
    ucet TEXT,
    skladm TEXT,
    ico TEXT,
    kontakt TEXT,
    telefon TEXT,
    skladu TEXT,
    fax TEXT,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_adresar_firma ON adresar (firma);
CREATE INDEX idx_adresar_mesto ON adresar (mesto);
