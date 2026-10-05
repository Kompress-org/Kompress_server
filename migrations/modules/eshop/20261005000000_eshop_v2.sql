-- Shop protocol 2: the feed position is "txid.id" text and every shop record
-- carries its own version instead of a shop-wide revision.
ALTER TABLE eshop_connections ALTER COLUMN cursor DROP DEFAULT;
ALTER TABLE eshop_connections ALTER COLUMN cursor TYPE TEXT USING '0.0';
ALTER TABLE eshop_connections ALTER COLUMN cursor SET DEFAULT '0.0';

-- Old revisions mean nothing to protocol 2. Baselines stay valid, so the next
-- receive replays the feed and re-baselines every linked record.
UPDATE eshop_records SET shop_revision = 0;

-- One inbox entry per shop record; a newer change replaces an unapplied one.
DELETE FROM eshop_inbox;
ALTER TABLE eshop_inbox DROP CONSTRAINT eshop_inbox_schema_id_shop_revision_key;
ALTER TABLE eshop_inbox ADD CONSTRAINT eshop_inbox_record UNIQUE (schema_id, resource, shop_key);

-- ERP rows waiting to be sent. A save marks its row in the same transaction;
-- the background sender clears the mark once the shop has the change.
-- request_id/payload hold an in-flight request so a lost response is resent
-- unchanged with the same idempotency key.
DROP TABLE eshop_publications;
CREATE TABLE eshop_outbox (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    row_id BIGINT NOT NULL,
    resource TEXT NOT NULL,
    actor_id UUID,
    state TEXT NOT NULL DEFAULT 'pending',
    request_id UUID,
    payload JSONB,
    erp_revision BIGINT,
    explanation TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, table_id, row_id)
);
CREATE INDEX eshop_outbox_pending ON eshop_outbox (schema_id, id) WHERE state = 'pending';

-- Order actions now carry the order's version; protocol 1 actions cannot be resent.
DROP TABLE eshop_actions;
CREATE TABLE eshop_actions (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    shop_key TEXT NOT NULL,
    request_id UUID NOT NULL UNIQUE,
    operation TEXT NOT NULL,
    expected_version BIGINT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending'
);
CREATE UNIQUE INDEX eshop_action_pending ON eshop_actions(schema_id, shop_key) WHERE state = 'pending';
