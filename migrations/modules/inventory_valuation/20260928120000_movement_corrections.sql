CREATE TABLE inventory_movement_revisions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES inventory_pools(id),
    event_id BIGINT NOT NULL REFERENCES inventory_events(id),
    operation_id BIGINT NOT NULL REFERENCES inventory_operations(id),
    calculation_id BIGINT NOT NULL REFERENCES inventory_calculations(id),
    actor_id UUID NOT NULL REFERENCES users(id),
    reason TEXT NOT NULL,
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (calculation_id, event_id)
);

CREATE INDEX inventory_movement_revisions_history ON inventory_movement_revisions (schema_id, pool_id, event_id, id);
