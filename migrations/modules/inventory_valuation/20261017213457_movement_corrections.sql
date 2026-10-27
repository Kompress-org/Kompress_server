CREATE TABLE stock_move_versions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES stock_pools(id),
    event_id BIGINT NOT NULL REFERENCES stock_moves(id),
    operation_id BIGINT NOT NULL REFERENCES stock_jobs(id),
    calculation_id BIGINT NOT NULL REFERENCES stock_calcs(id),
    actor_id UUID NOT NULL REFERENCES users(id),
    reason TEXT NOT NULL,
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (calculation_id, event_id)
);

CREATE INDEX inventory_movement_revisions_history ON stock_move_versions (schema_id, pool_id, event_id, id);
