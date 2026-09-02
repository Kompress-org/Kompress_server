-- Durable diagnostic failures keyed by the reference returned to clients.
-- User ids intentionally have no foreign key so support history survives user removal.
CREATE TABLE internal_errors (
    reference_id UUID PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    user_id UUID,
    username TEXT,
    grpc_method TEXT,
    detail TEXT NOT NULL
);

CREATE INDEX idx_internal_errors_occurred_at ON internal_errors(occurred_at DESC);
CREATE INDEX idx_internal_errors_user_id ON internal_errors(user_id, occurred_at DESC);
CREATE INDEX idx_internal_errors_username ON internal_errors(username, occurred_at DESC);
CREATE INDEX idx_internal_errors_grpc_method ON internal_errors(grpc_method, occurred_at DESC);
