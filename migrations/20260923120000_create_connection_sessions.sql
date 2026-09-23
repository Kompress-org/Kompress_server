CREATE TABLE connection_sessions (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    server_id UUID NOT NULL,
    epoch INTEGER NOT NULL,
    installation_id UUID NOT NULL,
    device_label TEXT NOT NULL,
    client_kind INTEGER NOT NULL,
    client_version TEXT NOT NULL,
    refresh_hash BYTEA NOT NULL,
    created_at BIGINT NOT NULL,
    last_activity_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    idle_seconds BIGINT NOT NULL,
    revoked_at BIGINT
);
CREATE INDEX connection_sessions_user ON connection_sessions(user_id, created_at DESC);
CREATE TABLE connection_refresh_history (
    token_hash BYTEA PRIMARY KEY,
    session_id UUID NOT NULL REFERENCES connection_sessions(id) ON DELETE CASCADE
);
