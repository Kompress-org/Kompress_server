CREATE TABLE auth_ssh_keys (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    public_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    label TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    last_used_at TIMESTAMPTZ,
    UNIQUE (user_id, fingerprint)
);
CREATE INDEX auth_ssh_keys_user ON auth_ssh_keys(user_id);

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
    created_at TIMESTAMPTZ NOT NULL,
    last_activity_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    idle_seconds BIGINT,
    last_refresh_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    persistent BOOLEAN NOT NULL DEFAULT FALSE,
    second_factor_verified_at TIMESTAMPTZ,
    recovery_code_grant_expires TIMESTAMPTZ,
    password_verified_at TIMESTAMPTZ,
    ssh_verified_at TIMESTAMPTZ,
    verified_ssh_key_id UUID REFERENCES auth_ssh_keys(id) ON DELETE SET NULL,
    revoked_at TIMESTAMPTZ
);
CREATE INDEX connection_sessions_user ON connection_sessions(user_id, created_at DESC);
CREATE TABLE connection_refresh_history (
    token_hash BYTEA PRIMARY KEY,
    session_id UUID NOT NULL REFERENCES connection_sessions(id) ON DELETE CASCADE
);
