CREATE TABLE auth_security_preferences (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    idle_seconds INTEGER NOT NULL DEFAULT 1800,
    session_seconds INTEGER NOT NULL DEFAULT 43200,
    remember_seconds INTEGER NOT NULL DEFAULT 604800
);
CREATE TABLE auth_trusted_devices (
    token_hash BYTEA PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    server_id UUID NOT NULL,
    epoch INTEGER NOT NULL,
    installation_id UUID NOT NULL,
    device_label TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL
);
CREATE INDEX auth_trusted_devices_user ON auth_trusted_devices(user_id);
CREATE INDEX auth_trusted_devices_expiry ON auth_trusted_devices(expires_at);
ALTER TABLE connection_sessions ADD COLUMN second_factor_verified_at BIGINT;
ALTER TABLE connection_sessions ADD COLUMN recovery_code_grant_expires BIGINT;
UPDATE connection_sessions SET idle_seconds = LEAST(idle_seconds, 1800),
    expires_at = LEAST(expires_at, created_at + 43200);
