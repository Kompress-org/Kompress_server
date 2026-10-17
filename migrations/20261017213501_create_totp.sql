CREATE TABLE auth_totp (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    secret BYTEA,
    pending_secret BYTEA,
    pending_expires TIMESTAMPTZ,
    pending_session UUID,
    pending_epoch INTEGER,
    last_step BIGINT NOT NULL DEFAULT -1,
    recovery_hashes BYTEA[] NOT NULL DEFAULT '{}',
    failed_attempts INTEGER NOT NULL DEFAULT 0,
    blocked_until TIMESTAMPTZ
);

CREATE TABLE auth_totp_challenges (
    token_hash BYTEA PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    epoch INTEGER NOT NULL,
    server_id UUID NOT NULL,
    client JSONB,
    ssh_key_id UUID REFERENCES auth_ssh_keys(id) ON DELETE CASCADE,
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX auth_totp_challenges_user ON auth_totp_challenges(user_id);
CREATE INDEX auth_totp_challenges_expiry ON auth_totp_challenges(expires_at);
