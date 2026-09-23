ALTER TABLE users ADD COLUMN passkey_version BIGINT NOT NULL DEFAULT 0;

CREATE TABLE auth_passkey_relying_party (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE,
    rp_id TEXT NOT NULL
);

CREATE TABLE auth_passkeys (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    credential_id BYTEA NOT NULL UNIQUE,
    credential TEXT NOT NULL,
    label TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    last_used_at BIGINT
);
CREATE INDEX auth_passkeys_user ON auth_passkeys(user_id);

CREATE TABLE auth_passkey_proofs (
    token_hash BYTEA PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    session_id UUID NOT NULL REFERENCES connection_sessions(id) ON DELETE CASCADE,
    epoch INTEGER NOT NULL,
    passkey_version BIGINT NOT NULL,
    purpose INTEGER NOT NULL,
    request_hash BYTEA NOT NULL,
    expires_at BIGINT NOT NULL
);
CREATE INDEX auth_passkey_proofs_expiry ON auth_passkey_proofs(expires_at);
