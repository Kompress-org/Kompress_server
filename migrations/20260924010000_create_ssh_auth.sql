CREATE TABLE auth_ssh_keys (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    public_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    label TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    last_used_at BIGINT,
    UNIQUE (user_id, fingerprint)
);
CREATE INDEX auth_ssh_keys_user ON auth_ssh_keys(user_id);
ALTER TABLE connection_sessions ADD COLUMN verified_ssh_key_id UUID REFERENCES auth_ssh_keys(id) ON DELETE SET NULL;

CREATE TABLE auth_ssh_key_sessions (
    session_id UUID PRIMARY KEY REFERENCES connection_sessions(id) ON DELETE CASCADE,
    key_id UUID NOT NULL REFERENCES auth_ssh_keys(id) ON DELETE CASCADE
);
CREATE INDEX auth_ssh_key_sessions_key ON auth_ssh_key_sessions(key_id);
