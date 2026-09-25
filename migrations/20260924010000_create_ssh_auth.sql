CREATE TABLE auth_ssh_key_sessions (
    session_id UUID PRIMARY KEY REFERENCES connection_sessions(id) ON DELETE CASCADE,
    key_id UUID NOT NULL REFERENCES auth_ssh_keys(id) ON DELETE CASCADE
);
CREATE INDEX auth_ssh_key_sessions_key ON auth_ssh_key_sessions(key_id);
