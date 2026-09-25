CREATE TABLE auth_security_policy (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE,
    allow_persistent_sign_in BOOLEAN NOT NULL DEFAULT TRUE,
    idle_seconds BIGINT,
    reauthenticate_seconds BIGINT,
    refresh_unused_seconds BIGINT NOT NULL DEFAULT 2592000,
    login_groups JSONB NOT NULL DEFAULT '[[1],[2]]',
    sensitive_groups JSONB NOT NULL DEFAULT '[[1],[2],[3]]'
);
INSERT INTO auth_security_policy (singleton) VALUES (TRUE);

CREATE TABLE auth_user_policy (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    login_groups JSONB,
    sensitive_groups JSONB,
    allow_persistent_sign_in BOOLEAN NOT NULL,
    idle_seconds BIGINT,
    reauthenticate_seconds BIGINT,
    refresh_unused_seconds BIGINT NOT NULL
);
