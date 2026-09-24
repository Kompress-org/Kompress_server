CREATE TABLE auth_security_policy (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE,
    allow_persistent_sign_in BOOLEAN NOT NULL DEFAULT TRUE,
    idle_seconds BIGINT,
    reauthenticate_seconds BIGINT,
    refresh_unused_seconds BIGINT NOT NULL DEFAULT 2592000,
    totp_requirement INTEGER NOT NULL DEFAULT 0
);
INSERT INTO auth_security_policy (singleton) VALUES (TRUE);
ALTER TABLE connection_sessions ADD COLUMN persistent BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE connection_sessions ADD COLUMN last_refresh_at BIGINT NOT NULL DEFAULT 0;
ALTER TABLE connection_sessions ALTER COLUMN idle_seconds DROP NOT NULL;
UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, EXTRACT(EPOCH FROM NOW())::BIGINT);
DROP TABLE auth_trusted_devices;
DROP TABLE auth_security_preferences;
