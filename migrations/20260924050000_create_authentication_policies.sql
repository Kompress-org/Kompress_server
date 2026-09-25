ALTER TABLE auth_security_policy ADD COLUMN login_groups JSONB NOT NULL DEFAULT '[[1],[2]]';
ALTER TABLE auth_security_policy ADD COLUMN sensitive_groups JSONB NOT NULL DEFAULT '[[1],[2],[3]]';
UPDATE auth_security_policy SET login_groups = '[[1,3],[2,3]]', sensitive_groups = '[[1,3],[2,3]]' WHERE totp_requirement = 1;
ALTER TABLE auth_security_policy DROP COLUMN totp_requirement;

CREATE TABLE auth_user_policy (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    login_groups JSONB,
    sensitive_groups JSONB,
    allow_persistent_sign_in BOOLEAN NOT NULL,
    idle_seconds BIGINT,
    reauthenticate_seconds BIGINT,
    refresh_unused_seconds BIGINT NOT NULL
);
INSERT INTO auth_user_policy
    (user_id, login_groups, sensitive_groups, allow_persistent_sign_in, idle_seconds, reauthenticate_seconds, refresh_unused_seconds)
SELECT t.user_id, '[[1,3],[2,3]]'::jsonb, '[[1,3],[2,3]]'::jsonb, p.allow_persistent_sign_in, p.idle_seconds, p.reauthenticate_seconds, p.refresh_unused_seconds
FROM auth_totp t CROSS JOIN auth_security_policy p WHERE t.secret IS NOT NULL;

ALTER TABLE connection_sessions ADD COLUMN password_verified_at BIGINT;
ALTER TABLE connection_sessions ADD COLUMN ssh_verified_at BIGINT;
ALTER TABLE connection_sessions ADD COLUMN verified_ssh_key_id UUID REFERENCES auth_ssh_keys(id) ON DELETE SET NULL;
UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, EXTRACT(EPOCH FROM NOW())::BIGINT);
