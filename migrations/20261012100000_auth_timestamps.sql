ALTER TABLE connection_sessions ALTER COLUMN last_refresh_at DROP DEFAULT;
ALTER TABLE auth_totp ALTER COLUMN blocked_until DROP DEFAULT;
ALTER TABLE auth_totp ALTER COLUMN blocked_until DROP NOT NULL;
UPDATE auth_totp SET blocked_until = NULL WHERE blocked_until = 0;

ALTER TABLE auth_ssh_keys
    ALTER COLUMN created_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + created_at * INTERVAL '1 second'),
    ALTER COLUMN last_used_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + last_used_at * INTERVAL '1 second');

ALTER TABLE connection_sessions
    ALTER COLUMN created_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + created_at * INTERVAL '1 second'),
    ALTER COLUMN last_activity_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + last_activity_at * INTERVAL '1 second'),
    ALTER COLUMN expires_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + expires_at * INTERVAL '1 second'),
    ALTER COLUMN last_refresh_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + last_refresh_at * INTERVAL '1 second'),
    ALTER COLUMN second_factor_verified_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + second_factor_verified_at * INTERVAL '1 second'),
    ALTER COLUMN recovery_code_grant_expires TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + recovery_code_grant_expires * INTERVAL '1 second'),
    ALTER COLUMN password_verified_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + password_verified_at * INTERVAL '1 second'),
    ALTER COLUMN ssh_verified_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + ssh_verified_at * INTERVAL '1 second'),
    ALTER COLUMN revoked_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + revoked_at * INTERVAL '1 second');

ALTER TABLE auth_totp
    ALTER COLUMN pending_expires TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + pending_expires * INTERVAL '1 second'),
    ALTER COLUMN blocked_until TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + blocked_until * INTERVAL '1 second');

ALTER TABLE auth_totp_challenges
    ALTER COLUMN expires_at TYPE TIMESTAMPTZ USING (TIMESTAMPTZ '1970-01-01 00:00:00+00' + expires_at * INTERVAL '1 second');

ALTER TABLE connection_sessions ALTER COLUMN last_refresh_at SET DEFAULT CURRENT_TIMESTAMP;
