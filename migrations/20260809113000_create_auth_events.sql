-- The authentication and authorization audit trail.
--
-- Append-only by construction: nothing in the server issues an UPDATE or a
-- DELETE against this table, and rows outlive whatever they describe.
--
-- Deliberately no foreign keys. An audit record has to survive the deletion of
-- the user it names -- "who removed this account, and when" is worthless if the
-- record disappears with the account. The id is kept for correlation and the
-- name alongside it is a snapshot of what that id was called at the time.

CREATE TABLE auth_events (
    id BIGSERIAL PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- One of the variants of auth::audit::AuthEvent.
    event TEXT NOT NULL,
    -- Whether the attempt succeeded. Failures are the more interesting half:
    -- a run of `login_failed` is the only trace a password-guessing attempt
    -- leaves behind.
    succeeded BOOLEAN NOT NULL,

    -- Who acted. Null for an unauthenticated call, where `actor_name` holds
    -- the identifier that was presented instead.
    actor_user_id UUID,
    actor_name TEXT,
    actor_role TEXT,

    -- What was acted upon: another user, a role, or a permission object.
    subject_user_id UUID,
    subject_name TEXT,

    -- Free text for whatever the event needs beyond the columns above -- the
    -- grant that was edited, the reason a login was refused.
    detail TEXT
);

CREATE INDEX idx_auth_events_occurred_at ON auth_events(occurred_at DESC);
CREATE INDEX idx_auth_events_actor_user_id ON auth_events(actor_user_id);
CREATE INDEX idx_auth_events_event ON auth_events(event, occurred_at DESC);
