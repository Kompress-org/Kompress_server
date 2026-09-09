-- Add migration script here
-- Approval is a fact about the whole profile, not about a period inside it.
-- One profile is one accounting period, and its financial statement is approved
-- once, by the competent body, after every period in it has been closed.
CREATE TABLE accounting_profile_approvals (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL UNIQUE REFERENCES schemas(id) ON DELETE CASCADE,
    approved_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    approved_by_user_id UUID NOT NULL REFERENCES users(id)
);
