-- A result value sums predecessor accounts by statement class or account.
ALTER TABLE accounting_carry_forward_rules
    ADD COLUMN result_classes TEXT[],
    ADD COLUMN result_accounts TEXT[];

-- Old account mappings become balance values of the carry-forward rules.
INSERT INTO accounting_carry_forward_rules (
    schema_id, target_period_id, value_kind, source_account_segments,
    target_account_segments, created_at, created_by_user_id
)
SELECT schema_id, target_period_id, 'balance', source_account_segments,
       target_account_segments, created_at, created_by_user_id
FROM accounting_period_account_mappings;

DROP TABLE accounting_period_account_mappings;
