ALTER TABLE accounting_carry_forward_allocations
    ALTER COLUMN share TYPE TEXT USING share::TEXT;
