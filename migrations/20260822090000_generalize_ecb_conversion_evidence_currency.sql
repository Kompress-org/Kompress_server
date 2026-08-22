-- Generalizes ECB conversion evidence beyond "always converts into EUR": a profile
-- may now keep its books in any currency, so a conversion can need a second hop, EUR
-- into that native currency, chained after the existing original-currency-into-EUR
-- hop. Every existing row keeps its exact meaning: it converted some original amount
-- into EUR, so the rename below is purely a naming generalization, not a data change.

ALTER TABLE ecb_conversion_evidence
    RENAME COLUMN eur_amount TO converted_amount;

ALTER TABLE ecb_conversion_evidence
    ADD COLUMN converted_currency TEXT NOT NULL DEFAULT 'EUR'
        CHECK (converted_currency ~ '^[A-Z]{3}$');

ALTER TABLE ecb_conversion_evidence
    ALTER COLUMN converted_currency DROP DEFAULT;

COMMENT ON COLUMN ecb_conversion_evidence.converted_currency IS
    'The currency converted_amount is stated in. Always EUR for the original-currency-to-EUR leg; the profile''s native currency for the EUR-to-native leg that follows it when that native currency is not EUR.';

ALTER TABLE ecb_conversion_evidence
    ADD COLUMN derived_from_evidence_id BIGINT
        REFERENCES ecb_conversion_evidence(id) ON DELETE RESTRICT;

COMMENT ON COLUMN ecb_conversion_evidence.derived_from_evidence_id IS
    'Set only on the EUR-to-native-currency leg of a two-hop conversion (original currency and native currency are both non-EUR and differ). Points at the original-currency-to-EUR leg that produced this row''s original_amount/original_currency (always EUR).';

CREATE INDEX idx_ecb_conversion_evidence_derived_from
    ON ecb_conversion_evidence (derived_from_evidence_id)
    WHERE derived_from_evidence_id IS NOT NULL;

-- ECB (and anything standing in for it) only ever quotes a currency against the
-- euro, so a rate-based leg always has EUR on exactly one side; a rateless leg
-- ('already_eur') only ever occurs when both sides already are EUR.
ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_eur_pivot CHECK (
        (determination_method = 'already_eur'
            AND original_currency = 'EUR'
            AND converted_currency = 'EUR')
        OR (determination_method <> 'already_eur'
            AND (original_currency = 'EUR') IS DISTINCT FROM (converted_currency = 'EUR')
            AND original_currency <> converted_currency)
    );
