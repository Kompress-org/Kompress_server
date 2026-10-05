-- Fields both sides changed, with the ERP and shop values, for review field by field.
ALTER TABLE eshop_inbox ADD COLUMN conflict_fields JSONB;
