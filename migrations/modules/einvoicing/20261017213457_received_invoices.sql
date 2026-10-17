-- Received Peppol BIS Billing 3.0 invoices and credit notes. Every value
-- the standard defines has a column, and every part that can repeat has
-- its own table. Users give the columns their own names in the catalog.

CREATE TABLE received_invoices (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    specification_id TEXT,
    business_process TEXT,
    number TEXT,
    issue_date DATE,
    due_date DATE,
    type_code TEXT,
    note TEXT,
    vat_point_date DATE,
    currency_code TEXT,
    vat_currency_code TEXT,
    buyer_accounting_reference TEXT,
    buyer_reference TEXT,
    period_start DATE,
    period_end DATE,
    vat_point_date_code TEXT,
    order_reference TEXT,
    sales_order_reference TEXT,
    despatch_advice_reference TEXT,
    receiving_advice_reference TEXT,
    tender_or_lot_reference TEXT,
    contract_reference TEXT,
    project_reference TEXT,
    seller_electronic_address TEXT,
    seller_electronic_address_scheme TEXT,
    seller_trading_name TEXT,
    seller_street TEXT,
    seller_additional_street TEXT,
    seller_city TEXT,
    seller_postal_code TEXT,
    seller_country_subdivision TEXT,
    seller_address_line_3 TEXT,
    seller_country TEXT,
    seller_name TEXT,
    seller_registration_id TEXT,
    seller_registration_id_scheme TEXT,
    seller_legal_information TEXT,
    seller_contact TEXT,
    seller_phone TEXT,
    seller_email TEXT,
    buyer_electronic_address TEXT,
    buyer_electronic_address_scheme TEXT,
    buyer_identifier TEXT,
    buyer_identifier_scheme TEXT,
    buyer_trading_name TEXT,
    buyer_street TEXT,
    buyer_additional_street TEXT,
    buyer_city TEXT,
    buyer_postal_code TEXT,
    buyer_country_subdivision TEXT,
    buyer_address_line_3 TEXT,
    buyer_country TEXT,
    buyer_vat_id TEXT,
    buyer_name TEXT,
    buyer_registration_id TEXT,
    buyer_registration_id_scheme TEXT,
    buyer_contact TEXT,
    buyer_phone TEXT,
    buyer_email TEXT,
    payee_identifier TEXT,
    payee_identifier_scheme TEXT,
    payee_name TEXT,
    payee_registration_id TEXT,
    payee_registration_id_scheme TEXT,
    tax_representative_name TEXT,
    tax_representative_street TEXT,
    tax_representative_additional_street TEXT,
    tax_representative_city TEXT,
    tax_representative_postal_code TEXT,
    tax_representative_country_subdivision TEXT,
    tax_representative_address_line_3 TEXT,
    tax_representative_country TEXT,
    tax_representative_vat_id TEXT,
    delivery_date DATE,
    delivery_location_id TEXT,
    delivery_location_id_scheme TEXT,
    delivery_street TEXT,
    delivery_additional_street TEXT,
    delivery_city TEXT,
    delivery_postal_code TEXT,
    delivery_country_subdivision TEXT,
    delivery_address_line_3 TEXT,
    delivery_country TEXT,
    delivery_party_name TEXT,
    payment_terms TEXT,
    line_total NUMERIC,
    tax_exclusive_total NUMERIC,
    tax_inclusive_total NUMERIC,
    allowance_total NUMERIC,
    charge_total NUMERIC,
    prepaid_amount NUMERIC,
    rounding_amount NUMERIC,
    payable_amount NUMERIC
);

CREATE INDEX received_invoices_profile ON received_invoices (schema_id);

CREATE TABLE received_invoice_seller_ids (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    invoice_id BIGINT NOT NULL REFERENCES received_invoices(id),
    invoice_version BIGINT NOT NULL DEFAULT 1,
    identifier TEXT,
    scheme TEXT
);

CREATE INDEX received_invoice_seller_ids_profile ON received_invoice_seller_ids (schema_id, invoice_id);

CREATE TABLE received_invoice_seller_tax_ids (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    invoice_id BIGINT NOT NULL REFERENCES received_invoices(id),
    invoice_version BIGINT NOT NULL DEFAULT 1,
    tax_id TEXT,
    tax_scheme TEXT
);

CREATE INDEX received_invoice_seller_tax_ids_profile ON received_invoice_seller_tax_ids (schema_id, invoice_id);

CREATE TABLE received_invoice_references (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    invoice_id BIGINT NOT NULL REFERENCES received_invoices(id),
    invoice_version BIGINT NOT NULL DEFAULT 1,
    invoice_number TEXT,
    issue_date DATE
);

CREATE INDEX received_invoice_references_profile ON received_invoice_references (schema_id, invoice_id);

CREATE TABLE received_invoice_documents (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    invoice_id BIGINT NOT NULL REFERENCES received_invoices(id),
    invoice_version BIGINT NOT NULL DEFAULT 1,
    document_id TEXT,
    document_id_scheme TEXT,
    type_code TEXT,
    description TEXT,
    content TEXT,
    mime_type TEXT,
    file_name TEXT,
    uri TEXT
);

CREATE INDEX received_invoice_documents_profile ON received_invoice_documents (schema_id, invoice_id);

CREATE TABLE received_invoice_payments (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    invoice_id BIGINT NOT NULL REFERENCES received_invoices(id),
    invoice_version BIGINT NOT NULL DEFAULT 1,
    means_code TEXT,
    means_name TEXT,
    due_date DATE,
    payment_id TEXT,
    card_number TEXT,
    card_network TEXT,
    card_holder TEXT,
    account_number TEXT,
    account_name TEXT,
    bank TEXT,
    mandate_reference TEXT,
    debited_account TEXT
);

CREATE INDEX received_invoice_payments_profile ON received_invoice_payments (schema_id, invoice_id);

CREATE TABLE received_invoice_charges (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    invoice_id BIGINT NOT NULL REFERENCES received_invoices(id),
    invoice_version BIGINT NOT NULL DEFAULT 1,
    charge TEXT,
    reason_code TEXT,
    reason TEXT,
    percentage NUMERIC,
    amount NUMERIC,
    base_amount NUMERIC,
    currency TEXT,
    vat_category TEXT,
    vat_rate NUMERIC
);

CREATE INDEX received_invoice_charges_profile ON received_invoice_charges (schema_id, invoice_id);

CREATE TABLE received_invoice_tax_totals (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    invoice_id BIGINT NOT NULL REFERENCES received_invoices(id),
    invoice_version BIGINT NOT NULL DEFAULT 1,
    tax_amount NUMERIC,
    currency TEXT
);

CREATE INDEX received_invoice_tax_totals_profile ON received_invoice_tax_totals (schema_id, invoice_id);

CREATE TABLE received_invoice_vat (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    tax_total_id BIGINT NOT NULL REFERENCES received_invoice_tax_totals(id),
    tax_total_version BIGINT NOT NULL DEFAULT 1,
    taxable_amount NUMERIC,
    tax_amount NUMERIC,
    currency TEXT,
    vat_category TEXT,
    vat_rate NUMERIC,
    exemption_reason_code TEXT,
    exemption_reason TEXT
);

CREATE INDEX received_invoice_vat_profile ON received_invoice_vat (schema_id, tax_total_id);

CREATE TABLE received_invoice_lines (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    invoice_id BIGINT NOT NULL REFERENCES received_invoices(id),
    invoice_version BIGINT NOT NULL DEFAULT 1,
    line_id TEXT,
    note TEXT,
    quantity NUMERIC,
    unit TEXT,
    line_amount NUMERIC,
    currency TEXT,
    buyer_accounting_reference TEXT,
    period_start DATE,
    period_end DATE,
    order_line_reference TEXT,
    object_id TEXT,
    object_id_scheme TEXT,
    object_type_code TEXT,
    description TEXT,
    item TEXT,
    buyer_item_id TEXT,
    seller_item_id TEXT,
    standard_item_id TEXT,
    standard_item_id_scheme TEXT,
    origin_country TEXT,
    vat_category TEXT,
    vat_rate NUMERIC,
    price NUMERIC,
    base_quantity NUMERIC,
    base_quantity_unit TEXT,
    price_discount NUMERIC,
    gross_price NUMERIC
);

CREATE INDEX received_invoice_lines_profile ON received_invoice_lines (schema_id, invoice_id);

CREATE TABLE received_invoice_line_charges (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    line_id BIGINT NOT NULL REFERENCES received_invoice_lines(id),
    line_version BIGINT NOT NULL DEFAULT 1,
    charge TEXT,
    reason_code TEXT,
    reason TEXT,
    percentage NUMERIC,
    amount NUMERIC,
    base_amount NUMERIC,
    currency TEXT
);

CREATE INDEX received_invoice_line_charges_profile ON received_invoice_line_charges (schema_id, line_id);

CREATE TABLE received_invoice_line_classes (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    line_id BIGINT NOT NULL REFERENCES received_invoice_lines(id),
    line_version BIGINT NOT NULL DEFAULT 1,
    code TEXT,
    scheme TEXT,
    scheme_version TEXT
);

CREATE INDEX received_invoice_line_classes_profile ON received_invoice_line_classes (schema_id, line_id);

CREATE TABLE received_invoice_line_properties (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    line_id BIGINT NOT NULL REFERENCES received_invoice_lines(id),
    line_version BIGINT NOT NULL DEFAULT 1,
    name TEXT,
    value TEXT
);

CREATE INDEX received_invoice_line_properties_profile ON received_invoice_line_properties (schema_id, line_id);

-- A seller numbers its documents uniquely, so the same one received twice
-- is refused. The database checks it so that two receives running at once
-- cannot both import it. A document missing one of these values still
-- counts as the same document, so a missing value cannot let it in twice.
-- A deleted invoice no longer counts, so it can be received again.
CREATE UNIQUE INDEX received_invoices_document_key
    ON received_invoices (schema_id, seller_electronic_address_scheme, seller_electronic_address, number, issue_date)
    NULLS NOT DISTINCT
    WHERE deleted = FALSE;
