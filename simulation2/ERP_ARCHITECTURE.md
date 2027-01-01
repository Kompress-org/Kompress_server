# simulation2 ERP architecture

The fixture models a compact production data graph rather than isolated demo
tables:

```text
accounts ───────────────────────────────> journal_entries
customers ──> sales_orders
    │        └> payments
    └─────────> sales_invoices ─────────> sales_invoices_items <── products
suppliers ───> purchase_orders                 │
    └─────────> purchase_invoices ────────────> purchase_invoices_items <── products
employees ───> sales_orders, purchase_orders   │
products ────> inventory_movements <──── warehouses
```

`accounts` is committed first because its `ACCOUNT` column provisions the
profile ledger. Independent master tables are committed next. Operational rows
follow only after their link targets are visible, and invoice items follow the
invoice-root commit. `journal_entries` contains adjacent equal debit/credit
pairs, keeping every generated journal balanced.

The invoice path exercises three separate capabilities. First,
`RegisterDocumentTemplate` stores an immutable global template revision. Second,
`ApplyInvoiceTemplateTable` creates explicitly typed root/child tables and
persists every `kompress_fields` binding. Finally, `SaveDocument` stores nested
invoice JSON with source-row provenance and the exact template revision. PDF
rendering remains a client action; the Typst source exports the GUI-required
`kompress_render(data)` entry point.

Isolation is profile-based. The compact fixture owns `slovakia_demo`; this one
owns `slovakia_production_demo`. Dynamic table names may therefore be natural
ERP names without collisions in the same PostgreSQL database. The global
template has the fixture-specific name `simulation2_sales_invoice`, and the
token directory is also separate, allowing both runners to be active safely.
