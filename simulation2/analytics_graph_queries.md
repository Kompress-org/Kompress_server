# Useful simulation2 queries

These relationships are useful when exercising graph/analytics clients:

- customers -> sales_orders -> salesperson (employees)
- customers -> sales_invoices -> sales_invoices_items -> products
- suppliers -> purchase_orders -> buyer (employees)
- products -> inventory_movements -> warehouses
- customers -> payments, grouped by payment status and method
- journal_entries grouped by document type, account, and tax-point month

Useful dimensions include customer country/city/status, product category,
warehouse city, employee department, order status/currency, invoice status,
inventory movement type, and accounting document type.
