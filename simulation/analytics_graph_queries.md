# ERP graph queries

Profile for every query: `slovakia_demo`

Each query is one read-only `SELECT` statement and uses only public analytics aliases.
Run the activity simulation first; these charts are selected because that workflow
populates the underlying data. Import, payment, journal, and stock-balance charts are
intentionally excluded until their posting workflows are populated.

## 1. Sales by product

Graph: bar chart. X-axis: `product_name`. Value: `gross_sales_eur`.

```sql
SELECT
  p.name AS product_name,
  SUM(sol.line_gross) AS gross_sales_eur,
  SUM(sol.line_vat) AS slovak_vat_eur
FROM sales_order_lines AS sol
JOIN products AS p
  ON p.id = sol.products_id
GROUP BY p.name
ORDER BY gross_sales_eur DESC
LIMIT 100
```

## 2. Sales over time

Graph: line chart. X-axis: `order_date`. Values: net sales, VAT, and gross sales.

```sql
SELECT
  so.order_date,
  SUM(sol.line_net) AS net_sales_eur,
  SUM(sol.line_vat) AS slovak_vat_eur,
  SUM(sol.line_gross) AS gross_sales_eur
FROM sales_orders AS so
JOIN sales_order_lines AS sol
  ON sol.sales_orders_id = so.id
GROUP BY so.order_date
ORDER BY so.order_date
LIMIT 100
```

## 3. Quantity ordered by product

Graph: bar chart. X-axis: `product_name`. Value: `quantity_ordered`.

```sql
SELECT
  p.name AS product_name,
  SUM(sol.ordered_quantity) AS quantity_ordered
FROM sales_order_lines AS sol
JOIN products AS p
  ON p.id = sol.products_id
GROUP BY p.name
ORDER BY quantity_ordered DESC
LIMIT 100
```

## 4. Sales order status

Graph: bar or pie chart. Category: `status`. Value: `order_count`.

```sql
SELECT
  status,
  COUNT(*) AS order_count
FROM sales_orders
GROUP BY status
ORDER BY order_count DESC
LIMIT 100
```

## 5. Sales by customer

Graph: bar chart. X-axis: `customer_name`. Value: `gross_sales_eur`.

```sql
SELECT
  c.legal_name AS customer_name,
  SUM(sol.line_gross) AS gross_sales_eur
FROM sales_orders AS so
JOIN contacts AS c
  ON c.id = so.contacts_id
JOIN sales_order_lines AS sol
  ON sol.sales_orders_id = so.id
GROUP BY c.legal_name
ORDER BY gross_sales_eur DESC
LIMIT 100
```

## 6. Purchases by supplier

Graph: bar chart. X-axis: `supplier_name`. Value: `gross_purchases_eur`.

```sql
SELECT
  c.legal_name AS supplier_name,
  SUM(pol.line_gross) AS gross_purchases_eur,
  SUM(pol.line_vat) AS input_vat_eur
FROM purchase_orders AS po
JOIN contacts AS c
  ON c.id = po.contacts_id
JOIN purchase_order_lines AS pol
  ON pol.purchase_orders_id = po.id
GROUP BY c.legal_name
ORDER BY gross_purchases_eur DESC
LIMIT 100
```

## 7. Imports over time

Graph: line chart. X-axis: `import_date`. Values: customs value, duty, and import VAT.

```sql
SELECT
  import_date,
  SUM(customs_value) AS customs_value_eur,
  SUM(customs_duty) AS customs_duty_eur,
  SUM(import_vat_amount) AS import_vat_eur
FROM import_declarations
GROUP BY import_date
ORDER BY import_date
LIMIT 100
```

## 8. VAT rate configuration

Graph: bar chart. X-axis: `code`. Value: `rate_percent`.

```sql
SELECT
  code,
  rate_percent,
  effective_from
FROM tax_codes
WHERE jurisdiction = 'SK'
  AND active = true
ORDER BY rate_percent DESC
LIMIT 100
```
