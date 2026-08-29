# Compact ERP graph queries

Profile for every query: `slovakia_demo`

## Accounting amount by journal

Graph: bar chart. X-axis: `name`; value: `amount_eur`.

```sql
SELECT
  name,
  SUM(COALESCE(debit, 0) + COALESCE(credit, 0)) AS amount_eur
FROM accounting
GROUP BY name
ORDER BY name
LIMIT 100
```

## Transactions by status

Graph: bar or pie chart. Category: `status`; value: `transaction_count`.

```sql
SELECT
  status,
  COUNT(*) AS transaction_count,
  SUM(amount) AS amount_eur
FROM transactions
GROUP BY status
ORDER BY transaction_count DESC
LIMIT 100
```

## Accounts by category

Graph: bar chart. X-axis: `category`; value: `account_count`.

```sql
SELECT
  category,
  COUNT(*) AS account_count
FROM accounts
GROUP BY category
ORDER BY category
LIMIT 100
```
