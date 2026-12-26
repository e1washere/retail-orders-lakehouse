-- Run after registering the Delta paths as authorized external tables.
-- Replace retail_demo.analytics with your actual catalog and schema.

-- Daily paid order value, by country
SELECT order_date, country, currency, paid_orders,
       gross_paid_cents / 100.00 AS gross_paid_usd
FROM retail_demo.analytics.daily_revenue
ORDER BY order_date, country;

-- Revenue reconciliation: both columns should be zero.
WITH current_totals AS (
  SELECT COUNT(*) AS paid_orders,
         COALESCE(SUM(CAST(amount_cents AS DECIMAL(38,0))), 0) AS gross_paid_cents
  FROM retail_demo.analytics.orders_current
  WHERE status = 'PAID'
), gold_totals AS (
  SELECT COALESCE(SUM(paid_orders), 0) AS paid_orders,
         COALESCE(SUM(gross_paid_cents), 0) AS gross_paid_cents
  FROM retail_demo.analytics.daily_revenue
)
SELECT c.paid_orders - g.paid_orders AS order_difference,
       c.gross_paid_cents - g.gross_paid_cents AS cents_difference
FROM current_totals c CROSS JOIN gold_totals g;

-- Invalid row counts by reason (one row may have multiple reasons).
SELECT reason, SUM(occurrences) AS rejected_occurrences
FROM retail_demo.analytics.quarantine
LATERAL VIEW EXPLODE(quality_errors) errors AS reason
GROUP BY reason ORDER BY rejected_occurrences DESC;

-- Latest successful result per immutable batch.
SELECT batch_id, raw_rows, valid_rows, invalid_rows, distinct_events, completed_at
FROM retail_demo.analytics.batch_audit
ORDER BY completed_at DESC;
