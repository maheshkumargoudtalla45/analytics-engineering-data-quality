-- Silver / staging layer (SQLite dialect; see README for dbt/Snowflake mapping)
-- Cleaning rules are explicit: invalid rows are QUARANTINED with a reason,
-- never silently dropped or "fixed" by guessing (e.g. negative amounts are
-- not ABS()-ed, unknown statuses are not mapped).

DROP TABLE IF EXISTS stg_customers;
CREATE TABLE stg_customers AS
SELECT
    customer_id,
    TRIM(customer_name)                    AS customer_name,
    COALESCE(NULLIF(TRIM(segment), ''), 'unknown') AS segment,
    region,
    DATE(signup_date)                      AS signup_date
FROM raw_customers
WHERE customer_id IS NOT NULL;

DROP TABLE IF EXISTS stg_products;
CREATE TABLE stg_products AS
SELECT product_id, TRIM(product_name) AS product_name, category, unit_price
FROM raw_products
WHERE product_id IS NOT NULL AND unit_price >= 0;

-- Rank duplicates: keep the earliest-loaded copy of each order_id.
DROP TABLE IF EXISTS stg_orders;
CREATE TABLE stg_orders AS
WITH ranked AS (
    SELECT o.*,
           ROW_NUMBER() OVER (PARTITION BY o.order_id
                              ORDER BY o.loaded_at, o.rowid) AS rn
    FROM raw_orders o
)
SELECT order_id, customer_id, product_id, DATE(order_date) AS order_date,
       quantity, amount, status, DATE(loaded_at) AS loaded_at
FROM ranked
WHERE rn = 1
  AND customer_id IS NOT NULL
  AND amount >= 0
  AND status IN ('completed', 'cancelled', 'refunded')
  AND customer_id IN (SELECT customer_id FROM stg_customers)
  AND product_id  IN (SELECT product_id  FROM stg_products);

-- Everything excluded above lands here with a reason, so bronze rows
-- reconcile exactly: bronze = gold + quarantine.
DROP TABLE IF EXISTS quarantine_orders;
CREATE TABLE quarantine_orders AS
WITH ranked AS (
    SELECT o.*,
           ROW_NUMBER() OVER (PARTITION BY o.order_id
                              ORDER BY o.loaded_at, o.rowid) AS rn
    FROM raw_orders o
)
SELECT order_id, customer_id, product_id, order_date, quantity, amount,
       status, loaded_at,
       CASE
           WHEN rn > 1 THEN 'duplicate_order_id'
           WHEN customer_id IS NULL THEN 'null_customer_id'
           WHEN amount < 0 THEN 'negative_amount'
           WHEN status NOT IN ('completed', 'cancelled', 'refunded')
               THEN 'invalid_status'
           WHEN customer_id NOT IN (SELECT customer_id FROM stg_customers)
               THEN 'orphan_customer_id'
           WHEN product_id NOT IN (SELECT product_id FROM stg_products)
               THEN 'orphan_product_id'
           ELSE 'other'
       END AS quarantine_reason
FROM ranked
WHERE rn > 1
   OR customer_id IS NULL
   OR amount < 0
   OR status NOT IN ('completed', 'cancelled', 'refunded')
   OR customer_id NOT IN (SELECT customer_id FROM stg_customers)
   OR product_id  NOT IN (SELECT product_id  FROM stg_products);
