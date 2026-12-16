-- Gold / marts layer (SQLite dialect; see README for dbt/Snowflake mapping)

DROP TABLE IF EXISTS dim_customer;
CREATE TABLE dim_customer AS
SELECT
    c.customer_id,
    c.customer_name,
    c.segment,
    c.region,
    c.signup_date,
    COUNT(o.order_id)                                        AS lifetime_orders,
    COALESCE(SUM(CASE WHEN o.status = 'completed'
                      THEN o.amount ELSE 0 END), 0)          AS lifetime_completed_revenue,
    MIN(o.order_date)                                        AS first_order_date,
    MAX(o.order_date)                                        AS last_order_date
FROM stg_customers c
LEFT JOIN stg_orders o ON o.customer_id = c.customer_id
GROUP BY c.customer_id, c.customer_name, c.segment, c.region, c.signup_date;

DROP TABLE IF EXISTS fct_orders;
CREATE TABLE fct_orders AS
SELECT
    o.order_id,
    o.customer_id,
    o.product_id,
    p.category        AS product_category,
    o.order_date,
    o.quantity,
    o.amount,
    o.status,
    o.loaded_at,
    CAST(julianday(o.loaded_at) - julianday(o.order_date) AS INTEGER)
                      AS load_lag_days
FROM stg_orders o
JOIN stg_products p ON p.product_id = o.product_id;

DROP TABLE IF EXISTS daily_revenue;
CREATE TABLE daily_revenue AS
SELECT
    order_date,
    COUNT(*)                                                  AS order_count,
    SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END)     AS completed_orders,
    SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END)     AS cancelled_orders,
    SUM(CASE WHEN status = 'refunded'  THEN 1 ELSE 0 END)     AS refunded_orders,
    ROUND(SUM(CASE WHEN status = 'completed'
                   THEN amount ELSE 0 END), 2)                AS completed_revenue,
    ROUND(AVG(CASE WHEN status = 'completed'
                   THEN amount END), 2)                       AS avg_completed_order_value
FROM fct_orders
GROUP BY order_date
ORDER BY order_date;
