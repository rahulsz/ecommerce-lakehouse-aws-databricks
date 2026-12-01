-- Gold-layer Spark SQL / Databricks SQL KPI Views
-- Assumes Gold Delta tables are registered in Unity Catalog (`prod.gold.*`)

CREATE OR REPLACE VIEW prod.gold.vw_daily_revenue_and_refunds AS
SELECT
    d.calendar_date,
    COUNT(DISTINCT o.order_id) AS total_orders,
    SUM(o.order_amount) AS gross_order_value,
    SUM(CASE WHEN p.payment_status = 'CAPTURED' THEN p.payment_amount ELSE 0 END) AS captured_revenue,
    SUM(CASE WHEN p.payment_status = 'REFUNDED' THEN p.payment_amount ELSE 0 END) AS refunded_amount,
    SUM(CASE WHEN p.payment_status = 'CAPTURED' THEN p.payment_amount ELSE 0 END)
        - SUM(CASE WHEN p.payment_status = 'REFUNDED' THEN p.payment_amount ELSE 0 END) AS net_revenue,
    ROUND(
        100.0 * SUM(CASE WHEN p.payment_status = 'REFUNDED' THEN 1 ELSE 0 END)
        / NULLIF(COUNT(DISTINCT p.payment_id), 0),
        2
    ) AS refund_rate_pct
FROM prod.gold.fact_orders o
JOIN prod.gold.dim_date d
    ON o.order_date_sk = d.date_sk
LEFT JOIN prod.gold.fact_payments p
    ON o.order_id = p.order_id
GROUP BY d.calendar_date;

CREATE OR REPLACE VIEW prod.gold.vw_customer_tier_revenue AS
SELECT
    COALESCE(c.loyalty_tier, 'UNKNOWN') AS loyalty_tier_at_order,
    COUNT(DISTINCT o.order_id) AS order_count,
    ROUND(AVG(o.order_amount), 2) AS avg_order_value,
    SUM(o.order_amount) AS total_order_value
FROM prod.gold.fact_orders o
LEFT JOIN prod.gold.dim_customer c
    ON o.customer_sk = c.customer_sk
GROUP BY COALESCE(c.loyalty_tier, 'UNKNOWN');

CREATE OR REPLACE VIEW prod.gold.vw_fulfillment_status_summary AS
SELECT
    d.calendar_date,
    o.order_status,
    COUNT(*) AS order_count,
    SUM(o.order_amount) AS status_order_value
FROM prod.gold.fact_orders o
JOIN prod.gold.dim_date d
    ON o.order_date_sk = d.date_sk
GROUP BY d.calendar_date, o.order_status;
