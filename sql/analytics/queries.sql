-- ============================================================
-- analytics_queries.sql
-- Customer 360 — Production-grade analytical queries
-- Run in Databricks SQL or notebook %sql cells
-- ============================================================


-- ─────────────────────────────────────────────────────────────
-- 1. CUSTOMER 360 PROFILE (single customer deep-dive)
-- ─────────────────────────────────────────────────────────────
SELECT
    c.customer_id,
    c.name,
    c.email,
    c.segment,
    c.state,
    -- Order KPIs
    v.total_orders,
    ROUND(v.lifetime_value, 2)          AS lifetime_value_brl,
    ROUND(v.avg_order_value, 2)         AS avg_order_value_brl,
    v.first_order_date,
    v.last_order_date,
    v.days_since_last_order,
    -- Behavioral KPIs
    v.total_events,
    v.total_sessions,
    v.last_activity_ts,
    -- Marketing KPIs
    v.campaigns_sent,
    ROUND(v.open_rate   * 100, 1)       AS open_rate_pct,
    ROUND(v.click_rate  * 100, 1)       AS click_rate_pct,
    v.campaigns_converted,
    ROUND(v.marketing_revenue, 2)       AS marketing_revenue_brl
FROM gold.customer_360_view   v
JOIN gold.dim_customer        c USING (customer_sk)
WHERE c.customer_id = 'C000001';


-- ─────────────────────────────────────────────────────────────
-- 2. RFM SEGMENTATION (Recency / Frequency / Monetary)
-- ─────────────────────────────────────────────────────────────
WITH rfm_raw AS (
    SELECT
        customer_sk,
        MAX(days_since_last_order)   AS recency,
        total_orders                 AS frequency,
        ROUND(lifetime_value, 2)     AS monetary
    FROM gold.customer_360_view
    GROUP BY customer_sk, total_orders, lifetime_value, days_since_last_order
),
rfm_scored AS (
    SELECT
        customer_sk,
        recency,
        frequency,
        monetary,
        NTILE(5) OVER (ORDER BY recency    ASC)  AS r_score,   -- lower recency = better
        NTILE(5) OVER (ORDER BY frequency  DESC) AS f_score,
        NTILE(5) OVER (ORDER BY monetary   DESC) AS m_score
    FROM rfm_raw
)
SELECT
    c.customer_id,
    c.name,
    c.segment,
    rs.r_score,
    rs.f_score,
    rs.m_score,
    rs.r_score + rs.f_score + rs.m_score  AS rfm_total,
    CASE
        WHEN rs.r_score >= 4 AND rs.f_score >= 4 THEN 'Champions'
        WHEN rs.r_score >= 3 AND rs.f_score >= 3 THEN 'Loyal'
        WHEN rs.r_score >= 4 AND rs.f_score <= 2 THEN 'Recent'
        WHEN rs.r_score <= 2 AND rs.f_score >= 4 THEN 'At Risk'
        WHEN rs.r_score <= 2 AND rs.f_score <= 2 THEN 'Lost'
        ELSE 'Potential'
    END                                   AS rfm_segment,
    rs.recency,
    rs.frequency,
    rs.monetary
FROM rfm_scored rs
JOIN gold.dim_customer c USING (customer_sk)
ORDER BY rfm_total DESC;


-- ─────────────────────────────────────────────────────────────
-- 3. MONTHLY REVENUE TREND WITH YOY COMPARISON
-- ─────────────────────────────────────────────────────────────
WITH monthly AS (
    SELECT
        d.year,
        d.month,
        d.year_month,
        COUNT(fo.order_sk)             AS orders,
        COUNT(DISTINCT fo.customer_sk) AS unique_customers,
        SUM(fo.total_amount)           AS revenue,
        AVG(fo.total_amount)           AS avg_order_value
    FROM gold.fact_orders fo
    JOIN gold.dim_date    d ON fo.date_sk = d.date_sk
    WHERE fo.status = 'completed'
    GROUP BY d.year, d.month, d.year_month
)
SELECT
    m.year_month,
    m.orders,
    m.unique_customers,
    ROUND(m.revenue, 2)                   AS revenue,
    ROUND(m.avg_order_value, 2)           AS avg_order_value,
    ROUND(m.revenue - LAG(m.revenue, 12) OVER (ORDER BY m.year, m.month), 2)
                                          AS yoy_revenue_change,
    ROUND(
        (m.revenue - LAG(m.revenue, 12) OVER (ORDER BY m.year, m.month))
        / NULLIF(LAG(m.revenue, 12) OVER (ORDER BY m.year, m.month), 0) * 100
    , 1)                                  AS yoy_pct_change
FROM monthly m
ORDER BY m.year, m.month;


-- ─────────────────────────────────────────────────────────────
-- 4. MARKETING CAMPAIGN FUNNEL (full attribution)
-- ─────────────────────────────────────────────────────────────
SELECT
    fm.campaign_id,
    ch.medium,
    ch.channel_type,
    COUNT(*)                                  AS impressions,
    SUM(fm.opened_flag)                       AS opened,
    SUM(fm.clicked_flag)                      AS clicked,
    SUM(fm.converted_flag)                    AS converted,
    ROUND(SUM(fm.opened_flag)    / COUNT(*) * 100, 1)                   AS open_rate_pct,
    ROUND(SUM(fm.clicked_flag)   / NULLIF(SUM(fm.opened_flag),0) * 100, 1) AS ctr_pct,
    ROUND(SUM(fm.converted_flag) / NULLIF(SUM(fm.clicked_flag),0) * 100, 1) AS cvr_pct,
    ROUND(SUM(fm.revenue_attributed), 2)      AS total_attributed_revenue,
    ROUND(SUM(fm.revenue_attributed) / NULLIF(COUNT(*), 0), 2) AS roas
FROM gold.fact_marketing fm
JOIN gold.dim_channel    ch ON fm.channel_sk = ch.channel_sk
GROUP BY fm.campaign_id, ch.medium, ch.channel_type
ORDER BY total_attributed_revenue DESC;


-- ─────────────────────────────────────────────────────────────
-- 5. BEHAVIORAL FUNNEL (event → purchase conversion)
-- ─────────────────────────────────────────────────────────────
WITH session_funnel AS (
    SELECT
        session_id,
        customer_sk,
        MAX(CASE WHEN event_type = 'page_view'       THEN 1 ELSE 0 END) AS saw_page,
        MAX(CASE WHEN event_type = 'add_to_cart'     THEN 1 ELSE 0 END) AS added_cart,
        MAX(CASE WHEN event_type = 'checkout_start'  THEN 1 ELSE 0 END) AS started_checkout,
        MAX(CASE WHEN event_type = 'purchase'        THEN 1 ELSE 0 END) AS purchased
    FROM gold.fact_events
    WHERE session_id IS NOT NULL
    GROUP BY session_id, customer_sk
)
SELECT
    COUNT(*)                              AS total_sessions,
    SUM(saw_page)                         AS saw_page,
    SUM(added_cart)                       AS added_to_cart,
    SUM(started_checkout)                 AS started_checkout,
    SUM(purchased)                        AS purchased,
    ROUND(SUM(added_cart)        / COUNT(*) * 100, 1) AS cart_rate_pct,
    ROUND(SUM(started_checkout)  / NULLIF(SUM(added_cart),0) * 100, 1) AS checkout_start_pct,
    ROUND(SUM(purchased)         / NULLIF(SUM(started_checkout),0) * 100, 1) AS checkout_conv_pct,
    ROUND(SUM(purchased)         / COUNT(*) * 100, 2) AS overall_conv_pct
FROM session_funnel;


-- ─────────────────────────────────────────────────────────────
-- 6. PRODUCT PERFORMANCE
-- ─────────────────────────────────────────────────────────────
SELECT
    fo.product_id,
    fo.product_name,
    fo.category,
    COUNT(fo.order_sk)                    AS total_orders,
    SUM(fo.quantity)                      AS total_units_sold,
    ROUND(SUM(fo.total_amount), 2)        AS total_revenue,
    ROUND(AVG(fo.total_amount), 2)        AS avg_order_value,
    COUNT(DISTINCT fo.customer_sk)        AS unique_customers,
    ROUND(
        SUM(fo.total_amount) /
        SUM(SUM(fo.total_amount)) OVER () * 100
    , 1)                                  AS revenue_share_pct
FROM gold.fact_orders fo
WHERE fo.status = 'completed'
GROUP BY fo.product_id, fo.product_name, fo.category
ORDER BY total_revenue DESC;


-- ─────────────────────────────────────────────────────────────
-- 7. DATA QUALITY MONITORING DASHBOARD
-- ─────────────────────────────────────────────────────────────
SELECT
    DATE(run_ts)          AS check_date,
    table_name,
    column_name,
    check_type,
    severity,
    SUM(total_rows)       AS total_rows,
    SUM(failed_rows)      AS failed_rows,
    ROUND(AVG(failure_rate) * 100, 2) AS failure_rate_pct,
    MIN(CAST(passed AS INT)) AS always_passed  -- 0 = failed at least once
FROM observability.data_quality_logs
GROUP BY 1,2,3,4,5
ORDER BY check_date DESC, always_passed ASC, failure_rate_pct DESC;


-- ─────────────────────────────────────────────────────────────
-- 8. SCD2 HISTORY — Track a customer's journey
-- ─────────────────────────────────────────────────────────────
SELECT
    customer_id,
    name,
    email,
    segment,
    state,
    CAST(_valid_from AS DATE)  AS valid_from,
    CAST(_valid_to   AS DATE)  AS valid_to,
    is_current,
    is_deleted,
    DATEDIFF(_valid_to, _valid_from) AS days_active_in_version
FROM silver.customers_cleansed
WHERE customer_id IN ('C000001', 'C000002', 'C000003')
ORDER BY customer_id, _valid_from;


-- ─────────────────────────────────────────────────────────────
-- 9. QUARANTINE ANALYSIS — understand data problems
-- ─────────────────────────────────────────────────────────────
-- (Run after pointing to quarantine paths)
-- These are the records quarantined, not lost:
--
-- SELECT _quarantine_reason, COUNT(*) AS cnt
-- FROM delta.`/dbfs/FileStore/customer_360/quarantine/customers`
-- GROUP BY 1 ORDER BY cnt DESC;


-- ─────────────────────────────────────────────────────────────
-- 10. PIPELINE HEALTH — last 7 days
-- ─────────────────────────────────────────────────────────────
SELECT
    pipeline,
    DATE(logged_at)   AS run_date,
    level,
    COUNT(*)          AS events,
    MAX(logged_at)    AS last_event
FROM observability.pipeline_logs
WHERE logged_at >= CURRENT_DATE() - INTERVAL 7 DAYS
GROUP BY 1, 2, 3
ORDER BY run_date DESC, pipeline, level;
