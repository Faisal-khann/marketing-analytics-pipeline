-- print the columns with data-type
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_name = 'fact_sessions'
AND table_schema = 'public'
ORDER BY ordinal_position;


-- Question 1: Which marketing channels generate the most revenue?
SELECT
    "channelGrouping",
    COUNT(*) AS total_sessions,
    COUNT(DISTINCT "fullVisitorId") AS unique_visitors,
    SUM(transactions) AS total_transactions,
    ROUND(SUM(transaction_revenue), 2) AS total_revenue
FROM fact_sessions
GROUP BY "channelGrouping"
ORDER BY total_revenue DESC;

-- Overall marketing performance
SELECT
    COUNT(*) AS total_sessions,
    COUNT(DISTINCT "fullVisitorId") AS unique_visitors,
    SUM(pageviews) AS total_pageviews,
    SUM(hits) AS total_hits,
    SUM(transaction_revenue) AS total_revenue,
    ROUND(
        SUM(transaction_revenue) / NULLIF(COUNT(*), 0),
        2
    ) AS revenue_per_session
FROM fact_sessions;

-- Channel performance -> Compare marketing channels based on traffic and revenue.
SELECT
    "channelGrouping" AS channel,
    COUNT(*) AS total_sessions,
    COUNT(DISTINCT "fullVisitorId") AS unique_visitors,
    SUM(pageviews) AS total_pageviews,
    SUM(transaction_revenue) AS total_revenue,
    ROUND(
        SUM(transaction_revenue) / NULLIF(COUNT(*), 0),
        2
    ) AS revenue_per_session,
    ROUND(
        COUNT(*) FILTER (WHERE is_bounced = 1)::NUMERIC
        / NULLIF(COUNT(*), 0) * 100,
        2
    ) AS bounce_rate
FROM fact_sessions
GROUP BY "channelGrouping"
ORDER BY total_revenue DESC;

-- Traffic source and medium performance -> Identify which traffic sources generate the most sessions and revenue.
SELECT
    source,
    medium,
    COUNT(*) AS total_sessions,
    COUNT(DISTINCT "fullVisitorId") AS unique_visitors,
    SUM(transaction_revenue) AS total_revenue,
    ROUND(
        SUM(transaction_revenue) / NULLIF(COUNT(*), 0),
        2
    ) AS revenue_per_session
FROM fact_sessions
GROUP BY source, medium
ORDER BY total_revenue DESC;

-- Campaign performance
SELECT
    campaign,
    source,
    medium,
    COUNT(*) AS total_sessions,
    COUNT(DISTINCT "fullVisitorId") AS unique_visitors,
    SUM(transaction_revenue) AS total_revenue,
    ROUND(
        SUM(transaction_revenue) / NULLIF(COUNT(*), 0),
        2
    ) AS revenue_per_session,
    ROUND(
        COUNT(*) FILTER (WHERE is_bounced = 1)::NUMERIC
        / NULLIF(COUNT(*), 0) * 100,
        2
    ) AS bounce_rate
FROM fact_sessions
GROUP BY campaign, source, medium
ORDER BY total_revenue DESC;

-- Device Performance
SELECT
    device_category,
    is_mobile,
    COUNT(*) AS total_sessions,
    COUNT(DISTINCT "fullVisitorId") AS unique_visitors,
    SUM(pageviews) AS total_pageviews,
    SUM(transaction_revenue) AS total_revenue,
    ROUND(
        SUM(transaction_revenue) / NULLIF(COUNT(*), 0),
        2
    ) AS revenue_per_session
FROM fact_sessions
GROUP BY device_category, is_mobile
ORDER BY total_revenue DESC;

-- Geographic Performance
SELECT
    country,
    region,
    city,
    COUNT(*) AS total_sessions,
    COUNT(DISTINCT "fullVisitorId") AS unique_visitors,
    SUM(transaction_revenue) AS total_revenue,
    ROUND(
        SUM(transaction_revenue) / NULLIF(COUNT(*), 0),
        2
    ) AS revenue_per_session
FROM fact_sessions
GROUP BY country, region, city
ORDER BY total_revenue DESC
LIMIT 20;

-- Monthly revenue trends
SELECT
    session_year,
    session_month,
    COUNT(*) AS total_sessions,
    COUNT(DISTINCT "fullVisitorId") AS unique_visitors,
    SUM(transaction_revenue) AS total_revenue,
    ROUND(
        SUM(transaction_revenue) / NULLIF(COUNT(*), 0),
        2
    ) AS revenue_per_session
FROM fact_sessions
GROUP BY session_year, session_month
ORDER BY session_year, session_month;

-- New vs returning visitors
SELECT
    CASE
        WHEN is_new_visit = 1 THEN 'New Visitor'
        WHEN is_returning_visit = 1 THEN 'Returning Visitor'
        ELSE 'Unknown'
    END AS visitor_type,
    COUNT(*) AS total_sessions,
    COUNT(DISTINCT "fullVisitorId") AS unique_visitors,
    SUM(transaction_revenue) AS total_revenue,
    ROUND(
        SUM(transaction_revenue) / NULLIF(COUNT(*), 0),
        2
    ) AS revenue_per_session
FROM fact_sessions
GROUP BY visitor_type
ORDER BY total_revenue DESC;

-- Bounce rate by channe
SELECT
    "channelGrouping" AS channel,
    COUNT(*) AS total_sessions,
    COUNT(*) FILTER (WHERE is_bounced = 1) AS bounced_sessions,
    ROUND(
        COUNT(*) FILTER (WHERE is_bounced = 1)::NUMERIC
        / NULLIF(COUNT(*), 0) * 100,
        2
    ) AS bounce_rate
FROM fact_sessions
GROUP BY "channelGrouping"
ORDER BY bounce_rate DESC;

-- Monthly channel performance
SELECT
    session_year,
    session_month,
    "channelGrouping" AS channel,
    COUNT(*) AS total_sessions,
    SUM(transaction_revenue) AS total_revenue,
    ROUND(
        SUM(transaction_revenue) / NULLIF(COUNT(*), 0),
        2
    ) AS revenue_per_session
FROM fact_sessions
GROUP BY session_year, session_month, "channelGrouping"
ORDER BY session_year, session_month, total_revenue DESC;


-- Checking the records
SELECT
    COUNT(*) AS total_sessions,
    COUNT(transaction_revenue) AS sessions_with_revenue,
    SUM(transaction_revenue) AS total_revenue,
    COUNT(*) FILTER (WHERE transaction_revenue < 0) AS negative_revenue
FROM fact_sessions;

-- Checking the duplicates 
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT "sessionId") AS unique_sessions
FROM fact_sessions;
