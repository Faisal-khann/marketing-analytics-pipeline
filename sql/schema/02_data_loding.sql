SET datestyle TO 'ISO, DMY';

COPY public.fact_sessions (
    "fullVisitorId", "sessionId", "visitId", session_date, session_timestamp,
    visit_number, "channelGrouping", source, medium, campaign, keyword,
    ad_content, browser, operating_system, device_category, is_mobile,
    continent, sub_continent, country, region, city, pageviews, hits,
    transactions, transaction_revenue, bounces, new_visits, is_bounced,
    is_new_visit, has_transaction, is_returning_visit, session_year, session_month
)
FROM 'C:\Users\faisa\Desktop\marketing-analytics-pipeline\data\processed\silver\silver_sessions.csv'
WITH (FORMAT csv, HEADER true, DELIMITER ',', ENCODING 'UTF8');

UPDATE public.fact_sessions
SET "fullVisitorId" = SPLIT_PART(REPLACE("sessionId", ' ', '_'), '_', 1);