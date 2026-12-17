-- print the columns with data-type
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_name = 'fact_sessions'
AND table_schema = 'public'
ORDER BY ordinal_position;

-- Test cases and index

-- Session_date index
-- Before creating index
EXPLAIN ANALYZE
SELECT *
FROM fact_sessions
WHERE session_date BETWEEN '2017-01-01' AND '2017-04-30';

-- create index on session_date
CREATE INDEX idx_sessions_date
ON fact_sessions(session_date);

ANALYZE fact_sessions;

-- after index
EXPLAIN ANALYZE
SELECT *
FROM fact_sessions
WHERE session_date BETWEEN '2017-01-01' AND '2017-04-30';

-- Channel grouping index
-- Before creating index
EXPLAIN ANALYZE
SELECT COUNT(*)
FROM fact_sessions
WHERE "channelGrouping" = 'Social';

-- Create index
CREATE INDEX idx_sessions_channel
ON fact_sessions("channelGrouping");

ANALYZE fact_sessions;

-- After index
EXPLAIN ANALYZE
SELECT COUNT(*)
FROM fact_sessions
WHERE "channelGrouping" = 'Social';

-- Create index on visitor_id
CREATE INDEX idx_sessions_visitor
ON fact_sessions("fullVisitorId");

-- Create index on source and medium
CREATE INDEX idx_sessions_source_medium
ON fact_sessions(source, medium);

