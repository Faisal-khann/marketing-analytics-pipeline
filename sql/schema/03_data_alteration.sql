ALTER TABLE fact_sessions ALTER COLUMN is_mobile TYPE BOOLEAN USING is_mobile::boolean;
ALTER DATABASE marketing_analytics SET datestyle TO 'ISO, DMY';


SELECT COUNT(*) AS total_rows, 
       MIN(session_date) AS start_date, 
       MAX(session_date) AS end_date
FROM fact_sessions;