-- Snowflake SQL examples: proposed curated table contracts, not deployed.
-- social_events: product, event_id, user_id, event_type, event_ts (TIMESTAMP_NTZ UTC)
-- session_summary: product, user_id, session_id, start_ts, last_ts, event_count
-- Use deduplicated current-generation data; do not sum sessions across replay generations.
SELECT product, DATE_TRUNC('minute', event_ts) AS minute_utc, COUNT(*) AS events
FROM social_events GROUP BY 1,2 ORDER BY 2,1;

SELECT product, TO_DATE(event_ts) AS day_utc, COUNT(DISTINCT user_id) AS active_users
FROM social_events GROUP BY 1,2 ORDER BY 2,1;

SELECT product, TO_DATE(start_ts) AS day_utc, COUNT(*) AS sessions,
       AVG(DATEDIFF('second', start_ts, last_ts)) AS avg_observed_duration_seconds
FROM session_summary GROUP BY 1,2 ORDER BY 2,1;
