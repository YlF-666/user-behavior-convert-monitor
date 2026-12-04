WITH ordered AS (
    SELECT
        visitorid,
        event_time,
        event,
        lag(event_time) OVER (
            PARTITION BY visitorid
            ORDER BY event_time
        ) AS previous_event_time
    FROM dwd_events
),
marked AS (
    SELECT
        *,
        CASE
            WHEN previous_event_time IS NULL
              OR unix_timestamp(event_time) - unix_timestamp(previous_event_time) > 1800
            THEN 1
            ELSE 0
        END AS is_new_session
    FROM ordered
)
SELECT
    *,
    sum(is_new_session) OVER (
        PARTITION BY visitorid
        ORDER BY event_time
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS session_seq
FROM marked;
