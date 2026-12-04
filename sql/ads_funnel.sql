SELECT
    event_date AS date,
    COUNT(DISTINCT CASE WHEN event = 'view' THEN session_id END) AS view_sessions,
    COUNT(DISTINCT CASE WHEN event = 'addtocart' THEN session_id END) AS addtocart_sessions,
    COUNT(DISTINCT CASE WHEN event = 'transaction' THEN session_id END) AS transaction_sessions,
    ROUND(
        COUNT(DISTINCT CASE WHEN event = 'addtocart' THEN session_id END)
        / NULLIF(COUNT(DISTINCT CASE WHEN event = 'view' THEN session_id END), 0),
        6
    ) AS view_to_add_rate,
    ROUND(
        COUNT(DISTINCT CASE WHEN event = 'transaction' THEN session_id END)
        / NULLIF(COUNT(DISTINCT CASE WHEN event = 'addtocart' THEN session_id END), 0),
        6
    ) AS add_to_transaction_rate
FROM dws_sessions
GROUP BY event_date
ORDER BY event_date;
