SHOW CREATE TABLE default.events;

SELECT
    count() AS rows,
    min(event_time) AS first_event,
    max(event_time) AS last_event,
    min(user_id) AS min_user_id,
    max(user_id) AS max_user_id,
    uniqExact(user_id) AS distinct_users,
    countIf(event_type IN ('view', 'click') AND amount != 0) AS unexpected_amounts
FROM default.events;

SELECT toYYYYMM(event_time) AS month, count() AS rows
FROM default.events
GROUP BY month
ORDER BY month;

SELECT
    event_type,
    count() AS rows,
    countIf(amount = 0) AS zero_amount,
    countIf(abs(amount) BETWEEN 1 AND 50) AS small_amount,
    countIf(abs(amount) > 50 AND abs(amount) <= 250) AS medium_amount,
    countIf(abs(amount) > 250) AS large_amount
FROM default.events
GROUP BY event_type
ORDER BY event_type;

SELECT name, auth_type FROM system.users WHERE name IN ('default', 'analyst_ro') ORDER BY name;
SHOW GRANTS FOR analyst_ro;
SHOW CREATE SETTINGS PROFILE analyst_limits;
SHOW CREATE QUOTA analyst_hourly;
