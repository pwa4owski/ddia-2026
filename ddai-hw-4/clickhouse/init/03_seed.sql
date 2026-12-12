INSERT INTO default.events (event_time, event_type, user_id, country, amount)
WITH
    rand() % 100 AS event_roll,
    multiIf(
        event_roll < 50, 'view',
        event_roll < 75, 'click',
        event_roll < 88, 'add_to_cart',
        event_roll < 98, 'purchase',
        'refund'
    ) AS generated_type,
    rand(1) % 100 AS amount_roll,
    multiIf(
        amount_roll < 80, 100 + rand(2) % 4901,
        amount_roll < 97, 5001 + rand(3) % 20000,
        25001 + rand(4) % 75000
    ) AS cents,
    multiIf(
        generated_type IN ('view', 'click'), toInt64(0),
        generated_type = 'refund', -toInt64(cents),
        toInt64(cents)
    ) AS signed_cents
SELECT
    toDateTime('2026-09-01 00:00:00', 'UTC') + toIntervalSecond(intDiv(number * 7862400, 10000000)),
    generated_type,
    number % 100000 + 1,
    ['RU', 'US', 'DE', 'FR', 'GB', 'JP'][rand(5) % 6 + 1],
    CAST(signed_cents, 'Decimal(12,2)') / 100
FROM numbers(10000000)
WHERE (SELECT count() FROM default.events) = 0;
