CREATE TABLE IF NOT EXISTS processed_events (
    row_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id UUID NOT NULL,
    user_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq >= 1),
    consumer_id TEXT NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL CHECK (kafka_partition >= 0),
    kafka_offset BIGINT NOT NULL CHECK (kafka_offset >= 0)
);

CREATE UNIQUE INDEX IF NOT EXISTS processed_events_event_id_uidx
    ON processed_events (event_id);

CREATE TABLE IF NOT EXISTS sink_counters (
    name TEXT PRIMARY KEY,
    value BIGINT NOT NULL CHECK (value >= 0)
);

INSERT INTO sink_counters (name, value) VALUES ('duplicates', 0)
ON CONFLICT (name) DO NOTHING;
