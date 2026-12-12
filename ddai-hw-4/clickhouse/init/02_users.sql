CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY 'a8d35c73c9672b045dcd3ecfb55bc82a9e1f583ef332854eed5f56938ede0f77';

GRANT SELECT ON default.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_limits
SETTINGS readonly = 1, max_memory_usage = 2000000000, max_execution_time = 30,
         output_format_pretty_max_rows CHANGEABLE_IN_READONLY
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly KEYED BY user_name
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;
