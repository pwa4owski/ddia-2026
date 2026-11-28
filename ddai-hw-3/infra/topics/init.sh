#!/usr/bin/env bash
set -euo pipefail

create_topic() {
    local topic="$1"
    shift
    for attempt in {1..8}; do
        if timeout 25 /opt/kafka/bin/kafka-topics.sh \
            --bootstrap-server "${KAFKA_BOOTSTRAP_SERVERS:?}" \
            --create --if-not-exists --topic "$topic" \
            --partitions 3 --replication-factor 3 "$@"; then
            printf 'Топик доступен: %s\n' "$topic"
            return 0
        fi
        printf 'Не удалось создать %s, попытка %s/8\n' "$topic" "$attempt" >&2
        if (( attempt < 8 )); then
            sleep 3
        fi
    done
    return 1
}

create_topic events --config min.insync.replicas=2
create_topic events.dlt
