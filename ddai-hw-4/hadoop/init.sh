#!/usr/bin/env bash
set -euo pipefail

data=/ddia/input/events.csv
min_bytes=209715200

deadline=$((SECONDS + 180))
while :; do
    report=$(timeout 10 hdfs dfsadmin -report -live 2>&1 || true)
    safe_mode=$(timeout 10 hdfs dfsadmin -safemode get 2>&1 || true)
    if grep -Fq 'Live datanodes (3):' <<< "$report" && grep -Fq 'Safe mode is OFF' <<< "$safe_mode"; then
        break
    fi
    if (( SECONDS >= deadline )); then
        printf 'HDFS did not become ready.\n%s\n%s\n' "$report" "$safe_mode" >&2
        exit 1
    fi
    sleep 3
done

hdfs dfs -mkdir -p /ddia/input /ddia/output
if hdfs dfs -test -e "$data"; then
    read -r bytes block replicas < <(hdfs dfs -stat '%b %o %r' "$data")
    if [[ $block != "$HDFS_BLOCK_BYTES" || $replicas != 3 ]] || (( bytes < min_bytes )); then
        echo "Existing $data has unexpected metadata (bytes=$bytes block=$block replication=$replicas)." >&2
        exit 1
    fi
    printf 'Using existing %s (bytes=%s block=%s replication=%s)\n' "$data" "$bytes" "$block" "$replicas"
    exit
fi

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
java -Xmx128m -cp /opt/hw4/events.jar GenerateEvents "$work/events.csv" "$min_bytes" 20261212 100000
hdfs dfs -put "$work/events.csv" "$data"
hdfs dfs -stat 'bytes=%b block=%o replication=%r' "$data"
