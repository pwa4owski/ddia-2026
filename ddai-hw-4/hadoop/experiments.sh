#!/usr/bin/env bash
set -euo pipefail

data=/ddia/input/events.csv
reports=/tmp/ddia-mapreduce

run_job() {
    local mode=$1
    local label=$2
    local output="/ddia/output/${run_id}-$label"

    hadoop jar /opt/hw4/events.jar EventTotals "$data" "$output" "$mode" 2>&1 |
        tee "$run_dir/$label.log"
    hdfs dfs -cat "$output/part-r-00000" > "$run_dir/$label.tsv"
}

wait_for_replication() {
    local state=$1
    local deadline=$((SECONDS + 120))
    local report='' under_replicated

    while (( SECONDS < deadline )); do
        if report=$(timeout 10 hdfs fsck "$data"); then
            under_replicated=$(awk '$1 == "Under-replicated" && $2 == "blocks:" { print $3; exit }' <<< "$report")
            if [[ $state == healthy && $under_replicated == 0 ]] ||
               { [[ $state == degraded ]] && [ "$under_replicated" -gt 0 ] 2>/dev/null; }; then
                grep -F -e 'Status:' -e 'Under-replicated blocks:' -e 'Missing blocks:' <<< "$report"
                return
            fi
        fi
        sleep 4
    done
    printf 'Timed out waiting for HDFS state %s.\n%s\n' "$state" "$report" >&2
    return 1
}

case ${1:-} in
    compare|degraded-job)
        mkdir -p "$reports"
        run_dir=$(mktemp -d "$reports/run-XXXXXX")
        run_id=${run_dir##*/}
        printf 'Logs and aggregates: %s\n' "$run_dir"
        if [[ $1 == compare ]]; then
            run_job off off
            run_job on on
            diff -u "$run_dir/off.tsv" "$run_dir/on.tsv"
            for mode in off on; do
                printf '\nCombiner %s\n' "$mode"
                grep -E 'Map output records=|Reduce input records=|MALFORMED_ROWS=' "$run_dir/$mode.log"
            done
            printf '\nAggregates match\n'
        else
            run_job on degraded
            cat "$run_dir/degraded.tsv"
        fi
        ;;
    healthy|degraded)
        wait_for_replication "$1"
        ;;
    layout)
        hdfs dfs -stat 'bytes=%b block=%o replication=%r' "$data"
        printf 'hdfs fsck %s -files -blocks -locations\n' "$data"
        hdfs fsck "$data" -files -blocks -locations
        ;;
    hash)
        hdfs dfs -cat "$data" | sha256sum
        ;;
    *)
        echo 'Usage: experiments.sh {compare|healthy|layout|degraded|hash|degraded-job}' >&2
        exit 2
        ;;
esac
