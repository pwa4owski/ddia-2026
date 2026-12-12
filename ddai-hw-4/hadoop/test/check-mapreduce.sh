#!/usr/bin/env bash
set -euo pipefail

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT

printf 'purchase\t2\t0.30\nrefund\t1\t-1.05\nview\t1\t0.00\n' > "$work/expected.tsv"
for mode in off on; do
    log="$work/$mode.log"
    if ! hadoop jar /opt/hw4/events.jar EventTotals \
            -Dmapreduce.framework.name=local -Dfs.defaultFS=file:/// \
            /opt/hw4/test/fixture.csv "$work/$mode" "$mode" > "$log" 2>&1; then
        cat "$log"
        exit 1
    fi
    diff -u "$work/expected.tsv" "$work/$mode/part-r-00000"
    grep -Eq '^[[:space:]]*MALFORMED_ROWS=2$' "$log"
done
echo 'MapReduce fixture passed in both modes'
