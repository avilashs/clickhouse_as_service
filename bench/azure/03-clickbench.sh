#!/bin/bash
# The 43 ClickBench queries against bench.hits, 3 runs each, with --max_threads 4. Pods cannot drop the page cache, so the first run is only partly cold.
# Output: /root/bench/clickbench-<host>.tsv (query, run, seconds, exit code) and a summary line.
set -uo pipefail
C="clickhouse-client --database bench"
cd /root/bench
[ -s queries.sql ] || curl -fsS https://raw.githubusercontent.com/ClickHouse/ClickBench/main/clickhouse/queries.sql -o queries.sql
OUT=clickbench-$(hostname).tsv; : > $OUT
n=0
while read -r q; do
  n=$((n+1))
  for r in 1 2 3; do
    s=$(date +%s.%N)
    $C --format Null --max_threads 4 -q "$q" 2>/root/bench/cb.err; rc=$?
    e=$(date +%s.%N)
    awk -v n=$n -v r=$r -v s=$s -v e=$e -v rc=$rc 'BEGIN{printf "%d\t%d\t%.3f\t%d\n", n, r, e-s, rc}' >> $OUT
  done
done < queries.sql
awk -F'\t' '$2==1{c+=$3} $2==2{h+=$3} $2==3{h3+=$3} $4!=0{f++} END{printf "queries=%d cold_total=%.1fs hot2_total=%.1fs hot3_total=%.1fs failed_runs=%d\n", NR/3, c, h, h3, f}' $OUT
echo CB-DONE
