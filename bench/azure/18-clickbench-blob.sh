#!/bin/bash
# ClickBench on an object-storage table: for each of the 43 queries, run 1 starts with the filesystem
# cache dropped (every byte comes from Azure Blob), runs 2-3 are served from the local cache, and run 4
# has the cache disabled (Blob every time, no page cache for remote reads). --max_threads 4, as before.
# Output: /root/bench/clickbench-blob-<host>.tsv (query, run, seconds, exit code) and a summary line.
set -uo pipefail
C="clickhouse-client --database bench"
cd /root/bench
[ -s queries.sql ] || curl -fsS https://raw.githubusercontent.com/ClickHouse/ClickBench/main/clickhouse/queries.sql -o queries.sql
OUT=clickbench-blob-$(hostname).tsv; : > $OUT
n=0
while read -r q; do
  n=$((n+1))
  clickhouse-client -q "SYSTEM DROP FILESYSTEM CACHE" 2>/dev/null
  for r in 1 2 3 4; do
    extra=""; [ $r = 4 ] && extra="--enable_filesystem_cache 0"
    s=$(date +%s.%N)
    $C --format Null --max_threads 4 $extra -q "$q" 2>/root/bench/cb.err; rc=$?
    e=$(date +%s.%N)
    awk -v n=$n -v r=$r -v s=$s -v e=$e -v rc=$rc 'BEGIN{printf "%d\t%d\t%.3f\t%d\n", n, r, e-s, rc}' >> $OUT
  done
done < queries.sql
awk -F'\t' '{t[$2]+=$3} $4!=0{f++} END{printf "queries=%d blob_cold_total=%.1fs cached2_total=%.1fs cached3_total=%.1fs no_cache_total=%.1fs failed_runs=%d\n", NR/4, t[1], t[2], t[3], t[4], f}' $OUT
echo CBB-DONE
