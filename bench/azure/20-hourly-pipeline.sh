#!/bin/bash
# Hourly-partitioned events table with a 40-day TTL, fed by an hourly batch job: Premium SSD v2
# against Azure Blob, on the same nodes. Two identical tables (events_ssd on the default policy, the
# pod's Premium SSD v2 volume; events_blob on the `object` policy, Blob with a cache on that volume).
# Each phase runs on one table at a time. Phase times are logged in UTC to match Azure Monitor data;
# every query is tagged (log_comment) so its timing, rows, parts and store reads come from query_log.
# Usage (in a ClickHouse pod): bash 20-hourly-pipeline.sh [rows_per_hour]   Results: /root/hourly/
set -uo pipefail
R=${1:-200000}                       # rows per hourly batch
C="clickhouse-client"
OUT=/root/hourly; mkdir -p $OUT; cd $OUT
ph() { echo "PHASE $1 $(date -u +%Y-%m-%dT%H:%M:%SZ)"; }
q() { $C -q "$1"; }
BASE=$(( $(date -u +%s) / 3600 * 3600 ))   # the current hour: history is the 960 hours before it
echo "rows per hour $R, current hour $(date -u -d @$BASE +%FT%TZ)"

# ---------------------------------------------------------------- tables
q "CREATE DATABASE IF NOT EXISTS bench ON CLUSTER bench" >/dev/null
for t in ssd blob; do
  pol=default; [ $t = blob ] && pol=object
  q "CREATE TABLE IF NOT EXISTS bench.events_$t ON CLUSTER bench (
       ts DateTime, user_id UInt64, session_id UInt64, event_type LowCardinality(String), page_url String, referrer String,
       country LowCardinality(String), region LowCardinality(String), device LowCardinality(String), os LowCardinality(String),
       browser LowCardinality(String), app_version LowCardinality(String), duration_ms UInt32, bytes_sent UInt32, status_code UInt16,
       revenue Decimal(12, 2), items UInt16, campaign_id UInt32, ab_bucket UInt8, is_bot UInt8, latency_ms Float32,
       screen_w UInt16, screen_h UInt16, tags Array(LowCardinality(String)))
     ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/bench/events_$t', '{replica}')
     PARTITION BY toStartOfHour(ts) ORDER BY (event_type, user_id, ts)
     TTL ts + INTERVAL 40 DAY
     SETTINGS storage_policy = '$pol', ttl_only_drop_parts = 1, merge_with_ttl_timeout = 60" >/dev/null
done

# rows for hours [h_from .. h_to] back from BASE (h > 0: the past), n rows per hour
gen() { # table, first hour offset (largest), number of hours, rows per hour, extra settings
  local t=$1 h0=$2 nh=$3 n=$4
  q "INSERT INTO bench.events_$t
     SELECT toDateTime($BASE) - toIntervalHour($h0 - intDiv(number, $n)) + toIntervalSecond(number % 3600) AS ts,
            cityHash64(number, 1) % 5000000, cityHash64(number, 2),
            ['view', 'view', 'view', 'click', 'click', 'search', 'add_to_cart', 'purchase'][1 + cityHash64(number, 3) % 8],
            concat('https://shop.example/', ['p', 'c', 's'][1 + cityHash64(number, 4) % 3], '/', toString(cityHash64(number, 5) % 200000)),
            ['', '', 'https://www.google.com/', 'https://www.bing.com/', 'https://news.example/'][1 + cityHash64(number, 6) % 5],
            ['IN', 'US', 'GB', 'DE', 'FR', 'BR', 'JP', 'SG', 'AU', 'CA', 'ID', 'NL'][1 + cityHash64(number, 7) % 12],
            concat('r', toString(cityHash64(number, 8) % 40)), ['mobile', 'desktop', 'tablet'][1 + cityHash64(number, 9) % 3],
            ['android', 'ios', 'windows', 'macos', 'linux'][1 + cityHash64(number, 10) % 5],
            ['chrome', 'safari', 'edge', 'firefox'][1 + cityHash64(number, 11) % 4], concat('7.', toString(cityHash64(number, 12) % 20)),
            cityHash64(number, 13) % 60000, cityHash64(number, 14) % 2000000, [200, 200, 200, 200, 304, 404, 500][1 + cityHash64(number, 15) % 7],
            if(cityHash64(number, 3) % 8 = 7, (cityHash64(number, 16) % 50000) / 100, 0), cityHash64(number, 17) % 10,
            cityHash64(number, 18) % 5000, cityHash64(number, 19) % 100, cityHash64(number, 20) % 50 = 0,
            (cityHash64(number, 21) % 100000) / 100, [360, 390, 414, 1280, 1440, 1920][1 + cityHash64(number, 22) % 6],
            [640, 800, 844, 720, 900, 1080][1 + cityHash64(number, 23) % 6],
            arraySlice(['promo', 'returning', 'new', 'vip'], 1 + cityHash64(number, 24) % 4, cityHash64(number, 25) % 3)
     FROM numbers($((nh * n)))
     SETTINGS max_partitions_per_insert_block = 1000 ${5:-}"
}

stats() { # table, label
  q "SELECT '$2', '$1', count() AS active_parts, uniqExact(partition) AS partitions, sum(rows) AS rows,
            formatReadableSize(sum(bytes_on_disk)) AS size, any(disk_name) AS disk,
            countIf(max_time < toDateTime($BASE) - INTERVAL 40 DAY) AS expired_parts
     FROM system.parts WHERE database = 'bench' AND table = 'events_$1' AND active FORMAT TSV"
}

# ---------------------------------------------------------------- 1. history: 40 days + 2 expired days, one batch per day
for t in ssd blob; do
  ph backfill-$t-start; s=$(date +%s)
  for d in $(seq 41 -1 0); do gen $t $(( d * 24 + 24 )) 24 $R; done
  echo "backfill $t: $(( 42 * 24 * R )) rows in $(( $(date +%s) - s )) s"
  ph backfill-$t-end
done
for t in ssd blob; do stats $t after-backfill; done

# ---------------------------------------------------------------- 2. TTL: expired partitions dropped without rewriting
ph ttl-wait-start
for i in $(seq 1 30); do
  left=$(q "SELECT countIf(max_time < toDateTime($BASE) - INTERVAL 40 DAY) FROM system.parts WHERE database = 'bench' AND table LIKE 'events_%' AND active")
  [ "$left" = 0 ] && break; sleep 20
done
echo "ttl: expired parts left after $(( i * 20 )) s: $left"
q "SELECT 'ttl-part-log', table, event_type, merge_reason, count(), formatReadableSize(sum(size_in_bytes))
   FROM system.part_log WHERE database = 'bench' AND event_time > now() - INTERVAL 1 HOUR
     AND (merge_reason = 'TTLDropMerge' OR merge_reason = 'TTLDeleteMerge' OR event_type = 'RemovePart')
   GROUP BY ALL ORDER BY table, event_type FORMAT TSV"
ph ttl-wait-end

# let background merges settle (they compete with what follows)
for i in $(seq 1 30); do [ "$(q "SELECT count() FROM system.merges WHERE database = 'bench'")" = 0 ] && break; sleep 10; done
for t in ssd blob; do stats $t settled; done
q "SELECT 'objects', 'blob', count(), formatReadableSize(sum(size)) FROM system.remote_data_paths WHERE disk_name = 'object'
     AND local_path LIKE concat('%', (SELECT toString(uuid) FROM system.tables WHERE database = 'bench' AND name = 'events_blob'), '%') FORMAT TSV" 2>&1 | tail -1

# ---------------------------------------------------------------- 3. dashboard queries, cold then warm
H=3600
cat > queries.tsv <<SQL
Q1_last_hour	SELECT event_type, count(), uniq(user_id), sum(revenue) FROM bench.events_T WHERE ts >= toDateTime($((BASE - H))) AND ts < toDateTime($BASE) GROUP BY event_type
Q2_last_24h	SELECT country, count(), avg(duration_ms) FROM bench.events_T WHERE ts >= toDateTime($((BASE - 24 * H))) GROUP BY country ORDER BY 2 DESC LIMIT 10
Q3_last_7d	SELECT page_url, count() AS c FROM bench.events_T WHERE ts >= toDateTime($((BASE - 7 * 24 * H))) AND event_type = 'view' GROUP BY page_url ORDER BY c DESC LIMIT 10
Q4_all_40d	SELECT toStartOfDay(ts) AS d, sum(revenue), count() FROM bench.events_T GROUP BY d ORDER BY d
Q5_one_user_40d	SELECT count(), sum(revenue) FROM bench.events_T WHERE user_id = 1234567
SQL
for t in ssd blob; do
  ph queries-$t-start
  while IFS=$'\t' read -r name sql; do
    sql=${sql//events_T/events_$t}
    # cold: Blob cache dropped; SSD read with O_DIRECT so the page cache does not serve it
    if [ $t = blob ]; then q "SYSTEM DROP FILESYSTEM CACHE"; cold="enable_filesystem_cache = 1"; else cold="min_bytes_to_use_direct_io = 1"; fi
    q "SYSTEM DROP MARK CACHE"; q "SYSTEM DROP UNCOMPRESSED CACHE"
    $C --format Null -q "$sql SETTINGS $cold, log_comment = '$name|$t|cold|1'" 2>>errors.log
    for r in 1 2 3; do $C --format Null -q "$sql SETTINGS log_comment = '$name|$t|warm|$r'" 2>>errors.log; done
  done < queries.tsv
  ph queries-$t-end
done

# ---------------------------------------------------------------- 4. the hourly batch job: 6 new hours, each in 4 inserts
for t in ssd blob; do
  ph batches-$t-start
  for k in 1 2 3 4 5 6; do
    s=$(date +%s.%N)
    for part in 1 2 3 4; do gen $t $(( -k + 1 )) 1 $(( R / 4 )) ", log_comment = 'batch|$t|$k|$part'"; done
    e=$(date +%s.%N)
    sleep 20
    p=$(q "SELECT count() FROM system.parts WHERE database = 'bench' AND table = 'events_$t' AND active AND partition_id = '$(( BASE + (k - 1) * H ))'")
    awk -v t=$t -v k=$k -v s=$s -v e=$e -v p=$p 'BEGIN{printf "batch %s hour %d: 4 inserts in %.2f s, %s active parts in the hour 20 s later\n", t, k, e-s, p}'
  done
  ph batches-$t-end
done

# ---------------------------------------------------------------- 5. dashboards under load: 8 users, while two hourly batches land
head -3 queries.tsv | cut -f2 > dash.sql
for t in ssd blob; do
  sed "s/events_T/events_$t/" dash.sql > dash-$t.sql
  ph load-$t-start
  ( sleep 15; for k in 7 8; do for part in 1 2 3 4; do gen $t $(( -k + 1 )) 1 $(( R / 4 )) ", log_comment = 'loadbatch|$t|$k|$part'"; done; sleep 20; done ) &
  clickhouse-benchmark -c 8 -t 90 --continue_on_errors < dash-$t.sql > load-$t.txt 2>&1
  wait
  echo "load $t: $(grep -E 'QPS:' load-$t.txt | tail -1 | tr -s ' ') | $(grep -E '^(50|95|99)(\.0+)?%' load-$t.txt | tail -3 | tr -s '\t ' ' ' | tr '\n' ' ') | errors: $(grep -c '^Code:' load-$t.txt)"
  ph load-$t-end
done

# ---------------------------------------------------------------- results
q "SYSTEM FLUSH LOGS"
q "SELECT splitByChar('|', log_comment)[1] AS query, splitByChar('|', log_comment)[2] AS backend, splitByChar('|', log_comment)[3] AS run,
          round(avg(query_duration_ms)) AS ms, round(avg(read_rows)) AS read_rows, formatReadableSize(avg(read_bytes)) AS read_bytes,
          round(avg(ProfileEvents['SelectedParts'])) AS parts, round(avg(ProfileEvents['SelectedMarks'])) AS marks,
          round(avg(ProfileEvents['DiskAzureReadRequestsCount'])) AS blob_reads,
          formatReadableSize(avg(ProfileEvents['CachedReadBufferReadFromSourceBytes'])) AS from_blob,
          countIf(type != 'QueryFinish') AS failed
   FROM system.query_log
   WHERE type != 'QueryStart' AND log_comment LIKE 'Q%|%' AND event_time > now() - INTERVAL 3 HOUR
   GROUP BY query, backend, run ORDER BY query, run, backend FORMAT TSVWithNames" > query-results.tsv
q "SELECT splitByChar('|', log_comment)[2] AS backend, splitByChar('|', log_comment)[1] AS kind, count() AS inserts,
          round(avg(query_duration_ms)) AS avg_ms, max(query_duration_ms) AS max_ms,
          round(avg(ProfileEvents['DiskAzureWriteRequestsCount'])) AS blob_writes_per_insert
   FROM system.query_log WHERE type = 'QueryFinish' AND log_comment LIKE '%batch|%' AND event_time > now() - INTERVAL 3 HOUR
   GROUP BY backend, kind ORDER BY kind, backend FORMAT TSVWithNames" > insert-results.tsv
q "SELECT table, merge_reason, count() AS merges, formatReadableSize(sum(size_in_bytes)) AS written
   FROM system.part_log WHERE database = 'bench' AND event_type = 'MergeParts' AND event_time > now() - INTERVAL 3 HOUR
   GROUP BY table, merge_reason ORDER BY table FORMAT TSVWithNames" > merges.tsv
for t in ssd blob; do stats $t final; done
cat query-results.tsv insert-results.tsv merges.tsv
echo "errors logged: $(grep -c . errors.log 2>/dev/null || echo 0)"
echo HOURLY-DONE
