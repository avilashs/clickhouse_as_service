#!/bin/bash
# AKS: (a) check an optimizer recommendation, (b) concurrency stress with memory-limit errors counted, (c) sustained parallel ingest on the JBOD volume.
set -uo pipefail
C="clickhouse-client"; mkdir -p /root/bench/stress; cd /root/bench/stress
echo "== (a) optimizer rewrite of the REGEXP_REPLACE query: is it equivalent? (it was proposed after literals were redacted to '?')"
ORIG="SELECT count(), sum(c) FROM (SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\\\.)?([^/]+)/.*\$', '\\\\1') AS k, count() AS c FROM bench.hits WHERE Referer <> '' GROUP BY k)"
NEW="SELECT count(), sum(c) FROM (SELECT Referer AS k, count() AS c FROM bench.hits WHERE Referer <> '' GROUP BY k)"
echo "original groups, rows: $($C -q "$ORIG")"
echo "rewrite  groups, rows: $($C -q "$NEW")"
cat > mix.sql <<'SQL'
SELECT count() FROM bench.hits WHERE AdvEngineID != 0;
SELECT RegionID, count() c FROM bench.hits GROUP BY RegionID ORDER BY c DESC LIMIT 10;
SELECT SearchPhrase, count() c FROM bench.hits WHERE SearchPhrase != '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;
SELECT UserID, count() FROM bench.hits GROUP BY UserID ORDER BY count() DESC LIMIT 10;
SELECT URL, count() c FROM bench.hits GROUP BY URL ORDER BY c DESC LIMIT 10;
SELECT CounterID, avg(length(URL)) l, count() c FROM bench.hits WHERE URL != '' GROUP BY CounterID HAVING c > 100000 ORDER BY l DESC LIMIT 25;
SQL
echo "== (b) concurrency on one pod; pod memory limit $(( $(cat /sys/fs/cgroup/memory.max) / 1048576 )) MiB, server cap $($C -q "SELECT formatReadableSize(value) FROM system.asynchronous_metrics WHERE metric = 'jemalloc.resident'" 2>/dev/null) resident at start"
for c in 4 16 64; do
  clickhouse-benchmark -c $c -t 60 --continue_on_errors < mix.sql > c$c.txt 2>&1
  echo "c=$c: $(awk '/QPS:/{blk=""} {blk=blk $0 "\n"} END{printf "%s", blk}' c$c.txt | grep -E "QPS:|^(50|95|99)%" | tr -s '\t \n' ' ')"
  echo "   errors: $(grep -c '^Code:' c$c.txt), memory-limit: $(grep -c 'Code: 241' c$c.txt)"
  echo "   peak query memory in query_log during this level: $($C -q "SYSTEM FLUSH LOGS; SELECT formatReadableSize(max(memory_usage)) FROM system.query_log WHERE event_time > now() - 70 AND type != 'QueryStart'")"
done
echo "== (c) ingest: 4 writers x 12 inserts x 1M rows (200-byte payload) into a replicated table on the ${POLICY:-jbod} policy"
$C -q "DROP TABLE IF EXISTS bench.ingest ON CLUSTER bench SYNC"
$C -q "CREATE TABLE bench.ingest ON CLUSTER bench (ts DateTime, id UInt64, k String, v Float64, pad String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/bench/ingest','{replica}') PARTITION BY toYYYYMMDD(ts) ORDER BY (k, ts) SETTINGS storage_policy='${POLICY:-jbod}'" >/dev/null
S=$(date +%s)
for w in 1 2 3 4; do ( for i in $(seq 1 12); do $C -q "INSERT INTO bench.ingest SELECT now() - rand()%86400, rand64(), concat('k', toString(rand()%5000)), rand()/1e9, randomPrintableASCII(200) FROM numbers(1000000)" || true; done ) & done; wait
E=$(date +%s); R=$($C -q "SELECT count() FROM bench.ingest")
echo "ingest: $R rows in $((E-S)) s = $((R/(E-S))) rows/s"
$C -q "SYSTEM SYNC REPLICA bench.ingest"; echo "replicas synced after $(( $(date +%s)-S )) s"
$C -q "SELECT disk_name, count() parts, formatReadableSize(sum(bytes_on_disk)) size FROM system.parts WHERE active AND table='ingest' GROUP BY disk_name ORDER BY disk_name FORMAT TSV"
echo STRESS-DONE
