#!/bin/bash
# Same mixed workload as 15-aks-stress.sh (b), after max_concurrent_queries = 6 was applied to the installation (deploy/azure/aks/chi-queue.patch.yaml).
C="clickhouse-client"; cd /root/bench/stress
echo "max_concurrent_queries now: $($C -q "SELECT value FROM system.server_settings WHERE name='max_concurrent_queries'")"
for c in 16 64; do
  echo "== concurrency $c with queueing"
  clickhouse-benchmark -c $c -t 60 --continue_on_errors --queue_max_wait_ms=120000 < mix.sql > q$c.txt 2>&1
  awk '/QPS:/{blk=""} {blk=blk $0 "\n"} END{printf "%s", blk}' q$c.txt | grep -E "QPS:|^(50|95|99)%" | tr -s '\t \n' ' '; echo
  echo "errors: $(grep -c '^Code:' q$c.txt), memory-limit: $(grep -c 'Code: 241' q$c.txt), too-many-queries: $(grep -c 'Code: 202' q$c.txt)"
done
echo QUEUE-DONE
