#!/bin/bash
# Writer for the pod-kill test: 200k-row inserts with insert_quorum=2 until killed; the log line is rewritten after every insert.
echo $$ > /tmp/w.pid; ok=0; fail=0; first=""
while true; do
  if clickhouse-client --insert_quorum=2 --insert_quorum_timeout=60000 -q "INSERT INTO bench.ingest SELECT now() - rand()%86400, rand64(), concat('k', toString(rand()%5000)), rand()/1e9, randomPrintableASCII(200) FROM numbers(200000)" 2>/tmp/w.err; then ok=$((ok+1)); else fail=$((fail+1)); [ -z "$first" ] && first=$(head -c 200 /tmp/w.err | tr '\n' ' '); fi
  echo "$(date +%T) ok=$ok fail=$fail first_error=$first" > /tmp/w.log
done
