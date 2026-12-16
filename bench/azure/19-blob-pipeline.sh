#!/bin/bash
# The whole Azure Blob run in one detached job (it survives the loss of ARM access): tools, load of
# 100 M rows, ClickBench Blob-cold / cached / uncached, then the stress and ingest test. Phase start
# and end times are logged in UTC so that Blob transaction metrics can be matched to them.
set -uo pipefail
cd /tmp
ph() { echo "PHASE $1 $(date -u +%Y-%m-%dT%H:%M:%SZ)"; }
ph tools-start; bash /tmp/aks-bootstrap.sh >/tmp/bootstrap.log 2>&1; ph tools-end
mkdir -p /root/bench; cp /tmp/18-clickbench-blob.sh /tmp/15-aks-stress.sh /root/bench/ 2>/dev/null
ph load-start; POLICY=object bash /tmp/02-load.sh 100; ph load-end
clickhouse-client -q "SELECT 'stored', disk_name, count() parts, sum(rows) rows, formatReadableSize(sum(bytes_on_disk)) bytes FROM system.parts WHERE database='bench' AND table='hits' AND active GROUP BY disk_name FORMAT TSV"
ph clickbench-start; bash /tmp/18-clickbench-blob.sh; ph clickbench-end
ph stress-start; POLICY=object bash /tmp/15-aks-stress.sh; ph stress-end
clickhouse-client -q "SELECT 'cache', formatReadableSize(sum(size)) FROM system.filesystem_cache"
echo PIPELINE-DONE
