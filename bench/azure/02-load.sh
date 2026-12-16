#!/bin/bash
# Create the ClickBench `hits` table (replicated, on storage policy $POLICY, default jbod) on all replicas and load N partitions (about 1 M rows each) from the public dataset.
set -euo pipefail
N=${1:-100}
export POLICY=${POLICY:-jbod}
C="clickhouse-client"
mkdir -p /root/bench; cd /root/bench
$C -q "CREATE DATABASE IF NOT EXISTS bench ON CLUSTER bench"
curl -fsS https://raw.githubusercontent.com/ClickHouse/ClickBench/main/clickhouse/create.sql -o create.sql
python3 - <<'PY'
import os, re
s = open('create.sql').read()
s = s.replace('CREATE OR REPLACE TABLE hits', 'CREATE TABLE IF NOT EXISTS bench.hits ON CLUSTER bench')
s = re.sub(r"ENGINE = MergeTree\s*SETTINGS fsync_after_insert = 1;.*", "ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/bench/hits', '{replica}')\nSETTINGS storage_policy = '" + os.environ["POLICY"] + "', fsync_after_insert = 1", s, flags=re.S)
open('create_jbod.sql', 'w').write(s)
PY
$C --multiquery < create_jbod.sql
START=$(date +%s)
$C -q "INSERT INTO bench.hits SELECT * REPLACE (toDateTime(EventTime) AS EventTime, toDate(EventDate) AS EventDate, toDateTime(ClientEventTime) AS ClientEventTime, toDateTime(LocalEventTime) AS LocalEventTime) FROM url('https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{0..$((N-1))}.parquet', Parquet) SETTINGS max_insert_threads=4, max_threads=4, input_format_null_as_default=1"
echo "load seconds: $(( $(date +%s) - START ))"
$C -q "SYSTEM SYNC REPLICA bench.hits"
echo "rows: $($C -q 'SELECT count() FROM bench.hits')"
echo LOAD-DONE
