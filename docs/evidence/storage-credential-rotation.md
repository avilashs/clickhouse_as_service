# Storage credential rotation: live test on the local kind cell (2026-12-15)

Cluster `cs6ygd7ouuo4` (obj2): object storage on the Garage fixture, shared tier (gVisor), 2 replicas, a
2,000,000-row ReplicatedMergeTree table. Both rotations were started through the API
(`POST /v1/projects/demo/clusters/cs6ygd7ouuo4/rotateStorageCredentials`). The old key was tested from a copy of
the secret store taken just before each rotation (deleted afterwards).

## Rotation 1 (generation 0 to 1)

```
operation oq772sqaad5j ROTATE_STORAGE_CREDENTIALS: SUCCEEDED after 166 s; cluster ACTIVE, storageCredentialsRotatedAt 16:41:20
replica 0 restarted 16:39:01, replica 1 at 16:40:05 (one at a time)
servers' credentials: BASALT_OBJECT_ACCESS_KEY / _SECRET_KEY from Secret basalt-object-store-g1
Garage keys of the cluster: GKbb279365b96ff389cf892001 (basalt-cs6ygd7ouuo4-r…) only
new key (generation 1): lists its bucket, both replica prefixes, 33 objects each
old key (generation 0, GKfafb3364d015f09bbeb3fbc6): "Forbidden: No such key"
availability probe (both replicas every ~10 s, 16:38:30-16:41:40): 21 probes, never both down
```

Then replica 0 started failing every query with "Too many open files", from 16:41:08 (before the old key was
revoked at 16:41:20). Cause: a merge of Wide `system.metric_log` parts (2,112 columns, ~4,200 files per part)
under the 20,000-descriptor limit of gVisor. Idle descriptor counts on the object replicas swung between ~60
and 8,880, against 49 to 66 on an SSD cluster whose metric_log parts were still Compact. The sandbox then hung
(`kubectl exec` and graceful delete timed out); after a forced delete, the server could not start
(`system.asynchronous_metric_log`: "Part 202612_709_715_1 intersects previous part 202612_1_713_332").
Replica 0 was rebuilt by replacing its volume: the agent copied the schema back and the replica fetched the
data from replica 1 (2,000,000 rows, parts on `object_cache`). Its old objects stayed in the bucket (prefix
`chi-…-0-0-0/`: 65 objects after the rebuild, 33 of them unreferenced).

Fix in this change: metric_log and query_metric_log keep Compact parts (`min_bytes_for_wide_part` 1 TiB).

## Rotation 2 (generation 1 to 2), with the fix deployed

```
operation ofobvhfoblne: SUCCEEDED after 272 s; cluster ACTIVE, storageCredentialsRotatedAt 17:18:44
replica 0 restarted 17:14:59, replica 1 at 17:17:03
credential Secrets: basalt-object-store-g1 (previous, kept), basalt-object-store-g2;
  the unlabelled generation-0 Secret of the original cluster was deleted by the agent
Garage keys of the cluster: GK9540c552deeb5d9f50b1ced2 only
generation-1 key: "Forbidden: No such key"
after: INSERT 100,000 rows on replica 0; replica 1 reads 2,100,000 rows with the file cache off (from the bucket)
system log parts: all new metric_log / query_metric_log parts Compact; the old tables were renamed *_0 by
  ClickHouse (they keep their Wide part until their 3-day TTL)
open descriptors afterwards, sampled every ~30 s for 4 minutes: 53 to 127 on both replicas (no bursts)
availability probe (each replica every ~15 s, a query counts as down after 10 s): 22 probes, 3 with neither
  replica answering (about 45 s): replica 0 was restarting and replica 1, still on the old config, answered
  too slowly. Queries through `kubectl exec` took 3 to 16 s on this loaded single-VM cell.
```

So on this cell the rotation itself behaved as designed both times; whether a 2-replica cluster stays
available through the rolling restart depends on the other replica answering promptly, which it did not
always do here. Zero-downtime is not shown by this test.
