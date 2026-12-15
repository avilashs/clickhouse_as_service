# Storage backends (ADR-0009): live test on the local kind cell

Date: 2026-12-14. Cell: kind, 10 nodes (3 control, 3 shared with gVisor, 3 free/dedicated), ClickHouse
26.8.34.13, Altinity operator, Garage v2.5.0 as the object store (`deploy/test/backup-store.yaml`, admin API on
3903). Control plane on the host (hack/dev-up.sh). The outputs below are copied from the run.

Object store settings used: `BASALT_OBJECT_ENDPOINT=http://backup-store.basalt-system.svc:3900`. This is
deliberately not the backup URL's spelling (`…svc.cluster.local`), so that the endpoint is absent from
`remote_url_allow_hosts`. `BASALT_NVME_STORAGE_CLASS=basalt-local-nvme` (`deploy/test/local-nvme-storageclass.yaml`).

## Summary

| Check | Result |
|---|---|
| API validation: nvme on shared tier, nvme with 1 replica, unknown backend | all three refused, with the field and reason |
| `object` cluster (t-2, 2 replicas) created, ACTIVE | pass |
| Disks `object` (S3) and `object_cache`; policy `object` is the default for new tables | pass |
| 2M-row ReplicatedMergeTree table: parts on `object_cache`, replica 1 has the same rows | pass |
| Each replica writes under its own prefix in `basalt-<id>` | pass |
| A cluster's key on another cluster's bucket and on the backup bucket: list and put | refused (AccessDenied), both directions |
| Tenant admin: `s3()` function, dynamic S3 disk with env credentials, `file()` on env or config | all refused |
| System logs in the bucket | **failed, fixed**: see below |
| Backup of an object cluster, restore verification into a new object cluster | PASSED, 3 of 3 tables exact |
| Delete: bucket, key and stored credentials removed; verification scratch clusters leave none | pass |
| `nvme` cluster (dt-1, 1×2) on node-bound volumes on two dedicated nodes, data replicated | pass |
| NVMe replica loses its volume | **failed, fixed**: see below. After the fix, the replica restores itself |
| `ssd` | unchanged code path (no StorageClass set on kind); covered by the M1–M5 suites, not rerun here |
| Attack suite regression (M3 suite; tenant A on the `object` cluster, tenant B on an `ssd` cluster in another project) | **pass**: 108 tests (99 subtests), 0 failed, the same set as the M5 run ([log](storage-backends-attack-regression.log)) |
| Data after a full restart of Docker and the cell | pass: obj2 2,000,000 rows on both replicas, also read with the file cache off (from the bucket); nvme1 2,000,000 on both |

## Object cluster

```
name         type          object_storage_type metadata_type path                              cache_path
default      Local         None                None          /var/lib/clickhouse/
object       ObjectStorage S3                  Local         /var/lib/clickhouse/disks/object/
object_cache ObjectStorage S3                  Local         /var/lib/clickhouse/disks/object/ /var/lib/clickhouse/disks/object_cache/

policy_name volume_name disks
default     default     ['default']
object      main        ['object_cache']

-- CREATE TABLE t ON CLUSTER default (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id
-- INSERT 2,000,000 rows on replica 0
replica 0: object_cache  2 parts  2000000 rows  15.58 MiB
replica 1: count() = 2000000, sum(id) = 1999999000000
```

### Finding: system logs went to the bucket (fixed)

`merge_tree/storage_policy` applies to every new MergeTree table, the system log tables included:

```
system  metric_log  object_cache  4 parts ... (15 system tables on object_cache)

test/lab/objstore-check, cluster created before the fix (obj1):
  chi-catsn532xe25-default-0-0-0/   17940 objects  158478620 bytes
  chi-catsn532xe25-default-0-1-0/   16650 objects  142301233 bytes
cluster created after the fix (obj2), same 2M-row table:
  chi-cs6ygd7ouuo4-default-0-0-0/      31 objects   16337267 bytes
  chi-cs6ygd7ouuo4-default-0-1-0/      31 objects   16337267 bytes
```

Fix: `systemLogsOnLocalDisk` pins every system log table to the `default` policy (a `<storage_policy>`
element, or `SETTINGS storage_policy = 'default'` inside the engine for tables configured by `<engine>`).
After it: `system  default  42 parts`, all 15 MergeTree system tables on `default`.

### Isolation

```
key of cs6ygd7ouuo4 on bucket basalt-backups:      list=refused (AccessDenied) put=refused (AccessDenied)
key of cs6ygd7ouuo4 on bucket basalt-catsn532xe25: list=refused (AccessDenied) put=refused (AccessDenied)
key of catsn532xe25 on bucket basalt-backups:      list=refused (AccessDenied) put=refused (AccessDenied)
key of catsn532xe25 on bucket basalt-cs6ygd7ouuo4: list=refused (AccessDenied) put=refused (AccessDenied)
```

Tenant admin (the customer's own top user):

```
s3('http://backup-store…/basalt-<own>/*')                       ACCESS_DENIED: needs READ ON S3
dynamic disk(type='s3', …, use_environment_credentials=1)        refused: a dynamic S3 disk from SQL must give explicit keys
dynamic disk(type='s3', explicit keys, the store's endpoint)     UNACCEPTABLE_URL (remote_url_allow_hosts)
dynamic disk(type='web', endpoint='http://example.com/')         UNACCEPTABLE_URL
dynamic disk(type='local', path='/etc/clickhouse-server/')       refused: no custom_local_disks_base_directory
dynamic disk(type='local', path=<object disk metadata path>)     refused: same path as disk object
file('/proc/self/environ'), file(<object storage config>)        DATABASE_ACCESS_DENIED: outside user_files
system.disks row for `object`                                    path and type only; no endpoint, key or SAS
allowed, and harmless: a table on disk 'object', or a dynamic cache disk over it under /var/lib/clickhouse/caches/
  (the tenant's own data on the tenant's own volume)
```

### Backup and restore

```
backup bsmqj4332eyv COMPLETED
verification v2llek45vecq PASSED {"exact":3,"tables":3,"bounded":0,"problems":[]}
```

(The backups taken at cluster creation contain no tables, so their verifications fail with "the backup recorded
no tables". That is the verifier working as designed.)

### Delete

```
before: buckets basalt-backups, basalt-catsn532xe25, basalt-cs6ygd7ouuo4; keys basalt-backup, basalt-catsn532xe25, basalt-cs6ygd7ouuo4
DELETE obj1 -> NOT_FOUND
after:  buckets basalt-backups, basalt-cs6ygd7ouuo4; keys basalt-backup, basalt-cs6ygd7ouuo4
/var/lib/basalt/secrets/clusters/catsn532xe25: No such file or directory
```

## NVMe cluster

```
pvc-278fe9b0… -> basalt-cell1-worker8   (basalt-local-nvme, node-bound)
pvc-b6c0c3f0… -> basalt-cell1-worker7
replica 0: default disk, 2 parts, 2000000 rows; replica 1: 2000000
```

### Finding: a replica that lost its volume stayed empty (fixed)

The test deleted replica 1's PVC and pod (a replaced node with an empty disk). The pod came back Ready, but:

```
SELECT count() FROM t   -> UNKNOWN_TABLE on replica 1
agent, every 30 s: schema sync … default.t: code: 253, Replica /clickhouse/tables/215b…/0/replicas/chi-c57cjvcczxfa-default-0-1 already exists
```

An operator reconcile (taskID bump) did not repair it either. The M5 schema copy handled a new replica but not
a replacement, whose old entry is still in Keeper. This applies to SSD clusters whose volume is lost too.
Fix (internal/agent/schemasync.go): on REPLICA_ALREADY_EXISTS for the host's own `{replica}` name, the agent
runs `SYSTEM DROP REPLICA '<own name>' FROM ZKPATH '<path from the error>'` on that host and creates the table
again. It never touches another replica's entry, and ClickHouse refuses the drop if the replica is active or the
table exists locally. After the fixed agent started:

```
06:31:04 schema copied to a new replica host=chi-c57cjvcczxfa-default-0-1 objects=1
replica 1: count() = 2000000, sum(id) = 1999999000000 (same as replica 0); is_readonly 0, active_replicas 2
```

## Setup problems found on the way (fixed in the scripts)

- hack/cell-up.sh applied the operator configuration before its CRD was registered. It now waits and retries.
- hack/cell-up.sh skipped building kube-router because `crictl images -q <name>` prints an image even when none
  matches. It now matches on the listing.
- Garage refuses an admin token file that is group-readable (a Secret mount is 0440 under fsGroup); the fixture
  passes the token as `GARAGE_ADMIN_TOKEN` from the Secret instead.
- The NVMe stand-in StorageClass is now applied by hack/cell-up.sh.

## Recovery after a Docker restart (for the record)

The attack run came after the host's Docker daemon restarted (the kind nodes and the cell survived). Recovery
with hack/vm-recover.sh needed three manual steps, none related to storage. The Temporal dev server timed out
starting while the nodes booted, and was started again. A kube-router pod failed its liveness probe until it
was recreated. The gateway and operator restarts failed on etcd timeouts and were retried. hack/dev-up.sh now
also creates the second tenant (`rival`) that test/attack/run.sh needs; run.sh now exits with the test
result, not with the exit code of its last `grep`.

## Garage regression after the AWS provisioner change (2026-12-15)

The AWS change touched code the Garage path shares (bucket naming, the credential steps of the create
workflow). Rerun on the local cell with the rebuilt control plane:

```
obj3 cuk25wfe5cuj: ACTIVE; 1,000,000 rows, replica 1 has them, parts on object_cache
  chi-cuk25wfe5cuj-default-0-0-0/   12 objects   4009391 bytes
  chi-cuk25wfe5cuj-default-0-1-0/   12 objects   4009391 bytes
  key of cuk25wfe5cuj on basalt-backups and on basalt-cs6ygd7ouuo4: list and put refused (AccessDenied), and the reverse
DELETE -> NOT_FOUND; bucket, key and stored credentials gone
```

hack/vm-recover.sh now retries the gateway and operator restarts, recreates kube-router pods stuck in
back-off, and starts Temporal last, checking it is still up 20 seconds later (twice now, Temporal passed its
health check during node boot and then exited). Checked on a half-recovered stack, not yet from a cold start.
