# Security guide: what tenants can and cannot do

Audience: tenants and operators of Basalt. Every "cannot" below is enforced by at least one control and is checked by the automated attack suite (`test/attack`, results in [m3-report.md](m3-report.md)). The design rationale is in [clickhouse-design.md §9](clickhouse-design.md).

> **Status (M3).** Every attack in the suite fails, the network layer included: local kind cells enforce NetworkPolicy with kube-router beside kindnet, and cloud cells with their CNI (tested in M6).

## Your account

Each cluster starts with one user, `admin`, holding the role `customer_admin`. Its password comes from `GET /v1/projects/{p}/clusters/{c}/initialCredentials`; rotate it after first use.

**You can:**
- Create and drop databases, tables, views, materialized views and dictionaries with local ClickHouse sources (no `host`; give the dictionary your own user and password), and SQL functions (`CREATE FUNCTION f AS x -> …`).
- Use the replicated MergeTree family, `Distributed`, `Memory`, `Set`, `Join`, `Buffer`, `Null`, `Merge` and `View` engines. `Memory`, `Set`, `Join` and `Buffer` do not survive a restart.
- Insert, select, alter, optimize and truncate your tables.
- Create users, roles and row policies, and grant them any privilege you hold yourself.
- See the platform quota (`SHOW CREATE QUOTA basalt_default`). It is shared by all your users, so creating more users does not raise it.
- Read the `system` tables, including your own `query_log`, `processes`, `parts` and `metrics`.
- Run `SYSTEM FLUSH LOGS`, `SYSTEM SYNC REPLICA`, `SYSTEM STOP/START MERGES|FETCHES|MOVES|TTL MERGES` and `SYSTEM RESTART REPLICA` on your tables.
- Kill your own queries. You cannot kill queries of other users, including users you created (see below).
- Query across replicas with `Distributed` tables: the other replicas run the query as you, with your grants and row policies.
- Connect with any standard client over TLS: native protocol on port 9440, HTTPS on 8443.

**You cannot:**

| Capability | Why | Enforced by |
|---|---|---|
| Reach the network from SQL: `url`, `s3`, `remote`/`remoteSecure`, `mysql`, `postgresql`, `mongodb`, `redis`, `azureBlobStorage`, `hdfs`, `Kafka`/`URL`/`S3`/`MySQL` engines, HTTP dictionaries | Prevents SSRF against cloud metadata, internal services and other tenants | No `READ`/`WRITE ON <source>` grants. `remote_url_allow_hosts` matches no host; for HTTP and other dictionary sources, which ClickHouse does not check against source grants, it is the only SQL-level control. Default-deny egress NetworkPolicy, so that even code running inside your server reaches only its own replicas, its Keeper and DNS. |
| Read or write server files: `file()`, `File` engine, file dictionaries | Protects configuration, certificates and keys | No `FILE` grant; `user_files_path` confinement |
| Run programs: `executable()`, `Executable`/`ExecutablePool` engines, executable dictionaries, executable UDFs | Code execution | No `TABLE ENGINE ON Executable*` grant; no user-scripts directory exists |
| Use introspection functions (`addressToSymbol`, …) | They leak memory layout | `allow_introspection_functions` pinned to 0 |
| Create plain (unreplicated) `MergeTree` tables | They silently lose high availability | `TABLE ENGINE` grants; `database_replicated_allow_only_replicated_engine` pinned to 1 |
| Raise limits: `max_memory_usage` (0 or above the size), `max_memory_usage_for_user`, `max_threads`, `max_concurrent_queries_for_user`, `wait_for_async_insert = 0`, `allow_introspection_functions`, `max_partitions_per_insert_block` above 500, spill-to-disk limits, the query profilers, `log_queries = 0` | Protects you and other tenants on shared nodes | Constraints in the server's default profile, which also cover users you create without any role |
| Change the platform's users (`provider_ops`, `default`, `clickhouse_operator`) or use them | Platform integrity | Read-only `users_xml` storage. `provider_ops` accepts only a client certificate signed by the cell CA, and `clickhouse_operator` only connections from the operator's pod IP. `default` accepts only connections from the server itself and holds no privilege beyond `SELECT ON system.one`, so a dictionary that logs in as it gains nothing. Its password exists only in the platform's secret store, never in the cell. |
| Create, alter or drop quotas | One quota is shared by all your users and cannot be scoped, so whoever may alter a quota may remove ours | `CREATE/ALTER/DROP QUOTA` are not granted (M4) |
| Kill other users' queries, including the platform's | Platform probes and backups must not be cancelled by tenants | `KILL QUERY` is not granted: in ClickHouse that privilege covers every user's queries. Each user can still kill its own. |
| See platform activity in `query_log`, `processes` and similar tables | Platform queries include the access bootstrap | Restrictive row policies for every user except the platform's |
| Truncate, drop or alter `system` tables, or drop the platform's row policies | They underpin monitoring and isolation | Partial revokes on `system.*` |
| `BACKUP`/`RESTORE`, named collections, `SYSTEM SHUTDOWN`/`RELOAD CONFIG`/`DROP REPLICA`, `EXECUTE AS` other users | Platform operations, or paths to secrets | Not granted. Backups are a platform operation (`/v1/…/backups`, M5). |
| Read Keeper contents (`system.zookeeper*`) | Coordination metadata | Partial revoke |
| Reach another tenant in any way | Tenant isolation | Separate processes, Keeper, credentials and certificates per cluster; per-project API tokens; NetworkPolicy |

## Data in transit and at rest

- **TLS everywhere.** Client connections, replication between replicas, ClickHouse to Keeper, Keeper to Keeper, and the operator to ClickHouse. Plaintext ports are removed from the server configuration. Each cluster has its own certificate, issued by the cell's CA; verify it against `endpoint.caCertificate`.
- **Shared tier.** Your TLS session ends inside your own server pod. The shared gateway routes by SNI and never sees plaintext.
- **At rest.** Encrypted volumes (EBS with KMS) in cloud cells. Local kind cells have no encryption at rest.

## Where your data lives (storage backends)

You pick one at creation (`storage`); it cannot change later ([ADR-0009](adr/0009-storage-backends.md)).

- **`ssd`** (default): one network volume per replica.
- **`nvme`**: the node's local NVMe, on the dedicated tier only, with at least 2 replicas. A lost node loses that replica's copy. The platform restores the replica from the others once it is running on a new volume (tested); deleting the lost volume so the pod can move is not yet automatic.
- **`object`**: your table data is in a bucket (S3) or container (Azure) that belongs to your cluster alone, under one prefix per replica; the local volume holds metadata, the read cache and the system logs. The credentials reach only that bucket (tested: they are refused on every other cluster's bucket and on the backup bucket). They are kept in the platform's secret store and handed to the servers as environment variables. You cannot read them: not through `system.disks`, `file()` or the configuration, and you hold no grant on `s3()`. A disk you create from SQL (`SETTINGS disk = disk(type='s3', …)`) cannot use the server's credentials and cannot point at the store, because the store's host is not in `remote_url_allow_hosts`. Deleting the cluster deletes the bucket, every object in it, and the credentials. The credentials are replaced every 30 days by default, and on request (`POST …/rotateStorageCredentials`, for example after a suspected leak): replicas restart one at a time onto new credentials, and the old ones are revoked only once every replica runs on the new ones. On Azure a replaced SAS cannot be revoked and stays valid until it expires (three rotation intervals).

## Backups, restores and upgrades

- **What is backed up.** Your databases (tables, views, functions), natively, to the cell's object store, on demand or on a schedule (`POST …/backups`). Users, roles and grants are not part of a backup; the platform owns them. A restored cluster has its own credentials.
- **Who can touch the store.** Only the platform. The credentials for one backup exist on the server only for the length of the job, in a named collection that `customer_admin` cannot see, create or use; you hold no grant on `BACKUP`, `RESTORE`, `s3()`, `url()` or named collections. Server pods can reach the object store and nothing else outside the cluster; Keeper pods cannot reach it. The bucket refuses unsigned requests.
- **Restore** is always into a new cluster. It never overwrites an existing one.
- **A backup is "verified" only when a test restore passed.** The platform restores it into a scratch cluster no tenant can see, checks every table and compares row counts and content hashes with what the source held; a backup that fails (for example because an object in the store was damaged) is not marked verified.
- **Upgrades and scaling are rolling** and keep the cluster serving. Writes you want to survive a rolling restart need `insert_quorum = 'auto'` (see the M5 report): with ClickHouse's default of 0, an insert acknowledged by one replica can be lost if that replica's disk is lost before the other fetches the part.

## Shared tier vs dedicated tier

- **Shared tier.** Your servers run on nodes shared with other tenants, inside a gVisor sandbox. A process escape from ClickHouse lands in the sandbox, not on the node.
- **Dedicated tier.** Your servers run on nodes reserved for your cluster, one server per node, and nothing else of any tenant is scheduled there. No sandbox is used.

## Reporting

Report a suspected vulnerability privately to the platform operators; do not test against clusters you don't own.
