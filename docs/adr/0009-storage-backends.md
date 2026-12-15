# ADR-0009: Storage backends: network SSD, local NVMe, object storage

Status: Accepted. Implemented and tested on the local kind cell with Garage; Azure Blob not yet tested live
(docs/evidence/storage-backends-live.md). Date: 2026-12-14

## Context

Until now every cluster kept its data on one network block volume per replica (Azure Premium SSD v2 or
AWS EBS in the cloud, local-path on kind). The owner asked for three choices per cluster:

1. **SSD**: network block storage. What we have today.
2. **Local NVMe**: the instance's own NVMe drives.
3. **Object storage**: Azure Blob or any S3-compatible store, with the disks only as a cache.

What the Azure benchmark (docs/azure-benchmark-report.md) and Azure list prices (2026-12, Central India) say:
Premium SSD v2 capacity is $0.091 per GiB-month, provisioned; Blob Hot LRS is $0.020 per GB-month, used, plus
$0.055 per 10,000 writes. A JBOD of four disks spread data unevenly (5.4 GiB against 0.9 GiB), and one faulted
disk made every full-table read on its node fail.

## Decision

`spec.storage` takes one of three values, chosen at creation and **never changed in place** (moving a cluster
between backends is a restore into a new cluster). `storageGiB` keeps one meaning: the size of each replica's
volume. For `object` that volume holds metadata, temporary data and the read cache, not the table data.

| | `ssd` (default) | `nvme` | `object` |
|---|---|---|---|
| Table data lives on | one network volume per replica | the node's local NVMe, as a node-bound PersistentVolume | the object store; each replica has its own copy |
| Tiers | shared, dedicated | **dedicated only** | shared, dedicated |
| Survives node loss | yes, the volume reattaches | **no**: the replica re-fetches everything from the others | yes |
| Constraints | | size must have NVMe (`localNVMeGiB`); at least 2 replicas per shard | the cell must have an object store |
| Volume | `storageGiB`, cell's SSD StorageClass | `storageGiB` ≤ the node's NVMe, cell's NVMe StorageClass | `storageGiB` on the SSD class; half of it is the cache |

### Object storage: how it is wired

- **One bucket (S3) or container (Azure) per cluster**, named `basalt-<cluster id>`, with **credentials that
  reach that bucket only**. The control plane creates both when the cluster is created and deletes both, with
  every object, when the cluster is deleted. A sandbox escape on the shared tier exposes one tenant's own data,
  never another's.
- **Each replica writes under its own prefix** (`<bucket>/<pod name>/`). `ReplicatedMergeTree` replicates as
  usual: three replicas store three copies.
- **Zero-copy replication stays off** (`allow_remote_fs_zero_copy_replication = 0`, rendered explicitly). It is
  off by default in open-source ClickHouse and not recommended for production; the shared-storage engine that
  keeps one copy (SharedMergeTree) exists only in ClickHouse Cloud, and we use stock ClickHouse.
- ClickHouse sees two disks: `object` (type `s3` or `azure_blob_storage`) and `object_cache` (type `cache` over
  it, on the local volume). A storage policy `object` uses the cache disk, and it is the **default policy for new
  MergeTree tables** (`merge_tree/storage_policy`). A tenant can still name the policy `default` (the local
  volume) explicitly; that volume has the same free-space reserve as an SSD cluster, so it fails safe.
- **System log tables stay on the local volume.** Without this, `merge_tree/storage_policy` put `query_log`,
  `metric_log`, `part_log` and the rest in the bucket too; they flush every few seconds and merge constantly. On
  the live test a 2-replica cluster wrote about 17,500 objects per replica within an hour, almost all of them
  log parts, against 31 objects for a cluster with the fix and the same 2M-row table. Every one is a billed
  write on Azure and S3, and the logs are per-replica diagnostics that gain nothing from the bucket.
- The object store host is **not** added to `remote_url_allow_hosts`. ClickHouse does not check disks defined in
  the server configuration against it (the object disk works without it) but does check disks a tenant creates
  from SQL (`disk = disk(type='s3', …)` is refused with UNACCEPTABLE_URL), so leaving it out keeps tenants from
  pointing their own dynamic disks at the store.
- **Credentials never enter the stored desired state or the ClickHouse configuration in plain text.** The
  rendered Secret holds `{{secret:…}}` placeholders that are resolved only when the agent fetches the desired
  state; the server reads them from environment variables (`from_env`). Tenants cannot read either.
- The server NetworkPolicy gets one more egress rule, to the object store only.

### Providers

| Store | Bucket/container | Credentials | Status |
|---|---|---|---|
| Garage (local fixture) | admin API v2 `CreateBucket` | a Garage key allowed on that bucket only (read, write; not owner) | implemented, tested live on kind |
| Azure Blob | ARM: container in the cell's storage account | a service SAS for that container (read, add, create, write, delete, list), one year, rotation not built yet | implemented, not yet tested live |
| AWS S3 | a bucket `<prefix><cluster id>` per cluster: Block Public Access, ACLs disabled, SSE-S3, a TLS-only bucket policy, a lifecycle rule for abandoned uploads, cost tags; every call names the expected owner | an IAM user under `/basalt/` with an inline policy for that bucket only, in this account (`s3:ResourceAccount`), under a permissions boundary; one access key (ClickHouse's S3 disk cannot refresh session credentials), no rotation yet | implemented; unit tests with fakes, and the full create/use/retry/delete cycle against the moto emulator over HTTPS ([log](../evidence/aws-provisioner-moto.log)). Not yet run against real AWS, and moto ignores policy conditions and IAM resource scoping, so the IAM policies are checked by the unit tests only |

### What it does not do

- It does not remove shard rebalancing: data still belongs to a shard's tables.
- It does not reduce replica copies (see zero-copy above).
- A lost NVMe node needs its PersistentVolumeClaim deleted so the pod can start elsewhere. The cell agent does
  not delete it automatically yet. Once the replica starts on an empty volume, the agent **does** restore it:
  the replica's old entry in Keeper made `CREATE TABLE` fail with REPLICA_ALREADY_EXISTS (a bug in the M5 schema
  copy, found by this test, which also hit SSD clusters whose volume was lost), so the agent now drops the
  stale entry for that host's own replica name and creates the table again, and the replica clones from its
  peers. Tested: 2,000,000 rows back with the same checksum, about 6 seconds after the agent ran.
- Write operations on object storage are billed per request and scale with merges; the cost has to be measured
  per workload.

## Consequences

The size catalog gains `localNVMeGiB` for dedicated sizes; cells gain a storage section (SSD and NVMe
StorageClasses, object store target); the create workflow provisions and the delete workflow removes the
bucket and its credentials.

### AWS specifics (added 2026-12-15)

- **Bucket names are global** across AWS accounts, so a cell sets `BASALT_OBJECT_BUCKET_PREFIX` (validated:
  lowercase, single hyphens, at most 51 characters, none of S3's reserved prefixes). A name owned by another
  account fails cluster creation at once, without retries.
- **Addressing is virtual-hosted** (`https://<bucket>.s3.<region>.amazonaws.com/<pod>/`); the Garage fixture
  keeps path style. Server egress is by CIDR (`BASALT_OBJECT_EGRESS_CIDRS`, required): the region's S3 ranges
  or a gateway VPC endpoint's.
- **IAM shows a secret only when the key is created.** The workflow therefore provisions only when it holds
  no complete key pair for the cluster, clears a half-written pair first, and the provisioner replaces any
  earlier key. Ensure returns only once the new key can write and delete an object, because new IAM keys
  take seconds to work and ClickHouse checks disk access at startup.
- **Least privilege for the control plane** (`deploy/aws/`): bucket management only for the prefix, users only
  under `/basalt/` and only with the boundary, plus read-only `iam:GetUser`.
- Emptying a bucket re-lists from the start after each deletion pass instead of following a marker: the moto
  emulator returned nothing after a marker whose entry had been deleted, where S3 continues.

