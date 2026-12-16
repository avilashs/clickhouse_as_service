# ClickHouse on AKS with Azure Blob as the storage backend: stress test and cost

Date: 2026-12-16, 01:24 to 02:15 UTC. Region Central India, subscription "Visual Studio Enterprise". Everything
was created in one resource group (`rg-chblob-aks`) and **deleted at 02:15** (the deletion was accepted and
running when the access token expired; please confirm in the portal that `rg-chblob-aks` and
`MC_rg-chblob-aks_chblob-aks_centralindia` are gone). Cost of this run: about **$2.60** (below).

## Setup

Same shape as the SSD run 2 of [azure-benchmark-report.md](azure-benchmark-report.md), so the numbers compare:

| | SSD run 2 (2026-12-04) | This run: Azure Blob |
|---|---|---|
| Nodes | AKS free tier, 3 x E4as_v5 (4 vCPU, 32 GiB) + 1 x D2as_v5 system | the same |
| ClickHouse | 26.8.34.13, Altinity operator, 1 shard x 3 replicas, Keeper x 3, pods 24 GiB / 27 GiB | the same |
| Table data | 4 x 128 GiB Standard SSD per replica (JBOD) | **Blob, Hot LRS, one private container**; each replica keeps its own copy (zero-copy replication off) |
| Local disk | (the JBOD) | 1 x 128 GiB Standard SSD per replica: disk metadata, a **64 GiB read cache**, system logs |
| Data | ClickBench `hits`, 100 M rows, 14.2 GiB compressed per replica | the same (99,997,497 rows, 14.19 GiB in Blob per replica) |

Manifests: `deploy/azure/aks-blob/`; scripts: `bench/azure/19-blob-pipeline.sh` (runs everything);
raw results: `docs/evidence/azure/aks-blob-*`. Blob transaction counts are Azure Monitor's own (storage account,
per API, 5-minute grain).

## Numbers

| Test | SSD run 2 | Azure Blob |
|---|---|---|
| Load 100 M rows (Parquet over HTTP) | not recorded | 564 s, about 177,000 rows/s |
| ClickBench, 43 queries, total of one pass | run 1: 54.6 s (page cache partly warm), run 2: 47.4 s, run 3: 45.1 s; 4 failed runs | **Blob-cold** (cache dropped before each query): 172.0 s; **cached**: 46.7 s, 46.4 s; **cache disabled**: 155.9 s; 0 failed runs |
| Stress, 4 clients, mixed 6 queries, 60 s | 0.70 QPS, p50 3.1 s, p95 20.4 s, 0 errors | 0.61 QPS, p50 3.8 s, p95 24.0 s, 0 errors |
| Stress, 16 clients | 0.65 QPS, 13 memory-limit errors, p95 58.6 s | 0.43 QPS, 6 memory-limit errors, p95 94.4 s |
| Stress, 64 clients | 0.78 QPS, 34 memory-limit errors, p99 136 s | 0.77 QPS, **108** memory-limit errors, p99 123 s |
| Ingest, 4 writers x 12 x 1 M rows (5 columns) | 1,090,909 rows/s (44 s), replicas synced after 154 s | **527,472 rows/s** (91 s), replicas synced after 149 s |

What this says:

- **Served from the local cache, Blob is as fast as the SSDs** (46.5 s against 45-47 s for the hot ClickBench
  passes). Reading from Blob itself is about **3.5x slower** (156-172 s). Whether a Blob-backed cluster feels like
  SSD therefore depends on the cache holding the data that is queried; here 15 GiB of 64 GiB was used.
- **Ingest is about 2x slower** (527 k against 1.09 M rows/s): every part is uploaded to Blob before the insert
  returns. Replication took the same time.
- **Concurrency fails the same way on both: memory, not storage.** At 16 and 64 clients queries hit the memory
  limit; on Blob more of them did at 64 clients (108 against 34). Remote reads keep more buffers per query; I did
  not measure how much. The cure found in the first report applies to both: cap concurrent queries with queueing.

## Cost

Central India list prices (Azure retail price API, 2026-12-16): Blob Hot LRS **$0.020 per GB-month**, **$0.055
per 10,000 write operations**, $0.0044 per 10,000 read operations, deletes free, transfer inside the region free;
Standard SSD E10 (128 GiB) $10.56 per month; E4as_v5 $0.143 per hour, D2as_v5 $0.056.

### What Blob operations cost here (measured)

| Phase | Write operations | Read operations | Cost |
|---|---|---|---|
| Load 100 M rows, 105-column table, including the merges that followed | 341,034 | 204,361 | $1.88 + $0.09 |
| ClickBench, 86 query runs read straight from Blob (89 GB transferred) | 3,725 | 33,324 | $0.02 + $0.01 |
| Stress + ingest of 48 M rows into a 5-column table | 12,829 | 14,397 | $0.07 + $0.01 |

**Write operations, not storage, are the cost that can surprise.** ClickHouse stores every column of a part as
its own files, and merges rewrite parts, so the count follows *columns x parts written*, not bytes: the
105-column `hits` load cost about **7,500 write operations per stored GB ($0.041/GB)**; the 5-column ingest
about **400 per GB ($0.002/GB)**, 18 times less. Reads are cheap: about 2.7 MB per read operation, so scanning
1 TB from Blob costs about $0.16 in operations.

### Monthly storage, 3 replicas

| | SSD as in run 2 | SSD right-sized | Azure Blob |
|---|---|---|---|
| This table (15 GB per replica) | 12 x E10 = **$126.72** (512 GiB per replica for 15 GiB of data: 3% used) | 3 x E10 = $31.68 | $0.91 data + 3 x E10 cache disks $31.68 = **$32.59** |
| 1 TB per replica | Premium SSD v2 $331, Standard SSD E30 $507 | | **$123** (with 256 GiB cache disks) |
| 5 TB per replica | Premium SSD v2 $1,657, Standard SSD $1,521 | | **$363** |
| 20 TB per replica | Premium SSD v2 $6,629, Standard SSD $6,083 | | **$1,263** |

SSD capacities assume 30% headroom; Blob is billed for what is stored. Not included: Blob write operations of
ongoing ingest (see above: $0.002 to $0.041 per GB written, depending on the table's width) and the nodes, which
are the same in both columns: **3 x E4as_v5 + system node = about $354 per month**, ten times this table's
storage bill.

## Cost optimisation, in order of effect

1. **Compute is the bill** ($354 of about $390 a month here). A 1- or 3-year reservation or savings plan on the
   node pool is the largest saving available; then the replica count: with Blob each replica still keeps its own
   copy, so 2 replicas instead of 3 cuts compute and Blob storage by a third, if the availability target allows.
   For non-production, the ClickHouse pool can scale to zero (this run's pool had min 0; the teardown timer that
   would have used it was not needed and did not fire).
2. **Right-size before switching backends.** At this data size the SSD run's waste (512 GiB per replica for
   15 GiB) cost more than any backend difference: right-sized SSD and Blob cost the same ($32 a month). Blob's
   advantage grows with data: **2.7x (against Premium SSD v2) to 4.1x (Standard SSD) cheaper at 1 TB per replica, 4-5x at 5-20 TB**, and it removes disk
   resizing.
3. **Size the cache to the hot data, not to the table.** Cached queries matched SSD; Blob-cold ones were 3.5x
   slower. A cache disk that holds the recent partitions gives SSD speed where it matters at a fraction of the
   capacity.
4. **Keep Blob write operations down** (the measured surprise): insert in large batches (fewer parts), keep
   partitions coarse (fewer, larger parts and fewer merges), avoid frequent `OPTIMIZE ... FINAL` and mutations on
   wide tables, and keep small parts in the Compact format (`min_bytes_for_wide_part` raised on Blob tables: a
   Compact part is a few files instead of two per column). The last one should cut the load's 341,000 writes
   substantially; **I did not measure it**, and it is the first thing to test.
5. **Ingest-heavy tables: tier, do not choose.** Ingest on Blob ran at half the SSD rate. A policy with a small SSD
   volume for new parts and Blob for the rest (moved by TTL or `move_factor`) keeps SSD ingest speed and Blob
   capacity.
6. **Cap concurrency** (`max_concurrent_queries` with queueing, per-query memory limits): it removed all errors
   on the VMs in the first report, and buying memory instead is the expensive way to the same result.
7. **Cool tier only for data that is rarely read**: storage $0.011 instead of $0.020 per GB-month, but writes cost
   $0.10 and reads $0.01 per 10,000 plus $0.01 per GB retrieved. A TTL move of old partitions to a second Blob disk
   on Cool saves about 45% of their storage; not tested.

## Found on the way

- **The Azure configuration broke every server** at the first start: ClickHouse pastes `from_env` values into its
  XML configuration without escaping them, and a SAS connection string contains `&`. Fixed here by escaping, and
  in the platform's Azure render (secret placeholders gained an `|xml` form; commit f4646df).
- With metadata on the local disk, **a replica that loses its volume cannot recover its data from Blob**; it
  re-fetches from the other replicas and leaves its old objects behind (seen on the local cell, ADR-0009).
  Durability still comes from replicas, not from Blob.

## Not done

- No load time was recorded for the SSD run, so the load is not compared.
- One run of each test; no repetitions, no variance.
- The Compact-part and tiering recommendations (4, 5) are not measured.
- The actual cost in Cost Management: it lags by hours; my estimate from list prices and the measured operation
  counts is about **$2.60** for this run (cluster 51 min at about $0.57/h = $0.48, Blob writes $1.97, reads
  $0.11, storage negligible), on top of $12.67 spent this month before it.
