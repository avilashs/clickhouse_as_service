# Hourly-partitioned table, 40-day TTL, hourly batch job: Premium SSD v2 against Azure Blob

Date: 2026-12-16, 13:07 to 14:01 UTC, Central India. One AKS cluster, deleted at 14:01 (the deletion was
accepted just before the access token expired; please confirm `rg-chhourly-aks` is gone). Cost of the run:
about **$1.55** (cluster $0.47, Blob write operations $1.04, reads $0.05).

## Setup

| | |
|---|---|
| Nodes | AKS, 2 x E4as_v5 (4 vCPU, 32 GiB), zones 1 and 2, + 1 x D2as_v5 system node |
| ClickHouse | 26.8.34.13, Altinity operator, 1 shard x 2 replicas, Keeper x 3, pods 24 GiB / 27 GiB, 2.5 CPU requested |
| Disk per replica | one Premium SSD v2, 256 GiB, 6,000 IOPS, 400 MB/s |
| `events_ssd` | on that Premium SSD v2 volume |
| `events_blob` | on Azure Blob (Hot LRS, private container), 64 GiB read cache on the same Premium SSD v2 volume |
| Table (both) | 24 columns (web events), `PARTITION BY toStartOfHour(ts)`, `ORDER BY (event_type, user_id, ts)`, `TTL ts + INTERVAL 40 DAY`, `ttl_only_drop_parts = 1`, ReplicatedMergeTree |
| Data | 200,000 rows per hour: 40 days kept = 960 hourly partitions, 192 M rows, **10.3 GiB per replica**, plus 2 days already past the TTL |
| Hourly job | each new hour arrives as 4 inserts of 50,000 rows |

Each phase ran on one table at a time. Cold queries: Blob cache dropped; the SSD read with O_DIRECT, so the
page cache did not serve it. Script: `bench/azure/20-hourly-pipeline.sh`; manifests `deploy/azure/aks-hourly/`;
raw output `docs/evidence/azure/aks-hourly-*`. One run of each test.

## Results

### Loading and the hourly job

| | Premium SSD v2 | Azure Blob |
|---|---|---|
| Backfill 40 + 2 days (201.6 M rows, one insert per day) | **146 s** (1.38 M rows/s) | **357 s** (0.56 M rows/s), 2.4x slower |
| One hourly batch (4 inserts of 50 k rows) | 0.55 to 0.74 s | 1.12 to 1.33 s, about 2x slower |
| Insert while 8 dashboard users query | 400 ms average | 589 ms average |
| Blob writes per insert | | 14 |

### TTL

Both tables dropped the 2 expired days (48 partitions) within 20 seconds of the backfill, as whole parts
(`TTLDropMerge`, 0.4 MB written in all: empty parts, no data rewritten). Hourly partitions with
`ttl_only_drop_parts` make expiry free on both backends; on Blob the deletes are free operations too.

### Dashboard queries (ms; parts read in brackets)

| Query | SSD cold | Blob cold | SSD warm | Blob warm |
|---|---|---|---|---|
| Last hour, by event type (1 part) | 32 | **5,512** | 23 | 293 |
| Last 24 h, by country (28 parts) | 181 | 285 | 40 | 37 |
| Last 7 days, top URLs (196 parts) | 1,440 | **11,303** | 633 | 884 |
| All 40 days, daily revenue (1,120 parts) | 2,855 | **11,418** | 835 | 1,045 |
| One user across 40 days (1,120 parts) | 1,942 | **11,460** | 35 | 25 |

Warm = average of 3 runs after the cold one. The warm single-user query reads nothing on either backend:
ClickHouse 26.8's query condition cache remembers which parts cannot match. The cold run is its real cost.

### Under load: 8 dashboard users (last hour, 24 h, 7 days) for 90 s while two hourly batches land

| | Premium SSD v2 | Azure Blob |
|---|---|---|
| Queries per second | 3.62 | 2.96 (-18%) |
| p50 / p95 / p99 | 0.98 / 5.6 / 6.0 s | 1.64 / 6.5 / 7.3 s |
| Errors | 0 | 0 |

### What hourly partitions do to Blob

- 960 partitions became **1,120 parts and 86,560 objects**: about 77 objects per part (two files per column
  and the part's own files), whatever the part's size. At 200,000 rows an hour a partition is only about
  11 MB.
- Cold queries pay per object: the 40-day query made 4,240 Blob reads; the 7-day one 2,912; even the
  one-hour query 1,130 (36 MB fetched for 4 MB of data). That is why Blob-cold is 4 to 170 times slower here,
  more than the 3.5x of the flat 100 M-row ClickBench table.
- Write operations followed the object count: 189,720 writes for 2 x 10.3 GiB, about $0.047 per stored GB.
  In steady state the hourly job is about 266 writes an hour (4 inserts on each replica plus the merge of the
  4 parts), about **$1.05 a month**.

## Cost at this volume (2 replicas, per month)

| | Premium SSD v2 | Azure Blob |
|---|---|---|
| As tested (256 GiB, 6,000 IOPS, 400 MB/s per replica) | about $107 | |
| Right-sized: 32 GiB, included 3,000 IOPS / 125 MB/s | about $6 | $0.44 data + $1.05 writes + 32 GiB cache disks $6 = **about $7.5** |

At 10 GB per replica the backend does not matter for cost: the two nodes cost about $250 a month. Blob only
pays at volume. The table's size scales with rows per hour; at 2 M rows an hour (10x) it would be about
100 GiB per replica, and Blob's storage saving (about $0.10 per GB-month against Premium SSD v2 with
headroom) starts to matter, while the hourly job's write operations stay about the same (they follow parts,
not bytes).

## Verdict for this table

- **Equal:** TTL expiry (free on both), dashboards over the last 24 hours once cached, and the hourly job
  itself (1.2 s against 0.6 s, for a job that runs once an hour).
- **Blob somewhat slower when cached:** 7 days 1.4x, 40 days 1.25x, the one-hour query 12x in relative
  terms but still under 0.3 s; 18% fewer queries per second under concurrency.
- **Blob much slower when cold:** 4 to 8x for 7 to 40 days, and 5.5 s for the first one-hour query. Cold
  happens after a restart without the cache volume, a new or rebuilt replica, or a cache too small for what
  is queried. Size the cache to the hours dashboards read and keep it on the persistent volume.
- **Backfills and reprocessing are 2.4x slower on Blob.**

Recommendation, not tested: if retention to the day is good enough, **daily partitions** (40 instead of 960)
would mean far fewer parts and objects: fewer Blob requests per cold query and per insert. `ttl_only_drop_parts`
still drops whole days. The cost is more merges inside each day as hourly batches land.

## Not done

- One run each; no variance.
- The data (10.3 GiB per replica) fits the 64 GiB cache, so the warm numbers assume the cache holds all of it.
- Daily partitions, a larger hourly volume, and Blob with prefetch settings were not tested.
