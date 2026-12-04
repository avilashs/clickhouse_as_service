# Azure ClickHouse benchmark: JBOD, stress tests and top-queries report

Date: 2026-12-04. Subscription: Visual Studio Enterprise, budget $30. Region: **Central India** (cheapest of the regions I priced for `Standard_D4as_v5` from the Azure retail price list: $0.111/h, against $0.172/h in the US regions; managed disks are about 10% more expensive there, which does not change the ranking). ClickHouse 26.8.34.13, Altinity operator 0.27.4, dataset ClickBench `hits` (100 M rows, about 15 GiB per replica).

Two clusters were built and deleted. **Everything is gone from Azure** (only the `AI_Agents` group with your Foundry resource remains).

| | Run 1: plain VMs | Run 2: AKS (what you asked for) |
|---|---|---|
| Shape | 3 x D4as_v5, one per zone, Keeper on the same VMs | AKS 1.36 (free tier), 3 x D4as_v5 pool across 3 zones + 1 x D2as_v5 system node; 3 ClickHouse pods + 3 Keeper pods, operator-managed |
| JBOD | 4 x 128 GiB Standard SSD per node, one XFS file system each, one `jbod` volume of 4 disks | The same, as **4 PersistentVolumeClaims per pod** (Azure Disk CSI, XFS, no host caching) listed as the 4 disks of one volume |
| Duration | 00:46 to 03:14 UTC (2.5 h) | 03:18 to 17:00 UTC (13.7 h, mostly idle: see "Cost") |
| Raw results | [vm-run-results.md](evidence/azure/vm-run-results.md) | `docs/evidence/azure/aks-*` |

**Important about the evidence.** Run 1's raw files were lost when this session moved to a new container before they were committed; [vm-run-results.md](evidence/azure/vm-run-results.md) is transcribed from the session and has no raw logs behind it. Run 2's results survived in the pods and are committed as files.

## JBOD behaviour

- **Disk speed.** One 128 GiB Standard SSD gave about 110 to 146 MiB/s sequential and about 600 IOPS (4 KiB random, p99 about 110 ms). Four disks together gave 410 to 460 MiB/s and about 2,400 IOPS: it scales with the number of disks. On AKS (PVCs) the numbers were the same within noise (fio, 20 s: 1 disk 113 MiB/s read / 126 write; 4 disks 440 / 440 MiB/s; 2,426 read IOPS). The 3-minute run on the VMs showed reads steady and writes bursty (97 to 317 MiB/s in 30 s samples).
- **Parts spread over all four disks** in both runs, but unevenly (VM: 0.5 to 2.0 GiB per disk after the load; AKS ingest: 1.0 to 3.5 GiB). JBOD places each new part on a disk in turn, so the spread follows part sizes, not bytes.
- **Sustained ingest** (4 writers, 48 M rows of 260 bytes, replicated to 3 nodes): **1.12 M rows/s on VMs, 0.96 M rows/s on AKS** (all three replicas synced 106 s after the writers finished).
- **A disk fault is not survived by the node** (VM run, XFS shutdown of one disk under load): inserts failed 7 of 15 and *every* full-table read failed with I/O errors, because ClickHouse keeps using the disk and reads that touch its parts fail. Nothing was lost (replicas agreed on 52.6 M rows) and after remounting and restarting (32 s) everything worked. JBOD gives capacity and throughput, not redundancy: the 3 replicas are the protection, and the failed node should be taken out of service until its disk is replaced. I did not run this fault on AKS (it needs a privileged pod); on AKS a failed Azure Disk would be replaced through its PVC, which I did not test.
- **Pod or node loss.** AKS: deleting the pod of one replica under a quorum-2 write load: **313 inserts, 0 failed**; the pod was Ready again after **75 s** (disks reattached on the same node) and the replica caught up after **123 s**; all three replicas hold 110.8 M rows. VMs: with one of three replicas stopped, `insert_quorum = 2` worked (10 of 10), `insert_quorum = 3` was refused at once (`TOO_FEW_LIVE_REPLICAS`), and the restarted node caught up in 12 s.

## Query benchmark (ClickBench, 43 queries x 3 runs)

| Rows | Where | Cold (first run) | Hot (2nd / 3rd run) |
|---|---|---|---|
| 40 M | VM | 57 s | 16.7 s / 16.4 s |
| 100 M | VM | 296 s | 44.0 s / 43.9 s |
| 100 M | AKS | 150 s* | 75.6 s / 86.9 s |

\* **Not comparable.** On the VMs I dropped the page cache before each query; inside a pod that is not allowed, so the AKS "cold" figure is not cold.

**AKS was slower on the hot runs (about 1.7x in total; the two `GROUP BY URL` queries Q34 and Q35 took 24 s and 14 s against 5.4 s and 5.2 s on the VMs, which is 86% of the gap, and their AKS runs varied between 12 and 42 s).** I did not find the cause. Differences I know of, none tested: the pod's memory limit is 10 GiB (server memory cap about 9 GiB) against about 13 GiB on a VM, page cache is charged to the pod's cgroup, and AKS system components share the nodes. Do not read this as "AKS costs 1.7x"; read it as "the pod sizing needs tuning before AKS numbers mean anything".

## Stress

| Test (one node, mixed 6-query workload, 60 s per level) | VM, 40 M rows, 13 GiB cap | AKS, 100 M rows, 9 GiB cap |
|---|---|---|
| 4 clients | 2.5 QPS, p99 5.7 s, 0 errors | 0.23 QPS, p50 2.7 s, p95 88 s, **1 memory-limit error** |
| 16 clients | 154 queries, 6 errors (`MEMORY_LIMIT_EXCEEDED`), p99 31 s | 70 queries, 5 errors, p95 166 s |
| 64 clients | 207 queries, 153 errors reported, p99 46 s | 137 queries, 202 errors reported, p99 131 s |

**The two columns use different table sizes, so they are not a like-for-like comparison.** What they do show, in both: with no limits, concurrency turns into memory errors, not into slowness, because every query wants hundreds of MB to GB of memory on 100 M rows.

**What fixed it on the VMs:** `max_concurrent_queries = 6` with queueing: 0 errors at 16 and 64 clients, at the cost of waiting (p50 4.8 s and 22.9 s) and the same total throughput (about 2.1 QPS). I did not repeat that on AKS.

## Top queries and recommendations (optimizer report)

The query optimizer (`avilashs/query_optimizer`, commit `8f5454d`, **report only, never applied**, literals redacted before text left for an LLM) ran with **two Azure AI Foundry deployments** (`gpt-5.3-chat`, `model-router`) recommending and `gpt-5.3-chat` as judge, over the 48 h `query_log` of the AKS cluster. Its full output: [qopt-foundry-run.txt](evidence/azure/qopt-foundry-run.txt). Before that, `qopt collect` without an LLM on the VM cluster gave the same top set (that output was lost with the container, so only the AKS run is in the repo).

| # | Query (ClickBench) | Cost on 100 M rows | Optimizer's recommendation | My check |
|---|---|---|---|---|
| 1 | `SELECT URL, COUNT(*) FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10` | 2.6 s mean, 2.2 GB peak | None: needs a full scan; already reads one column | Agree. A `GROUP BY URL` projection took the 12 M-row copy from 561 to 404 ms for +131 MiB of storage (about 28%); peak memory unchanged (832 to 897 MiB). **Not worth it on its own.** |
| 2 | `SELECT 1, URL, COUNT(*) ... GROUP BY 1, URL` | 2.5 s | None | Agree; same query as #1. |
| 3 | `REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') ... GROUP BY k` | 2.5 s, 1.1 GB | **Rewrite: drop the REGEXP_REPLACE, group by `Referer`** (score 6) | **Wrong, and dangerous.** The LLM saw the regex as `REGEXP_REPLACE(Referer,'?','?')` because literals were redacted, and called it a no-op. I ran both on 100 M rows: the original gives **3.0 M groups, the rewrite 19.7 M groups** (same 81 M rows). It was flagged `manual_action_required` and not applied. See finding below. |
| 4 | `SELECT UserID, extract(minute FROM EventTime), SearchPhrase, COUNT(*) ... GROUP BY ... LIMIT 10` | 1.7 s, 1.6 GB | None: full scan and aggregation needed | Agree. |
| 5 | `SELECT WatchID, ClientIP, COUNT(*), SUM(IsRefresh), AVG(ResolutionWidth) ... GROUP BY WatchID, ClientIP` | 2.0 s, 1.6 GB | None | Agree; `max_bytes_before_external_group_by = 300 MB` cut its memory only from 458 to 388 MiB and made it 6.4x slower (382 to 2460 ms on 12 M rows). **Do not spill to disk to save memory here.** |

What the numbers say: these top queries are full-scan aggregations (ClickBench is built that way), so there is little for an optimizer to change in the SQL or the schema. The levers that matter are **how many run at once** (`max_concurrent_queries` / queueing, per-query memory), **memory per pod** and **parallelism**. Tested on the VMs: an `ngrambf_v1` skip index for `LIKE '%google%'` made that query *slower* (87 to 284 ms), and `enable_parallel_replicas` made three of six slow queries slower (Q33 4.1 to 12.5 s) and helped Q29 (4.2 to 2.7 s): neither is a general improvement.

**Finding for the product (feeds ADR-0008).** `privacy.redact_literals` replaces every string literal with `?`, which changes the meaning of queries whose logic *is* a literal (regexes, `LIKE` patterns, format strings). Here it produced a confident, non-equivalent rewrite (judge score 6/10, so not auto-applied, but it reached the report). Before this goes live: either keep literals for non-sensitive text, redact only literals that look like user data, or run every proposed rewrite for equivalence (result hash on a sample) before it is shown. Also, the optimizer's `--file` notifier wrote a 98-byte error file for me (I did not investigate; the console output was complete).

The Foundry integration itself worked without changes: `provider: azure_foundry`, `mode: azure_openai`, `max_tokens_param: max_completion_tokens`, `omit_temperature: true` (the gpt-5 family rejects `max_tokens` and a temperature).

## Cost

Azure's cost API lags by hours; at the time of writing it shows **$0.62 for the VM group** (so far) and nothing yet for AKS. My estimate from list prices (3 x $0.111 + D2as_v5 $0.056 per hour, plus 12 x 128 GiB + smaller disks at $10.56 per month each, plus load balancer and public IPs): **about $0.5 per hour for AKS, so about $7 for the 13.7 h**, and about $1.2 for the VM run. **Total estimated $8 to $9 of the $30.** The AKS cluster ran 13 hours mostly idle because the session lost its tools at 04:00 and I could only reconnect at 16:30; I should have deleted it then, and asked you instead. Please check the real number in Cost Management tomorrow.

## What was not done

- The AKS disk-fault test (needs a privileged pod); the AKS `max_concurrent_queries` queueing test; the AKS ClickBench with a dropped page cache; the cause of AKS's slower hot runs.
- Parts of this report rest on run 1's numbers, which have no raw logs (see above).
- Not a Basalt cell: the AKS cluster ran the operator and ClickHouse directly, with no control plane, gateway, gVisor, NetworkPolicy or admission policies. It does show that the engine's StatefulSet/PVC pattern works on AKS with 4 PVCs per pod as a JBOD volume.
- Security: I retrieved the Foundry key through Azure's management API, passed it to one pod as a file for the optimizer run, and deleted the cluster afterwards. It is not in git. If you want the key rotated, regenerate it in the portal.


A detailed, chart-based version of the stress and optimizer sections: `docs/azure-stress-optimizer-report.html`.
