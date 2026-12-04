# First run: plain Azure VMs (not AKS), results recovered from the session

Environment: 3 x Standard_D4as_v5 (4 vCPU, 16 GiB) in Central India (cheapest region found in the Azure retail price list: $0.111/h against $0.172/h in the US regions I priced), one zone each, 4 x 128 GiB Standard SSD (E10) data disks per node, each its own XFS file system, ClickHouse 26.8.34.13 with a `jbod` storage policy (one volume, four disks), Keeper on the three nodes, 1 shard x 3 replicas. Run 00:46 to 03:14 UTC on 2026-12-04, then deleted.

**These files were first lost when the session moved to a new container (they had not been committed); the numbers below are copied from the session's command output, the raw logs are gone.**

| Test | Result |
|---|---|
| Load 40 M rows (ClickBench `hits`, parquet over HTTPS) | 108 s; 100 M rows: 178 s for the last 60 M |
| Parts across the 4 disks after load (ch-1) | d1 1 part 1.46 GiB, d2 3 / 1.99 GiB, d3 3 / 1.0 GiB, d4 2 / 0.5 GiB: all four used, unevenly |
| fio 20 s, one disk | seq read 146 MiB/s, seq write 135 MiB/s, 4 KiB random read 589 IOPS (p99 110 ms), random write 613 IOPS |
| fio 20 s, 4 disks in parallel | seq read 459 MiB/s, seq write 408 MiB/s, random read 2458 IOPS, random write 2457 IOPS |
| fio 180 s, 4 disks in parallel | seq read steady at 400 to 426 MiB/s; random read steady at 2393 IOPS; seq write 407 MiB/s average but in 30 s samples between 97 and 317 MiB/s (bursty) |
| ClickBench 43 queries, 40 M rows, ch-2 | cold (page cache dropped) 57.4 s total, hot 16.7 s and 16.4 s, 0 failed |
| ClickBench, 100 M rows | cold 295.6 s, hot 44.0 s and 43.9 s, 0 failed |
| Concurrency, mixed 6-query workload, one node, no limits | 1 client: 2.7 QPS, p99 1.6 s. 4: 2.5 QPS, p99 5.7 s. 16: 6 of 154 queries failed `MEMORY_LIMIT_EXCEEDED` (241), p99 31 s. 64: 153 of 207 failed with 241, p99 46 s. |
| Same with `max_concurrent_queries = 6` (queueing) | 16 clients: 0 errors, p50 4.8 s, p99 31.8 s. 64 clients: 0 errors, p50 22.9 s, p99 84.8 s. Throughput about 2.1 QPS in both. |
| Sustained ingest, 4 writers, 48 M rows x 260 B, replicated to 3 nodes | 1.12 M rows/s (about 276 MiB/s raw); parts on all 4 disks |
| **Disk fault under load** (XFS shutdown of one of the four disks on ch-2) | Inserts: 7 of 15 failed; 5 of 5 full-table reads failed (`Cannot open file ... errno 5 Input/output error`, code 76/1001). ClickHouse did not take the disk out of service and `system.disks` still showed it free; replicas stayed writable and the three replicas still agreed on row count (52.6 M). After stopping, remounting and restarting the server (32 s) all data was intact and inserts and reads worked again. **JBOD gives no redundancy: reads that need a part on the bad disk fail until it is repaired; the replicas protect the data, not the availability of that node.** |
| One of three replicas stopped | `insert_quorum = 2`: 10 of 10 x 1 M-row inserts ok in 16 s. `insert_quorum = 3`: refused at once (`TOO_FEW_LIVE_REPLICAS` 285). Reads ok. Restarted node serving after 2 s, caught up after 12 s; counts equal (63.6 M). |
| Parallel replicas (`enable_parallel_replicas`, 3 replicas) vs one node, 100 M rows, 6 slowest queries | Q29 4183 to 2701 ms; Q34 5423 to 4731; Q35 5161 to 4691; **Q33 4068 to 12468; Q19 4432 to 7093; Q17 2397 to 3191 (slower)**. Not a free speed-up at this size. |
| Optimizer recommendations tried on a 12 M-row copy | `ngrambf_v1` index for `LIKE '%google%'`: 87 ms to 284 ms (**slower**, reads 9 M rows instead of 0.3 M). Projection for `GROUP BY URL`: 561 to 404 ms for 131 MiB of storage. `max_bytes_before_external_group_by = 300 MB`: 382 to 2460 ms and 392 to 1311 ms for a 4 to 15% memory saving. |
