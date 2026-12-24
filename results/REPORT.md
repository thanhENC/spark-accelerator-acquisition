# Lab results

TPC-H scale factor 10.0. Comet 1.3.0, Gluten 1.8.0 and Sail 0.8.0; Spark 4.1.2, Iceberg 1.11 tables in a Lakekeeper REST catalog, storage on Silo (S3 API) with STS. `vended` = Spark has no storage keys and reads with the catalog's per-table credentials; `static` = one bucket-wide key, only to measure an engine that can't use vended credentials.

Machine: Intel(R) Xeon(R) Platinum 8163 CPU @ 2.50GHz, 10 CPUs, 18 GB, Linux 6.8.0-88-generic. Engine container: 8 CPUs, 12 GB, openjdk version "21.0.11" 2026-04-21 LTS.

## Credential checks (TPC-H Q1, Q3, Q6 and a CTAS)

| Run | Queries OK | Native scans | Write | First error |
|---|---|---|---|---|
| spark-vended | 3/3 | 0/5 | Spark, 116.356s |  |
| comet-vended | 3/3 | 5/5 | native, 46.247s |  |
| comet-vended-bridge | 3/3 | 5/5 | native, 46.977s |  |
| gluten-vended | 3/3 | 0/5 | Spark, 120.727s |  |
| gluten-vended-ansioff | 3/3 | 0/5 | failed | SparkException: Job aborted due to stage failure: Task 1 in stage 24.0 failed 1 times, most recent failure: Lost task 1.0 in stage 24.0 (TID 91) (0f8c04f33808 e |
| gluten-vended-sparkwrite | 3/3 | 0/5 | Spark, 117.945s |  |
| gluten-static | 3/3 | 0/5 | Spark, 116.236s |  |
| gluten-static-ansioff | 3/3 | 5/5 | native, 76.745s |  |
| sail-static | 3/3 | 3/3 | native, 21.636s |  |

Sail is a whole engine on DataFusion behind Spark Connect, so every operator is native; its Native scans column counts the queries that ran.

## Per-user grants with the engine on

peter may read `tpch` and write `peter_ws`, not `tpch_write`; anna may do neither, nor read a data file around the catalog. A cell is the outcome, ✗ when it is not the expected one. `comet-vended` is Comet without the lab's credential bridge.

| Run | peter: read tpch | peter: write peter_ws | peter: write tpch_write | anna: read tpch | anna: write peter_ws | anna: read files directly | Native scans in peter's read | All as expected |
|---|---|---|---|---|---|---|---|---|
| spark-vended | ok | ok | denied | denied | denied | denied | 0/1 | yes |
| comet-vended | ok | ok | denied | denied | denied | denied | 1/1 | yes |
| comet-vended-bridge | ok | ok | denied | denied | denied | denied | 1/1 | yes |
| gluten-vended-sparkwrite | ok | ok | denied | denied | denied | denied | 0/1 | yes |
| gluten-static-ansioff | ok | ok | denied | denied | denied | ok ✗ | 1/1 | no |
| sail-static | ok | ok | denied | ok ✗ | denied | ok ✗ | all | no |

## TPC-H, all 22 queries (median of 5 timed runs after 1 warm-up, seconds)

| Query | comet-vended-bridge | gluten-static-ansioff | gluten-vended-sparkwrite | sail-static | spark-vended-ansioff | spark-vended |
|---|---|---|---|---|---|---|
| Q1 | 4.6 | 5.6 | 13.1 | 3.1 | 27.5 | 26.7 |
| Q2 | 2.5 | 3.2 | 4.2 | 0.5 | 3.2 | 3.3 |
| Q3 | 5.3 | 4.5 | 10.1 | 1.4 | 10.2 | 10.4 |
| Q4 | 3.4 | 4.8 | 9.9 | 0.7 | 8.4 | 9.2 |
| Q5 | 8.3 | 6.9 | 12.1 | 1.9 | 14.2 | 13.9 |
| Q6 | 1.0 | 1.1 | 5.8 | 0.9 | 1.6 | 1.4 |
| Q7 | 9.5 | 8.5 | 15.0 | 1.7 | 16.7 | 16.6 |
| Q8 | 9.1 | 8.5 | 13.1 | 2.2 | 14.2 | 15.3 |
| Q9 | 13.7 | 11.8 | 17.6 | 3.1 | 25.5 | 25.0 |
| Q10 | 5.6 | 5.0 | 11.2 | 1.9 | 7.1 | 7.5 |
| Q11 | 1.0 | 1.8 | 2.9 | 0.3 | 1.5 | 1.5 |
| Q12 | 3.4 | 2.4 | 8.9 | 1.8 | 4.2 | 4.3 |
| Q13 | 2.9 | 3.0 | 4.4 | 1.5 | 14.4 | 14.4 |
| Q14 | 1.9 | 1.9 | 6.5 | 1.4 | 2.5 | 2.5 |
| Q15 | 3.5 | 3.7 | 13.2 | 2.5 | 5.1 | 5.3 |
| Q16 | 2.0 | 2.4 | 3.5 | 0.6 | 3.9 | 3.8 |
| Q17 | 8.9 | 9.9 | 17.8 | 2.5 | 25.9 | 27.2 |
| Q18 | 11.8 | 11.6 | 20.4 | 2.6 | 33.7 | 34.8 |
| Q19 | 2.6 | 1.9 | 9.5 | 2.0 | 2.6 | 2.2 |
| Q20 | 2.9 | 3.5 | 7.5 | 1.5 | 4.6 | 4.3 |
| Q21 | 37.2 | 19.5 | 29.6 | 3.4 | 26.9 | 27.8 |
| Q22 | 1.6 | 2.4 | 3.4 | 0.4 | 4.1 | 4.1 |

≠ = result differs from plain Spark (order-insensitive digest, floats rounded to 2 places). The times are rounded here; the totals and speed-ups below use the unrounded ones. Every single run, warm-ups included, is in `raw/perf-*.jsonl`.

## Summary

| Run | OK | Total s (queries all runs finished) | Speed-up, total | Speed-up, median query | Speed-up, total, vs Spark with ANSI off | Spread between runs | Native operators | Results ≠ Spark | Write lineitem (INSERT, once) |
|---|---|---|---|---|---|---|---|---|---|
| comet-vended-bridge | 22/22 | 142.7 | 1.83x | 1.68x | - | 8% | 96% | 0 | 45.751s native |
| gluten-static-ansioff | 22/22 | 123.7 | 2.11x | 1.77x | 2.09x | 9% | 100% | 0 | 75.945s native |
| gluten-vended-sparkwrite | 22/22 | 239.8 | 1.09x | 0.99x | 1.08x | 6% | 81% | 0 | 117.343s |
| sail-static | 22/22 | 38.0 | 6.89x | 7.16x | - | 7% | 100% | 0 | 21.704s native |
| spark-vended-ansioff | 22/22 | 258.0 | 1.01x | 1.01x | 1.00x | 9% | 0% | 0 | 117.938s |
| spark-vended | 22/22 | 261.5 | 1.00x | 1.00x | - | 11% | 0% | 0 | 117.879s |

Speed-ups are against `spark-vended`, over the 22 queries every run finished. Gluten needs ANSI mode off, so it is also compared with plain Spark with ANSI off. Spread: how much slower the slowest timed run of a query was than its fastest, for the median query.

## Resource usage

The whole engine container, from the kernel's counters. Queries: the median run of each of the 22 queries. Write: the INSERT of lineitem.

| Run | CPU time, queries | vs Spark | CPU cores in use (avg) | Peak memory, queries | Local disk written | Read over the network | CPU time, write | Peak memory, write |
|---|---|---|---|---|---|---|---|---|
| comet-vended-bridge | 925 s | 55% | 6.5 | 5.9 GB | 8.6 GB | 9.9 GB | 288 s | 4.6 GB |
| gluten-static-ansioff | 743 s | 44% | 6.0 | 6.1 GB | 8.6 GB | 9.7 GB | 477 s | 5.2 GB |
| gluten-vended-sparkwrite | 1584 s | 93% | 6.6 | 5.8 GB | 8.6 GB | 10.0 GB | 767 s | 5.3 GB |
| sail-static | 209 s | 12% | 5.5 | 3.5 GB | 0.0 GB | 9.5 GB | 129 s | 2.9 GB |
| spark-vended-ansioff | 1663 s | 98% | 6.4 | 9.2 GB | 21.4 GB | 10.0 GB | 765 s | 9.2 GB |
| spark-vended | 1697 s | 100% | 6.5 | 9.3 GB | 21.4 GB | 10.0 GB | 769 s | 9.3 GB |

Peak memory is heap and off-heap memory the engine really touched, without the page cache. It depends on the settings: plain Spark gets an 8 GB heap, Comet and Gluten 3 GB of heap and 6 GB off-heap, and Sail manages its own memory. A JVM keeps memory it has used, so read it as the size the container needs, not as the least the engine can run with.

## Notes

- Gluten with ANSI mode on (Spark 4's default) runs the whole job on Spark: 0 native operators.
- Gluten 1.8.0 with vended credentials: the Iceberg scans go back to Spark, which uses the user's own credentials, and only the operators after the scan run native. Its native Iceberg write doesn't fall back and fails; `spark.gluten.sql.columnar.iceberg.enableNativeWrite=false` gives the write back to Spark (the `gluten-vended-sparkwrite` run).
- In the `static` Gluten runs the catalog is asked for remote signing, so it vends no keys: any S3 key in Iceberg's FileIO makes Gluten 1.8.0 drop its native scan. Velox reads with the static `fs.s3a` key.
- Lakekeeper gives table metadata to anyone with `describe`; the `select` grant is enforced when it vends storage credentials. A session holding a static key can go around that grant: with Sail 0.8.0 anna reads the table itself, and with static-key Gluten the table is denied but its data files can be read directly. Every run with only vended credentials keeps the grant.
- Sail 0.8.0 places a new table at `<warehouse>/<table name>/` and refuses a path that already holds files, so re-creating a dropped table's name fails while the catalog still keeps its files. The lab uses a new name each run.
- One machine, `local[N]` with the engine container's CPUs (Sail: as many task slots), same data for all.

## Through Spark Connect

Every engine behind the same interface: a Spark Connect server in the engine container and the same Python client, as in a notebook. Plain Spark, Comet and Gluten run inside Spark's own Connect server; Sail is its own server. Each identity gets its own server, logged in as that user. The client counts the operators from the metrics the server returns, which leave out the ones inside subqueries. Compare the rows with each other, not with the main table: here a query is sent to the server and planned inside the timed part. Gluten runs with ANSI mode off, so `spark-vended-ansioff` is its closest baseline. Median of 5 timed runs after 1 warm-up.

| Run | OK | Total s | Speed-up, total | Speed-up, median query | Native operators | Native scans | Results ≠ Spark | Write lineitem | Grants as expected | CPU time vs Spark |
|---|---|---|---|---|---|---|---|---|---|---|
| comet-vended-bridge | 22/22 | 144.8 | 1.78x | 1.72x | 100% | 78/78 | 0 | 46.16s native | yes | 57% |
| gluten-static-ansioff | 22/22 | 126.8 | 2.03x | 1.62x | 100% | 78/78 | 0 | 78.637s native | no | 46% |
| gluten-vended-sparkwrite | 22/22 | 239.7 | 1.07x | 0.96x | 80% | 0/78 | 0 | 120.38s | yes | 95% |
| sail-static | 22/22 | 37.8 | 6.81x | 7.09x | 100% | all | 0 | 23.127s native | no | 13% |
| spark-vended-ansioff | 22/22 | 256.9 | 1.00x | 0.99x | 0% | 0/78 | 0 | 114.93s | - | 100% |
| spark-vended | 22/22 | 257.4 | 1.00x | 1.00x | 0% | 0/78 | 0 | 122.379s | yes | 100% |

## On Kubernetes

The same tables and queries on a k3d cluster (v1.35.5+k3s1, 2 nodes) on the same machine: a driver pod and 2 executor pods with 4 cores each, one per node, so shuffles go over the pod network. All nodes share one machine, so this shows that an engine works with separate executors, not how it scales out. Median of 3 timed runs after 1 warm-up.

| Run | OK | Total s | Speed-up, total | Speed-up, median query | Native operators | Native scans | Results ≠ Spark | Write lineitem | Grants as expected |
|---|---|---|---|---|---|---|---|---|---|
| comet-vended-bridge | 22/22 | 148.1 | 1.62x | 1.53x | 96% | 77/77 | 0 | 42.688s native | yes |
| gluten-static-ansioff | 22/22 | 128.6 | 1.87x | 1.56x | 100% | 77/77 | 0 | 77.095s native | no |
| gluten-vended-sparkwrite | 22/22 | 227.9 | 1.06x | 1.04x | 81% | 0/77 | 0 | 114.159s | yes |
| spark-vended | 22/22 | 240.5 | 1.00x | 1.00x | 0% | 0/77 | 0 | 113.912s | yes |

