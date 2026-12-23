# Lab results

TPC-H scale factor 10.0. Comet 1.3.0, Gluten 1.8.0 and Sail 0.8.0; Spark 4.1.2, Iceberg 1.11 tables in a Lakekeeper REST catalog, storage on Silo (S3 API) with STS. `vended` = Spark has no storage keys and reads with the catalog's per-table credentials; `static` = one bucket-wide key, only to measure an engine that can't use vended credentials.

## Credential checks (TPC-H Q1, Q3, Q6 and a CTAS)

| Run | Queries OK | Native scans | Write | First error |
|---|---|---|---|---|
| spark-vended | 3/3 | 0/5 | Spark, 118.508s |  |
| comet-vended | 3/3 | 5/5 | native, 46.666s |  |
| comet-vended-bridge | 3/3 | 5/5 | native, 47.097s |  |
| gluten-vended | 3/3 | 0/5 | Spark, 117.744s |  |
| gluten-vended-ansioff | 3/3 | 0/5 | failed | SparkException: Job aborted due to stage failure: Task 7 in stage 24.0 failed 1 times, most recent failure: Lost task 7.0 in stage 24.0 (TID 97) (ebc63710a1ed e |
| gluten-vended-sparkwrite | 3/3 | 0/5 | Spark, 116.284s |  |
| gluten-static | 3/3 | 0/5 | Spark, 117.369s |  |
| gluten-static-ansioff | 3/3 | 5/5 | native, 78.334s |  |
| sail-static | 3/3 | 3/3 | native, 20.937s |  |

Sail is a whole engine on DataFusion behind Spark Connect, so every operator is native; its Native scans column counts the queries that ran.

## Per-user grants with the engine on

peter may read `tpch` and write `peter_ws`, not `tpch_write`; anna may do neither, nor read a data file around the catalog. A cell is the outcome, ✗ when it is not the expected one.

| Run | peter: read tpch | peter: write peter_ws | peter: write tpch_write | anna: read tpch | anna: write peter_ws | anna: read files directly | All as expected |
|---|---|---|---|---|---|---|---|
| spark-vended | ok | ok | denied | denied | denied | denied | yes |
| comet-vended-bridge | ok | ok | denied | denied | denied | denied | yes |
| gluten-vended-sparkwrite | ok | ok | denied | denied | denied | denied | yes |
| gluten-static-ansioff | ok | ok | denied | denied | denied | ok ✗ | no |
| sail-static | ok | ok | denied | ok ✗ | denied | ok ✗ | no |

## TPC-H, all 22 queries (best of the runs, seconds)

| Query | comet-vended-bridge | gluten-static-ansioff | gluten-vended-sparkwrite | sail-static | spark-vended |
|---|---|---|---|---|---|
| Q1 | 5.4 | 6.1 | 13.7 | 2.8 | 27.3 |
| Q2 | 3.2 | 3.8 | 5.0 | 0.5 | 5.0 |
| Q3 | 6.1 | 4.6 | 9.7 | 1.3 | 11.1 |
| Q4 | 3.8 | 4.2 | 9.3 | 0.7 | 8.8 |
| Q5 | 8.7 | 7.4 | 12.4 | 1.7 | 14.6 |
| Q6 | 1.3 | 1.3 | 5.6 | 0.6 | 1.6 |
| Q7 | 9.4 | 9.0 | 14.5 | 1.4 | 18.1 |
| Q8 | 9.6 | 9.1 | 13.0 | 2.2 | 15.8 |
| Q9 | 14.3 | 12.0 | 18.2 | 3.2 | 25.1 |
| Q10 | 5.7 | 5.0 | 10.8 | 1.8 | 7.6 |
| Q11 | 1.2 | 2.1 | 3.2 | 0.3 | 2.1 |
| Q12 | 3.8 | 2.7 | 9.2 | 1.9 | 4.4 |
| Q13 | 3.0 | 3.3 | 5.0 | 1.7 | 14.3 |
| Q14 | 2.0 | 1.9 | 7.1 | 1.0 | 2.5 |
| Q15 | 3.4 | 3.9 | 13.3 | 1.8 | 5.6 |
| Q16 | 2.0 | 2.8 | 4.1 | 0.5 | 4.2 |
| Q17 | 9.2 | 10.4 | 17.7 | 2.8 | 25.9 |
| Q18 | 11.3 | 12.7 | 21.0 | 2.8 | 35.4 |
| Q19 | 2.6 | 2.0 | 10.3 | 2.0 | 2.5 |
| Q20 | 3.1 | 3.6 | 8.7 | 1.5 | 5.5 |
| Q21 | 37.7 | 19.9 | 30.7 | 3.1 | 26.1 |
| Q22 | 1.6 | 2.4 | 4.1 | 0.4 | 4.8 |

≠ = result differs from plain Spark (order-insensitive digest, floats rounded to 2 places).

## Summary

| Run | OK | Total s (queries all runs finished) | Speed-up, total | Speed-up, median query | Native operators | Results ≠ Spark | CTAS lineitem |
|---|---|---|---|---|---|---|---|
| comet-vended-bridge | 22/22 | 148.3 | 1.81x | 1.75x | 96% | 0 | 45.114s native |
| gluten-static-ansioff | 22/22 | 130.2 | 2.06x | 1.70x | 100% | 0 | 78.139s native |
| gluten-vended-sparkwrite | 22/22 | 246.8 | 1.09x | 1.01x | 81% | 0 | 119.201s |
| sail-static | 22/22 | 36.2 | 7.42x | 8.01x | 100% | 0 | 21.638s native |
| spark-vended | 22/22 | 268.3 | 1.00x | 1.00x | 0% | 0 | 115.685s |

Speed-ups are against `spark-vended`, over the 22 queries every run finished.

## Resource usage

The whole engine container, from the kernel's counters. Queries: the best run of each of the 22 queries. Write: the INSERT of lineitem.

| Run | CPU time, queries | vs Spark | CPU cores in use (avg) | Peak memory, queries | Local disk written | Read over the network | CPU time, write | Peak memory, write |
|---|---|---|---|---|---|---|---|---|
| comet-vended-bridge | 966 s | 55% | 6.5 | 6.0 GB | 8.6 GB | 9.9 GB | 285 s | 3.9 GB |
| gluten-static-ansioff | 790 s | 45% | 6.1 | 5.6 GB | 8.6 GB | 9.7 GB | 494 s | 4.8 GB |
| gluten-vended-sparkwrite | 1636 s | 93% | 6.6 | 5.7 GB | 8.6 GB | 10.0 GB | 784 s | 5.3 GB |
| sail-static | 217 s | 12% | 6.0 | 3.5 GB | 0.0 GB | 9.5 GB | 134 s | 2.9 GB |
| spark-vended | 1764 s | 100% | 6.6 | 9.2 GB | 21.4 GB | 10.0 GB | 757 s | 9.2 GB |

Peak memory is heap and off-heap memory the engine really touched, without the page cache. It depends on the settings: plain Spark gets an 8 GB heap, Comet and Gluten 3 GB of heap and 6 GB off-heap, and Sail manages its own memory. A JVM keeps memory it has used, so read it as the size the container needs, not as the least the engine can run with.

## Notes

- Gluten with ANSI mode on (Spark 4's default) runs the whole job on Spark: 0 native operators.
- Gluten 1.8.0 with vended credentials: the Iceberg scans go back to Spark, which uses the user's own credentials, and only the operators after the scan run native. Its native Iceberg write doesn't fall back and fails; `spark.gluten.sql.columnar.iceberg.enableNativeWrite=false` gives the write back to Spark (the `gluten-vended-sparkwrite` run).
- In the `static` Gluten runs the catalog is asked for remote signing, so it vends no keys: any S3 key in Iceberg's FileIO makes Gluten 1.8.0 drop its native scan. Velox reads with the static `fs.s3a` key.
- Lakekeeper gives table metadata to anyone with `describe`; the `select` grant is enforced when it vends storage credentials. A session holding a static key can go around that grant: with Sail 0.8.0 anna reads the table itself, and with static-key Gluten the table is denied but its data files can be read directly. Every run with only vended credentials keeps the grant.
- Sail 0.8.0 places a new table at `<warehouse>/<table name>/` and refuses a path that already holds files, so re-creating a dropped table's name fails while the catalog still keeps its files. The lab uses a new name each run.
- One machine, `local[8]` (Sail: 8 task slots), 12 GB for the engine container, same data for all.

