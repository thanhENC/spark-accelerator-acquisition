# Lab results

TPC-H scale factor 10.0. Spark 4.1.2, Iceberg 1.11 tables in a Lakekeeper REST catalog, storage on Silo (S3 API) with STS. `vended` = Spark has no storage keys and reads with the catalog's per-table credentials; `static` = one bucket-wide key, only to measure an engine that can't use vended credentials.

## Credential checks (TPC-H Q1, Q3, Q6 and a CTAS)

| Run | Queries OK | Native scans | Write | First error |
|---|---|---|---|---|
| spark-vended | 3/3 | 0/5 | Spark, 112.325s |  |
| comet-vended | 3/3 | 5/5 | native, 43.659s |  |
| comet-vended-bridge | 3/3 | 5/5 | native, 45.119s |  |
| gluten-vended | 3/3 | 0/5 | failed | SparkException: Job aborted due to stage failure: Task 13 in stage 23.0 failed 1 times, most recent failure: Lost task 13.0 in stage 23.0 (TID 102) (715d4464487 |
| gluten-vended-ansioff | 0/3 | 0/0 | failed | SparkException: Job aborted due to stage failure: Task 7 in stage 0.0 failed 1 times, most recent failure: Lost task 7.0 in stage 0.0 (TID 7) (715d44644871 exec |
| gluten-static | 3/3 | 0/5 | Spark, 114.668s |  |
| gluten-static-ansioff | 3/3 | 5/5 | Spark, 119.19s |  |
| sail-static | 3/3 | 3/3 | native, 21.562s |  |

Sail is a whole engine on DataFusion behind Spark Connect, so every operator is native; its Native scans column counts the queries that ran.

## Per-user grants with the engine on

peter may read `tpch` and write `peter_ws`, not `tpch_write`; anna may do neither, nor read a data file around the catalog. A cell is the outcome, ✗ when it is not the expected one.

| Run | peter: read tpch | peter: write peter_ws | peter: write tpch_write | anna: read tpch | anna: write peter_ws | anna: read files directly | All as expected |
|---|---|---|---|---|---|---|---|
| spark-vended | ok | ok | denied | denied | denied | denied | yes |
| comet-vended-bridge | ok | ok | denied | denied | denied | denied | yes |
| gluten-vended-ansioff | error ✗ | error ✗ | denied | denied | denied | denied | no |
| gluten-static-ansioff | ok | ok | denied | ok ✗ | denied | ok ✗ | no |
| sail-static | ok | ok | denied | ok ✗ | denied | ok ✗ | no |

## TPC-H, all 22 queries (best of the runs, seconds)

| Query | comet-vended-bridge | gluten-static-ansioff | sail-static | spark-vended |
|---|---|---|---|---|
| Q1 | 7.0 | 5.9 | 2.8 | 28.3 |
| Q2 | 3.0 | 3.5 | 0.5 | 5.0 |
| Q3 | 5.1 | 4.6 | 1.2 | 11.2 |
| Q4 | 3.5 | 4.4 | 0.7 | 10.0 |
| Q5 | 7.9 | 7.6 | 1.7 | 14.4 |
| Q6 | 1.0 | 1.2 | 0.7 | 1.4 |
| Q7 | 9.0 | 9.8 | 1.4 | 17.1 |
| Q8 | 8.9 | 9.2 | 2.0 | 15.8 |
| Q9 | 13.6 | 12.7 | 2.7 | 25.0 |
| Q10 | 4.9 | 5.2 | 1.8 | 7.7 |
| Q11 | 1.1 | 2.0 | 0.3 | 2.1 |
| Q12 | 3.3 | 2.6 | 1.8 | 4.5 |
| Q13 | 2.9 | 3.2 | 1.5 | 15.1 |
| Q14 | 1.6 | 1.9 | 1.1 | 2.2 |
| Q15 | 3.0 | 3.7 | 1.8 | 5.0 |
| Q16 | 1.9 | 2.7 | 0.6 | 4.1 |
| Q17 | 7.8 | 13.1 | 2.5 | 25.7 |
| Q18 | 10.2 | 14.1 | 2.6 | 32.3 |
| Q19 | 2.6 | 2.1 | 1.9 | 2.4 |
| Q20 | 2.8 | 3.5 | 1.4 | 4.7 |
| Q21 | 33.5 | 20.3 | 3.2 | 25.3 |
| Q22 | 1.5 | 2.4 | 0.4 | 4.1 |

≠ = result differs from plain Spark (order-insensitive digest, floats rounded to 2 places).

## Summary

| Run | OK | Total s (queries all runs finished) | Speed-up, total | Speed-up, median query | Native operators | Results ≠ Spark | CTAS lineitem |
|---|---|---|---|---|---|---|---|
| comet-vended-bridge | 22/22 | 136.2 | 1.93x | 1.83x | 96% | 0 | 44.461s native |
| gluten-static-ansioff | 22/22 | 135.5 | 1.94x | 1.72x | 95% | 0 | 120.8s |
| sail-static | 22/22 | 34.8 | 7.57x | 8.07x | 100% | 0 | 20.687s native |
| spark-vended | 22/22 | 263.2 | 1.00x | 1.00x | 0% | 0 | 113.42s |

Speed-ups are against `spark-vended`, over the 22 queries every run finished.

## Notes

- Gluten with ANSI mode on runs the whole job on Spark (0 native operators), with the small JVM heap set for native engines; that is why its SF 10 write ran out of heap. Not a Gluten defect.
- Lakekeeper gives table metadata to anyone with `describe`; the `select` grant is enforced when it vends storage credentials. An engine reading with its own static key (Gluten, Sail 0.8.0) skips that grant: see anna's rows above. Comet and plain Spark use the vended credentials, so the grant holds.
- Sail 0.8.0 places a new table at `<warehouse>/<table name>/` and refuses a path that already holds files, so re-creating a dropped table's name fails while the catalog still keeps its files. The lab uses a new name each run.
- One machine, `local[8]` (Sail: 8 task slots), 12 GB for the engine container, same data for all.

