# Scorecard: filled for this platform

Spark 4.1.2, Iceberg 1.11, Lakekeeper with STS and OpenFGA; notebooks run as the developer with vended credentials (must work), pipelines as a service account (vended or static). TPC-H SF 10 on one machine, December 2026. Sources: lab = measured in this repo, platform = the platform's own tests, docs = the project's documentation. Blank = not tested (counts as 0).

The empty template and how to use it: the [Spark Accelerator Scorecard](https://thanhenc.gumroad.com/l/spark-accelerator-scorecard) spreadsheet (Scorecard, Gates and Guide sheets). Scores: 3 = works out of the box, tested; 2 = works with a small, supported extension, tested; 1 = partly, or with a heavy workaround; 0 = doesn't work; blank = not tested (counts as 0).

## Result

| | Comet 1.2.0 | Gluten 1.7.0 | Sail 0.8.0 |
|---|---|---|---|
| Gates | all gates passed | fails a gate | fails a gate |
| Weighted score | 80% | 40% | 42% |
| Not tested | 2 | 5 | 6 |

## Gates (must pass before scores count)

| Gate | Comet 1.2.0 | Gluten 1.7.0 | Sail 0.8.0 |
|---|---|---|---|
| **G1** Runs on your Spark version and deployment | **Pass**: lab: Spark 4.1.2, local; platform: Spark Connect sessions and pipeline jobs | **Pass**: lab: the Spark 4.1 bundle runs on Spark 4.1.2 | **Pass**: lab: replaces Spark behind the Spark Connect API (PySpark 4.1 client); not tried on the platform's cluster |
| **G2** Reads your table format through your catalog at all | **Pass**: lab: reads through Lakekeeper with vended credentials | **Pass**: lab: only with a static key; with vended credentials Velox finds no credentials and the tasks fail | **Pass**: lab: only with a static key (0.8.0 has no vended credentials) |
| **G3** On the per-user path (notebooks): runs natively with the user's own vended credentials, and a user can't read a table they have no grant on | **Pass**: lab: native reads and writes with the user's own vended credentials; anna (no grants) denied on every test | **Fail**: lab: cannot read with vended credentials; with the static key anna read tpch and its data files directly | **Fail**: lab: no vended credentials in 0.8.0; with the static key anna read tpch and its data files directly. Vended credentials are on Sail's main branch, unreleased |
| **G4** Same results as plain Spark on your critical jobs | **Pass**: lab: 22/22 TPC-H queries identical to plain Spark | **Pass**: lab: 22/22 identical (ANSI off) | **Pass**: lab: 22/22 identical |
| **G5** Can be turned off with one setting | **Pass**: platform: spark.comet.enabled=false per session | **Pass**: docs: spark.gluten.enabled=false; not tried in the lab | **Fail**: turning it off means pointing clients at a plain Spark Connect server, which has to be run as well |

## Scores

| ID | Criterion | Weight | Comet 1.2.0 | Gluten 1.7.0 | Sail 0.8.0 |
|---|---|---|---|---|---|
| S1 | Native reads use the caller's own credentials | 8 | **3** lab: native scans and the native writer (CometIcebergWrite) use the vended per-table credentials, with or without the lab's bridge | **0** lab: Velox only reads fs.s3a keys; with vended credentials every task fails | **0** lab/docs: 0.8.0 reads storage with one static key; vended credentials merged on main 9 Dec, unreleased |
| S2 | Credentials refresh in long sessions | 4 | **2** platform: the credential bridge renews through the catalog's refresh endpoint; a 2h21m session kept working. Not tested: one query longer than the credential lifetime | **0** no per-user credentials to refresh | **0** no per-user storage credentials to refresh (the catalog token file is re-read on every request: lab) |
| S3 | No silent fallback to a broader identity | 5 | **2** lab: nothing vended means the read fails (anna). platform: the bridge fails with a clear error instead of trying the default AWS chain; without it a fallback to the machine's chain is not ruled out | **0** lab: works only with a bucket-wide key, which skips the catalog's grants (anna read files directly) | **0** lab: same as Gluten: one bucket-wide key per server |
| S4 | Native writes keep the same permissions | 4 | **3** lab: with the native writer on, peter is denied tpch_write and anna peter_ws; writes go through vended credentials | **1** lab: the catalog denies the creates, but writes are Spark's, not native, and the static key could write any object (write-around not tested) | **1** lab: the catalog denies the creates (403); the static key could write any object (write-around not tested) |
| S5 | Lineage and audit stay the same | 4 | **3** platform: same OpenLineage lineage with Comet on and off | **–** not tested | **–** not tested; Spark's JVM listeners (OpenLineage) cannot run on Sail |
| F1 | Native reads of your table format and version | 5 | **3** lab: 77/77 Iceberg scans native at SF 10 | **3** lab: 77/77 scans native (static key, ANSI off) | **3** lab: every query native |
| F2 | Row-level deletes and updates | 4 | **–** not tested (merge-on-read deletes, deletion vectors) | **–** not tested | **–** not tested; docs: v2 merge-on-read DELETE is limited |
| F3 | Native writes are correct | 4 | **3** platform: native writer compared with Iceberg's on every pipeline table; lab: same row counts | **1** lab: the write runs on Spark's writer, not native | **2** lab: native write, same row count; not compared further |
| F4 | Works with your catalog | 3 | **3** lab + platform: Lakekeeper REST with per-user tokens and OAuth for the pipeline | **3** lab: Iceberg's REST client, so the catalog works as in plain Spark | **2** lab: REST works with a per-user token file; 0.8.0 has no OAuth client credentials and places tables by name (see REPORT notes) |
| F5 | Works with your object storage | 4 | **3** lab + platform: S3-compatible stores with STS vended credentials | **1** lab: S3-compatible only with static fs.s3a keys | **1** lab: one static key from the environment per server |
| W1 | Same results as plain Spark | 6 | **2** lab: 22/22 identical. platform: broadcast hash join kept off (dropped rows in 1.1.0) | **3** lab: 22/22 identical | **3** lab: 22/22 identical |
| W2 | Share of each job that runs native | 5 | **3** lab: 96% of operators native | **3** lab: 95% native, ANSI off only | **3** lab: 100% (a whole engine) |
| W3 | Works with your Spark settings | 4 | **2** platform: works with ANSI on; DECIMAL aggregates over precision 18 fall back | **0** lab: with ANSI on (Spark 4's default) the whole plan falls back: 0 native operators | **–** not tested; Spark settings mostly do not apply to another engine |
| W4 | Your hard parts | 5 | **1** platform: some dropDuplicates / first / ANY_VALUE over map, array or string columns fail in 1.2.0 (datafusion-comet#7541), so run on Spark | **–** not tested | **–** not tested |
| P1 | Speed on your job shapes | 6 | **3** lab: 1.83x median query, 1.93x total; slower on Q21 | **3** lab: 1.72x median, 1.94x total | **3** lab: 8.07x median, 7.57x total: far ahead (3 is the top score) |
| P2 | Cost per job | 5 | **–** not measured | **–** not measured | **–** not measured |
| P3 | Writes and shuffle | 4 | **3** lab: native INSERT of lineitem 2.55x faster than Spark | **1** lab: write on Spark's writer, 0.94x | **3** lab: write 5.48x faster |
| D1 | Same engine in notebooks and pipelines | 4 | **3** platform: one image and one setting for notebooks and pipelines | **0** only possible as plain Spark in notebooks + Gluten in pipelines: two engines, ruled out | **0** same as Gluten until a release has vended credentials |
| D2 | Works in your notebook path | 4 | **3** platform: runs in Spark Connect notebook sessions | **–** not tested (fails on credentials first: S1) | **2** lab: one Sail server per user, logged in with that user's token, like the platform's Spark Connect servers; storage credentials scored in S1 |
| O1 | Keeps up with Spark and format releases | 2 | **3** docs: 1.2 supports Spark 3.4 to 4.1 | **3** docs: 1.7 has a Spark 4.1 bundle | **2** pre-1.0; Iceberg features still landing (vended credentials, OAuth) |
| O2 | Easy to turn off | 2 | **3** platform: spark.comet.enabled=false, plus switches for writes, aggregates, joins | **2** docs: spark.gluten.enabled=false; not tried | **0** turning it off is a different server (see G5) |
| O3 | Visible fallbacks and metrics | 2 | **2** platform: fallback reasons in the log and explain() | **1** lab: the ANSI fallback of the whole plan gives no warning | **–** not tested |
| O4 | Tuning effort | 1 | **2** lab: off-heap memory and the shuffle manager | **1** lab: ANSI off, off-heap, shuffle manager, class path | **3** lab: only the task slots |
| H1 | License and lock-in | 3 | **3** Apache 2.0, Apache Software Foundation | **3** Apache 2.0, Apache Software Foundation | **2** Apache 2.0, one company (LakeSail) |
| H2 | Community and support | 2 | **3** regular releases in 2026: 0.13, 0.16, 1.0, 1.2 | **3** several companies, regular releases | **2** active, one company, pre-1.0 |

Measured numbers behind the lab scores: [REPORT.md](REPORT.md).
