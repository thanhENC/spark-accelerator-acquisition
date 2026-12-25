# Spark accelerator acquisition

A reproducible lab for choosing a Spark accelerator for a governed Iceberg platform, and the
scorecard used to make the choice. One command brings it up on your own Ubuntu machine and
runs the whole benchmark.

**Choosing for your own platform?** Get the empty scorecard as a spreadsheet:
[Spark Accelerator Scorecard](https://thanhenc.gumroad.com/l/spark-accelerator-scorecard) (free, or pay
what you want). It has 5 gates, 25 weighted criteria with how to test each one, and this lab's
result as a filled-in example.

The platform it models:

- Iceberg tables in a **REST catalog** (Lakekeeper) that **vends short-lived, per-table
  storage credentials** (STS). Spark sessions get no storage keys of their own.
- **Per-user grants** (Keycloak for identity, OpenFGA for authorization). Developers write
  transforms in **Jupyter**, where each Spark session runs as the developer with their own
  token. **Airflow** runs the same jobs with a service account that has full rights.
- The accelerator has to work the same way in both places, and must not change what a
  developer is allowed to read or write.

There are two paths, and they set the rules:

| Path | Runs as | Storage credentials | For the accelerator |
|---|---|---|---|
| Notebook (developing transforms) | the developer | vended by the catalog, per user | **must** work here: a gate |
| Pipeline (Airflow) | a service account | vended, or a static key | either is fine |

An accelerator that fails the notebook path could still be used with a static key in pipelines,
and plain Spark in notebooks. This lab treats that as a fail, not a workaround: the developer
would test on one engine and production would run another, and their results can differ.

Benchmarks of accelerators usually read files with one static key. That hides the question
that decided this choice: **does the native reader use the same per-table credentials as
Spark?** Native readers (Comet's iceberg-rust, Gluten's Velox) have their own S3 client and
don't go through Iceberg's Java `FileIO`.

## Quick start

On Ubuntu with Docker (and the Compose plugin) and Terraform installed:

```bash
git clone https://github.com/thanhENC/spark-accelerator-acquisition.git
```

```bash
cd spark-accelerator-acquisition && terraform apply
```

That's all: no `terraform init` is needed, because the setup uses only Terraform's built-in
`terraform_data` and no providers. Everything runs in Docker on this machine and nothing is
published on the host's ports. Your report is written to `my-results/REPORT.md` (git-ignored);
`results/` holds the published run and is not touched.

A quick first run (about 30 minutes) instead of the full one (about 2.5 hours on 8 CPUs):

```bash
terraform apply -var scale_factor=1 -var runs=2
```

| Setting | Default | |
|---|---|---|
| `scale_factor` | `10` | TPC-H scale factor |
| `runs` | `5` | timed runs per query; the median counts |
| `warmup` | `1` | runs per query before the timed ones; recorded, not counted |
| `results_dir` | `my-results` | where your results go |
| `engines` | spark (ANSI on and off), comet, gluten | which Spark runs to time (see `bench/run.sh`) |
| `include_sail` | `true` | also check and time LakeSail's Sail |
| `bench_cpus` / `bench_memory` | `8` / `12g` | size of the engine container |
| `build_images` | `false` | build the images here instead of pulling them from Docker Hub |
| `run_benchmark` | `true` | `false` only brings the stack up |
| `run_id` | `1` | a second `terraform apply` with the same settings does nothing; change this to run again |

Put your own values in `terraform.tfvars` (see `terraform.tfvars.example`). Remove the
containers and volumes with `terraform destroy`; your results stay.

Before anything starts, `scripts/preflight.sh` checks Docker, CPUs, free memory and free disk
for the settings you chose, and says what to lower if the machine is too small. You need
roughly `bench_memory` + 3 GB of free memory, and 3 GB of disk per scale factor + 15 GB.

Tested on Ubuntu 24.04 with Docker 29.10 and Compose 5.8.

### Without Terraform

Terraform only runs these commands for you:

```bash
docker compose up -d --wait
```

```bash
SF=1 RUNS=2 scripts/benchmark.sh
```

```bash
docker compose --profile bench down --volumes
```

The settings are environment variables here: `SF`, `RUNS`, `WARMUP`, `RESULTS_DIR`.

### Through Spark Connect

Notebooks often reach Spark through a Spark Connect server. To run the grant tests and the timed
queries that way too, for every engine:

```bash
CONNECT=true scripts/benchmark.sh
```

Plain Spark, Comet and Gluten then run inside Spark's own Connect server, and Sail in its own. The
client is the same Python script for all of them, and each user gets their own server. It adds a
"Through Spark Connect" section to the report, and about 2 hours at SF 10. The settings are the
ones above.

### On Kubernetes

After a run, and while the lab is still up, the same tables and queries can run on a small
Kubernetes cluster on the same machine. You need [k3d](https://k3d.io) and python3:

```bash
k8s/run.sh
```

It starts a two-node k3d cluster on the lab's network and runs a driver pod with two executor
pods of 4 cores, for the timed queries and for the per-user grants. Then it writes an "On
Kubernetes" section into the report and removes the cluster. It doesn't touch your kubeconfig.
At SF 10 it took about 70 minutes with `RUNS=3`. Sail isn't included.

### Score your own run

`REPORT.md` holds the measurements; the scores are your judgement. Copy
`results/scorecard.json` to `my-results/`, change the scores and the evidence, and run
`scripts/report.sh`. It writes `my-results/SCORECARD.md`.

## What's in the lab

| Piece | Version |
|---|---|
| Apache Spark | 4.1.2 |
| Apache Iceberg | 1.11.0 (REST catalog, `S3FileIO`) |
| Apache DataFusion Comet | 1.3.0 |
| Apache Gluten (Velox backend) | 1.8.0 |
| LakeSail Sail (Spark Connect, on DataFusion) | 0.8.0 |
| Lakekeeper (Iceberg REST catalog) | 0.15.3, STS on, OpenFGA authorization |
| Keycloak (identity) / OpenFGA (grants) | 26.0.7 / 1.14 |
| Silo (S3 API + STS, a MinIO fork) | RELEASE.2026-09-03 |
| TPC-H data and queries | DuckDB 1.4.1 `dbgen` |

Identities (the Keycloak realm is the one from Lakekeeper's access-control example):

| Who | Like | Grants |
|---|---|---|
| `spark` client (client credentials) | the Airflow service account | catalog admin; loads the tables |
| `peter` | a developer | reads `tpch`, writes only in `peter_ws` |
| `anna` | a developer | sees the warehouse, nothing in it |

Files:

- `main.tf`, `variables.tf`, `outputs.tf`: the one-command setup.
- `compose.yaml`: catalog, storage, identity, authorization and the two engine images.
- `spark/`: one Spark image for every engine. Comet is on the class path but idle unless a run
  turns it on; Gluten is only added to the class path for Gluten runs. `spark/bridge/` holds
  `lab.comet.VendedCredentialProvider` (about 80 lines). It implements Comet's
  `CometS3CredentialProvider` SPI and hands the catalog's vended per-table credentials to
  Comet's native reader and writer. When nothing was vended it fails rather than falling back
  to a broader key.
- `sail/`: Sail and a PySpark Connect client. As on a platform that runs one Spark Connect
  server per user, each identity gets its own Sail server with its own catalog login.
- `lakekeeper/init.py`: bootstrap, warehouse, namespaces and grants (safe to rerun).
- `bench/bench.py`: data, loading, one run, the grant tests. `bench/run.sh`, `bench/run-sail.sh`
  and `bench/run-connect.sh`: the sequences. `bench/report.py`: tables and suggested scores.
- `k8s/`: the Kubernetes run.

## What a run does

1. `gen`: TPC-H with DuckDB into Parquet on a local volume.
2. `load`: plain Spark, as the pipeline, creates the Iceberg tables through the catalog with
   vended credentials.
3. `checks`: TPC-H Q1, Q3, Q6 and a CTAS for each engine with **only vended credentials**
   (Comet with and without the bridge, Gluten with ANSI mode on and off and with its native
   write off), plus Gluten and Sail with a static key, to see where each one stops.
4. `grants`: each engine as `peter` and as `anna` (Comet with and without the bridge). Peter must be able to read `tpch` and write
   `peter_ws` but not `tpch_write`. Anna must be denied both, and must also fail to read a data
   file directly, around the catalog.
5. `perf`: all 22 queries, one warm-up and then the median of `runs` timed runs, plus one INSERT
   of `lineitem`. Every result is compared
   with plain Spark's. CPU time, peak memory, local disk and network of the whole engine
   container are measured for every query and for the write.

Each Spark run is a fresh JVM, `local[bench_cpus]`, on the same machine, with the same data.

## Results

TPC-H SF 10, December 2026, median of 5 timed runs after a warm-up ([REPORT.md](results/REPORT.md),
filled scorecard in [SCORECARD.md](results/SCORECARD.md), every single timing in
[results/raw](results/raw)):

| | Comet 1.3.0 | Gluten 1.8.0, vended credentials | Gluten 1.8.0, static key | Sail 0.8.0 |
|---|---|---|---|---|
| Run name in the report | `comet-vended-bridge` | `gluten-vended-sparkwrite` | `gluten-static-ansioff` | `sail-static` |
| Notebook path: native reads with the user's vended credentials | yes | no: Spark does the scans | no | no: not in 0.8.0 |
| A user with no grants (anna) | denied | denied | table denied, but **reads its files directly** | **reads the table and its files** |
| Speed-up vs plain Spark, total of 22 queries | 1.83x | 1.09x | 2.11x | 6.89x |
| Speed-up, median query | 1.68x | 0.99x | 1.77x | 7.16x |
| Speed-up through Spark Connect, total | 1.78x | 1.07x | 2.03x | 6.81x |
| Speed-up on Kubernetes, total | 1.62x | 1.06x | 1.87x | not run |
| Native Iceberg write, vs Spark's | 2.58x | fails; on Spark 1.00x | 1.55x | 5.43x |
| CPU time for the 22 queries, vs plain Spark | 55% | 93% | 44% | 12% |
| Peak memory (plain Spark: 9.3 GB) | 5.9 GB | 5.8 GB | 6.1 GB | 3.5 GB |
| ANSI mode (Spark 4's default) | on | must be off | must be off | - |
| Results the same as plain Spark | 22/22 | 22/22 | 22/22 | 22/22 |
| Scorecard | 85%, all gates passed | 39%, fails G3 | 51%, fails G3 | 47%, fails G3 and G5 |

Comet is the only one that keeps per-user access on the notebook path while reading and writing
natively, so it is the choice for this platform. It isn't faster everywhere: Q21 took 37.2 s,
against 27.8 s on plain Spark. Sail is much faster and worth testing again once a release has
vended credentials (they are on its main branch). The scores are judgements from evidence; every
one says whether it was measured here, on the platform, or read in the docs. To score your own
candidates, use the [spreadsheet template](https://thanhenc.gumroad.com/l/spark-accelerator-scorecard).

Gluten has two columns because it has to be one or the other. With vended credentials, 1.8.0
gives the Iceberg scans back to Spark: safe, but hardly faster. Its native write fails there and
has to be switched off (`spark.gluten.sql.columnar.iceberg.enableNativeWrite=false`). With a
static key it reads and writes natively, and the key opens the whole bucket. Turning ANSI mode
off isn't what makes it faster: plain Spark with ANSI off takes the same time as with it on
(1.01x).

Why a static key breaks per-user access: Lakekeeper gives a table's metadata to anyone allowed
to see it, and enforces the `select` grant when it vends storage credentials. A session that
holds its own key can read the files without asking for those credentials, so the grant never
applies.

Peak memory depends on the settings (plain Spark has an 8 GB heap; Comet and Gluten 3 GB of heap
plus 6 GB off-heap), so read it as the container size each setup needs.

Through Spark Connect the picture is the same: 22/22 results equal, the same permissions, and
speed-ups close to the main run. In the main table Spark, Comet and Gluten run as a script inside
Spark while Sail is always a server, so this is the fairer comparison between them: Sail's lead
isn't an effect of the interface.

On Kubernetes, with separate executors, every engine that ran gave the same results and the same
permissions as in Docker. The speed-ups are smaller there. Both nodes share one machine, so this
shows that an engine works on a cluster, not how it scales.

### Compared with the earlier runs

| Run | Method | Comet | Gluten, vended | Gluten, static key | Sail |
|---|---|---|---|---|---|
| 1: Comet 1.2.0, Gluten 1.7.0, Sail 0.8.0 | best of 2 | 1.93x, 80% | failed | 40% | 42% |
| 2: Comet 1.3.0, Gluten 1.8.0, Sail 0.8.0 | best of 2 | 1.81x, 85% | 1.09x, 38% | 2.06x, 49% | 7.42x, 47% |
| 3: same versions as 2 (this one) | median of 5 after a warm-up | 1.83x, 85% | 1.09x, 39% | 2.11x, 51% | 6.89x, 47% |

In run 2, plain Spark's second run was faster than its first on every query, so it was still
warming up. Run 3 fixes that. The picture stayed the same; Sail's lead got a little smaller.
Gluten with vended credentials lost a point for speed (its median query fell from 1.01x to
0.99x) and gained one for writes (0.97x to 1.00x). Both are noise around a limit. The two Gluten
scores went up only because the Spark Connect run filled in a blank: "Works in your notebook path"
was not tested before, and blank counts as 0.

Don't read run 1 to run 2 as progress between versions: "Cost per job" wasn't measured in run 1,
and that alone adds 5 points to Comet, static-key Gluten and Sail. Run 1's 40% for Gluten was
scored mainly from its static-key run with ANSI off. What did change is Gluten: 1.7.0 failed with
vended credentials and wrote Iceberg through Spark; 1.8.0 falls back safely on reads and has a
native write.

## Limits

- One machine. The Kubernetes run has a network shuffle between pods, but all of it stays on that
  machine.
- The write is timed once per run, not five times.
- TPC-H is a second check. Your own jobs are the first one.
- Every key and password in this repo is a throwaway lab value. Don't reuse the setup as is
  outside a lab.
