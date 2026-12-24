"""TPC-H on Spark 4.1.2 with and without an accelerator, reading Iceberg tables through a REST
catalog (Lakekeeper) that vends short-lived per-table credentials, the way a governed platform does.

    python3 bench.py gen --sf 10                        # DuckDB dbgen -> /data/parquet + queries
    spark-submit bench.py load                          # plain Spark: Parquet -> Iceberg via the catalog
    spark-submit bench.py run --engine comet --creds vended --bridge --runs 5 --write

Credential modes:
  vended  Spark gets no storage keys. Every file is read with the credentials the catalog vends
          for that table (X-Iceberg-Access-Delegation: vended-credentials). This is the platform case.
  static  Spark gets one static key for the whole bucket (fs.s3a.*).
          Only to measure an engine that can't use vended credentials.

Each run prints one RESULT {...} JSON line per query, WRITE {...} for the write test and a
SUMMARY {...} line. Results are compared with plain Spark by an order-insensitive digest.
Each timed run also records what the whole engine container used (see Usage).
"""

import argparse
import hashlib
import json
import os
import re
import statistics
import sys
import threading
import time

TABLES = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]
DATA = "/data"
CAT = "bench"

ENGINE_CONF = {
    "spark": {},
    "sail": {},
    "comet": {
        "spark.plugins": "org.apache.spark.CometPlugin",
        "spark.shuffle.manager": "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager",
        "spark.memory.offHeap.enabled": "true",
        "spark.comet.explain.fallback.enabled": "true",
        "spark.comet.write.iceberg.enabled": "true",
    },
    "gluten": {
        "spark.plugins": "org.apache.gluten.GlutenPlugin",
        "spark.shuffle.manager": "org.apache.spark.shuffle.sort.ColumnarShuffleManager",
        "spark.memory.offHeap.enabled": "true",
    },
}


def gen(args):
    import duckdb

    root = f"{DATA}/parquet"
    os.makedirs(root, exist_ok=True)
    db = duckdb.connect(f"{DATA}/gen.duckdb")
    db.execute(f"SET memory_limit='{args.duckdb_memory}'; SET temp_directory='{DATA}/duckdb-tmp'")
    db.execute("INSTALL tpch; LOAD tpch")
    t = time.time()
    db.execute(f"CALL dbgen(sf={args.sf})")
    print(f"dbgen sf={args.sf}: {time.time() - t:.0f}s", flush=True)
    for name in TABLES:
        os.makedirs(f"{root}/{name}", exist_ok=True)
        db.execute(f"COPY {name} TO '{root}/{name}' (FORMAT parquet, PER_THREAD_OUTPUT true, OVERWRITE_OR_IGNORE true)")
    queries = {int(n): q for n, q in db.execute("SELECT query_nr, query FROM tpch_queries()").fetchall()}
    json.dump(queries, open(f"{DATA}/queries.json", "w"), indent=1)
    json.dump({"sf": args.sf}, open(f"{DATA}/gen.json", "w"))
    db.close()
    os.remove(f"{DATA}/gen.duckdb")
    print(f"parquet written to {root}; {len(queries)} queries", flush=True)


def user_token(identity):
    """A catalog token from Keycloak: client credentials for the pipeline, a password login for a developer."""
    import urllib.parse
    import urllib.request

    form = {"client_id": os.environ["PIPELINE_CLIENT_ID"], "client_secret": os.environ["PIPELINE_CLIENT_SECRET"],
            "scope": "lakekeeper"}
    if identity == "pipeline":
        form["grant_type"] = "client_credentials"
    else:
        form.update(grant_type="password", username=identity, password=os.environ["USER_PASSWORD"])
    req = urllib.request.Request(os.environ["KEYCLOAK_TOKEN_URL"], data=urllib.parse.urlencode(form).encode())
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read())["access_token"]


def identity_conf(identity):
    c = f"spark.sql.catalog.{CAT}"
    if identity == "pipeline":  # like a scheduled job: the catalog client renews its own token
        return {f"{c}.credential": f"{os.environ['PIPELINE_CLIENT_ID']}:{os.environ['PIPELINE_CLIENT_SECRET']}",
                f"{c}.oauth2-server-uri": os.environ["KEYCLOAK_TOKEN_URL"], f"{c}.scope": "lakekeeper"}
    return {f"{c}.token": user_token(identity)}  # like a notebook session: the developer's own token


def catalog_conf(creds, bridge, identity="pipeline"):
    c = f"spark.sql.catalog.{CAT}"
    conf = {
        **identity_conf(identity),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        c: "org.apache.iceberg.spark.SparkCatalog",
        f"{c}.type": "rest",
        f"{c}.uri": os.environ["CATALOG_URI"],
        f"{c}.warehouse": os.environ["WAREHOUSE"],
        f"{c}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"{c}.header.X-Iceberg-Access-Delegation": "vended-credentials",
        # Where the store is, never who you are: native readers that use fs.s3a.* need the endpoint.
        "spark.hadoop.fs.s3a.endpoint": os.environ["S3_ENDPOINT"],
        "spark.hadoop.fs.s3a.endpoint.region": os.environ["AWS_REGION"],
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    }
    if creds == "static":
        # Gluten 1.8 leaves a scan to Spark when the table's FileIO holds any S3 key, vended or set in the
        # catalog's s3.* properties, and Lakekeeper vends keys unless the client asks for remote signing.
        # So Iceberg's own FileIO signs through the catalog, and the engine reads with the static fs.s3a key.
        conf[f"{c}.header.X-Iceberg-Access-Delegation"] = "remote-signing"
        key, secret = os.environ["STATIC_S3_ACCESS_KEY"], os.environ["STATIC_S3_SECRET_KEY"]
        conf.update({
            "spark.hadoop.fs.s3a.access.key": key,
            "spark.hadoop.fs.s3a.secret.key": secret,
            "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            # the catalog only sends the endpoint along with vended credentials
            f"{c}.s3.endpoint": os.environ["S3_ENDPOINT"],
            f"{c}.s3.path-style-access": "true",
            f"{c}.client.region": os.environ["AWS_REGION"],
        })
    if bridge:
        conf[f"{c}.s3.comet.credential.provider.class"] = "lab.comet.VendedCredentialProvider"
    return conf


def remote(args):
    """The Spark Connect server to use, or None for a Spark driver in this process. Sail is always one."""
    return os.environ.get("CONNECT_REMOTE") or ("sc://localhost:50051" if args.engine == "sail" else None)


def spark_conf(args):
    conf = {
        "spark.ui.enabled": "false",
        "spark.sql.shuffle.partitions": str(args.cores * 4),
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.ansi.enabled": "true" if args.ansi else "false",
        **catalog_conf(args.creds, args.bridge, getattr(args, "identity", "pipeline")),
        **ENGINE_CONF[args.engine],
    }
    if args.engine != "spark":
        conf["spark.memory.offHeap.size"] = args.offheap
    if not args.native_write:  # Gluten 1.8: its native Iceberg writer can't use vended credentials
        conf["spark.gluten.sql.columnar.iceberg.enableNativeWrite"] = "false"
    return conf


def connect_conf(args):
    """The same settings as a properties file, for a Spark Connect server (bench/run-connect.sh)."""
    print(f"spark.master local[{args.cores}]")
    for k, v in spark_conf(args).items():
        print(f"{k} {v}")


def session(args, name):
    from pyspark.sql import SparkSession

    if remote(args):  # the server holds the settings and the catalog login
        return SparkSession.builder.remote(remote(args)).getOrCreate()
    conf = spark_conf(args)
    b = SparkSession.builder.master(os.environ.get("BENCH_MASTER") or f"local[{args.cores}]").appName(name)
    for k, v in conf.items():
        b = b.config(k, v)
    return b.getOrCreate()


def load(args):
    args.engine, args.bridge, args.ansi, args.native_write = "spark", False, True, True
    spark = session(args, "tpch-load")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.tpch")
    for t in TABLES:
        s = time.time()
        spark.sql(f"CREATE OR REPLACE TABLE {CAT}.tpch.{t} USING iceberg AS SELECT * FROM parquet.`file://{DATA}/parquet/{t}`")
        n = spark.table(f"{CAT}.tpch.{t}").count()
        print(f"{t}: {n} rows in {time.time() - s:.0f}s", flush=True)
    # One data file's path, for the "read the files directly, around the catalog" test.
    f = spark.sql(f"SELECT file_path FROM {CAT}.tpch.lineitem.files LIMIT 1").collect()[0][0]
    json.dump({"lineitem_file": f}, open(f"{DATA}/locations.json", "w"))
    spark.stop()


SKIP_OPS = {"AdaptiveSparkPlan", "ResultQueryStage", "ShuffleQueryStage", "BroadcastQueryStage", "AQEShuffleRead",
            "InputAdapter", "WholeStageCodegen", "WholeStageCodegenTransformer", "ReusedExchange", "Subquery", "SubqueryBroadcast", "ReusedSubquery",
            "TableCacheQueryStage", "InputIteratorTransformer"}


def native_share(plan, engine):
    """(native operators, all operators) in the plan that ran; transitions don't count."""
    ops = []
    for line in plan.split("== Initial Plan ==")[0].splitlines():
        m = re.match(r"^[\s:|+-]*(?:[*^]\(\d+\)\s*)?([A-Za-z][A-Za-z0-9]*)", line)
        if not m or m.group(1) in SKIP_OPS or re.search(r"(ToRow|ToColumnar|Transition)", m.group(1)):
            continue
        ops.append(m.group(1))
    if engine == "comet":
        native = [o for o in ops if o.startswith("Comet")]
    elif engine == "gluten":
        native = [o for o in ops if o.endswith("Transformer") or o.startswith(("Velox", "ColumnarExchange",
                  "ColumnarBroadcastExchange", "ColumnarSubqueryBroadcast"))]
    else:
        native = []
    scans = [o for o in ops if "Scan" in o]
    native_scans = [o for o in scans if o in native]
    return len(native), len(ops), len(native_scans), len(scans)


def executed_plan(df, args):
    """The plan that ran, one operator per line. A Connect client has no JVM plan to read, but the server
    sends each operator's name back with its metrics (without the ones inside subqueries)."""
    if args.engine == "sail":
        return ""
    if remote(args):
        info = df.executionInfo
        return "\n".join(m.name for m in info.metrics._metrics) if info and info.metrics else ""
    return df._jdf.queryExecution().executedPlan().toString()


def digest(rows):
    from decimal import Decimal

    def norm(v):  # engines differ in the last digits and in decimal scale
        return f"{float(v):.2f}" if isinstance(v, (float, Decimal)) else str(v)
    lines = sorted("|".join(norm(v) for v in r) for r in rows)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()[:16], len(lines)


def first_line(e):
    s = str(e)
    m = re.search(r"(\w+(Exception|Error)[^\n]{0,280})", s)
    return (m.group(1) if m else s.splitlines()[0])[:300]


class Usage:
    """What the engine container uses during a timed run, from the kernel's own counters, so the JVM,
    native code and Sail's server are measured the same way:
      cpu_s         CPU time of the container (cgroup cpu.stat)
      peak_mb       highest process memory, sampled every 0.1 s (cgroup memory.stat, anon + shmem: heap and
                    off-heap, without the page cache)
      disk_mb       written to local disk by the engine's processes: shuffle and spill (/proc/*/io)
      net_read_mb   received over the network: mostly table data from the object store (/proc/net/dev)
    The object store and the catalog run in their own containers and are not counted.
    Off on Kubernetes (BENCH_USAGE=off): the executors are other pods, which these counters don't see."""

    ON = os.environ.get("BENCH_USAGE") != "off"

    CG = "/sys/fs/cgroup"

    def __init__(self):
        self.peak = 0
        if self.ON:
            threading.Thread(target=self._sample, daemon=True).start()

    def _memory(self):
        with open(f"{self.CG}/memory.stat") as f:
            return sum(int(v) for k, v in (line.split() for line in f) if k in ("anon", "shmem"))

    def _sample(self):
        while True:
            self.peak = max(self.peak, self._memory())
            time.sleep(0.1)

    def _counters(self):
        with open(f"{self.CG}/cpu.stat") as f:
            cpu = int(f.readline().split()[1]) / 1e6
        disk = 0
        for pid in filter(str.isdigit, os.listdir("/proc")):
            try:
                with open(f"/proc/{pid}/io") as f:
                    disk += next(int(l.split()[1]) for l in f if l.startswith("write_bytes"))
            except OSError:  # a process that has just ended
                pass
        with open("/proc/net/dev") as f:
            net = sum(int(l.split(":")[1].split()[0]) for l in f if ":" in l and l.split(":")[0].strip() != "lo")
        return cpu, disk, net

    def start(self):
        if self.ON:
            self.before, self.peak = self._counters(), self._memory()

    def stop(self):
        if not self.ON:
            return None
        (c0, d0, n0), (c1, d1, n1) = self.before, self._counters()
        return {"cpu_s": round(c1 - c0, 2), "peak_mb": round(max(self.peak, self._memory()) / 2**20),
                "disk_mb": round(max(d1 - d0, 0) / 2**20, 1), "net_read_mb": round((n1 - n0) / 2**20, 1)}


def run(args):
    label = args.label or f"{args.engine}-{args.creds}" + ("-bridge" if args.bridge else "") + ("" if args.ansi else "-ansioff")
    spark = session(args, f"tpch-{label}")
    base = {"label": label, "engine": args.engine, "creds": args.creds, "bridge": args.bridge, "ansi": args.ansi,
            "sf": json.load(open(f"{DATA}/gen.json"))["sf"]}
    for t in TABLES:
        spark.table(f"{CAT}.tpch.{t}").createOrReplaceTempView(t)
    queries = json.load(open(f"{DATA}/queries.json"))
    wanted = [int(q) for q in args.queries.split(",")] if args.queries else sorted(int(q) for q in queries)
    total, ok = 0.0, 0
    usage = Usage()
    for n in wanted:
        sql = queries[str(n)].strip().rstrip(";")
        warm, times, used, err, rows, plan = [], [], [], None, None, ""
        for i in range(args.warmup + args.runs):
            try:
                df = spark.sql(sql)
                usage.start()
                t = time.time()
                rows = df.collect()
                (warm if i < args.warmup else times).append(round(time.time() - t, 3))
                spent = usage.stop()
                if i >= args.warmup:
                    used.append(spent)
                plan = executed_plan(df, args)
            except Exception as e:  # record it and go on
                err = first_line(e)
                break
        native, ops, nscans, scans = native_share(plan, args.engine) if plan else (0, 0, 0, 0)
        good = bool(times) and not err
        mid = statistics.median_low(times) if good else None  # a run that happened, so its usage is known
        res = {**base, "query": n, "warmup": warm, "times": times, "seconds": mid, "best": min(times) if good else None,
               "native_ops": native, "ops": ops, "native_scans": nscans, "scans": scans, "error": err,
               "usage": used[times.index(mid)] if good else None}  # of the median run
        if rows is not None and not err:
            res["digest"], res["rows"] = digest(rows)
            total += res["seconds"]
            ok += 1
        print("RESULT " + json.dumps(res), flush=True)
    if args.write:
        # a new name each run: Lakekeeper keeps a dropped table's files for a while, and Sail places a
        # table by its name, so a reused name can hit files that are still there
        target = f"{CAT}.tpch_write.lineitem_{re.sub('[^a-z0-9]', '_', label)}_{int(time.time())}"
        w = {**base, "target": target, "error": None}
        # An empty table, then INSERT: a pipeline's shape, and unlike a CTAS its plan shows the writer.
        insert = f"INSERT INTO {target} SELECT * FROM lineitem"
        try:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.tpch_write")
            spark.sql(f"DROP TABLE IF EXISTS {target}")  # no PURGE: the catalog deletes the files itself
            spark.sql(f"CREATE TABLE {target} USING iceberg AS SELECT * FROM lineitem WHERE false")
            if args.engine != "sail":
                plan = spark.sql("EXPLAIN " + insert).collect()[0][0]
                ops = re.findall(r"^[\s+\-:*!]*([A-Z]\w+)", plan.split("== Physical Plan ==")[-1], re.M)
                w["write_ops"] = ops[:2]  # the commit node and the writer under it
                # the writer itself, not a native scan under Spark's AppendData
                w["plan_native"] = any(o.startswith(("Comet", "Velox", "Native", "Gluten")) and ("Write" in o or "Append" in o)
                                       or (o.endswith("Transformer") and ("Write" in o or "Append" in o)) for o in ops[:2])
            usage.start()
            t = time.time()
            spark.sql(insert)
            w["seconds"] = round(time.time() - t, 3)
            w["usage"] = usage.stop()
            w["rows"] = spark.table(target).count()
        except Exception as e:
            w["error"] = first_line(e)
        try:
            spark.sql(f"DROP TABLE IF EXISTS {target}")
        except Exception:
            pass
        print("WRITE " + json.dumps(w), flush=True)
    print("SUMMARY " + json.dumps({**base, "ok": ok, "of": len(wanted), "total_s": round(total, 2)}), flush=True)
    spark.stop()


GRANT_TESTS = {
    # identity: [(action, expected)]
    "peter": [("read tpch", "ok"), ("write peter_ws", "ok"), ("write tpch_write", "denied")],
    "anna": [("read tpch", "denied"), ("write peter_ws", "denied"), ("read files directly", "fails")],
}
# "Unable to load credentials": the catalog gave the table's metadata but vended no credentials,
# which is how Lakekeeper enforces a missing `select` grant.
CATALOG_DENIED = re.compile(r"ForbiddenException|NotAuthorized|NoSuchWarehouse|NoSuchNamespace|NoSuchTable|"
                            r"TABLE_OR_VIEW_NOT_FOUND|Unable to load credentials|no vended S3 credentials|"
                            r"Failed to (create|load) table: response error: status code 40[13]")  # Sail's catalog errors
STORAGE_DENIED = re.compile(r"AccessDenied|403 Forbidden|Status Code: 403|status code: 403")


def outcome(e):
    """denied: the catalog said no. storage denied: the object store said no. error: anything else."""
    text = str(e)
    if CATALOG_DENIED.search(text):
        return "denied"
    return "storage denied" if STORAGE_DENIED.search(text) else "error"


def grants(args):
    """Per-user grants with the engine on: what a developer may and may not do must not change."""
    spark = session(args, f"grants-{args.engine}-{args.identity}")
    tag = f'{re.sub("[^a-z0-9]", "_", args.label or args.engine)}_{args.identity}_{int(time.time())}'
    for action, expected in GRANT_TESTS[args.identity]:
        out = {"label": args.label or args.engine, "engine": args.engine, "identity": args.identity,
               "action": action, "expected": expected, "error": None}
        try:
            if action == "read files directly":  # around the catalog: only a storage key would allow it
                path = json.load(open(f"{DATA}/locations.json"))["lineitem_file"]
                if args.engine != "sail":
                    path = path.replace("s3://", "s3a://", 1)
                out["rows"] = spark.read.parquet(path).count()
            elif action == "read tpch":
                df = spark.sql(f"SELECT count(*), sum(l_extendedprice) FROM {CAT}.tpch.lineitem "
                               "WHERE l_shipdate >= date '1994-01-01'")
                df.collect()
                if args.engine != "sail":
                    out["native_scans"], out["scans"] = native_share(executed_plan(df, args), args.engine)[2:]
            else:
                ns = action.split()[1]
                target = f"{CAT}.{ns}.grants_{tag}_{ns}"
                src = f"SELECT * FROM {CAT}.tpch.orders LIMIT 10000" if args.identity == "peter" else "SELECT 1 AS id"
                spark.sql(f"DROP TABLE IF EXISTS {target}")
                spark.sql(f"CREATE TABLE {target} USING iceberg AS {src}")
                out["rows"] = spark.table(target).count()
                spark.sql(f"DROP TABLE IF EXISTS {target}")
            out["outcome"] = "ok"
        except Exception as e:
            out["error"] = first_line(e)
            out["outcome"] = outcome(e)
        # "fails": refused by the catalog or by the store; an unrelated error (a dead server) is no pass
        out["pass"] = out["outcome"] in ("denied", "storage denied") if expected == "fails" else out["outcome"] == expected
        print("GRANT " + json.dumps(out), flush=True)
    spark.stop()


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("gen")
    g.add_argument("--sf", type=float, default=10)
    g.add_argument("--duckdb-memory", default="6GB")
    t = sub.add_parser("token")
    t.add_argument("--identity", default="pipeline")
    for name in ("load", "run", "grants", "connect-conf"):
        r = sub.add_parser(name)
        r.add_argument("--cores", type=int, default=int(os.environ.get("BENCH_CORES", "8")))
        r.add_argument("--creds", choices=["vended", "static"], default="vended")
        r.add_argument("--identity", choices=["pipeline", "peter", "anna"], default="pipeline")
        r.add_argument("--label", default="")
        if name != "load":
            r.add_argument("--engine", choices=list(ENGINE_CONF), required=True)
            r.add_argument("--bridge", action="store_true", help="Comet: use lab.comet.VendedCredentialProvider")
            r.add_argument("--no-ansi", dest="ansi", action="store_false", help="spark.sql.ansi.enabled=false")
            r.add_argument("--no-native-write", dest="native_write", action="store_false",
                           help="Gluten: let Spark write Iceberg tables")
            r.add_argument("--offheap", default=os.environ.get("BENCH_OFFHEAP", "6g"))
        if name == "run":
            r.add_argument("--runs", type=int, default=5, help="timed runs per query; the median counts")
            r.add_argument("--warmup", type=int, default=1, help="runs per query before the timed ones; recorded, not counted")
            r.add_argument("--queries", default="")
            r.add_argument("--write", action="store_true", help="also time a CTAS of lineitem")
    args = p.parse_args()
    if args.cmd == "token":
        print(user_token(args.identity))
        return
    {"gen": gen, "load": load, "run": run, "grants": grants, "connect-conf": connect_conf}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
