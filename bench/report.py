"""results/raw/*.jsonl -> results/REPORT.md and results/lab-scores.json.

    python3 bench/report.py [results]

Times are the median of the timed runs.

Scores follow the scorecard's 0-3 scale for the criteria this lab measures (S1, F1, W1, W2, W3,
P1, P3). Plain Spark with vended credentials is the reference every engine is compared with.
"""

import json
import statistics
import sys
from pathlib import Path

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent / "results"
REF = "spark-vended"


def load(path):
    out = {"q": {}, "write": None, "summary": None, "crashed": False}
    if not path.exists():
        return None
    for line in path.read_text().splitlines():
        r = json.loads(line)
        if r.get("crashed"):
            out["crashed"] = True
        elif "query" in r:
            out["q"][r["query"]] = r
        elif "target" in r:
            out["write"] = r
        elif "total_s" in r:
            out["summary"] = r
    return out


GRANT_TESTS = {  # same order as bench.py
    "peter": [("read tpch",), ("write peter_ws",), ("write tpch_write",)],
    "anna": [("read tpch",), ("write peter_ws",), ("read files directly",)],
}


def load_lines(path):
    try:
        return [json.loads(l) for l in open(path) if l.strip()]
    except FileNotFoundError:
        return []


def by_label(path):
    runs = {}
    if path.exists():
        for line in path.read_text().splitlines():
            r = json.loads(line)
            runs.setdefault(r["label"], []).append(r)
    return runs


def share(run):
    qs = [r for r in run["q"].values() if not r["error"] and r["ops"]]
    if not qs:
        return 0.0
    return sum(r["native_ops"] / r["ops"] for r in qs) / len(qs)


def scan_share(rows):
    n = sum(r.get("native_scans", 0) for r in rows if "query" in r)
    d = sum(r.get("scans", 0) for r in rows if "query" in r)
    return n, d


def grants_ok(rows):
    got = [r for r in rows if "action" in r]
    if not got:
        return "crashed" if rows else "-"
    return "yes" if len(got) == 6 and all(r["pass"] for r in got) and not any(r.get("crashed") for r in rows) else "no"


K8S = ("The same tables and queries on a k3d cluster ({kubernetes}, {nodes} nodes) on the same "
       "machine: a driver pod and {executors} executor pods with {executor_cores} cores each, one per node, "
       "so shuffles go over the pod network. All nodes share one machine, so this shows that an engine works "
       "with separate executors, not how it scales out.")
CONNECT = ("Every engine behind the same interface: a Spark Connect server in the engine container and the same "
           "Python client, as in a notebook. Plain Spark, Comet and Gluten run inside Spark's own Connect server; Sail is "
           "its own server. Each identity gets its own server, logged in as that user. The client counts the operators "
           "from the metrics the server returns, which leave out the ones inside subqueries. Compare the rows with each other, not with the main "
           "table: here a query is sent to the server and planned inside the timed part. Gluten runs with ANSI mode off, "
           "so `spark-vended-ansioff` is its closest baseline.")


def extra_section(raw, title, intro):
    """An extra run of the same queries in another setup: raw/k8s (k8s/run.sh), raw/connect (bench/run-connect.sh)."""
    perf = {p.stem.removeprefix("perf-"): load(p) for p in sorted(raw.glob("perf-*.jsonl"))}
    ref = perf.get(REF)
    if not ref:
        return []
    crashed = [l for l, r in perf.items() if not r["q"]]  # nothing to compare, but don't hide it
    perf = {l: r for l, r in perf.items() if r["q"]}
    if not ref["q"]:
        return [title, "", f"No result: `{REF}`, the reference, crashed.", ""]
    common = [q for q in ref["q"] if all(r["q"].get(q) and not r["q"][q]["error"] for r in perf.values())]
    first = next(iter(ref["q"].values()))
    info = json.loads((raw / "cluster.json").read_text()) if (raw / "cluster.json").exists() else {}
    # CPU time is known where one container holds the whole engine, so not on Kubernetes
    cpu = {l: sum(run["q"][q]["usage"]["cpu_s"] for q in common) for l, run in perf.items()} \
        if common and all(run["q"][q].get("usage") for run in perf.values() for q in common) else {}
    out = [title, "",
           intro.format(**{**dict.fromkeys(("kubernetes", "nodes", "executors", "executor_cores"), "?"), **info})
           + f" Median of {len(first['times'])} timed runs after "
           f"{len(first.get('warmup', []))} warm-up.", "",
           "| Run | OK | Total s | Speed-up, total | Speed-up, median query | Native operators | Native scans | Results ≠ Spark | Write lineitem | Grants as expected |" + (" CPU time vs Spark |" if cpu else ""),
           "|" + "---|" * (11 if cpu else 10)]
    grants = by_label(raw / "grants.jsonl")
    reft = sum(ref["q"][q]["seconds"] for q in common)
    for l, run in perf.items():
        tot = sum(run["q"][q]["seconds"] for q in common)
        med = statistics.median(ref["q"][q]["seconds"] / run["q"][q]["seconds"] for q in common) if common else 0
        diff = sum(run["q"][q]["digest"] != ref["q"][q]["digest"] for q in common)
        w = run["write"] or {}
        wt = "failed" if not w or w.get("error") else f"{w['seconds']}s" + (" native" if w.get("plan_native") or l.startswith("sail") else "")
        n, d = scan_share(run["q"].values())
        ok = sum(1 for r in run["q"].values() if not r["error"])
        sail = l.startswith("sail")  # a whole native engine: there is no Spark plan to count
        out.append(f"| {l} | {ok}/{len(run['q'])} | {tot:.1f} | {reft / tot if tot else 0:.2f}x | {med:.2f}x | {1 if sail else share(run):.0%} | "
                   f"{'all' if sail else f'{n}/{d}'} | {diff} | {wt} | {grants_ok(grants.get(l, []))} |" + (f" {cpu[l] / cpu[REF]:.0%} |" if cpu else ""))
    out += [f"| {l} | crashed |" + " - |" * (9 if cpu else 8) for l in crashed]
    return out + [""]


def main():
    raw = ROOT / "raw"
    checks = by_label(raw / "checks.jsonl")
    perf = {p.stem.removeprefix("perf-"): load(p) for p in sorted(raw.glob("perf-*.jsonl"))}
    ref = perf.get(REF)
    lines = ["# Lab results", ""]
    sf = next((r["sf"] for rs in checks.values() for r in rs if "sf" in r), None) or \
        next((r["sf"] for run in perf.values() if run for r in run["q"].values()), None)
    lines += [f"TPC-H scale factor {sf}. Comet 1.3.0, Gluten 1.8.0 and Sail 0.8.0; Spark 4.1.2, Iceberg 1.11 tables in a Lakekeeper REST catalog, "
              "storage on Silo (S3 API) with STS. `vended` = Spark has no storage keys and reads with the catalog's "
              "per-table credentials; `static` = one bucket-wide key, only to measure an engine that can't use "
              "vended credentials.", ""]

    machine = json.loads((raw / "machine.json").read_text()) if (raw / "machine.json").exists() else None
    if machine:
        lines += [f"Machine: {machine['cpu']}, {machine['machine_cpus']} CPUs, {machine['machine_memory_gb']} GB, Linux "
                  f"{machine['kernel']}. Engine container: {machine['container_cpus']:g} CPUs, "
                  f"{machine['container_memory_gb']:g} GB, {machine['java']}.", ""]

    lines += ["## Credential checks (TPC-H Q1, Q3, Q6 and a CTAS)", "",
              "| Run | Queries OK | Native scans | Write | First error |", "|---|---|---|---|---|"]
    check_ok = {}
    for label, rows in checks.items():
        qs = [r for r in rows if "query" in r]
        ok = sum(1 for r in qs if not r["error"])
        n, d = scan_share(rows)
        w = next((r for r in rows if "target" in r), None)
        crashed = any(r.get("crashed") for r in rows)
        err = next((r["error"] for r in qs if r["error"]), None) or (w or {}).get("error") or ("process crashed" if crashed else "")
        wtxt = "-" if not w else ("failed" if w["error"] else ("native" if w.get("plan_native") or label.startswith("sail") else "Spark") + f", {w['seconds']}s")
        if label.startswith("sail"):  # the whole engine is native; there is no JVM plan to count
            n, d = (len(qs), len(qs)) if ok else (0, len(qs))
        lines.append(f"| {label} | {ok}/{len(qs) or 3} | {n}/{d} | {wtxt} | {(err or '').replace('|', '/')[:160]} |")
        check_ok[label] = {"ok": ok == len(qs) == 3 and not crashed, "native_scans": n, "scans": d}
    lines.append("")
    if any(l.startswith("sail") for l in checks):
        lines += ["Sail is a whole engine on DataFusion behind Spark Connect, so every operator is native; its "
                  "Native scans column counts the queries that ran.", ""]

    grants = {}
    for r in load_lines(raw / "grants.jsonl"):
        grants.setdefault(r["label"], []).append(r)
    if grants:
        lines += ["## Per-user grants with the engine on", "",
                  "peter may read `tpch` and write `peter_ws`, not `tpch_write`; anna may do neither, nor read "
                  "a data file around the catalog. A cell is the outcome, ✗ when it is not the expected one. `comet-vended` is "
                  "Comet without the lab's credential bridge.", ""]
        cols = [(i, a) for i in ("peter", "anna") for a in [x[0] for x in GRANT_TESTS[i]]]
        lines.append("| Run | " + " | ".join(f"{i}: {a}" for i, a in cols) + " | Native scans in peter's read | All as expected |")
        lines.append("|---|" + "---|" * (len(cols) + 2))
        for label, rows in grants.items():
            got = {(r["identity"], r["action"]): r for r in rows if "action" in r}
            cells = []
            for c in cols:
                r = got.get(c)
                cells.append("-" if not r else r["outcome"] + ("" if r["pass"] else " ✗"))
            all_ok = len(got) == len(cols) and all(r["pass"] for r in got.values()) and not any(r.get("crashed") for r in rows)
            p = got.get(("peter", "read tpch"), {})
            ns = "all" if label.startswith("sail") else f"{p['native_scans']}/{p['scans']}" if "scans" in p else "-"
            lines.append(f"| {label} | " + " | ".join(cells) + f" | {ns} | {'yes' if all_ok else 'no'} |")
            grants[label] = {"all_as_expected": all_ok,
                             "unexpected": [f"{i}: {a}: {got[(i, a)]['outcome']} ({(got[(i, a)].get('error') or '')[:120]})"
                                            for i, a in cols if (i, a) in got and not got[(i, a)]["pass"]]}
        lines.append("")

    scores = {}
    if ref:
        first = next(iter(ref["q"].values()))
        timed, warm = len(first["times"]), len(first.get("warmup", []))
        lines += [f"## TPC-H, all 22 queries (median of {timed} timed runs after {warm} warm-up, seconds)", ""]
        labels = [l for l in perf if perf[l]]
        lines.append("| Query | " + " | ".join(labels) + " |")
        lines.append("|---|" + "---|" * len(labels))
        for q in sorted(ref["q"]):
            cells = []
            for l in labels:
                r = perf[l]["q"].get(q)
                if not r or r["error"]:
                    cells.append("error")
                else:
                    mark = "" if l == REF or r.get("digest") == ref["q"][q].get("digest") else " ≠"
                    cells.append(f"{r['seconds']:.1f}{mark}")
            lines.append(f"| Q{q} | " + " | ".join(cells) + " |")
        lines += ["", "≠ = result differs from plain Spark (order-insensitive digest, floats rounded to 2 places). The times "
                  "are rounded here; the totals and speed-ups below use the unrounded ones. Every single run, "
                  "warm-ups included, is in `raw/perf-*.jsonl`.", ""]

        lines += ["## Summary", "", "| Run | OK | Total s (queries all runs finished) | Speed-up, total | Speed-up, median query | "
                  "Speed-up, total, vs Spark with ANSI off | Spread between runs | Native operators | Results ≠ Spark | Write lineitem (INSERT, once) |", "|" + "---|" * 10]
        common = [q for q in ref["q"] if all(perf[l]["q"].get(q) and not perf[l]["q"][q]["error"] for l in labels)]
        for l in labels:
            run = perf[l]
            ok = sum(1 for r in run["q"].values() if not r["error"])
            tot = sum(run["q"][q]["seconds"] for q in common)
            reft = sum(ref["q"][q]["seconds"] for q in common)
            ups = [ref["q"][q]["seconds"] / run["q"][q]["seconds"] for q in common if run["q"][q]["seconds"]]
            med = statistics.median(ups) if ups else 0
            diff = sum(1 for q in common if run["q"][q].get("digest") != ref["q"][q].get("digest"))
            w = run["write"] or {}
            wt = "failed" if w.get("error") or not w else f"{w['seconds']}s" + (" native" if w.get("plan_native") or l.startswith("sail") else "")
            sh = 1.0 if l.startswith("sail") else share(run)
            off = perf.get(REF + "-ansioff")
            no_ansi = not next(iter(run["q"].values()))["ansi"]
            vs_off = sum(off["q"][q]["seconds"] for q in common) / tot if off and no_ansi and tot else None
            spread = statistics.median(max(r["times"]) / min(r["times"]) - 1 for r in (run["q"][q] for q in common)) if common else 0
            lines.append(f"| {l} | {ok}/{len(run['q'])} | {tot:.1f} | {reft / tot if tot else 0:.2f}x | {med:.2f}x | "
                         f"{f'{vs_off:.2f}x' if vs_off else '-'} | {spread:.0%} | "
                         f"{sh:.0%} | {diff} | {wt} |")
            n = sum(r["native_scans"] for r in run["q"].values())
            d = sum(r["scans"] for r in run["q"].values())
            if l.startswith("sail"):
                n = d = ok
            ref_w = (ref["write"] or {}).get("seconds")
            scores[l] = {
                "ok": ok, "of": len(run["q"]), "speedup_median": round(med, 2), "speedup_total": round(reft / tot, 2) if tot else None,
                "speedup_total_vs_ansi_off": round(vs_off, 2) if vs_off else None, "spread": round(spread, 3),
                "native_share": round(sh, 2), "native_scans": n, "scans": d, "results_differ": diff,
                "write_s": w.get("seconds"), "write_ratio": round(ref_w / w["seconds"], 2) if ref_w and w.get("seconds") else None,
                "W1": 3 if diff == 0 and ok == len(run["q"]) else (1 if diff <= 2 else 0),
                "W2": 3 if sh >= 0.7 else 2 if sh >= 0.5 else 1 if sh >= 0.3 else 0,
                "P1": 3 if med >= 1.5 else 2 if med >= 1.2 else 1 if med >= 1.0 else 0,
                "F1": 3 if d and n == d else (1 if n else 0),
            }
            if scores[l]["write_ratio"] is not None:
                r = scores[l]["write_ratio"]
                scores[l]["P3"] = 3 if r >= 1.2 else 2 if r >= 1.0 else 1 if r >= 0.8 else 0
        lines += ["", f"Speed-ups are against `{REF}`, over the {len(common)} queries every run finished. Gluten "
                  "needs ANSI mode off, so it is also compared with plain Spark with ANSI off. Spread: how much slower the "
                  "slowest timed run of a query was than its fastest, for the median query.", ""]
    if ref and common and all(perf[l]["q"][q].get("usage") for l in labels for q in common):
        lines += ["## Resource usage", "",
                  "The whole engine container, from the kernel's counters. Queries: the median run of each of the "
                  f"{len(common)} queries. Write: the INSERT of lineitem.", "",
                  "| Run | CPU time, queries | vs Spark | CPU cores in use (avg) | Peak memory, queries | Local disk written | "
                  "Read over the network | CPU time, write | Peak memory, write |", "|---|" + "---|" * 8]
        ref_cpu = sum(ref["q"][q]["usage"]["cpu_s"] for q in common)
        for l in labels:
            us = [perf[l]["q"][q]["usage"] for q in common]
            cpu, disk, net = (sum(u[k] for u in us) for k in ("cpu_s", "disk_mb", "net_read_mb"))
            peak, secs = max(u["peak_mb"] for u in us), sum(perf[l]["q"][q]["seconds"] for q in common)
            wu = (perf[l]["write"] or {}).get("usage")
            lines.append(f"| {l} | {cpu:.0f} s | {cpu / ref_cpu:.0%} | {cpu / secs:.1f} | {peak / 1024:.1f} GB | {disk / 1024:.1f} GB | "
                         f"{net / 1024:.1f} GB | " + (f"{wu['cpu_s']:.0f} s | {wu['peak_mb'] / 1024:.1f} GB |" if wu else "- | - |"))
            scores[l]["usage"] = {"cpu_s": round(cpu, 1), "cpu_vs_spark": round(cpu / ref_cpu, 2), "peak_mb": peak,
                                  "disk_mb": round(disk), "net_read_mb": round(net), "write": wu}
        lines += ["", "Peak memory is heap and off-heap memory the engine really touched, without the page cache. It depends on "
                  "the settings: plain Spark gets an 8 GB heap, Comet and Gluten 3 GB of heap and 6 GB off-heap, and Sail "
                  "manages its own memory. A JVM keeps memory it has used, so read it as the size the container needs, "
                  "not as the least the engine can run with.", ""]
    lines += ["## Notes", "",
              "- Gluten with ANSI mode on (Spark 4's default) runs the whole job on Spark: 0 native operators.",
              "- Gluten 1.8.0 with vended credentials: the Iceberg scans go back to Spark, which uses the user's own "
              "credentials, and only the operators after the scan run native. Its native Iceberg write doesn't fall "
              "back and fails; `spark.gluten.sql.columnar.iceberg.enableNativeWrite=false` gives the write back to "
              "Spark (the `gluten-vended-sparkwrite` run).",
              "- In the `static` Gluten runs the catalog is asked for remote signing, so it vends no keys: any S3 key in "
              "Iceberg's FileIO makes Gluten 1.8.0 drop its native scan. Velox reads with the static `fs.s3a` key.",
              "- Lakekeeper gives table metadata to anyone with `describe`; the `select` grant is enforced when it vends "
              "storage credentials. A session holding a static key can go around that grant: with Sail 0.8.0 anna reads "
              "the table itself, and with static-key Gluten the table is denied but its data files can be read "
              "directly. Every run with only vended credentials keeps the grant.",
              "- Sail 0.8.0 places a new table at `<warehouse>/<table name>/` and refuses a path that already holds "
              "files, so re-creating a dropped table's name fails while the catalog still keeps its files. The lab "
              "uses a new name each run.",
              "- One machine, `local[N]` with the engine container's CPUs (Sail: as many task slots), same data for all.", ""]
    lines += extra_section(raw / "connect", "## Through Spark Connect", CONNECT)
    lines += extra_section(raw / "k8s", "## On Kubernetes", K8S)

    # S1: does the engine read natively with nothing but the catalog's vended credentials?
    def s1(plain, extended):
        if check_ok.get(plain, {}).get("ok") and check_ok[plain]["native_scans"]:
            return 3
        if extended and check_ok.get(extended, {}).get("ok") and check_ok[extended]["native_scans"]:
            return 2
        return 0
    lab = {"comet": {"S1": s1("comet-vended", "comet-vended-bridge")}, "gluten": {"S1": s1("gluten-vended", "gluten-vended-ansioff")},
           "sail": {"S1": s1("sail-vended", None), "S1_note": "Sail 0.8.0 has no vended credentials; tested as sail-static"}}
    # W3: works with production settings (ANSI on, Spark 4's default)?
    for eng, on, off in (("gluten", "gluten-static", "gluten-static-ansioff"),):
        a, b = check_ok.get(on, {}), check_ok.get(off, {})
        lab[eng]["W3_note"] = f"native scans with ANSI on: {a.get('native_scans')}/{a.get('scans')}, off: {b.get('native_scans')}/{b.get('scans')}"
    lab["checks"] = check_ok
    lab["grants"] = grants
    lab["perf"] = scores
    (ROOT / "lab-scores.json").write_text(json.dumps(lab, indent=1) + "\n")
    (ROOT / "REPORT.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    print(json.dumps({k: v for k, v in lab.items() if k != "checks"}, indent=1))


if __name__ == "__main__":
    main()
