"""results/raw/*.jsonl -> results/REPORT.md and results/lab-scores.json.

    python3 bench/report.py [results]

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
        elif "total_best_s" in r:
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
                  "a data file around the catalog. A cell is the outcome, ✗ when it is not the expected one.", ""]
        cols = [(i, a) for i in ("peter", "anna") for a in [x[0] for x in GRANT_TESTS[i]]]
        lines.append("| Run | " + " | ".join(f"{i}: {a}" for i, a in cols) + " | All as expected |")
        lines.append("|---|" + "---|" * (len(cols) + 1))
        for label, rows in grants.items():
            got = {(r["identity"], r["action"]): r for r in rows if "action" in r}
            cells = []
            for c in cols:
                r = got.get(c)
                cells.append("-" if not r else r["outcome"] + ("" if r["pass"] else " ✗"))
            all_ok = len(got) == len(cols) and all(r["pass"] for r in got.values()) and not any(r.get("crashed") for r in rows)
            lines.append(f"| {label} | " + " | ".join(cells) + f" | {'yes' if all_ok else 'no'} |")
            grants[label] = {"all_as_expected": all_ok,
                             "unexpected": [f"{i}: {a}: {got[(i, a)]['outcome']} ({(got[(i, a)].get('error') or '')[:120]})"
                                            for i, a in cols if (i, a) in got and not got[(i, a)]["pass"]]}
        lines.append("")

    scores = {}
    if ref:
        lines += ["## TPC-H, all 22 queries (best of the runs, seconds)", ""]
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
                    cells.append(f"{r['best']:.1f}{mark}")
            lines.append(f"| Q{q} | " + " | ".join(cells) + " |")
        lines += ["", "≠ = result differs from plain Spark (order-insensitive digest, floats rounded to 2 places).", ""]

        lines += ["## Summary", "", "| Run | OK | Total s (queries all runs finished) | Speed-up, total | Speed-up, median query | "
                  "Native operators | Results ≠ Spark | CTAS lineitem |", "|---|---|---|---|---|---|---|---|"]
        common = [q for q in ref["q"] if all(perf[l]["q"].get(q) and not perf[l]["q"][q]["error"] for l in labels)]
        for l in labels:
            run = perf[l]
            ok = sum(1 for r in run["q"].values() if not r["error"])
            tot = sum(run["q"][q]["best"] for q in common)
            reft = sum(ref["q"][q]["best"] for q in common)
            ups = [ref["q"][q]["best"] / run["q"][q]["best"] for q in common if run["q"][q]["best"]]
            med = statistics.median(ups) if ups else 0
            diff = sum(1 for q in common if run["q"][q].get("digest") != ref["q"][q].get("digest"))
            w = run["write"] or {}
            wt = "failed" if w.get("error") or not w else f"{w['seconds']}s" + (" native" if w.get("plan_native") or l.startswith("sail") else "")
            sh = 1.0 if l.startswith("sail") else share(run)
            lines.append(f"| {l} | {ok}/{len(run['q'])} | {tot:.1f} | {reft / tot if tot else 0:.2f}x | {med:.2f}x | "
                         f"{sh:.0%} | {diff} | {wt} |")
            n = sum(r["native_scans"] for r in run["q"].values())
            d = sum(r["scans"] for r in run["q"].values())
            if l.startswith("sail"):
                n = d = ok
            ref_w = (ref["write"] or {}).get("seconds")
            scores[l] = {
                "ok": ok, "of": len(run["q"]), "speedup_median": round(med, 2), "speedup_total": round(reft / tot, 2) if tot else None,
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
        lines += ["", f"Speed-ups are against `{REF}`, over the {len(common)} queries every run finished.", ""]
    if ref and common and all(perf[l]["q"][q].get("usage") for l in labels for q in common):
        lines += ["## Resource usage", "",
                  "The whole engine container, from the kernel's counters. Queries: the best run of each of the "
                  f"{len(common)} queries. Write: the INSERT of lineitem.", "",
                  "| Run | CPU time, queries | vs Spark | CPU cores in use (avg) | Peak memory, queries | Local disk written | "
                  "Read over the network | CPU time, write | Peak memory, write |", "|---|" + "---|" * 8]
        ref_cpu = sum(ref["q"][q]["usage"]["cpu_s"] for q in common)
        for l in labels:
            us = [perf[l]["q"][q]["usage"] for q in common]
            cpu, disk, net = (sum(u[k] for u in us) for k in ("cpu_s", "disk_mb", "net_read_mb"))
            peak, secs = max(u["peak_mb"] for u in us), sum(perf[l]["q"][q]["best"] for q in common)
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
              "- One machine, `local[8]` (Sail: 8 task slots), 12 GB for the engine container, same data for all.", ""]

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
