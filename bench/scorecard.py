"""results/scorecard.json -> results/SCORECARD.md: the filled scorecard, with its weights and totals.

The scores are judgements from evidence (the lab here, the platform's own tests, the projects'
docs); each one says where it comes from. Blank = not tested, which counts as 0.
"""

import json
import sys
from pathlib import Path

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent / "results"

# The scorecard template: id, area, criterion, weight (they add up to 100).
CRITERIA = [
    ("S1", "Security", "Native reads use the caller's own credentials", 8),
    ("S2", "Security", "Credentials refresh in long sessions", 4),
    ("S3", "Security", "No silent fallback to a broader identity", 5),
    ("S4", "Security", "Native writes keep the same permissions", 4),
    ("S5", "Security", "Lineage and audit stay the same", 4),
    ("F1", "Format & catalog", "Native reads of your table format and version", 5),
    ("F2", "Format & catalog", "Row-level deletes and updates", 4),
    ("F3", "Format & catalog", "Native writes are correct", 4),
    ("F4", "Format & catalog", "Works with your catalog", 3),
    ("F5", "Format & catalog", "Works with your object storage", 4),
    ("W1", "Workload & correctness", "Same results as plain Spark", 6),
    ("W2", "Workload & correctness", "Share of each job that runs native", 5),
    ("W3", "Workload & correctness", "Works with your Spark settings", 4),
    ("W4", "Workload & correctness", "Your hard parts", 5),
    ("P1", "Performance & cost", "Speed on your job shapes", 6),
    ("P2", "Performance & cost", "Cost per job", 5),
    ("P3", "Performance & cost", "Writes and shuffle", 4),
    ("D1", "Dev-to-prod", "Same engine in notebooks and pipelines", 4),
    ("D2", "Dev-to-prod", "Works in your notebook path", 4),
    ("O1", "Operations", "Keeps up with Spark and format releases", 2),
    ("O2", "Operations", "Easy to turn off", 2),
    ("O3", "Operations", "Visible fallbacks and metrics", 2),
    ("O4", "Operations", "Tuning effort", 1),
    ("H1", "Project & lock-in", "License and lock-in", 3),
    ("H2", "Project & lock-in", "Community and support", 2),
]
GATES = {
    "G1": "Runs on your Spark version and deployment",
    "G2": "Reads your table format through your catalog at all",
    "G3": "On the per-user path (notebooks): runs natively with the user's own vended credentials, "
          "and a user can't read a table they have no grant on",
    "G4": "Same results as plain Spark on your critical jobs",
    "G5": "Can be turned off with one setting",
}


def cell(text):
    return str(text).replace("|", "/")


def main():
    d = json.loads((ROOT / "scorecard.json").read_text())
    cands = d["candidates"]
    scores = {row[0]: row[1:] for row in d["scores"]}
    assert list(scores) == [c[0] for c in CRITERIA] and sum(c[3] for c in CRITERIA) == 100

    def total(i):
        return sum(w * (scores[cid][i][0] or 0) for cid, _, _, w in CRITERIA) / 300

    def gate_state(i):
        g = [row[1 + i][0] for row in d["gates"]]
        return "fails a gate" if "Fail" in g else "all gates passed" if g.count("Pass") == len(g) else "gates not done"

    out = ["# Scorecard: filled for this platform", "", d["note"], "",
           "The empty template and how to use it: the [Spark Accelerator Scorecard](https://thanhenc.gumroad.com/l/spark-accelerator-scorecard) spreadsheet (Scorecard, "
           "Gates and Guide sheets). Scores: 3 = works out of the box, tested; 2 = works with a small, "
           "supported extension, tested; 1 = partly, or with a heavy workaround; 0 = doesn't work; blank = not "
           "tested (counts as 0).", "",
           "## Result", "", "| | " + " | ".join(cands) + " |", "|---|" + "---|" * len(cands),
           "| Gates | " + " | ".join(gate_state(i) for i in range(len(cands))) + " |",
           "| Weighted score | " + " | ".join(f"{total(i):.0%}" for i in range(len(cands))) + " |",
           "| Not tested | " + " | ".join(str(sum(1 for c in CRITERIA if scores[c[0]][i][0] is None))
                                         for i in range(len(cands))) + " |", "",
           "## Gates (must pass before scores count)", "",
           "| Gate | " + " | ".join(cands) + " |", "|---|" + "---|" * len(cands)]
    for row in d["gates"]:
        out.append(f"| **{row[0]}** {GATES[row[0]]} | " + " | ".join(f"**{r[0]}**: {cell(r[1])}" for r in row[1:]) + " |")
    out += ["", "## Scores", "", "| ID | Criterion | Weight | " + " | ".join(cands) + " |",
            "|---|---|---|" + "---|" * len(cands)]
    for cid, area, name, w in CRITERIA:
        cells = [f"**{'–' if s is None else s}** {cell(e)}" for s, e in scores[cid]]
        out.append(f"| {cid} | {name} | {w} | " + " | ".join(cells) + " |")
    out += ["", "Measured numbers behind the lab scores: [REPORT.md](REPORT.md).", ""]
    (ROOT / "SCORECARD.md").write_text("\n".join(out))
    print("SCORECARD.md: " + ", ".join(f"{c} {total(i):.0%} ({gate_state(i)})" for i, c in enumerate(cands)))


if __name__ == "__main__":
    main()
