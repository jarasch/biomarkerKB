#!/usr/bin/env python3
"""Load the clinical role of each biomarker as :Role nodes.

`best_biomarker_role` is the most decision-relevant column in the BiomarkerKB
TSVs (is a marker diagnostic, prognostic, predictive, a risk factor, …) and the
Data Importer model dropped it. This adds it to the existing graph:

    (:Biomarker)-[:HAS_ROLE]->(:Role {name})

Same model and rel type as load_graph.py, whose `role_name` uniqueness
constraint on :Role(name) is already in place.

Source is `masterlist.tsv` — it is the backbone containing every biomarker_id
across all datasets, so one pass covers whatever subset is currently loaded.
Biomarkers are MATCHed, never MERGEd, so this only annotates biomarkers that
already exist; rows for datasets that were never loaded are silently skipped
(and counted). Multi-valued cells ("prognostic;risk") become one edge per role,
so order variants ("prognostic;diagnostic" vs "diagnostic;prognostic") collapse
onto the same two nodes. Idempotent: re-running MERGEs nothing new.

Usage:
    python3 load_roles.py                      # data/masterlist.tsv
    python3 load_roles.py --dry-run            # parse + report, no writes
    python3 load_roles.py data/biomarkers_civic.tsv
"""

import argparse
import csv
import collections
import time

from db import NEO4J_DATABASE, get_driver

BATCH = 10000
csv.field_size_limit(2**31 - 1)

ROLE_CONSTRAINT = ("CREATE CONSTRAINT role_name IF NOT EXISTS "
                   "FOR (n:Role) REQUIRE n.name IS UNIQUE")

ROLE_NODES_Q = """
    UNWIND $roles AS role
    MERGE (:Role {name: role})
"""

HAS_ROLE_Q = """
    UNWIND $rows AS row
    MATCH (b:Biomarker {id: row.id})
    UNWIND row.roles AS role
    MATCH (r:Role {name: role})
    MERGE (b)-[:HAS_ROLE]->(r)
    RETURN count(DISTINCT b) AS matched
"""


def parse_roles(path):
    """biomarker_id -> set of normalised role names (empty cells dropped)."""
    per_biomarker = collections.defaultdict(set)
    rows = 0
    no_role = set()
    with open(path, newline="", encoding="utf-8", errors="replace") as fh:
        for row in csv.DictReader(fh, delimiter="\t"):
            rows += 1
            bid = (row.get("biomarker_id") or "").strip()
            if not bid:
                continue
            roles = {r.strip().lower()
                     for r in (row.get("best_biomarker_role") or "").split(";")
                     if r.strip()}
            if roles:
                per_biomarker[bid] |= roles
            else:
                no_role.add(bid)
    return per_biomarker, rows, no_role - set(per_biomarker)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("tsv", nargs="?", default="data/masterlist.tsv",
                    help="source TSV (default: data/masterlist.tsv)")
    ap.add_argument("--dry-run", action="store_true",
                    help="parse and report what would be written, then exit")
    args = ap.parse_args()

    per_biomarker, n_rows, no_role = parse_roles(args.tsv)
    role_counts = collections.Counter(r for rs in per_biomarker.values() for r in rs)
    edges = sum(len(rs) for rs in per_biomarker.values())
    print(f"{args.tsv}: {n_rows:,} rows -> {len(per_biomarker):,} biomarkers with a role, "
          f"{edges:,} biomarker-role pairs, {len(no_role):,} biomarkers with none")
    print(f"  {len(role_counts)} distinct roles: "
          + ", ".join(f"{r} {c:,}" for r, c in role_counts.most_common()))
    multi = sum(1 for rs in per_biomarker.values() if len(rs) > 1)
    print(f"  {multi:,} biomarkers carry more than one role")
    if args.dry_run:
        print("Dry run: nothing written.")
        return

    rows = [{"id": bid, "roles": sorted(rs)} for bid, rs in per_biomarker.items()]
    with get_driver() as driver:
        driver.verify_connectivity()
        driver.execute_query(ROLE_CONSTRAINT, database_=NEO4J_DATABASE)
        driver.execute_query(ROLE_NODES_Q, {"roles": sorted(role_counts)},
                             database_=NEO4J_DATABASE)
        print(f"  Role nodes           {len(role_counts):>7,}")

        start, matched = time.time(), 0
        for i in range(0, len(rows), BATCH):
            recs, _, _ = driver.execute_query(HAS_ROLE_Q, {"rows": rows[i:i + BATCH]},
                                              database_=NEO4J_DATABASE)
            matched += recs[0]["matched"] if recs else 0
        print(f"  HAS_ROLE rels        {len(rows):>7,} biomarkers in "
              f"{time.time() - start:.1f}s "
              f"({matched:,} matched in graph, {len(rows) - matched:,} not loaded)")

        recs, _, _ = driver.execute_query(
            "MATCH (r:Role) RETURN r.name AS role, count{(r)<-[:HAS_ROLE]-()} AS biomarkers "
            "ORDER BY biomarkers DESC", database_=NEO4J_DATABASE)
        print("In the graph:")
        for rec in recs:
            print(f"  {rec['role']:<12} {rec['biomarkers']:>7,}")
    print("Done.")


if __name__ == "__main__":
    main()
