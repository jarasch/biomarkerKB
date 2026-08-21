#!/usr/bin/env python3
"""Post-processing: collapse duplicate :Gene nodes onto the canonical NCBI gene.

The Data Importer model (load_importer.py) MERGEs :Gene by
`assessed_biomarker_entity_id`. For civic/cgi that id is `NCBI:<n>`, but for
clinvar/gwas it is a dbSNP accession (`dbSNP:rs…`), so the SAME gene symbol ends
up split across many :Gene nodes (e.g. BRCA2 -> one NCBI:675 node plus ~11k
dbSNP-keyed nodes, all name='BRCA2').

This merges every non-NCBI :Gene that shares a `name` with an `NCBI:*` :Gene
INTO that NCBI node, moving its relationships (ASSESSES, and any others) and
then deleting the duplicate. The NCBI node keeps its name.

If a gene name maps to MORE THAN ONE `NCBI:*` node, those NCBI nodes are merged
together too and the survivor's `id` becomes the sorted, comma-separated list of
their ids (e.g. "NCBI:1956,NCBI:2064"). Non-NCBI (dbSNP) ids are discarded with
their nodes.

Faithful to the intended query:

    MATCH (g:Gene), (g1:Gene)-[r:ASSESSES]-(b:Biomarker)
    WHERE g.id STARTS WITH "NCBI" AND NOT g1.id STARTS WITH "NCBI"
      AND g.name = g1.name
    MERGE (g)-[r2:ASSESSES]-(b)
    DETACH DELETE g1

...but corrected (MERGE needs a *direction*: (b)-[:ASSESSES]->(g)) and batched
so it stays under Aura's per-transaction memory limit. Uses
apoc.refactor.mergeNodes so ALL of the duplicate's relationships move, not just
ASSESSES.

Usage:
    python3 post_merge_genes.py            # count, then merge
    python3 post_merge_genes.py --dry-run  # count only, no writes
"""

import argparse
import time

from db import NEO4J_DATABASE, get_driver

# How many non-NCBI genes have an NCBI twin, and how many names carry more than
# one NCBI node (those get their ids comma-joined in phase 1).
COUNT_Q = """
MATCH (g:Gene) WHERE g.name IS NOT NULL AND g.name <> ''
WITH g.name AS name,
     size([x IN collect(g) WHERE x.id STARTS WITH 'NCBI'])     AS ncbi,
     size([x IN collect(g) WHERE NOT x.id STARTS WITH 'NCBI']) AS others
RETURN
  sum(CASE WHEN ncbi > 0 THEN others ELSE 0 END) AS duplicates,
  sum(CASE WHEN ncbi > 0 AND (others > 0 OR ncbi > 1) THEN 1 ELSE 0 END) AS names,
  sum(CASE WHEN ncbi > 1 THEN 1 ELSE 0 END) AS multi_ncbi_names
"""

# Phase 1: names with >1 NCBI node -> merge those NCBI nodes and record the
# sorted, comma-joined NCBI ids as the survivor's id. batchSize 1 keeps each
# (potentially large) group in its own transaction.
COMBINE_NCBI_Q = """
CALL apoc.periodic.iterate(
  'MATCH (g:Gene)
   WHERE g.id STARTS WITH "NCBI" AND g.name IS NOT NULL AND g.name <> ""
   WITH g.name AS name, collect(g) AS ncbi
   WHERE size(ncbi) > 1
   RETURN ncbi',
  'WITH ncbi, apoc.text.join(apoc.coll.sort([n IN ncbi | n.id]), ",") AS merged_id
   CALL apoc.refactor.mergeNodes(ncbi, {properties:"discard", mergeRels:true})
   YIELD node
   SET node.id = merged_id
   RETURN node',
  {batchSize: 1, parallel: false}
)
YIELD batches, total, errorMessages
RETURN batches, total, errorMessages
"""

# Phase 2: fold each non-NCBI :Gene into the (now single) NCBI node of the same
# name. Pairwise so each op moves only that duplicate's few edges; batched 100
# per txn. properties:'discard' keeps the NCBI survivor's props; mergeRels:true
# dedups edges.
MERGE_Q = """
CALL apoc.periodic.iterate(
  'MATCH (g:Gene)  WHERE g.id STARTS WITH "NCBI" AND g.name IS NOT NULL AND g.name <> ""
   MATCH (g1:Gene) WHERE NOT g1.id STARTS WITH "NCBI" AND g1.name = g.name
   RETURN g, g1',
  'CALL apoc.refactor.mergeNodes([g, g1], {properties:"discard", mergeRels:true})
   YIELD node RETURN node',
  {batchSize: 100, parallel: false}
)
YIELD batches, total, errorMessages
RETURN batches, total, errorMessages
"""


def _run(session, query):
    start = time.time()
    res = session.run(query).single()
    if res["errorMessages"]:
        print(f"  WARNING errorMessages: {res['errorMessages']}")
    return res["total"], res["batches"], time.time() - start


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true",
                    help="only report how many duplicate genes would be merged")
    args = ap.parse_args()

    with get_driver() as driver:
        driver.verify_connectivity()
        with driver.session(database=NEO4J_DATABASE) as session:
            rec = session.run(COUNT_Q).single()
            print(f"Non-NCBI :Gene nodes with an NCBI twin: {rec['duplicates']:,} "
                  f"across {rec['names']:,} gene names "
                  f"({rec['multi_ncbi_names']:,} names have >1 NCBI node)")
            if args.dry_run or rec["names"] == 0:
                if rec["names"] == 0:
                    print("Nothing to merge.")
                return

            # session.run (auto-commit): apoc.periodic.iterate manages its own
            # inner transactions and must not run inside a managed txn.
            print("Phase 1: combining multi-NCBI names (comma-joining ids) ...")
            total, batches, secs = _run(session, COMBINE_NCBI_Q)
            print(f"  combined {total:,} name-groups in {batches:,} batches, {secs:.1f}s")

            print("Phase 2: folding non-NCBI duplicates into the NCBI node ...")
            total, batches, secs = _run(session, MERGE_Q)
            print(f"  merged {total:,} node-pairs in {batches:,} batches, {secs:.1f}s")

            rec = session.run(COUNT_Q).single()
            print(f"Remaining duplicates: {rec['duplicates']:,}")
    print("Done.")


if __name__ == "__main__":
    main()
