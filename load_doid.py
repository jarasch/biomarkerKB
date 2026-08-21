#!/usr/bin/env python3
"""Load data/doid.obo into Neo4j, consistent with the Data Importer model.

Aura blocks file:// LOAD CSV and the Data Importer only reads tabular files, so
this parses the OBO client-side (reusing load_graph.parse_doid_obo) and MERGEs
using the same conventions as load_importer.py:

    (:DOID {id, name, definition, synonyms, subsets, alt_ids, comment,
            creation_date, is_obsolete, pubmed_ids})     # keyed by id
    (:DOID)-[:IS_A]->(:DOID)                              # from each is_a line
    (:DOID)-[:REFERENCES]->(:Xref {name})                # xrefs -> name-keyed Xref

Key importer-consistency choices vs the older load_graph --doid step:
  * :Xref nodes are keyed by `name` (matching the biomarker :Xref {name=evidence_source}),
    NOT by `id`; the DOID xref string (e.g. "GARD:8468") is stored as `name`.
  * the DOID -> Xref edge is :REFERENCES (the importer's only ->Xref relationship),
    not :XREF.
  * the xref list is represented only as :Xref nodes (not also a list property).

A DOID term whose id already exists as a :Condition (from the biomarker loads)
gets the :DOID label + properties added to that node, so the ontology sits on the
existing disease node; ontology-only terms become standalone :DOID nodes.
"""

import time

from db import NEO4J_DATABASE, get_driver
from load_graph import DOID, parse_doid_obo

BATCH = 5000

DDL = [
    "CREATE CONSTRAINT doid_id IF NOT EXISTS FOR (n:DOID) REQUIRE n.id IS UNIQUE",
    "CREATE INDEX name_DOID IF NOT EXISTS FOR (n:DOID) ON (n.name)",
    "CREATE INDEX name_Xref IF NOT EXISTS FOR (n:Xref) ON (n.name)",
]

NODE_Q = """
UNWIND $rows AS row
OPTIONAL MATCH (c:Condition {id: row.id})
FOREACH (_ IN CASE WHEN c IS NULL THEN [1] ELSE [] END |
  MERGE (n:DOID {id: row.id}) SET n += row.props, n.name = row.name)
FOREACH (_ IN CASE WHEN c IS NOT NULL THEN [1] ELSE [] END |
  SET c:DOID, c += row.props, c.name = coalesce(c.name, row.name))
"""

ISA_Q = """
UNWIND $rows AS row
MATCH (c:DOID {id: row.child})
MATCH (p:DOID {id: row.parent})
MERGE (c)-[:IS_A]->(p)
"""

XREF_Q = """
UNWIND $rows AS row
MATCH (d:DOID {id: row.doid})
MERGE (x:Xref {name: row.xref})
MERGE (d)-[:REFERENCES]->(x)
"""


def _run(driver, query, rows, label):
    start = time.time()
    for i in range(0, len(rows), BATCH):
        driver.execute_query(query, {"rows": rows[i:i + BATCH]},
                             database_=NEO4J_DATABASE)
    print(f"  {label:<16} {len(rows):>7,} in {time.time() - start:.1f}s")


def main():
    term_rows, pairs = parse_doid_obo(DOID)
    # xrefs are normalised to :Xref nodes, not kept as a list property.
    xref_rows = [{"doid": t["id"], "xref": x}
                 for t in term_rows for x in t["props"].get("xrefs", [])]
    for t in term_rows:
        t["props"].pop("xrefs", None)
    print(f"Parsed {len(term_rows):,} DOID terms, {len(pairs):,} is_a edges, "
          f"{len(xref_rows):,} xref links")

    with get_driver() as driver:
        driver.verify_connectivity()
        print("Creating constraints/indexes ...")
        for stmt in DDL:
            driver.execute_query(stmt, database_=NEO4J_DATABASE)
        _run(driver, NODE_Q, term_rows, "DOID nodes")
        _run(driver, ISA_Q, pairs, "IS_A rels")
        _run(driver, XREF_Q, xref_rows, "REFERENCES rels")
    print("Done.")


if __name__ == "__main__":
    main()
