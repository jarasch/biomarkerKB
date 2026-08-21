#!/usr/bin/env python3
"""Load publications and MeSH terms fetched by fetch_pubmed.py into Neo4j.

Model:

    (:Publication {pmid, title, abstract, year, doi})
        -[:HAS_MESH_TERM {major_topic, qualifier_ids}]->(:MeshTerm {id, name, type,
                                                          tree_numbers, publication_count})
    (:MeshTerm)-[:IS_A]->(:MeshTerm)

MeSH qualifiers ("Breast Neoplasms/genetics") use the same :MeshTerm label as
descriptors, told apart by `type` ('descriptor' | 'qualifier') -- ids are already
disjoint (D* vs Q*). Which qualifiers a given publication applied to a given
descriptor stays on the HAS_MESH_TERM relationship, so the pairing is not lost.
The IS_A hierarchy comes from NLM tree numbers (see build_mesh.py) and is a
poly-hierarchy: Breast Neoplasms IS_A both Breast Diseases and Neoplasms by Site.

The graph already carries a :Publication label on the 22,633 PubMed :Xref nodes
(keyed by the integer property `id`, wired to biomarkers via :REFERENCES), so by
default this script ENRICHES those existing nodes with pmid/title/abstract/year/doi
rather than creating a second, disconnected set. Pass --new-nodes to instead MERGE
standalone :Publication nodes keyed on pmid.

    python3 load_publications.py --dry-run     # counts only, no writes
    python3 load_publications.py               # enrich existing :Xref:Publication nodes
    python3 load_publications.py --new-nodes   # standalone :Publication nodes
    python3 load_publications.py --wipe-mesh   # drop MeshTerm nodes + rels first
"""

import argparse
import json
import os
import time

from db import NEO4J_DATABASE, get_driver

PUBS_JSON = os.path.join("data", "publications.json")
MESH_JSON = os.path.join("data", "mesh_terms.json")

BATCH_SIZE = 5000  # project convention; keeps each txn inside Aura's memory limit

CONSTRAINTS = (
    ("publication_pmid", "FOR (p:Publication) REQUIRE p.pmid IS UNIQUE"),
    ("mesh_id", "FOR (m:MeshTerm) REQUIRE m.id IS UNIQUE"),
)

# Enrich the :Publication nodes that already exist, matched on the integer `id`.
ENRICH_PUBS = """
UNWIND $rows AS row
MATCH (p:Publication {id: row.id})
SET p.pmid = row.pmid,
    p.title = row.title,
    p.abstract = row.abstract,
    p.year = row.year,
    p.doi = row.doi
RETURN count(p) AS matched
"""

MERGE_PUBS = """
UNWIND $rows AS row
MERGE (p:Publication {pmid: row.pmid})
SET p.title = row.title,
    p.abstract = row.abstract,
    p.year = row.year,
    p.doi = row.doi
RETURN count(p) AS matched
"""

MERGE_MESH = """
UNWIND $rows AS row
MERGE (m:MeshTerm {id: row.id})
SET m.name = row.name,
    m.type = row.type,
    m.tree_numbers = row.tree_numbers,
    m.publication_count = row.publication_count
RETURN count(m) AS matched
"""

# Tree-number derived hierarchy. IS_A matches the relationship type the DOID
# loader already uses for its ontology.
MERGE_HIERARCHY = """
UNWIND $rows AS row
MATCH (c:MeshTerm {id: row.child})
MATCH (p:MeshTerm {id: row.parent})
MERGE (c)-[:IS_A]->(p)
RETURN count(*) AS matched
"""

MERGE_LINKS = """
UNWIND $rows AS row
MATCH (p:Publication {pmid: row.pmid})
MATCH (m:MeshTerm {id: row.mesh_id})
MERGE (p)-[r:HAS_MESH_TERM]->(m)
SET r.major_topic = row.major_topic,
    r.qualifier_ids = row.qualifier_ids
RETURN count(*) AS matched
"""

# Aura batches DETACH DELETE by node, and 'Humans' alone has ~20k edges, so the
# relationships go first in their own batched transactions.
WIPE_MESH_RELS = """
MATCH (:Publication)-[r:HAS_MESH_TERM]->(:MeshTerm)
CALL { WITH r DELETE r } IN TRANSACTIONS OF 10000 ROWS
"""

WIPE_MESH_HIERARCHY = """
MATCH (:MeshTerm)-[r:IS_A]->(:MeshTerm)
CALL { WITH r DELETE r } IN TRANSACTIONS OF 10000 ROWS
"""

WIPE_MESH_NODES = """
MATCH (m:MeshTerm)
CALL { WITH m DETACH DELETE m } IN TRANSACTIONS OF 10000 ROWS
"""


def as_int(value):
    """PubMed years arrive as strings; keep them numeric so ranges work."""
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def load_json(path):
    if not os.path.exists(path):
        raise SystemExit(f"{path} not found -- run fetch_pubmed.py first")
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def run_batches(driver, cypher, rows, label):
    """Run cypher over rows in batches, reporting progress and matched counts."""
    matched = 0
    started = time.monotonic()
    total_batches = (len(rows) + BATCH_SIZE - 1) // BATCH_SIZE
    for n, i in enumerate(range(0, len(rows), BATCH_SIZE), 1):
        batch = rows[i : i + BATCH_SIZE]
        records, _, _ = driver.execute_query(
            cypher, {"rows": batch}, database_=NEO4J_DATABASE
        )
        matched += records[0]["matched"] if records else 0
        print(
            f"  {label}: batch {n}/{total_batches}  {matched}/{len(rows)} "
            f"({time.monotonic() - started:.0f}s)",
            flush=True,
        )
    return matched


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--publications", default=PUBS_JSON)
    ap.add_argument("--mesh", default=MESH_JSON)
    ap.add_argument(
        "--new-nodes",
        action="store_true",
        help="MERGE standalone :Publication nodes on pmid instead of enriching :Xref ones",
    )
    ap.add_argument(
        "--wipe-mesh",
        action="store_true",
        help="delete existing MeshTerm nodes and HAS_MESH_TERM rels before loading",
    )
    ap.add_argument("--skip-mesh", action="store_true", help="load publications only")
    ap.add_argument("--limit", type=int, help="only the first N publications (for testing)")
    ap.add_argument("--dry-run", action="store_true", help="report what would load, write nothing")
    args = ap.parse_args()

    pubs = load_json(args.publications)
    mesh = load_json(args.mesh)
    if args.limit:
        pubs = pubs[: args.limit]
        keep = {p["pmid"] for p in pubs}
        mesh = {
            **mesh,
            "annotations": [a for a in mesh["annotations"] if a["pmid"] in keep],
        }

    pub_rows = [
        {
            "pmid": p["pmid"],
            "id": as_int(p["pmid"]),
            "title": p.get("title"),
            "abstract": p.get("abstract"),
            "year": as_int(p.get("year")),
            "doi": p.get("doi"),
        }
        for p in pubs
        if as_int(p["pmid"]) is not None
    ]
    term_rows = [
        {
            "id": t["id"],
            "name": t["name"],
            "type": t.get("type"),
            "tree_numbers": t.get("tree_numbers") or [],
            "publication_count": t.get("publication_count", 0),
        }
        for t in mesh["terms"]
    ]
    hierarchy_rows = [
        {"child": e["child"], "parent": e["parent"]} for e in mesh.get("hierarchy") or []
    ]
    link_rows = [
        {
            "pmid": a["pmid"],
            "mesh_id": t["id"],
            "major_topic": t.get("major_topic", False),
            "qualifier_ids": t.get("qualifier_ids") or [],
        }
        for a in mesh["annotations"]
        for t in a["terms"]
    ]

    print(
        f"{len(pub_rows)} publications, {len(term_rows)} MeSH terms "
        f"({sum(1 for t in term_rows if t['type'] == 'qualifier')} qualifiers), "
        f"{len(hierarchy_rows)} IS_A rels, "
        f"{len(link_rows)} HAS_MESH_TERM rels to load\n"
        f"mode: {'MERGE standalone :Publication on pmid' if args.new_nodes else 'enrich existing :Publication on id'}"
    )
    if args.dry_run:
        print("dry run -- nothing written")
        return

    with get_driver() as driver:
        for name, body in CONSTRAINTS:
            driver.execute_query(
                f"CREATE CONSTRAINT {name} IF NOT EXISTS {body}", database_=NEO4J_DATABASE
            )
        print(f"constraints ensured: {', '.join(n for n, _ in CONSTRAINTS)}")

        if args.wipe_mesh:
            # CALL {} IN TRANSACTIONS must run as auto-commit, not a managed txn.
            with driver.session(database=NEO4J_DATABASE) as session:
                session.run(WIPE_MESH_RELS).consume()
                session.run(WIPE_MESH_HIERARCHY).consume()
                session.run(WIPE_MESH_NODES).consume()
            print("wiped MeshTerm nodes, HAS_MESH_TERM and IS_A relationships")

        cypher = MERGE_PUBS if args.new_nodes else ENRICH_PUBS
        matched = run_batches(driver, cypher, pub_rows, "publications")
        if not args.new_nodes and matched < len(pub_rows):
            print(
                f"  NOTE {len(pub_rows) - matched} PMIDs had no existing :Publication "
                f"node and were skipped -- use --new-nodes to create them"
            )

        if not args.skip_mesh:
            run_batches(driver, MERGE_MESH, term_rows, "mesh terms")
            run_batches(driver, MERGE_HIERARCHY, hierarchy_rows, "mesh hierarchy")
            run_batches(driver, MERGE_LINKS, link_rows, "mesh links")

        for query, caption in (
            ("MATCH (p:Publication) WHERE p.abstract IS NOT NULL RETURN count(*) AS c",
             "Publication nodes with an abstract"),
            ("MATCH (p:Publication) WHERE p.pmid IS NOT NULL RETURN count(*) AS c",
             "Publication nodes with a pmid"),
            ("MATCH (m:MeshTerm {type:'descriptor'}) RETURN count(*) AS c",
             "MeshTerm descriptors"),
            ("MATCH (m:MeshTerm {type:'qualifier'}) RETURN count(*) AS c",
             "MeshTerm qualifiers"),
            ("MATCH (:MeshTerm)-[r:IS_A]->(:MeshTerm) RETURN count(r) AS c",
             "IS_A rels (hierarchy)"),
            ("MATCH (m:MeshTerm) WHERE NOT (m)-[:IS_A]->() RETURN count(*) AS c",
             "MeshTerm tree roots"),
            ("MATCH ()-[r:HAS_MESH_TERM]->() RETURN count(r) AS c", "HAS_MESH_TERM rels"),
            ("MATCH ()-[r:HAS_MESH_TERM]->() WHERE size(r.qualifier_ids) > 0 "
             "RETURN count(r) AS c", "  of those, carrying qualifiers"),
        ):
            records, _, _ = driver.execute_query(query, database_=NEO4J_DATABASE)
            print(f"  {records[0]['c']:>8}  {caption}")


if __name__ == "__main__":
    main()
