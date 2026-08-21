#!/usr/bin/env python3
"""Driver translation of the Neo4j Data Importer script `cgi_importer.cypher`.

The exported `.cypher` uses `LOAD CSV FROM 'file:///biomarkers_cgi.tsv'`, which
Aura does not allow (local-file LOAD CSV is blocked; only http(s) URLs work). So
this script reproduces the SAME model by reading the TSV client-side and running
the identical MERGE/SET statements over batched UNWIND parameters.

Model (verbatim from the Data Importer script):
    (:Biomarker {id, name, biomarker_controlled_vocab, flags})
    (:Xref  {name: evidence_source})                 # e.g. name = "PubMed:26537258"
    (:Gene  {id: assessed_biomarker_entity_id, name: assessed_biomarker_entity})
    (:Condition {id: condition_id, name: condition})
    (:Biomarker)-[:REFERENCES]->(:Xref)
    (:Biomarker)-[:ASSESSES]->(:Gene)
    (:Biomarker)-[:INDICATES]->(:Condition)

Constraint reconciliation vs the existing graph: the importer's NODE KEY
constraints on :Xref(name) and :Gene(id) can't be created here — existing DOID
:Xref nodes have no `name` and gene-symbol :Gene nodes have no `id`, so the
existence half of NODE KEY fails. They're replaced with plain indexes (which also
back the MERGE lookups). :Biomarker(id) and :Condition(id) already have
uniqueness constraints from load_graph.py, so those are left as-is.
"""

import csv
import time

from db import NEO4J_DATABASE, get_driver

DATA_FILE = "data/biomarkers_cgi.tsv"
BATCH = 5000

# Reconciled DDL (see module docstring for why NODE KEY -> plain index).
DDL = [
    "CREATE INDEX name_Xref IF NOT EXISTS FOR (n:Xref) ON (n.name)",
    "CREATE INDEX id_Gene IF NOT EXISTS FOR (n:Gene) ON (n.id)",
    "CREATE INDEX name_Biomarker IF NOT EXISTS FOR (n:Biomarker) ON (n.name)",
    "CREATE INDEX biomarker_controlled_vocab_Biomarker IF NOT EXISTS FOR (n:Biomarker) ON (n.biomarker_controlled_vocab)",
    "CREATE INDEX name_Gene IF NOT EXISTS FOR (n:Gene) ON (n.name)",
    "CREATE INDEX name_Condition IF NOT EXISTS FOR (n:Condition) ON (n.name)",
]

# Node + relationship loads, mirroring the importer's per-label statements.
STEPS = [
    ("Biomarker nodes", """
        UNWIND $rows AS row
        WITH row WHERE row.biomarker_id <> ''
        MERGE (n:Biomarker {id: row.biomarker_id})
        SET n.name = row.biomarker,
            n.biomarker_controlled_vocab = row.biomarker_controlled_vocab,
            n.flags = row.flags
    """),
    ("Xref nodes", """
        UNWIND $rows AS row
        WITH row WHERE row.evidence_source <> ''
        MERGE (n:Xref {name: row.evidence_source})
    """),
    ("Gene nodes", """
        UNWIND $rows AS row
        WITH row WHERE row.assessed_biomarker_entity_id <> ''
        MERGE (n:Gene {id: row.assessed_biomarker_entity_id})
        SET n.name = row.assessed_biomarker_entity
    """),
    ("Condition nodes", """
        UNWIND $rows AS row
        WITH row WHERE row.condition_id <> ''
        MERGE (n:Condition {id: row.condition_id})
        SET n.name = row.condition
    """),
    ("REFERENCES rels", """
        UNWIND $rows AS row
        WITH row WHERE row.biomarker_id <> '' AND row.evidence_source <> ''
        MATCH (s:Biomarker {id: row.biomarker_id})
        MATCH (t:Xref {name: row.evidence_source})
        MERGE (s)-[:REFERENCES]->(t)
    """),
    ("ASSESSES rels", """
        UNWIND $rows AS row
        WITH row WHERE row.biomarker_id <> '' AND row.assessed_biomarker_entity_id <> ''
        MATCH (s:Biomarker {id: row.biomarker_id})
        MATCH (t:Gene {id: row.assessed_biomarker_entity_id})
        MERGE (s)-[:ASSESSES]->(t)
    """),
    ("INDICATES rels", """
        UNWIND $rows AS row
        WITH row WHERE row.biomarker_id <> '' AND row.condition_id <> ''
        MATCH (s:Biomarker {id: row.biomarker_id})
        MATCH (t:Condition {id: row.condition_id})
        MERGE (s)-[:INDICATES]->(t)
    """),
]


def main():
    with open(DATA_FILE, newline="", encoding="utf-8") as fh:
        rows = [{k: (v or "").strip() for k, v in r.items()}
                for r in csv.DictReader(fh, delimiter="\t")]
    print(f"Loaded {len(rows):,} rows from {DATA_FILE}")

    with get_driver() as driver:
        driver.verify_connectivity()
        print("Creating indexes ...")
        for stmt in DDL:
            driver.execute_query(stmt, database_=NEO4J_DATABASE)
        for label, query in STEPS:
            start = time.time()
            for i in range(0, len(rows), BATCH):
                driver.execute_query(query, {"rows": rows[i:i + BATCH]},
                                     database_=NEO4J_DATABASE)
            print(f"  {label:<18} {len(rows):>6,} rows in {time.time() - start:.1f}s")
    print("Done.")


if __name__ == "__main__":
    main()
