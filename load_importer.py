#!/usr/bin/env python3
"""Driver translation of the Neo4j Data Importer biomarker scripts.

The exported `.cypher` uses `LOAD CSV FROM 'file:///…'`, which Aura blocks
(local-file LOAD CSV is disabled; only http(s) URLs work). This reproduces the
SAME model by reading the TSV client-side and running the identical MERGE/SET
statements over batched UNWIND parameters.

Model (from the Data Importer scripts). The entity node's label varies per file
(Gene / Protein / Metabolite / …) and some files add Specimen and/or
ExposureAgent, so those are flags:

    (:Biomarker {id, name, biomarker_controlled_vocab, flags})
    (:Xref  {name: evidence_source})
    (:<EntityLabel> {id: assessed_biomarker_entity_id, name: assessed_biomarker_entity})
    (:Condition {id: condition_id, name: condition})
    (:Specimen {id: specimen_id, name: specimen})                 # --specimen
    (:ExposureAgent {id: exposure_agent_id, name: exposure_agent}) # --exposure
    (:Biomarker)-[:REFERENCES]->(:Xref)
    (:Biomarker)-[:ASSESSES]->(:<EntityLabel>)
    (:Biomarker)-[:INDICATES]->(:Condition)
    (:Biomarker)-[:MEASURED_IN]->(:Specimen)                       # --specimen
    (:Biomarker)-[:EXPOSED_TO]->(:ExposureAgent)                   # --exposure

Usage:
    python3 load_importer.py data/biomarkers_civic.tsv
    python3 load_importer.py data/biomarkers_edrn.tsv --entity-label Protein --specimen
    python3 load_importer.py data/biomarkers_exposure_agents.tsv \
        --entity-label Metabolite --specimen --exposure

Nodes and relationships are read from the given file. (The Data Importer scripts
point some relationship LOAD CSV steps at a stale extra file, e.g.
biomarkers_cgi.tsv; that is an artifact — relationships belong to the same file
as the nodes, so everything uses this one file.)

Constraint reconciliation: the importer's NODE KEY constraints are created as
plain indexes here (they also back the MERGE lookups). Labels that already have
uniqueness constraints from load_graph.py (:Biomarker id, :Condition id,
:Specimen id, :ExposureAgent id) are left as-is.
"""

import argparse
import csv
import re
import time

from db import NEO4J_DATABASE, get_driver

BATCH = 10000
csv.field_size_limit(2**31 - 1)

NEEDED = ("biomarker_id", "biomarker", "biomarker_controlled_vocab", "flags",
          "evidence_source", "assessed_biomarker_entity_id",
          "assessed_biomarker_entity", "condition_id", "condition",
          "specimen_id", "specimen", "exposure_agent_id", "exposure_agent",
          "best_biomarker_role", "loinc_code")

_LABEL_RE = re.compile(r"^[A-Za-z][A-Za-z0-9]*$")

XREF_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.evidence_source <> ''
    MERGE (n:Xref {name: row.evidence_source})
"""
CONDITION_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.condition_id <> ''
    MERGE (n:Condition {id: row.condition_id}) SET n.name = row.condition
"""
SPECIMEN_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.specimen_id <> ''
    MERGE (n:Specimen {id: row.specimen_id}) SET n.name = row.specimen
"""
EXPOSURE_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.exposure_agent_id <> ''
    MERGE (n:ExposureAgent {id: row.exposure_agent_id}) SET n.name = row.exposure_agent
"""
REFERENCES_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.biomarker_id <> '' AND row.evidence_source <> ''
    MATCH (s:Biomarker {id: row.biomarker_id})
    MATCH (t:Xref {name: row.evidence_source})
    MERGE (s)-[:REFERENCES]->(t)
"""
INDICATES_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.biomarker_id <> '' AND row.condition_id <> ''
    MATCH (s:Biomarker {id: row.biomarker_id})
    MATCH (t:Condition {id: row.condition_id})
    MERGE (s)-[:INDICATES]->(t)
"""
MEASURED_IN_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.biomarker_id <> '' AND row.specimen_id <> ''
    MATCH (s:Biomarker {id: row.biomarker_id})
    MATCH (t:Specimen {id: row.specimen_id})
    MERGE (s)-[:MEASURED_IN]->(t)
"""
EXPOSED_TO_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.biomarker_id <> '' AND row.exposure_agent_id <> ''
    MATCH (s:Biomarker {id: row.biomarker_id})
    MATCH (t:ExposureAgent {id: row.exposure_agent_id})
    MERGE (s)-[:EXPOSED_TO]->(t)
"""
# :Variant is keyed by a property literally named assessed_biomarker_entity_id
# (per the gwas Data Importer script), and gets its own ASSESSES edge alongside
# the entity (:Gene) one.
VARIANT_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.assessed_biomarker_entity_id <> ''
    MERGE (n:Variant {assessed_biomarker_entity_id: row.assessed_biomarker_entity_id})
"""
VARIANT_ASSESSES_Q = """
    UNWIND $rows AS row
    WITH row WHERE row.biomarker_id <> '' AND row.assessed_biomarker_entity_id <> ''
    MATCH (s:Biomarker {id: row.biomarker_id})
    MATCH (t:Variant {assessed_biomarker_entity_id: row.assessed_biomarker_entity_id})
    MERGE (s)-[:ASSESSES]->(t)
"""


def build(entity_label, specimen, exposure, variant, role, loinc):
    biomarker_sets = ("n.name = row.biomarker, "
                      "n.biomarker_controlled_vocab = row.biomarker_controlled_vocab, "
                      "n.flags = row.flags")
    if role:  # mw_loinc-style: keep best_biomarker_role as a Biomarker property
        biomarker_sets += ", n.role = row.best_biomarker_role"
    biomarker_q = f"""
        UNWIND $rows AS row
        WITH row WHERE row.biomarker_id <> ''
        MERGE (n:Biomarker {{id: row.biomarker_id}})
        SET {biomarker_sets}
    """
    ent_sets = "n.name = row.assessed_biomarker_entity"
    if loinc:  # mw_loinc-style: LOINC code as an entity property
        ent_sets += ", n.loinc = row.loinc_code"
    ent_node = f"""
        UNWIND $rows AS row
        WITH row WHERE row.assessed_biomarker_entity_id <> ''
        MERGE (n:{entity_label} {{id: row.assessed_biomarker_entity_id}})
        SET {ent_sets}
    """
    ent_rel = f"""
        UNWIND $rows AS row
        WITH row WHERE row.biomarker_id <> '' AND row.assessed_biomarker_entity_id <> ''
        MATCH (s:Biomarker {{id: row.biomarker_id}})
        MATCH (t:{entity_label} {{id: row.assessed_biomarker_entity_id}})
        MERGE (s)-[:ASSESSES]->(t)
    """
    ddl = [
        "CREATE INDEX name_Xref IF NOT EXISTS FOR (n:Xref) ON (n.name)",
        f"CREATE INDEX id_{entity_label} IF NOT EXISTS FOR (n:{entity_label}) ON (n.id)",
        f"CREATE INDEX name_{entity_label} IF NOT EXISTS FOR (n:{entity_label}) ON (n.name)",
        "CREATE INDEX name_Biomarker IF NOT EXISTS FOR (n:Biomarker) ON (n.name)",
        "CREATE INDEX biomarker_controlled_vocab_Biomarker IF NOT EXISTS FOR (n:Biomarker) ON (n.biomarker_controlled_vocab)",
        "CREATE INDEX name_Condition IF NOT EXISTS FOR (n:Condition) ON (n.name)",
    ]
    if variant:
        ddl.append("CREATE INDEX assessed_biomarker_entity_id_Variant IF NOT EXISTS "
                   "FOR (n:Variant) ON (n.assessed_biomarker_entity_id)")
    steps = [("Biomarker nodes", biomarker_q), ("Xref nodes", XREF_Q),
             (f"{entity_label} nodes", ent_node), ("Condition nodes", CONDITION_Q)]
    if specimen:
        steps.append(("Specimen nodes", SPECIMEN_Q))
    if exposure:
        steps.append(("ExposureAgent nodes", EXPOSURE_Q))
    if variant:
        steps.append(("Variant nodes", VARIANT_Q))
    steps += [("REFERENCES rels", REFERENCES_Q), ("ASSESSES rels", ent_rel),
              ("INDICATES rels", INDICATES_Q)]
    if variant:
        steps.append(("ASSESSES(Variant) rels", VARIANT_ASSESSES_Q))
    if specimen:
        steps.append(("MEASURED_IN rels", MEASURED_IN_Q))
    if exposure:
        steps.append(("EXPOSED_TO rels", EXPOSED_TO_Q))
    return ddl, steps


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("tsv", help="path to the biomarkers_*.tsv file to load")
    ap.add_argument("--entity-label", default="Gene",
                    help="node label for the assessed entity (default: Gene)")
    ap.add_argument("--specimen", action="store_true",
                    help="also load :Specimen nodes + MEASURED_IN rels")
    ap.add_argument("--exposure", action="store_true",
                    help="also load :ExposureAgent nodes + EXPOSED_TO rels")
    ap.add_argument("--variant", action="store_true",
                    help="also load :Variant nodes (keyed by assessed_biomarker_entity_id) "
                         "+ a second ASSESSES rel to them")
    ap.add_argument("--role", action="store_true",
                    help="set :Biomarker.role = best_biomarker_role")
    ap.add_argument("--loinc", action="store_true",
                    help="set entity node .loinc = loinc_code")
    args = ap.parse_args()
    if not _LABEL_RE.match(args.entity_label):
        ap.error("--entity-label must be a plain identifier (letters/digits)")

    ddl, steps = build(args.entity_label, args.specimen, args.exposure,
                       args.variant, args.role, args.loinc)
    with open(args.tsv, newline="", encoding="utf-8") as fh:
        rows = [{k: (r.get(k) or "").strip() for k in NEEDED}
                for r in csv.DictReader(fh, delimiter="\t")]
    print(f"Loaded {len(rows):,} rows from {args.tsv} "
          f"(entity=:{args.entity_label}"
          f"{', +specimen' if args.specimen else ''}"
          f"{', +exposure' if args.exposure else ''})")

    with get_driver() as driver:
        driver.verify_connectivity()
        print("Creating indexes ...")
        for stmt in ddl:
            driver.execute_query(stmt, database_=NEO4J_DATABASE)
        for label, query in steps:
            start = time.time()
            for i in range(0, len(rows), BATCH):
                driver.execute_query(query, {"rows": rows[i:i + BATCH]},
                                     database_=NEO4J_DATABASE)
            print(f"  {label:<20} {len(rows):>6,} rows in {time.time() - start:.1f}s")
    print("Done.")


if __name__ == "__main__":
    main()
