#!/usr/bin/env python3
"""Load the BiomarkerKB masterlist (and optionally xrefs) into Neo4j.

The `masterlist.tsv` is the integrated backbone: each row links a biomarker to
the entity it assesses, the condition it indicates, the specimen it is measured
in, its clinical role(s), a supporting citation and the originating data source.
This script streams that TSV in batches and MERGEs a property graph, then can
optionally layer on the cross-reference edges from `xrefs.tsv`.

Graph model
-----------
    (:Biomarker {id, name, source, ...})          # source = originating dataset
        -[:ASSESSES]->        (:Entity {id, name, type})
        -[:INDICATES]->       (:Condition {id, name})
        -[:EXPOSED_TO]->      (:ExposureAgent {id, name})
        -[:MEASURED_IN]->     (:Specimen {id, name})
        -[:HAS_ROLE]->        (:Role {name})
        -[:CITED_BY]->        (:Citation {id, source})   # e.g. id=10914713, source=PubMed

    (:Entity)-[:XREF {source_file}]->(:Xref {id})   # from xrefs.tsv (optional)

Usage
-----
    python3 load_graph.py --constraints        # create constraints/indexes
    python3 load_graph.py --limit 5000         # smoke test on first 5k rows
    python3 load_graph.py                       # full masterlist load
    python3 load_graph.py --xrefs               # also load xrefs.tsv (5.3M rows)
    python3 load_graph.py --wipe                # delete all nodes first (danger)
"""

import argparse
import csv
import re
import sys
import time
from pathlib import Path

from db import NEO4J_DATABASE, get_driver

DATA_DIR = Path(__file__).parent / "data"
MASTERLIST = DATA_DIR / "masterlist.tsv"
XREFS = DATA_DIR / "xrefs.tsv"
CLINVAR = DATA_DIR / "biomarkers_clinvar.tsv"
CGI = DATA_DIR / "biomarkers_cgi.tsv"
DOID = DATA_DIR / "doid.obo"

# TSV rows carry very long evidence free-text; large TSV fields exceed the
# csv module's default field-size limit, so raise it.
csv.field_size_limit(min(sys.maxsize, 2**31 - 1))

# Constraints from earlier revisions of the model that no longer apply; dropped
# before (re)creating the current set so their old shape can't reject a load.
OBSOLETE_CONSTRAINTS = [
    "DROP CONSTRAINT citation_id IF EXISTS",      # replaced by composite citation_key
    "DROP CONSTRAINT datasource_name IF EXISTS",  # DataSource label removed
    "DROP CONSTRAINT genesymbol_name IF EXISTS",  # :GeneSymbol renamed to :Gene
]

CONSTRAINTS = [
    "CREATE CONSTRAINT biomarker_id IF NOT EXISTS FOR (n:Biomarker) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT entity_id IF NOT EXISTS FOR (n:Entity) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT condition_id IF NOT EXISTS FOR (n:Condition) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT exposure_id IF NOT EXISTS FOR (n:ExposureAgent) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT specimen_id IF NOT EXISTS FOR (n:Specimen) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT role_name IF NOT EXISTS FOR (n:Role) REQUIRE n.name IS UNIQUE",
    # Citation is keyed on (source, id) so e.g. PubMed:100 and GWAS:100 stay
    # distinct nodes once the source prefix is stripped from the id.
    "CREATE CONSTRAINT citation_key IF NOT EXISTS FOR (n:Citation) REQUIRE (n.source, n.id) IS NODE KEY",
    "CREATE CONSTRAINT snp_key IF NOT EXISTS FOR (n:SNP) REQUIRE (n.source, n.id) IS NODE KEY",
    "CREATE CONSTRAINT doid_id IF NOT EXISTS FOR (n:DOID) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT xref_id IF NOT EXISTS FOR (n:Xref) REQUIRE n.id IS UNIQUE",
    # Gene symbol nodes; the :Gene label is NOT used on biomarkers, so name is a
    # safe unique key.
    "CREATE CONSTRAINT gene_name IF NOT EXISTS FOR (n:Gene) REQUIRE n.name IS UNIQUE",
    # Support the --genes lookup: gene biomarkers matched by name that assess a
    # gene-type entity.
    "CREATE INDEX biomarker_name IF NOT EXISTS FOR (n:Biomarker) ON (n.name)",
    "CREATE INDEX entity_type IF NOT EXISTS FOR (n:Entity) ON (n.type)",
]

# One UNWIND-MERGE per relationship kind keeps each Cypher statement simple and
# lets the query planner use the uniqueness constraints as index lookups.
MASTERLIST_QUERY = """
UNWIND $rows AS row
MERGE (b:Biomarker {id: row.biomarker_id})
  ON CREATE SET b.name = row.biomarker, b.tag = row.tag,
                b.controlled_vocab = row.biomarker_controlled_vocab,
                b.source = row.data_source

FOREACH (_ IN CASE WHEN row.entity_id <> '' THEN [1] ELSE [] END |
  MERGE (e:Entity {id: row.entity_id})
    ON CREATE SET e.name = row.entity_name, e.type = row.entity_type
  MERGE (b)-[:ASSESSES]->(e))

FOREACH (_ IN CASE WHEN row.condition_id <> '' THEN [1] ELSE [] END |
  MERGE (c:Condition {id: row.condition_id})
    ON CREATE SET c.name = row.condition
  MERGE (b)-[:INDICATES]->(c))

FOREACH (_ IN CASE WHEN row.exposure_id <> '' THEN [1] ELSE [] END |
  MERGE (x:ExposureAgent {id: row.exposure_id})
    ON CREATE SET x.name = row.exposure_agent
  MERGE (b)-[:EXPOSED_TO]->(x))

FOREACH (_ IN CASE WHEN row.specimen_id <> '' THEN [1] ELSE [] END |
  MERGE (s:Specimen {id: row.specimen_id})
    ON CREATE SET s.name = row.specimen, s.loinc_code = row.loinc_code
  MERGE (b)-[:MEASURED_IN]->(s))

FOREACH (_ IN CASE WHEN row.citation_id <> '' THEN [1] ELSE [] END |
  MERGE (p:Citation {source: row.citation_source, id: row.citation_id})
  MERGE (b)-[:CITED_BY]->(p))

FOREACH (role IN row.roles |
  MERGE (r:Role {name: role})
  MERGE (b)-[:HAS_ROLE]->(r))

WITH b, row
CALL apoc.create.addLabels(b, [lbl IN [row.entity_label] WHERE lbl <> '']) YIELD node
RETURN count(*)
"""

XREFS_QUERY = """
UNWIND $rows AS row
MATCH (e:Entity {id: row.entity_id})
MERGE (x:Xref {id: row.xref_id})
  ON CREATE SET x.source = row.source
MERGE (e)-[r:XREF]->(x)
  ON CREATE SET r.source_file = row.source_file
"""

# biomarkers_clinvar.tsv links each biomarker to a dbSNP variant via its
# assessed_biomarker_entity_id (e.g. "dbSNP:rs1800562"). The biomarkers already
# exist from the masterlist load, so MERGE just re-attaches to them.
CLINVAR_SNP_QUERY = """
UNWIND $rows AS row
MERGE (b:Biomarker {id: row.biomarker_id})
MERGE (s:SNP {source: row.snp_source, id: row.snp_id})
MERGE (b)-[:IS]->(s)
"""

# DOID nodes: reuse an existing :Condition with the same DOID id by adding a
# :DOID label to it; otherwise create a standalone :DOID node. Either way every
# term id ends up as a node carrying the :DOID label, so the IS_A edges below
# can match purely on :DOID. `row.props` (definition, synonyms, xrefs, pubmed_ids,
# ...) is merged in additively; the ontology `name` only fills a blank so an
# existing :Condition keeps its own name.
DOID_NODE_QUERY = """
UNWIND $rows AS row
OPTIONAL MATCH (c:Condition {id: row.id})
FOREACH (_ IN CASE WHEN c IS NULL THEN [1] ELSE [] END |
  MERGE (n:DOID {id: row.id})
    SET n += row.props, n.name = row.name)
FOREACH (_ IN CASE WHEN c IS NOT NULL THEN [1] ELSE [] END |
  SET c:DOID, c += row.props, c.name = coalesce(c.name, row.name))
"""

DOID_ISA_QUERY = """
UNWIND $rows AS row
MATCH (c:DOID {id: row.child})
MATCH (p:DOID {id: row.parent})
MERGE (c)-[:IS_A]->(p)
"""

# Normalise each DOID's xref list into shared :Xref nodes (same label/id the
# xrefs.tsv path uses), e.g. (:DOID)-[:XREF]->(:Xref {id:"GARD:8468"}).
DOID_XREF_QUERY = """
UNWIND $rows AS row
MATCH (d:DOID {id: row.doid})
MERGE (x:Xref {id: row.xref})
MERGE (d)-[:XREF]->(x)
"""

# --- biomarkers_cgi.tsv (all assessed_entity_type = "gene") -------------------
# Phase 1 unifies the assessed gene entity with the existing gene-symbol :Gene
# node: MERGE the :Gene node by name, then fold any pre-existing :Entity with the
# same id into it (apoc.refactor.mergeNodes) so there is a single :Gene:Entity
# node carrying both name and id. Needed because :Gene.name and :Entity.id are
# each unique, so the two nodes can't independently coexist for one gene.
CGI_UNIFY_QUERY = """
UNWIND $rows AS row
MERGE (g:Gene {name: row.gene_name})
WITH g, row
OPTIONAL MATCH (e:Entity {id: row.entity_id})
CALL apoc.refactor.mergeNodes(
  apoc.coll.toSet([n IN [g, e] WHERE n IS NOT NULL]),
  {properties: 'combine', mergeRels: true}) YIELD node
SET node:Gene, node:Entity, node.name = row.gene_name, node.id = row.entity_id
RETURN count(*)
"""

# Phase 2: biomarker + its ASSESSES / INDICATES / CITED_BY edges.
CGI_QUERY = """
UNWIND $rows AS row
MERGE (b:Biomarker {id: row.biomarker_id})
  SET b.name = row.name, b.description = row.description
WITH b, row
MATCH (g:Entity {id: row.entity_id})
MERGE (b)-[:ASSESSES]->(g)
FOREACH (_ IN CASE WHEN row.condition_id <> '' THEN [1] ELSE [] END |
  MERGE (c:Condition {id: row.condition_id}) ON CREATE SET c.name = row.condition
  MERGE (b)-[:INDICATES]->(c))
FOREACH (_ IN CASE WHEN row.xref_id <> '' THEN [1] ELSE [] END |
  MERGE (x:Xref {id: row.xref_id}) ON CREATE SET x.name = row.xref_name
  MERGE (b)-[:CITED_BY]->(x))
"""


# Link each gene-biomarker to a gene node parsed from its name. Gene biomarkers
# are those assessing a gene-type entity. Gene nodes use the :Gene label (which
# is NOT a biomarker label — biomarkers carry no :Gene), so MERGE can't collide
# with a biomarker whose name is itself a gene symbol (e.g. "PML-RARA").
GENE_SYMBOL_QUERY = """
UNWIND $rows AS row
MATCH (b:Biomarker {name: row.name})-[:ASSESSES]->(:Entity {type: 'gene'})
UNWIND row.genes AS gn
MERGE (g:Gene {name: gn})
MERGE (b)-[:ASSOCIATED_WITH]->(g)
"""


def _clean(value):
    return (value or "").strip()


# Entity-type labels we deliberately do NOT put on the Biomarker. "Gene" is
# excluded: gene biomarkers are instead linked to :Gene symbol nodes (--genes).
EXCLUDED_ENTITY_LABELS = {"Gene"}


def _camel_label(value):
    """Turn an assessed_entity_type into a CamelCase Neo4j label.

    Splits on non-alphanumerics and upper-cases each word's first character,
    preserving the rest (so "protein complex" -> "ProteinComplex",
    "amino acid" -> "AminoAcid", "gene" -> "Gene", "mRNA" -> "MRNA"). Returns ""
    when there is nothing to label.
    """
    words = [w for w in re.split(r"[^A-Za-z0-9]+", _clean(value)) if w]
    return "".join(w[:1].upper() + w[1:] for w in words)


# Gene symbol(s) parsed from a gene-biomarker name. Primary: a trailing
# "... in GENE" (e.g. "presence of rs... mutation in PTEN"); secondary:
# "<change> GENE level/count/..." (e.g. "increased SAA1 level"). Multiple genes
# may be ";"-joined ("... in AREL1;MLH3").
_GENE_IN = re.compile(r"\bin\s+([A-Za-z][A-Za-z0-9._/;-]*)\s*$", re.IGNORECASE)
_GENE_CHANGE = re.compile(
    r"^(?:increased|decreased|elevated|reduced|high|low|presence of|absence of)"
    r"\s+([A-Z][A-Za-z0-9._-]+)\s+\S", re.IGNORECASE)


def genes_from_name(name):
    """Best-effort extraction of gene symbol(s) from a biomarker name."""
    m = _GENE_IN.search(name or "") or _GENE_CHANGE.match(name or "")
    return [g for g in m.group(1).split(";") if g] if m else []


def _split_citation(evidence_source):
    """Split an "evidence_source" like "PubMed:10914713" into (source, id).

    The prefix (PubMed, ClinVar, GWAS, ...) becomes the citation source and the
    remainder becomes the bare id, so PubMed citations store just the integer.
    Values without a prefix keep an empty source and the whole string as id.
    """
    ev = _clean(evidence_source)
    if not ev:
        return "", ""
    source, sep, cid = ev.partition(":")
    # Source labels are normalised to lower-case for consistency across nodes.
    return (source.lower(), cid) if sep else ("", ev)


def masterlist_row(rec):
    """Map a raw masterlist TSV record to the flat dict the Cypher expects."""
    roles = [r.strip() for r in _clean(rec.get("best_biomarker_role")).split(";") if r.strip()]
    citation_source, citation_id = _split_citation(rec.get("evidence_source"))
    entity_label = _camel_label(rec.get("assessed_entity_type"))
    if entity_label in EXCLUDED_ENTITY_LABELS:
        entity_label = ""
    return {
        "biomarker_id": _clean(rec.get("biomarker_id")),
        "biomarker": _clean(rec.get("biomarker")),
        "tag": _clean(rec.get("tag")),
        "biomarker_controlled_vocab": _clean(rec.get("biomarker_controlled_vocab")),
        "entity_id": _clean(rec.get("assessed_biomarker_entity_id")),
        "entity_name": _clean(rec.get("assessed_biomarker_entity")),
        "entity_type": _clean(rec.get("assessed_entity_type")),
        # CamelCase second label added to the Biomarker via apoc.create.addLabels.
        "entity_label": entity_label,
        "condition_id": _clean(rec.get("condition_id")),
        "condition": _clean(rec.get("condition")),
        "exposure_id": _clean(rec.get("exposure_agent_id")),
        "exposure_agent": _clean(rec.get("exposure_agent")),
        "specimen_id": _clean(rec.get("specimen_id")),
        "specimen": _clean(rec.get("specimen")),
        "loinc_code": _clean(rec.get("loinc_code")),
        "data_source": _clean(rec.get("data_source")).lower(),
        "citation_source": citation_source,
        "citation_id": citation_id,
        "roles": roles,
    }


def cgi_row(rec):
    """Map a biomarkers_cgi record to the flat dict its Cypher expects."""
    ev = _clean(rec.get("evidence_source"))
    return {
        "biomarker_id": _clean(rec.get("biomarker_id")),
        "name": _clean(rec.get("biomarker")),
        "description": _clean(rec.get("biomarker_controlled_vocab")),
        "gene_name": _clean(rec.get("assessed_biomarker_entity")),
        "entity_id": _clean(rec.get("assessed_biomarker_entity_id")),
        "entity_label": _camel_label(rec.get("assessed_entity_type")),  # always "Gene"
        "condition": _clean(rec.get("condition")),
        "condition_id": _clean(rec.get("condition_id")),
        "xref_id": ev,                                    # e.g. "PubMed:26537258"
        "xref_name": ev.partition(":")[0],                # prefix, e.g. "PubMed"
    }


def clinvar_snp_row(rec):
    """Map a biomarkers_clinvar record to a Biomarker->SNP link.

    assessed_biomarker_entity_id looks like "dbSNP:rs1800562": the prefix becomes
    the (lower-cased) SNP source and the rs-accession (e.g. "rs1800562") is kept
    verbatim as the string id. Rows without a valid rs id are skipped.
    """
    bm = _clean(rec.get("biomarker_id"))
    ent = _clean(rec.get("assessed_biomarker_entity_id"))
    if not bm or ":" not in ent:
        return None
    source, _, local = ent.partition(":")
    if not (local[:2].lower() == "rs" and local[2:].isdigit()):
        return None
    return {
        "biomarker_id": bm,
        "snp_source": source.lower(),
        "snp_id": local,  # full rs-accession string, e.g. "rs121909232"
    }


def xref_row(rec):
    return {
        "source_file": _clean(rec.get("source_file")),
        "entity_id": _clean(rec.get("biomarker_idx")),
        "source": _clean(rec.get("xref_key")),
        "xref_id": _clean(rec.get("xref_id")),
    }


def stream_batches(path, mapper, batch_size, limit=None):
    """Yield lists of mapped rows read from a TSV, honouring an optional limit."""
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh, delimiter="\t")
        batch = []
        for i, rec in enumerate(reader):
            if limit is not None and i >= limit:
                break
            mapped = mapper(rec)
            if mapped is None:  # mapper opted to skip this row
                continue
            batch.append(mapped)
            if len(batch) >= batch_size:
                yield batch
                batch = []
        if batch:
            yield batch


def load_file(driver, path, query, mapper, batch_size, limit, label):
    if not path.exists():
        print(f"  ! {path.name} not found, skipping {label}")
        return
    print(f"Loading {label} from {path.name} (batch={batch_size}"
          f"{f', limit={limit}' if limit else ''}) ...")
    total, start = 0, time.time()
    for batch in stream_batches(path, mapper, batch_size, limit):
        driver.execute_query(query, {"rows": batch}, database_=NEO4J_DATABASE)
        total += len(batch)
        elapsed = time.time() - start
        rate = total / elapsed if elapsed else 0
        print(f"  {total:>9,} rows  ({rate:,.0f} rows/s)", end="\r", flush=True)
    print(f"\n  done: {total:,} rows in {time.time() - start:.1f}s")


_QUOTED = re.compile(r'"((?:[^"\\]|\\.)*)"')          # first "..." on a line
_PUBMED = re.compile(r'pubmed/(\d+)', re.IGNORECASE)   # pubmed id inside a url


def _first_quoted(value):
    m = _QUOTED.search(value)
    return m.group(1) if m else value.strip()


def _finalize_term(term):
    """Turn accumulated term fields into a node row {id, name, props}."""
    props = {}
    # Scalars: only set when non-empty.
    if term["def"]:
        props["definition"] = term["def"]
    if term["comment"]:
        props["comment"] = term["comment"]
    if term["creation_date"]:
        props["creation_date"] = term["creation_date"]
    if term["created_by"]:
        props["created_by"] = term["created_by"]
    if term["obsolete"]:
        props["is_obsolete"] = True
    # Lists: only set when non-empty (Neo4j has no null list elements).
    for key in ("synonyms", "xrefs", "subsets", "alt_ids", "replaced_by", "pubmed_ids"):
        if term[key]:
            props[key] = term[key]
    return {"id": term["id"], "name": term["name"], "props": props}


def parse_doid_obo(path):
    """Parse an OBO file into per-term property rows and is_a edges.

    Returns (term_rows, pairs). term_rows is one {id, name, props} per [Term]
    stanza; pairs is a list of {"child", "parent"} is_a edges. PubMed ids found
    in any url (e.g. the def's dbxref list) are collected into props.pubmed_ids.
    """
    term_rows, pairs = [], []
    term = None

    def new_term():
        return {"id": None, "name": None, "def": None, "comment": None,
                "creation_date": None, "created_by": None, "obsolete": False,
                "synonyms": [], "xrefs": [], "subsets": [], "alt_ids": [],
                "replaced_by": [], "pubmed_ids": []}

    with path.open(encoding="utf-8") as fh:
        for raw in fh:
            line = raw.rstrip("\n")
            if line.startswith("["):
                if term and term["id"]:
                    term_rows.append(_finalize_term(term))
                term = new_term() if line == "[Term]" else None
                continue
            if term is None:
                continue

            # PubMed ids can appear in the def's dbxref list or an xref url.
            for pid in _PUBMED.findall(line):
                if pid not in term["pubmed_ids"]:
                    term["pubmed_ids"].append(pid)

            if line.startswith("id: "):
                term["id"] = line[4:].strip()
            elif line.startswith("name: "):
                term["name"] = line[6:].strip()
            elif line.startswith("def: "):
                term["def"] = _first_quoted(line[5:])
            elif line.startswith("comment: "):
                term["comment"] = line[9:].strip()
            elif line.startswith("creation_date: "):
                term["creation_date"] = line[15:].strip()
            elif line.startswith("created_by: "):
                term["created_by"] = line[12:].strip()
            elif line.startswith("is_obsolete: true"):
                term["obsolete"] = True
            elif line.startswith("synonym: "):
                term["synonyms"].append(_first_quoted(line[9:]))
            elif line.startswith("xref: "):
                term["xrefs"].append(line[6:].strip())
            elif line.startswith("subset: "):
                term["subsets"].append(line[8:].strip())
            elif line.startswith("alt_id: "):
                term["alt_ids"].append(line[8:].strip())
            elif line.startswith("replaced_by: "):
                term["replaced_by"].append(line[13:].strip())
            elif line.startswith("is_a: "):
                parent = line[6:].partition("!")[0].strip()
                if parent.startswith("DOID:") and term["id"]:
                    pairs.append({"child": term["id"], "parent": parent})
        if term and term["id"]:
            term_rows.append(_finalize_term(term))
    return term_rows, pairs


def _run_batches(driver, query, rows, batch_size, label):
    total, start = 0, time.time()
    for i in range(0, len(rows), batch_size):
        driver.execute_query(query, {"rows": rows[i:i + batch_size]},
                             database_=NEO4J_DATABASE)
        total += len(rows[i:i + batch_size])
        print(f"  {label}: {total:>7,}/{len(rows):,}", end="\r", flush=True)
    print(f"  {label}: {total:,} in {time.time() - start:.1f}s")


def load_doid(driver, batch_size):
    if not DOID.exists():
        print(f"  ! {DOID.name} not found, skipping DOID")
        return
    print(f"Loading DOID terms + hierarchy from {DOID.name} ...")
    term_rows, pairs = parse_doid_obo(DOID)
    with_pubmed = sum(1 for t in term_rows if t["props"].get("pubmed_ids"))
    print(f"  parsed {len(term_rows):,} terms ({with_pubmed:,} with a pubmed id) "
          f"and {len(pairs):,} is_a edges")
    _run_batches(driver, DOID_NODE_QUERY, term_rows, batch_size, "nodes")
    _run_batches(driver, DOID_ISA_QUERY, pairs, batch_size, "is_a ")
    # Unwind every term's xref list into shared :Xref nodes.
    xref_rows = [{"doid": t["id"], "xref": x}
                 for t in term_rows for x in t["props"].get("xrefs", [])]
    _run_batches(driver, DOID_XREF_QUERY, xref_rows, batch_size, "xref ")


def load_cgi(driver, batch_size):
    """Load biomarkers_cgi.tsv: Biomarker + unified :Gene:Entity, Condition, Xref."""
    if not CGI.exists():
        print(f"  ! {CGI.name} not found, skipping cgi")
        return
    print(f"Loading {CGI.name} ...")
    with CGI.open(newline="", encoding="utf-8") as fh:
        rows = [cgi_row(r) for r in csv.DictReader(fh, delimiter="\t")]
    # Unify each distinct assessed gene entity once (folds gene-symbol + entity).
    seen, unify_rows = set(), []
    for r in rows:
        key = (r["entity_id"], r["gene_name"])
        if r["gene_name"] and r["entity_id"] and key not in seen:
            seen.add(key)
            unify_rows.append({"gene_name": r["gene_name"], "entity_id": r["entity_id"]})
    print(f"  {len(rows):,} rows, {len(unify_rows):,} distinct gene entities")
    # Small unify batches: each mergeNodes moves a gene's relationships, so a big
    # batch merging many popular genes at once blows Aura's per-txn memory limit.
    _run_batches(driver, CGI_UNIFY_QUERY, unify_rows, 20, "unify")
    _run_batches(driver, CGI_QUERY, rows, batch_size, "cgi  ")


def load_gene_symbols(driver, batch_size):
    """Parse gene symbols from gene-biomarker names into :Gene {name} nodes.

    Reads the distinct names of gene biomarkers (those assessing a gene-type
    entity) already in the graph, extracts symbol(s) from each, and links
    (:Biomarker)-[:ASSOCIATED_WITH]->(:Gene {name}). Idempotent: :Gene symbol
    nodes are not biomarkers so re-running never re-reads them.
    """
    print("Extracting gene symbols from gene-biomarker names ...")
    recs, _, _ = driver.execute_query(
        "MATCH (b:Biomarker)-[:ASSESSES]->(:Entity {type: 'gene'}) "
        "RETURN DISTINCT b.name AS name",
        database_=NEO4J_DATABASE)
    names = [r["name"] for r in recs]
    rows = [{"name": n, "genes": genes_from_name(n)} for n in names]
    rows = [r for r in rows if r["genes"]]
    symbols = {g for r in rows for g in r["genes"]}
    print(f"  {len(rows):,}/{len(names):,} names parsed "
          f"({100 * len(rows) / max(len(names), 1):.1f}%), "
          f"{len(symbols):,} distinct gene symbols")
    _run_batches(driver, GENE_SYMBOL_QUERY, rows, batch_size, "genes")


def create_constraints(driver):
    print("Creating constraints/indexes ...")
    for stmt in OBSOLETE_CONSTRAINTS:
        driver.execute_query(stmt, database_=NEO4J_DATABASE)
    for stmt in CONSTRAINTS:
        driver.execute_query(stmt, database_=NEO4J_DATABASE)
    print(f"  {len(CONSTRAINTS)} constraints ensured")


def wipe(driver):
    print("Wiping all nodes and relationships ...")
    # `CALL { } IN TRANSACTIONS` is only valid in an implicit (auto-commit)
    # transaction, so it must go through session.run, not execute_query.
    # Delete relationships first (batched per-relationship), then the isolated
    # nodes. A plain DETACH DELETE batches by node, so a single high-degree node
    # (e.g. a Role linked to ~200k biomarkers) detaches all its edges in one
    # transaction and blows Aura's per-txn memory limit. Batching by relationship
    # keeps every committed slice bounded regardless of node degree.
    with driver.session(database=NEO4J_DATABASE) as session:
        session.run(
            "MATCH ()-[r]->() CALL (r) { DELETE r } IN TRANSACTIONS OF 50000 ROWS"
        ).consume()
        session.run(
            "MATCH (n) CALL (n) { DELETE n } IN TRANSACTIONS OF 50000 ROWS"
        ).consume()
    print("  database cleared")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--constraints", action="store_true",
                    help="create constraints/indexes and exit")
    ap.add_argument("--wipe", action="store_true",
                    help="DETACH DELETE every node before loading")
    ap.add_argument("--xrefs", action="store_true",
                    help="also load xrefs.tsv (5.3M rows; requires masterlist first)")
    ap.add_argument("--snps", action="store_true",
                    help="also load dbSNP variants from biomarkers_clinvar.tsv "
                         "as (:Biomarker)-[:IS]->(:SNP)")
    ap.add_argument("--doid", action="store_true",
                    help="load the DOID disease hierarchy from doid.obo as "
                         "(:DOID)-[:IS_A]->(:DOID), reusing :Condition nodes")
    ap.add_argument("--genes", action="store_true",
                    help="parse gene symbols from :Gene biomarker names into "
                         "(:Biomarker)-[:ASSOCIATED_WITH]->(:Gene {name})")
    ap.add_argument("--cgi", action="store_true",
                    help="load biomarkers_cgi.tsv (Biomarker + unified :Gene:Entity "
                         "+ Condition + Xref)")
    ap.add_argument("--skip-masterlist", action="store_true",
                    help="do not load masterlist (e.g. to (re)load only xrefs)")
    ap.add_argument("--batch-size", type=int, default=5000)
    ap.add_argument("--limit", type=int, default=None,
                    help="load only the first N rows of each file (smoke test)")
    args = ap.parse_args()

    with get_driver() as driver:
        driver.verify_connectivity()
        if args.wipe:
            wipe(driver)
        # Constraints are always ensured before a load so MERGEs are indexed.
        create_constraints(driver)
        if args.constraints:
            return
        if not args.skip_masterlist:
            load_file(driver, MASTERLIST, MASTERLIST_QUERY, masterlist_row,
                      args.batch_size, args.limit, "masterlist")
        if args.snps:
            load_file(driver, CLINVAR, CLINVAR_SNP_QUERY, clinvar_snp_row,
                      args.batch_size, args.limit, "clinvar SNPs")
        if args.doid:
            load_doid(driver, args.batch_size)
        if args.genes:
            load_gene_symbols(driver, args.batch_size)
        if args.cgi:
            load_cgi(driver, args.batch_size)
        if args.xrefs:
            load_file(driver, XREFS, XREFS_QUERY, xref_row,
                      args.batch_size, args.limit, "xrefs")
    print("All done.")


if __name__ == "__main__":
    main()
