#!/usr/bin/env python3
"""Sample a small, connected subgraph and export it as runnable Cypher.

The full graph (~203k biomarkers, 854k relationships) is too big for a demo, and
random node sampling would leave disconnected fragments — the interesting part of
this graph is the paths (Biomarker->Gene->Condition, ->Publication->MeshTerm) and
the ontology rollups. So this samples seed-and-expand, then exports the
NODE-INDUCED subgraph: every relationship whose both endpoints were sampled. That
picks up all relationship types automatically and can never emit a dangling edge.

Three things the data forces:

  * `risk` is capped, everything else is taken whole. The seeds reach ~17k risk
    biomarkers vs ~200 diagnostic/prognostic/monitoring/predictive ones, so an
    uncapped sample would be nothing but ClinVar germline variants and the
    clinically interesting queries would come back empty.
  * Ontologies are closed transitively. A :Condition is exported with its DOID
    ancestors and a :MeshTerm with its MeSH ancestors, otherwise the IS_A rollup
    demo silently returns nothing.
  * Publications are capped per biomarker (all markers for the seeds reach 6,188
    of them).

Publication `embedding` vectors are EXCLUDED by default: at 1536 dims one vector
is ~33 KB of Cypher text, which would be most of the file. `--embeddings` puts
them back, rounded to --precision decimals (4 is measured-safe for this corpus:
recall@10 0.998) and restored via db.create.setNodeVectorProperty so they land as
float32 rather than 64-bit doubles.

Output is plain Cypher (no cypher-shell `:begin`/`:commit`), MERGE-based and
therefore idempotent, grouped by label with UNWIND batches. Run it with:

    cypher-shell -a <uri> -u neo4j -p <pw> -f demo_subgraph.cypher

Usage:
    python3 sample_subgraph.py                       # the 3-cancer demo
    python3 sample_subgraph.py --dry-run             # report sizes, write nothing
    python3 sample_subgraph.py --seed DOID:1793 --risk-cap 10 -o small.cypher
"""

import argparse
import collections
import math
import time

from db import NEO4J_DATABASE, get_driver

# breast, pancreatic, prostate cancer — all four non-risk roles present in each
DEFAULT_SEEDS = ["DOID:1612", "DOID:1793", "DOID:10283"]
UNWIND_BATCH = 500      # rows per generated UNWIND statement
VECTOR_BATCH = 25       # vectors per UNWIND; they are far larger than a normal row
FETCH_BATCH = 1000      # node ids per relationship-fetch round trip

# How to identify a node in the exported MERGE, most specific label first. A node
# with several labels (e.g. :Xref:Publication, :Condition:DOID) is keyed by the
# first entry whose property is actually set; the other labels are re-applied
# with SET n:Label.
NODE_KEYS = [
    ("Biomarker", "id"),
    ("Publication", "pmid"),
    ("MeshTerm", "id"),
    ("Role", "name"),
    ("Specimen", "id"),
    ("ExposureAgent", "id"),
    ("Condition", "id"),
    ("DOID", "id"),
    ("Gene", "id"),
    ("Protein", "id"),
    ("Metabolite", "id"),
    ("Variant", "assessed_biomarker_entity_id"),
    ("Entity", "id"),
    ("Xref", "name"),       # importer-created Xrefs are keyed by name ...
    ("Xref", "id"),         # ... DOID-created ones only have an id
]

# Production DDL, emitted only for the labels that actually appear in the sample.
DDL = {
    ("Biomarker", "id"): "CREATE CONSTRAINT biomarker_id IF NOT EXISTS FOR (n:Biomarker) REQUIRE n.id IS UNIQUE",
    ("Condition", "id"): "CREATE CONSTRAINT condition_id IF NOT EXISTS FOR (n:Condition) REQUIRE n.id IS UNIQUE",
    ("DOID", "id"): "CREATE CONSTRAINT doid_id IF NOT EXISTS FOR (n:DOID) REQUIRE n.id IS UNIQUE",
    ("ExposureAgent", "id"): "CREATE CONSTRAINT exposure_id IF NOT EXISTS FOR (n:ExposureAgent) REQUIRE n.id IS UNIQUE",
    ("MeshTerm", "id"): "CREATE CONSTRAINT mesh_id IF NOT EXISTS FOR (n:MeshTerm) REQUIRE n.id IS UNIQUE",
    ("Publication", "pmid"): "CREATE CONSTRAINT publication_pmid IF NOT EXISTS FOR (n:Publication) REQUIRE n.pmid IS UNIQUE",
    ("Role", "name"): "CREATE CONSTRAINT role_name IF NOT EXISTS FOR (n:Role) REQUIRE n.name IS UNIQUE",
    ("Specimen", "id"): "CREATE CONSTRAINT specimen_id IF NOT EXISTS FOR (n:Specimen) REQUIRE n.id IS UNIQUE",
    ("Xref", "name"): "CREATE INDEX name_Xref IF NOT EXISTS FOR (n:Xref) ON (n.name)",
    ("Xref", "id"): "CREATE CONSTRAINT xref_id IF NOT EXISTS FOR (n:Xref) REQUIRE n.id IS UNIQUE",
    ("Gene", "id"): "CREATE INDEX id_Gene IF NOT EXISTS FOR (n:Gene) ON (n.id)",
    ("Protein", "id"): "CREATE INDEX id_Protein IF NOT EXISTS FOR (n:Protein) ON (n.id)",
    ("Metabolite", "id"): "CREATE INDEX id_Metabolite IF NOT EXISTS FOR (n:Metabolite) ON (n.id)",
    ("Variant", "assessed_biomarker_entity_id"):
        "CREATE INDEX assessed_biomarker_entity_id_Variant IF NOT EXISTS "
        "FOR (n:Variant) ON (n.assessed_biomarker_entity_id)",
}

# ---------------------------------------------------------------- sampling ----

SEED_CONDITIONS_Q = """
    MATCH (c:Condition) WHERE c.id IN $seeds
    RETURN collect(c) AS ns
"""
# Ancestor closure, so the IS_A rollup has a path to a root. The start label is
# inlined (from ANCESTOR_LABELS, never user input) because an unlabelled
# `MATCH (n {id: id})` cannot use the id index and turns this into a full scan
# per id — with ~700 MeSH ids that alone cost ~2 minutes.
ANCESTORS_Q = """
    UNWIND $ids AS id
    MATCH (n:%(label)s {id: id})
    MATCH (n)-[:IS_A*1..15]->(a)
    WHERE any(l IN labels(a) WHERE l IN $labels)
    RETURN collect(DISTINCT a) AS ns
"""
ANCESTOR_LABELS = ("Condition", "DOID", "MeshTerm")
NON_RISK_BIOMARKERS_Q = """
    MATCH (b:Biomarker)-[:INDICATES]->(c:Condition) WHERE c.id IN $seeds
    MATCH (b)-[:HAS_ROLE]->(ro:Role) WHERE ro.name <> 'risk'
    RETURN collect(DISTINCT b) AS ns
"""
RISK_BIOMARKERS_Q = """
    UNWIND $seeds AS sid
    MATCH (b:Biomarker)-[:INDICATES]->(:Condition {id: sid})
    MATCH (b)-[:HAS_ROLE]->(:Role {name: 'risk'})
    WITH sid, b ORDER BY b.id
    WITH sid, collect(DISTINCT b)[0..$cap] AS bs
    UNWIND bs AS b
    RETURN collect(DISTINCT b) AS ns
"""
# One query per relationship kind: a single MATCH with many OPTIONAL MATCHes
# would multiply rows.
NEIGHBOURS_Q = """
    UNWIND $ids AS bid
    MATCH (b:Biomarker {id: bid})-[:%s]->(t)
    RETURN collect(DISTINCT t) AS ns
"""
# Xrefs and Publications share the REFERENCES type but are capped separately:
# a biomarker's citations are the long tail here.
REFERENCES_Q = """
    UNWIND $ids AS bid
    MATCH (b:Biomarker {id: bid})-[:REFERENCES]->(x)
    WHERE ($publications AND x:Publication) OR (NOT $publications AND NOT x:Publication)
    WITH bid, x ORDER BY coalesce(x.name, x.id)
    WITH bid, collect(DISTINCT x)[0..$cap] AS xs
    UNWIND xs AS x
    RETURN collect(DISTINCT x) AS ns
"""
MESH_Q = """
    UNWIND $ids AS pmid
    MATCH (p:Publication {pmid: pmid})-[:HAS_MESH_TERM]->(m:MeshTerm)
    RETURN collect(DISTINCT m) AS ns
"""
# Terminology codes hang off the Condition, not off the Biomarker, so they are
# missed entirely by REFERENCES_Q. Without them a condition has no ICD-10 /
# SNOMED / MeSH code and the cohort, whitespace and billing queries return
# nothing.
CONDITION_XREFS_Q = """
    UNWIND $ids AS cid
    MATCH (c) WHERE (c:Condition OR c:DOID) AND c.id = cid
    MATCH (c)-[:REFERENCES]->(x:Xref)
    RETURN collect(DISTINCT x) AS ns
"""
INDUCED_RELS_Q = """
    UNWIND $ids AS eid
    MATCH (a) WHERE elementId(a) = eid
    MATCH (a)-[r]->(b)
    RETURN elementId(a) AS a, type(r) AS t, properties(r) AS props, elementId(b) AS b
"""


class Sample:
    """Accumulates sampled nodes, de-duplicated by elementId."""

    def __init__(self):
        self.nodes = {}                      # elementId -> neo4j Node
        self.log = []                        # (step, added, total)

    def add(self, step, nodes):
        before = len(self.nodes)
        for n in nodes or []:
            self.nodes[n.element_id] = n
        self.log.append((step, len(self.nodes) - before, len(self.nodes)))

    def keys_of(self, label, key="id"):
        return [n[key] for n in self.nodes.values()
                if label in n.labels and n.get(key) is not None]


def collect_nodes(driver, seeds, risk_cap, xref_cap, pub_cap):
    s = Sample()

    def run(q, **params):
        recs, _, _ = driver.execute_query(q, params, database_=NEO4J_DATABASE)
        return recs[0]["ns"] if recs else []

    def ancestors(ids, labels):
        """Union the closure over each start label; the label must be indexed."""
        found = []
        for label in labels:
            assert label in ANCESTOR_LABELS, label
            found += run(ANCESTORS_Q % {"label": label}, ids=ids, labels=list(labels))
        return found

    s.add("seed conditions", run(SEED_CONDITIONS_Q, seeds=seeds))
    s.add("condition ancestors (DOID)", ancestors(seeds, ["Condition", "DOID"]))
    s.add("biomarkers: non-risk (all)", run(NON_RISK_BIOMARKERS_Q, seeds=seeds))
    s.add(f"biomarkers: risk (<={risk_cap}/seed)",
          run(RISK_BIOMARKERS_Q, seeds=seeds, cap=risk_cap))

    bids = s.keys_of("Biomarker")
    for rel, step in [("HAS_ROLE", "roles"), ("ASSESSES", "assessed entities"),
                      ("INDICATES", "conditions"), ("MEASURED_IN", "specimens"),
                      ("EXPOSED_TO", "exposure agents")]:
        s.add(step, run(NEIGHBOURS_Q % rel, ids=bids))

    # Conditions pulled in via INDICATES need their ancestors closed too.
    cond_ids = sorted(set(s.keys_of("Condition")) | set(s.keys_of("DOID")))
    s.add("condition ancestors (closure)",
          ancestors(cond_ids, ["Condition", "DOID"]))

    s.add("condition terminology xrefs",
          run(CONDITION_XREFS_Q, ids=cond_ids))

    s.add(f"xrefs (<={xref_cap}/biomarker)",
          run(REFERENCES_Q, ids=bids, cap=xref_cap, publications=False))
    s.add(f"publications (<={pub_cap}/biomarker)",
          run(REFERENCES_Q, ids=bids, cap=pub_cap, publications=True))

    pmids = s.keys_of("Publication", "pmid")
    s.add("mesh terms", run(MESH_Q, ids=pmids))
    mesh_ids = s.keys_of("MeshTerm")
    s.add("mesh ancestors (closure)", ancestors(mesh_ids, ["MeshTerm"]))
    return s


def collect_rels(driver, sample):
    """Induced subgraph: every relationship with both endpoints in the sample."""
    ids = list(sample.nodes)
    rels = []
    for i in range(0, len(ids), FETCH_BATCH):
        recs, _, _ = driver.execute_query(INDUCED_RELS_Q, {"ids": ids[i:i + FETCH_BATCH]},
                                          database_=NEO4J_DATABASE)
        rels += [(r["a"], r["t"], r["props"], r["b"]) for r in recs
                 if r["b"] in sample.nodes]
    return rels

# ----------------------------------------------------------------- writing ----


def node_key(node):
    """(primary_label, key_property, key_value) for a sampled node."""
    for label, prop in NODE_KEYS:
        if label in node.labels and node.get(prop) is not None:
            return label, prop, node[prop]
    return None


def cypher_value(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, (list, tuple)):
        return "[" + ", ".join(cypher_value(x) for x in v) + "]"
    if isinstance(v, dict):     # nested property maps (row.p) must stay maps —
        return cypher_map(v)    # falling through to str() emits a quoted repr
    s = str(v).replace("\\", "\\\\").replace('"', '\\"')
    for raw, esc in (("\n", "\\n"), ("\r", "\\r"), ("\t", "\\t")):
        s = s.replace(raw, esc)
    return '"' + s + '"'


def cypher_map(d):
    return "{" + ", ".join(f"{k}: {cypher_value(v)}" for k, v in sorted(d.items())) + "}"


def batched(rows, size=UNWIND_BATCH):
    for i in range(0, len(rows), size):
        yield rows[i:i + size]


def parse_drops(specs):
    """['Publication.abstract', ...] -> {'Publication': {'abstract'}}.

    The key is matched against every label of a node and against a relationship
    type, so one flag covers both cases.
    """
    drops = collections.defaultdict(set)
    for spec in specs or []:
        owner, _, prop = spec.partition(".")
        if not owner or not prop:
            raise SystemExit(f"--drop expects Label.property, got {spec!r}")
        drops[owner].add(prop)
    return drops


def shrink_vector(vector, dimensions, precision):
    """Truncate to `dimensions` and re-normalise, then round.

    text-embedding-3-* are Matryoshka embeddings: a leading slice is still a
    valid embedding once re-normalised to unit length, which cosine search
    requires. 512 dims at 4 decimals holds recall@10 at 0.998 on this corpus.
    """
    v = [float(x) for x in vector]
    if dimensions and dimensions < len(v):
        v = v[:dimensions]
        norm = math.sqrt(sum(x * x for x in v)) or 1.0
        v = [x / norm for x in v]
    return [round(x, precision) for x in v]


def write_export(path, sample, rels, seeds, caps, embeddings, precision, drops=None,
                 dimensions=None):
    drops = drops or {}
    keyed = {}                       # elementId -> (label, prop, value)
    groups = collections.defaultdict(list)   # (label, prop, extra_labels) -> rows
    vectors = []                     # {k: pmid, v: [...]}, emitted as its own block
    skipped = []
    n_dropped = 0
    for eid, node in sample.nodes.items():
        k = node_key(node)
        if k is None:
            skipped.append(dict(node))
            continue
        label, prop, value = k
        keyed[eid] = (label, prop, value)
        props = {p: v for p, v in node.items() if p != prop}
        vector = props.pop("embedding", None)
        if embeddings and vector is not None:
            # Kept out of the node batch so the structural load stays readable
            # and the vectors can be skipped entirely.
            vectors.append({"k": value, "v": shrink_vector(vector, dimensions, precision)})
        # A node keyed as :Publication may also be :Xref, so every label is
        # consulted rather than just the primary one.
        unwanted = set().union(*(drops.get(l, set()) for l in node.labels)) \
            if node.labels else set()
        for p in unwanted & props.keys():
            del props[p]
            n_dropped += 1
        extra = tuple(sorted(l for l in node.labels if l != label))
        groups[(label, prop, extra)].append({"k": value, "p": props})

    rel_groups = collections.defaultdict(list)
    for a, t, props, b in rels:
        if a not in keyed or b not in keyed:
            continue
        al, ap, av = keyed[a]
        bl, bp, bv = keyed[b]
        kept = {p: v for p, v in props.items() if p not in drops.get(t, set())}
        n_dropped += len(props) - len(kept)
        props = kept
        row = {"a": av, "b": bv}
        if props:
            row["p"] = props
        rel_groups[(al, ap, t, bl, bp, bool(props))].append(row)

    out = []
    w = out.append
    w("// BiomarkerKB demo subgraph — generated by sample_subgraph.py")
    w(f"// generated:   {time.strftime('%Y-%m-%d %H:%M:%S')}")
    w(f"// seeds:       {', '.join(seeds)}")
    w(f"// caps:        risk<={caps[0]}/seed, xrefs<={caps[1]}/biomarker, "
      f"publications<={caps[2]}/biomarker")
    w(f"// nodes:       {len(keyed):,}   relationships: {sum(len(v) for v in rel_groups.values()):,}")
    if embeddings and vectors:
        w(f"// embeddings:  {len(vectors):,} vectors, {len(vectors[0]['v'])} dims, "
          f"rounded to {precision} decimals")
    else:
        w("// embeddings:  excluded")
    if drops:
        dropped = ", ".join(f"{owner}.{p}" for owner in sorted(drops)
                            for p in sorted(drops[owner]))
        w(f"// dropped:     {dropped}  ({n_dropped:,} values)")
    w("// Idempotent (MERGE-based). Run with:")
    w("//   cypher-shell -a <uri> -u neo4j -p <password> -f <this file>")
    w("")
    w("// ---- schema ----")
    for label, prop, _ in sorted(groups):
        stmt = DDL.get((label, prop))
        if stmt:
            w(stmt + ";")
    w("")

    w("// ---- nodes ----")
    for (label, prop, extra), rows in sorted(groups.items()):
        shown = ":".join((label,) + extra)
        w(f"// ({shown})  {len(rows):,}")
        set_labels = "".join(f"n:{l}, " for l in extra)
        for chunk in batched(rows):
            w("UNWIND [" + ", ".join(cypher_map(r) for r in chunk) + "] AS row")
            w(f"MERGE (n:{label} {{{prop}: row.k}})")
            w(f"SET {set_labels}n += row.p;")
        w("")

    w("// ---- relationships ----")
    for (al, ap, t, bl, bp, has_props), rows in sorted(rel_groups.items()):
        w(f"// (:{al})-[:{t}]->(:{bl})  {len(rows):,}")
        for chunk in batched(rows):
            w("UNWIND [" + ", ".join(cypher_map(r) for r in chunk) + "] AS row")
            w(f"MATCH (a:{al} {{{ap}: row.a}})")
            w(f"MATCH (b:{bl} {{{bp}: row.b}})")
            w(f"MERGE (a)-[r:{t}]->(b)" + ("\nSET r += row.p;" if has_props else ";"))
        w("")

    if embeddings and vectors:
        # Dimensions come from the exported vectors, not a hardcoded 1536, so a
        # narrower --dimensions export still produces a valid index.
        widths = {len(v["v"]) for v in vectors}
        if len(widths) != 1:
            raise SystemExit(f"inconsistent embedding widths in sample: {sorted(widths)}")
        dims = widths.pop()
        w("// ---- vectors ----")
        w(f"// {len(vectors):,} publication vectors, {dims} dims, "
          f"rounded to {precision} decimals.")
        w("// setNodeVectorProperty stores float32; a plain SET would store 64-bit doubles.")
        for chunk in batched(vectors, VECTOR_BATCH):
            w("UNWIND [" + ", ".join(cypher_map(r) for r in chunk) + "] AS row")
            w("MATCH (p:Publication {pmid: row.k})")
            w("CALL db.create.setNodeVectorProperty(p, 'embedding', row.v);")
        w("")
        w("CREATE VECTOR INDEX publication_embedding IF NOT EXISTS")
        w("FOR (p:Publication) ON (p.embedding)")
        w(f"OPTIONS {{indexConfig: {{`vector.dimensions`: {dims}, "
          "`vector.similarity_function`: 'cosine'}};")
        w("")
    w("CALL db.awaitIndexes(300);")
    w("")

    with open(path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(out))
    return keyed, groups, rel_groups, skipped


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", action="append", dest="seeds", metavar="DOID",
                    help=f"seed condition id, repeatable (default: {' '.join(DEFAULT_SEEDS)})")
    ap.add_argument("--risk-cap", type=int, default=25,
                    help="max `risk` biomarkers per seed condition (default: 25)")
    ap.add_argument("--xref-cap", type=int, default=3,
                    help="max non-publication Xrefs per biomarker (default: 3)")
    ap.add_argument("--pub-cap", type=int, default=3,
                    help="max Publications per biomarker (default: 3)")
    ap.add_argument("--embeddings", action="store_true",
                    help="include publication vectors (~33 KB each at full width)")
    ap.add_argument("--dimensions", type=int, default=512,
                    help="truncate vectors to N dims and re-normalise (default: 512; "
                         "0 keeps the source width)")
    ap.add_argument("--precision", type=int, default=4,
                    help="decimals for exported vectors (default: 4)")
    ap.add_argument("--drop", action="append", dest="drops", metavar="Label.prop",
                    help="omit a property from the export, repeatable. Matches a "
                         "node label or a relationship type, e.g. "
                         "Publication.abstract, HAS_MESH_TERM.qualifier_ids")
    ap.add_argument("-o", "--out", default="demo_subgraph.cypher",
                    help="output file (default: demo_subgraph.cypher)")
    ap.add_argument("--dry-run", action="store_true",
                    help="sample and report, but write no file")
    args = ap.parse_args()
    seeds = args.seeds or DEFAULT_SEEDS

    with get_driver() as driver:
        driver.verify_connectivity()
        start = time.time()
        sample = collect_nodes(driver, seeds, args.risk_cap, args.xref_cap, args.pub_cap)
        for step, added, total in sample.log:
            print(f"  {step:<34} +{added:>6,}  = {total:>6,}")
        rels = collect_rels(driver, sample)
        print(f"  {'induced relationships':<34} {len(rels):>7,}")
        print(f"sampled in {time.time() - start:.1f}s")

    if args.dry_run:
        print("Dry run: nothing written.")
        return

    keyed, groups, rel_groups, skipped = write_export(
        args.out, sample, rels, seeds,
        (args.risk_cap, args.xref_cap, args.pub_cap), args.embeddings, args.precision,
        parse_drops(args.drops), args.dimensions or None)
    print()
    for (label, prop, extra), rows in sorted(groups.items(), key=lambda kv: -len(kv[1])):
        print(f"  ({':'.join((label,) + extra):<22}) {len(rows):>6,}  keyed by {prop}")
    for (al, _, t, bl, _, _), rows in sorted(rel_groups.items(), key=lambda kv: -len(kv[1])):
        print(f"  (:{al})-[:{t}]->(:{bl})  {len(rows):,}")
    if skipped:
        print(f"  WARNING: {len(skipped)} node(s) had no usable key, skipped: {skipped[:3]}")
    import os
    print(f"\nWrote {args.out} — {os.path.getsize(args.out) / 1024:,.0f} KB, "
          f"{len(keyed):,} nodes, {sum(len(v) for v in rel_groups.values()):,} relationships")


if __name__ == "__main__":
    main()
