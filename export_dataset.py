#!/usr/bin/env python3
"""Export the FULL BiomarkerKB graph as runnable Cypher.

Same block layout as sample_subgraph.py's demo export -- schema, nodes,
relationships, vectors -- but for the whole graph, so it streams rather than
building the file in memory: roughly 500 MB and ~490k nodes / 1.85M
relationships / 22.6k embeddings.

Each block is written to its own temp file as the driver yields records, then
the parts are concatenated in order. Only the elementId -> key map is held in
memory, which is what the relationship pass needs to resolve endpoints.

    python3 export_dataset.py -o dataset.cypher.txt
    cypher-shell -a <uri> -u neo4j -p <pw> -f dataset.cypher.txt
"""

import argparse
import collections
import os
import shutil
import sys
import tempfile
import time

from db import NEO4J_DATABASE, get_driver
from sample_subgraph import (DDL, NODE_KEYS, cypher_map, shrink_vector)

NODE_BATCH = 500
REL_BATCH = 500
VECTOR_BATCH = 10      # a full-width vector is ~13 KB of text on its own
FETCH_SIZE = 1000


def primary_key(labels, props):
    """(label, key_property, value) using the same precedence as the demo export."""
    for label, prop in NODE_KEYS:
        if label in labels and props.get(prop) is not None:
            return label, prop, props[prop]
    return None


class BlockWriter:
    """Buffers rows per group and flushes UNWIND statements to a temp file."""

    def __init__(self, tmpdir, name, batch):
        self.path = os.path.join(tmpdir, name)
        self.fh = open(self.path, "w", encoding="utf-8")
        self.batch = batch
        self.rows = []
        self.count = 0

    def add(self, row):
        self.rows.append(row)
        self.count += 1
        if len(self.rows) >= self.batch:
            self.flush()

    def flush(self):
        if not self.rows:
            return
        self.write_statement(self.rows)
        self.rows = []

    def close(self):
        self.flush()
        self.fh.close()


class NodeBlock(BlockWriter):
    def __init__(self, tmpdir, name, label, prop, extra):
        super().__init__(tmpdir, name, NODE_BATCH)
        self.label, self.prop, self.extra = label, prop, extra

    def write_statement(self, rows):
        set_labels = "".join(f"n:{l}, " for l in self.extra)
        self.fh.write("UNWIND [" + ", ".join(cypher_map(r) for r in rows) + "] AS row\n")
        self.fh.write(f"MERGE (n:{self.label} {{{self.prop}: row.k}})\n")
        self.fh.write(f"SET {set_labels}n += row.p;\n")


class RelBlock(BlockWriter):
    def __init__(self, tmpdir, name, al, ap, t, bl, bp, has_props):
        super().__init__(tmpdir, name, REL_BATCH)
        self.al, self.ap, self.t, self.bl, self.bp = al, ap, t, bl, bp
        self.has_props = has_props

    def write_statement(self, rows):
        self.fh.write("UNWIND [" + ", ".join(cypher_map(r) for r in rows) + "] AS row\n")
        self.fh.write(f"MATCH (a:{self.al} {{{self.ap}: row.a}})\n")
        self.fh.write(f"MATCH (b:{self.bl} {{{self.bp}: row.b}})\n")
        self.fh.write(f"MERGE (a)-[r:{self.t}]->(b)"
                      + ("\nSET r += row.p;\n" if self.has_props else ";\n"))


class VectorBlock(BlockWriter):
    def write_statement(self, rows):
        self.fh.write("UNWIND [" + ", ".join(cypher_map(r) for r in rows) + "] AS row\n")
        self.fh.write("MATCH (p:Publication {pmid: row.k})\n")
        self.fh.write("CALL db.create.setNodeVectorProperty(p, 'embedding', row.v);\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-o", "--out", default="dataset.cypher.txt")
    ap.add_argument("--dimensions", type=int, default=0,
                    help="truncate vectors to N dims and re-normalise (0 = full width)")
    ap.add_argument("--precision", type=int, default=4)
    ap.add_argument("--no-vectors", action="store_true")
    args = ap.parse_args()

    started = time.time()
    tmpdir = tempfile.mkdtemp(prefix="bkb-export-")
    keyed = {}                       # elementId -> (label, prop, value)
    node_blocks, rel_blocks = {}, {}
    driver = get_driver()

    def log(msg):
        print(f"[{time.time()-started:6.0f}s] {msg}", file=sys.stderr, flush=True)

    with driver.session(database=NEO4J_DATABASE, fetch_size=FETCH_SIZE) as s:
        log("pass 1/3: nodes")
        res = s.run("MATCH (n) RETURN elementId(n) AS eid, labels(n) AS labels, "
                    "properties(n) AS props")
        skipped = 0
        for rec in res:
            props = dict(rec["props"])
            props.pop("embedding", None)          # vectors ship in their own block
            k = primary_key(set(rec["labels"]), props)
            if k is None:
                skipped += 1
                continue
            label, prop, value = k
            keyed[rec["eid"]] = (label, prop, value)
            extra = tuple(sorted(l for l in rec["labels"] if l != label))
            gkey = (label, prop, extra)
            if gkey not in node_blocks:
                node_blocks[gkey] = NodeBlock(
                    tmpdir, f"n{len(node_blocks):03d}", label, prop, extra)
            node_blocks[gkey].add({"k": value, "p": {p: v for p, v in props.items()
                                                     if p != prop}})
            if len(keyed) % 100000 == 0:
                log(f"  {len(keyed):,} nodes")
        for b in node_blocks.values():
            b.close()
        log(f"  {len(keyed):,} nodes in {len(node_blocks)} blocks ({skipped} unkeyable)")

        log("pass 2/3: relationships")
        res = s.run("MATCH (a)-[r]->(b) RETURN elementId(a) AS a, type(r) AS t, "
                    "properties(r) AS props, elementId(b) AS b")
        n_rels = dangling = 0
        for rec in res:
            ka, kb = keyed.get(rec["a"]), keyed.get(rec["b"])
            if ka is None or kb is None:
                dangling += 1
                continue
            al, ap_, av = ka
            bl, bp, bv = kb
            props = dict(rec["props"])
            row = {"a": av, "b": bv}
            if props:
                row["p"] = props
            gkey = (al, ap_, rec["t"], bl, bp, bool(props))
            if gkey not in rel_blocks:
                rel_blocks[gkey] = RelBlock(tmpdir, f"r{len(rel_blocks):03d}",
                                            al, ap_, rec["t"], bl, bp, bool(props))
            rel_blocks[gkey].add(row)
            n_rels += 1
            if n_rels % 250000 == 0:
                log(f"  {n_rels:,} relationships")
        for b in rel_blocks.values():
            b.close()
        log(f"  {n_rels:,} relationships in {len(rel_blocks)} blocks "
            f"({dangling} skipped: endpoint not keyed)")

        vectors = None
        n_vectors = dims = 0
        if not args.no_vectors:
            log("pass 3/3: vectors")
            vectors = VectorBlock(tmpdir, "v000", VECTOR_BATCH)
            res = s.run("MATCH (p:Publication) WHERE p.embedding IS NOT NULL "
                        "RETURN p.pmid AS pmid, p.embedding AS embedding")
            for rec in res:
                v = shrink_vector(rec["embedding"], args.dimensions or None,
                                  args.precision)
                dims = len(v)
                vectors.add({"k": rec["pmid"], "v": v})
                n_vectors += 1
                if n_vectors % 5000 == 0:
                    log(f"  {n_vectors:,} vectors")
            vectors.close()
            log(f"  {n_vectors:,} vectors at {dims} dims")

    log("assembling")
    with open(args.out, "w", encoding="utf-8") as out:
        w = lambda line: out.write(line + "\n")     # noqa: E731
        w("// BiomarkerKB full dataset — generated by export_dataset.py")
        w(f"// generated:   {time.strftime('%Y-%m-%d %H:%M:%S')}")
        w(f"// nodes:       {len(keyed):,}   relationships: {n_rels:,}")
        w(f"// embeddings:  {'excluded' if args.no_vectors else f'{n_vectors:,} vectors, {dims} dims, rounded to {args.precision} decimals'}")
        w("// Idempotent (MERGE-based). Run with:")
        w("//   cypher-shell -a <uri> -u neo4j -p <password> -f " + os.path.basename(args.out))
        w("")
        w("// ---- schema ----")
        for label, prop, _ in sorted(node_blocks):
            stmt = DDL.get((label, prop))
            if stmt:
                w(stmt + ";")
        w("")
        w("// ---- nodes ----")
        for (label, prop, extra), b in sorted(node_blocks.items()):
            w(f"// ({':'.join((label,) + extra)})  {b.count:,}")
            with open(b.path, encoding="utf-8") as fh:
                shutil.copyfileobj(fh, out)
            w("")
        w("// ---- relationships ----")
        for (al, _, t, bl, _, _), b in sorted(rel_blocks.items()):
            w(f"// (:{al})-[:{t}]->(:{bl})  {b.count:,}")
            with open(b.path, encoding="utf-8") as fh:
                shutil.copyfileobj(fh, out)
            w("")
        if vectors and n_vectors:
            w("// ---- vectors ----")
            w(f"// {n_vectors:,} publication vectors, {dims} dims, "
              f"rounded to {args.precision} decimals.")
            w("// setNodeVectorProperty stores float32; a plain SET would store 64-bit doubles.")
            with open(vectors.path, encoding="utf-8") as fh:
                shutil.copyfileobj(fh, out)
            w("")
            w("CREATE VECTOR INDEX publication_embedding IF NOT EXISTS")
            w("FOR (p:Publication) ON (p.embedding)")
            w(f"OPTIONS {{indexConfig: {{`vector.dimensions`: {dims}, "
              "`vector.similarity_function`: 'cosine'}};")
            w("")
        w("CALL db.awaitIndexes(3600);")
        w("")

    shutil.rmtree(tmpdir, ignore_errors=True)
    size = os.path.getsize(args.out) / 1024 / 1024
    log(f"wrote {args.out} — {size:,.0f} MB, {len(keyed):,} nodes, "
        f"{n_rels:,} relationships, {n_vectors:,} vectors")


if __name__ == "__main__":
    main()
