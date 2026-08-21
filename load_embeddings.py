#!/usr/bin/env python3
"""Load the publication embeddings into Neo4j and create the vector index.

Reads data/embeddings.npy plus its pmid index (falling back to embeddings.json),
sets the vector on each existing :Publication node and creates a cosine vector
index over it:

    (:Publication {pmid, title, abstract, year, doi, embedding})

The vector is written with db.create.setNodeVectorProperty rather than a plain
SET. That matters on Aura: the procedure stores the value as float32, roughly
halving the property store versus a Cypher LIST<FLOAT> of 64-bit doubles.

    python3 load_embeddings.py --dry-run     # report what would load
    python3 load_embeddings.py --limit 200   # small live test
    python3 load_embeddings.py               # all 22,625
    python3 load_embeddings.py --drop-index  # rebuild the index from scratch
    python3 load_embeddings.py --search "BRCA2 ovarian cancer risk"   # sanity query
"""

import argparse
import array
import ast
import json
import os
import struct
import sys
import time

from db import NEO4J_DATABASE, get_driver

NPY = os.path.join("data", "embeddings.npy")
PMIDS = os.path.join("data", "embeddings_pmids.json")
MANIFEST = os.path.join("data", "embeddings_manifest.json")
JSON_FALLBACK = os.path.join("data", "embeddings.json")

INDEX_NAME = "publication_embedding"
BATCH_SIZE = 500  # 500 x 1536 float64 over Bolt is ~6 MB per transaction

SET_VECTORS = """
UNWIND $rows AS row
MATCH (p:Publication {pmid: row.pmid})
CALL db.create.setNodeVectorProperty(p, 'embedding', row.vector)
WITH p
RETURN count(p) AS matched
"""

CREATE_INDEX = """
CREATE VECTOR INDEX %s IF NOT EXISTS
FOR (p:Publication) ON (p.embedding)
OPTIONS {indexConfig: {
    `vector.dimensions`: $dimensions,
    `vector.similarity_function`: 'cosine'
}}
"""

SEARCH = """
CALL db.index.vector.queryNodes($index, $k, $vector)
YIELD node, score
RETURN node.pmid AS pmid, node.title AS title, node.year AS year, score
ORDER BY score DESC
"""


def read_npy(path):
    """Minimal .npy reader for a 2-D little-endian float32 array -> (rows, dims, flat).

    Avoids making numpy a dependency of the loader; the file is written by
    embed_publications.py in exactly this layout.
    """
    with open(path, "rb") as fh:
        if fh.read(6) != b"\x93NUMPY":
            raise SystemExit(f"{path} is not a .npy file")
        fh.read(2)  # version
        header_len = struct.unpack("<H", fh.read(2))[0]
        header = ast.literal_eval(fh.read(header_len).decode("latin1").strip())
        if header["descr"] not in ("<f4", "|f4") or header["fortran_order"]:
            raise SystemExit(f"{path}: expected C-order '<f4', got {header}")
        rows, dims = header["shape"]
        flat = array.array("f")
        flat.frombytes(fh.read(rows * dims * 4))
        if sys.byteorder != "little":
            flat.byteswap()
    if len(flat) != rows * dims:
        raise SystemExit(f"{path}: truncated, expected {rows * dims} floats, got {len(flat)}")
    return rows, dims, flat


def load_vectors(npy_path, pmids_path, json_path):
    """Yield (pmid, vector) pairs plus (count, dimensions), from .npy or JSON."""
    if os.path.exists(npy_path) and os.path.exists(pmids_path):
        rows, dims, flat = read_npy(npy_path)
        with open(pmids_path, encoding="utf-8") as fh:
            pmids = json.load(fh)["pmids"]
        if len(pmids) != rows:
            raise SystemExit(
                f"{pmids_path} lists {len(pmids)} pmids but {npy_path} has {rows} rows"
            )
        pairs = [
            (pmids[i], flat[i * dims : (i + 1) * dims].tolist()) for i in range(rows)
        ]
        return pairs, dims, npy_path
    if os.path.exists(json_path):
        with open(json_path, encoding="utf-8") as fh:
            payload = json.load(fh)
        pairs = [(e["pmid"], e["embedding"]) for e in payload["embeddings"]]
        return pairs, payload["dimensions"], json_path
    raise SystemExit(
        f"no embeddings found -- expected {npy_path} + {pmids_path}, or {json_path}. "
        f"Run embed_publications.py first."
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--npy", default=NPY)
    ap.add_argument("--pmids", default=PMIDS)
    ap.add_argument("--json", dest="json_path", default=JSON_FALLBACK)
    ap.add_argument("--index-name", default=INDEX_NAME)
    ap.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    ap.add_argument("--limit", type=int, help="only the first N vectors (for testing)")
    ap.add_argument("--drop-index", action="store_true", help="drop the vector index first")
    ap.add_argument("--skip-index", action="store_true", help="load vectors, no index")
    ap.add_argument("--search", help="after loading, embed this text and query the index")
    ap.add_argument("--dry-run", action="store_true", help="report only, write nothing")
    args = ap.parse_args()

    pairs, dims, source = load_vectors(args.npy, args.pmids, args.json_path)
    if args.limit:
        pairs = pairs[: args.limit]

    manifest = {}
    if os.path.exists(MANIFEST):
        with open(MANIFEST, encoding="utf-8") as fh:
            manifest = json.load(fh)

    print(
        f"source     {source}\n"
        f"vectors    {len(pairs)} x {dims} dimensions\n"
        f"model      {manifest.get('model', 'unknown')}\n"
        f"index      {args.index_name} (cosine)\n"
        f"estimated  ~{len(pairs) * dims * 4 / 1e6:.0f} MB property store "
        f"+ ~{len(pairs) * dims * 4 / 1e6:.0f} MB index"
    )
    if args.dry_run:
        print("\ndry run -- nothing written")
        return

    with get_driver() as driver:
        if args.drop_index:
            driver.execute_query(
                f"DROP INDEX {args.index_name} IF EXISTS", database_=NEO4J_DATABASE
            )
            print(f"dropped index {args.index_name}")

        matched = 0
        started = time.monotonic()
        total = (len(pairs) + args.batch_size - 1) // args.batch_size
        for n, i in enumerate(range(0, len(pairs), args.batch_size), 1):
            rows = [
                {"pmid": pmid, "vector": vector}
                for pmid, vector in pairs[i : i + args.batch_size]
            ]
            records, _, _ = driver.execute_query(
                SET_VECTORS, {"rows": rows}, database_=NEO4J_DATABASE
            )
            matched += records[0]["matched"] if records else 0
            elapsed = time.monotonic() - started
            rate = matched / elapsed if elapsed else 0
            print(
                f"  batch {n}/{total}  {matched}/{len(pairs)} vectors  "
                f"{rate:.0f}/s  eta {((len(pairs) - matched) / rate / 60) if rate else 0:.1f} min",
                flush=True,
            )
        if matched < len(pairs):
            print(
                f"  NOTE {len(pairs) - matched} pmids had no :Publication node and were "
                f"skipped (run load_publications.py first if that is unexpected)"
            )

        if not args.skip_index:
            driver.execute_query(
                CREATE_INDEX % args.index_name,
                {"dimensions": dims},
                database_=NEO4J_DATABASE,
            )
            print(f"index {args.index_name} ensured; waiting for it to come online...")
            driver.execute_query(
                "CALL db.awaitIndexes(600)", database_=NEO4J_DATABASE
            )

        for query, caption in (
            ("MATCH (p:Publication) WHERE p.embedding IS NOT NULL RETURN count(*) AS c",
             "Publication nodes with an embedding"),
            ("MATCH (p:Publication) WHERE p.embedding IS NULL RETURN count(*) AS c",
             "Publication nodes without one"),
        ):
            records, _, _ = driver.execute_query(query, database_=NEO4J_DATABASE)
            print(f"  {records[0]['c']:>8}  {caption}")
        records, _, _ = driver.execute_query(
            "SHOW INDEXES YIELD name, type, state, populationPercent "
            "WHERE name = $n RETURN type, state, populationPercent",
            {"n": args.index_name},
            database_=NEO4J_DATABASE,
        )
        for r in records:
            print(
                f"  index {args.index_name}: {r['type']} {r['state']} "
                f"{r['populationPercent']}% populated"
            )

        if args.search:
            import embed_publications as ep

            vector, _ = ep.embed_batch([args.search], dimensions=dims)
            records, _, _ = driver.execute_query(
                SEARCH,
                {"index": args.index_name, "k": 5, "vector": vector[0]},
                database_=NEO4J_DATABASE,
            )
            print(f'\nnearest publications to "{args.search}":')
            for r in records:
                print(f"  {r['score']:.3f}  [{r['year']}] {(r['title'] or '')[:80]}")


if __name__ == "__main__":
    main()
