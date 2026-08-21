#!/usr/bin/env python3
"""Compare 512- vs 1536-dimension embeddings on real retrieval, before committing.

Embeds the same sample of publications at both widths and measures how much
retrieval agreement is lost by shortening, using the full-width full-precision
vectors as the reference ranking. Also measures what --precision rounding costs on
those same real vectors.

    python3 compare_embeddings.py --dry-run
    python3 compare_embeddings.py --sample 300

A 300-document sample is ~120k tokens per width, so the whole comparison costs
under a cent at text-embedding-3-small rates.
"""

import argparse
import json
import os

import numpy as np

import embed_publications as ep

PUBS_JSON = os.path.join("data", "publications.json")
MESH_JSON = os.path.join("data", "mesh_terms.json")
OUT_JSON = os.path.join("data", "embedding_comparison.json")


def normalise(matrix):
    return matrix / np.linalg.norm(matrix, axis=1, keepdims=True)


def rankings(vectors, k):
    """Top-k neighbour indices per row, excluding self."""
    sim = normalise(vectors) @ normalise(vectors).T
    np.fill_diagonal(sim, -2.0)
    return np.argsort(-sim, axis=1)[:, :k], sim


def agreement(reference_top, candidate_top, k):
    """Mean overlap of top-k neighbour sets, and top-1 agreement."""
    overlap = np.mean(
        [
            len(set(reference_top[i, :k]) & set(candidate_top[i, :k])) / k
            for i in range(reference_top.shape[0])
        ]
    )
    top1 = float(np.mean(reference_top[:, 0] == candidate_top[:, 0]))
    return float(overlap), top1


def embed_all(docs, dimensions, batch_size):
    vectors, tokens = [], 0
    for i in range(0, len(docs), batch_size):
        batch = docs[i : i + batch_size]
        vecs, used = ep.embed_batch([d["text"] for d in batch], dimensions=dimensions)
        vectors.extend(vecs)
        tokens += used
        print(f"  {dimensions or 'default'} dims: {len(vectors)}/{len(docs)}", flush=True)
    return np.array(vectors, dtype=np.float64), tokens


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sample", type=int, default=300, help="publications to embed")
    ap.add_argument("--dims", default="1536,512", help="widths to compare, reference first")
    ap.add_argument("--precisions", default="6,4,3", help="rounding levels to test")
    ap.add_argument("--k", type=int, default=10, help="neighbourhood size for recall@k")
    ap.add_argument("--batch-size", type=int, default=256)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--out", default=OUT_JSON)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    widths = [int(d) for d in args.dims.split(",")]
    precisions = [int(p) for p in args.precisions.split(",")]

    with open(PUBS_JSON, encoding="utf-8") as fh:
        pubs = json.load(fh)
    with open(MESH_JSON, encoding="utf-8") as fh:
        mesh = json.load(fh)
    docs = ep.build_texts(pubs, mesh, {"title", "abstract", "mesh_terms"})

    # Sample deterministically so reruns compare like with like.
    rng = np.random.default_rng(args.seed)
    picked = sorted(rng.choice(len(docs), size=min(args.sample, len(docs)), replace=False))
    docs = [docs[i] for i in picked]

    tokens, _ = ep.count_tokens(docs)
    price = ep.PRICE_PER_TOKEN.get(ep.MODEL, 0)
    print(
        f"model {ep.MODEL} | {len(docs)} documents | {sum(tokens):,} tokens per width\n"
        f"widths {widths} | estimated cost ${sum(tokens) * len(widths) * price:.4f}"
    )
    if args.dry_run:
        print("dry run -- no API calls made")
        return

    results, embeddings = {}, {}
    for width in widths:
        embeddings[width], used = embed_all(docs, width, args.batch_size)
        results[f"tokens_{width}"] = used

    reference_width = widths[0]
    ref_top, _ = rankings(embeddings[reference_width], args.k)

    rows = []
    for width in widths:
        for prec in [None] + precisions:
            vectors = embeddings[width]
            if prec is not None:
                vectors = np.round(vectors, prec)
            top, _ = rankings(vectors, args.k)
            overlap, top1 = agreement(ref_top, top, args.k)
            rows.append(
                {
                    "dimensions": width,
                    "precision": prec or "full",
                    f"recall@{args.k}": round(overlap, 4),
                    "top1_agreement": round(top1, 4),
                }
            )

    print(f"\nreference = {reference_width} dims, full precision")
    print(f"{'dims':>6} {'precision':>10} {'recall@'+str(args.k):>12} {'top1 agree':>11}")
    for r in rows:
        print(
            f"{r['dimensions']:>6} {str(r['precision']):>10} "
            f"{r[f'recall@{args.k}']:>12.3f} {r['top1_agreement']:>11.3f}"
        )

    payload = {
        "model": ep.MODEL,
        "sample_size": len(docs),
        "k": args.k,
        "reference": {"dimensions": reference_width, "precision": "full"},
        "rows": rows,
        "tokens": {k: v for k, v in results.items()},
    }
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=1)
    print(f"\nwritten to {args.out}")


if __name__ == "__main__":
    main()
