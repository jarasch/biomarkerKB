#!/usr/bin/env python3
"""Compute OpenAI text embeddings for every publication in the corpus.

The embedded text is title + abstract + MeSH terms, built from data/publications.json
and data/mesh_terms.json. Results stream to data/embeddings.jsonl as they arrive --
that file is the resumable job log, so an interrupted or rate-limited run picks up
where it stopped -- and are consolidated into data/embeddings.json at the end.

Credentials come from .env: OPENAI_API_KEY and EMBEDDING_MODEL.

Defaults are 512 dimensions and 4 decimals in the JSON view.

    python3 embed_publications.py --dry-run      # token count + cost, no API calls
    python3 embed_publications.py --limit 20     # small paid smoke test
    python3 embed_publications.py --npy          # also write float32 binary
    python3 embed_publications.py --npy --no-json    # binary only, 46 MB not 98 MB

Storage: the job log holds packed float32 (base64), so it is exact regardless of
--precision, and --npy writes that through unchanged. Only embeddings.json is
rounded. Measured on 512-dim vectors: float32 is lossless for retrieval (max
cosine error 8e-9), 4-decimal JSON costs recall@10 0.999, int8 would cost 0.974.

Cost is driven by input tokens only. At $0.02/1M for text-embedding-3-small the
full corpus is roughly 9.2M tokens, about $0.18 -- unchanged by dimensions.
"""

import argparse
import array
import base64
import collections
import hashlib
import json
import os
import struct
import sys
import time
import urllib.error
import urllib.request
import zipfile

from dotenv import load_dotenv

load_dotenv()

PUBS_JSON = os.path.join("data", "publications.json")
MESH_JSON = os.path.join("data", "mesh_terms.json")
OUT_JSONL = os.path.join("data", "embeddings.jsonl")
OUT_JSON = os.path.join("data", "embeddings.json")

MODEL = os.getenv("EMBEDDING_MODEL", "text-embedding-3-small")

# Two providers serve the same model. Azure routes by DEPLOYMENT name rather than
# model name and authenticates with an api-key header, so both differ from OpenAI.
OPENAI_URL = "https://api.openai.com/v1/embeddings"
OPENAI_KEY = os.getenv("OPENAI_API_KEY")
AZURE_KEY = os.getenv("AZURE_API_KEY")
AZURE_BASE = (os.getenv("AZURE_API_BASE") or "").rstrip("/")
AZURE_VERSION = os.getenv("AZURE_API_VERSION", "2024-02-01")
# The deployment is named by whoever created it; it often matches the model name,
# but Azure will not guess. Set AZURE_DEPLOYMENT when it differs.
AZURE_DEPLOYMENT = os.getenv("AZURE_DEPLOYMENT") or MODEL


def resolve_provider(preference="auto"):
    """Pick a provider -> (name, url, headers). Azure wins when fully configured."""
    azure_ready = bool(AZURE_KEY and AZURE_BASE)
    if preference == "azure" or (preference == "auto" and azure_ready):
        if not azure_ready:
            raise SystemExit("AZURE_API_KEY and AZURE_API_BASE must both be set in .env")
        url = (
            f"{AZURE_BASE}/openai/deployments/{AZURE_DEPLOYMENT}"
            f"/embeddings?api-version={AZURE_VERSION}"
        )
        return "azure", url, {"api-key": AZURE_KEY, "Content-Type": "application/json"}
    if not OPENAI_KEY:
        raise SystemExit("no credentials: set OPENAI_API_KEY, or AZURE_API_KEY + AZURE_API_BASE")
    return (
        "openai",
        OPENAI_URL,
        {"Authorization": f"Bearer {OPENAI_KEY}", "Content-Type": "application/json"},
    )


PROVIDER, API_URL, API_HEADERS = resolve_provider(os.getenv("EMBEDDING_PROVIDER", "auto"))
API_KEY = AZURE_KEY if PROVIDER == "azure" else OPENAI_KEY

# USD per input token, for the cost report only.
PRICE_PER_TOKEN = {
    "text-embedding-3-small": 0.02 / 1_000_000,
    "text-embedding-3-large": 0.13 / 1_000_000,
    "text-embedding-ada-002": 0.10 / 1_000_000,
}

# Azure's S0 embedding deployments meter tokens per minute (250k on this resource),
# so batches are kept well under a single minute's budget and paced below it.
BATCH_SIZE = 128
MAX_INPUT_TOKENS = 8191
DEFAULT_TPM = 225_000  # ~90% of the observed 250k limit, leaves headroom for bursts

_token_window = collections.deque()  # (timestamp, tokens) over the trailing 60s
_tpm_limit = DEFAULT_TPM
_encoder = None


def estimate_tokens(texts):
    """Token estimate used for pacing; exact when tiktoken is present."""
    global _encoder
    if _encoder is None:
        try:
            import tiktoken

            _encoder = tiktoken.get_encoding("cl100k_base")
        except ImportError:
            _encoder = False
    if _encoder:
        return sum(len(_encoder.encode(t)) for t in texts)
    return sum(max(1, len(t) // 4) for t in texts)


def pace(tokens):
    """Block until sending `tokens` keeps the trailing minute under the TPM limit."""
    while True:
        now = time.monotonic()
        while _token_window and now - _token_window[0][0] > 60:
            _token_window.popleft()
        used = sum(t for _, t in _token_window)
        if used + tokens <= _tpm_limit or not _token_window:
            _token_window.append((now, tokens))
            return
        sleep_for = 60 - (now - _token_window[0][0]) + 0.5
        print(
            f"    pacing: {used:,}/{_tpm_limit:,} tokens in the last minute, "
            f"waiting {sleep_for:.0f}s",
            flush=True,
        )
        time.sleep(max(sleep_for, 1))

# 512 dims at 4 decimals was chosen after measuring both: 512 costs the same as
# 1536 and stores 3x smaller, and 4 decimals keeps recall@10 at 0.998 (3 decimals
# does not). See compare_embeddings.py.
DEFAULT_DIMENSIONS = 512
DEFAULT_PRECISION = 4


class QuotaExhausted(RuntimeError):
    """insufficient_quota -- retrying cannot help, so stop the whole run."""


def decode_embedding(value):
    """Accept either a JSON number list or a base64 float32 blob -> list of float."""
    if isinstance(value, str):
        raw = base64.b64decode(value)
        vec = array.array("f")
        vec.frombytes(raw)
        if sys.byteorder != "little":  # the API packs little-endian
            vec.byteswap()
        return list(vec)
    return value


READ_ME = """\
Publication embeddings from the BiomarkerKB knowledge graph
===========================================================

embeddings.npy          float32 matrix, shape (n_publications, n_dimensions),
                        C-order, little-endian. Rows are L2-normalised as returned
                        by the API, so cosine similarity is a plain dot product.
embeddings_pmids.json   {"pmids": [...], "shape": [rows, dims], "dtype": "float32"}
                        The i-th pmid names the i-th row of the matrix.
embeddings_manifest.json Provenance: model, vector width, which text was embedded,
                        token usage, and a sha256 of the matrix.
embeddings.json         Optional text view of the same vectors, rounded. Larger and
                        less precise than the .npy -- prefer the .npy.

Loading:

    import json, numpy as np
    vectors = np.load("embeddings.npy")                  # (n, d) float32
    pmids = json.load(open("embeddings_pmids.json"))["pmids"]
    index = {p: i for i, p in enumerate(pmids)}
    q = vectors[index["25445424"]]
    scores = vectors @ q                                 # cosine, already normalised
    top = np.argsort(-scores)[:10]
    print([pmids[i] for i in top])

Without numpy, the matrix is a 128-byte header followed by rows*dims little-endian
float32 values; array.array('f') reads it directly.

The embedded text is title + abstract + MeSH descriptor names, joined by newlines,
one document per publication. Source records come from NCBI E-utilities (PubMed) and
the NLM MeSH release; see the manifest for exact field list and corpus fingerprint.
"""


def corpus_fingerprint(docs):
    """sha256 over the embedded texts, so vectors can be matched to their corpus."""
    digest = hashlib.sha256()
    for doc in docs:
        digest.update(doc["pmid"].encode())
        digest.update(b"\0")
        digest.update(doc["text"].encode())
        digest.update(b"\0")
    return digest.hexdigest()


def sha256_file(path, chunk=1 << 20):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(chunk), b""):
            digest.update(block)
    return digest.hexdigest()


def write_bundle(zip_path, members):
    """Zip the artefacts plus a README into one file that is safe to hand over."""
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for path in members:
            if path and os.path.exists(path):
                zf.write(path, os.path.basename(path))
        zf.writestr("README.txt", READ_ME)
    return zip_path


def observe_limit(headers):
    """Adopt the deployment's real TPM ceiling when the response advertises one."""
    global _tpm_limit
    reported = headers.get("x-ratelimit-limit-tokens") if headers else None
    if reported and reported.isdigit():
        allowed = int(int(reported) * 0.9)
        if allowed and allowed != _tpm_limit:
            print(f"    TPM limit from provider: {int(reported):,} -> pacing at {allowed:,}")
            _tpm_limit = allowed


def normalise(vector):
    """Scale to unit length so cosine similarity is exactly a dot product.

    Vectors come back at norm 1.0 +/- 2e-4 -- Matryoshka truncation plus float32
    accumulation. That is harmless for ranking, but normalising here makes the
    manifest's `normalised: true` literally true for downstream consumers.
    """
    total = sum(v * v for v in vector) ** 0.5
    if not total:
        return vector
    return [v / total for v in vector]


def encode_f32(vector):
    """float list -> base64 little-endian float32, the job log's storage form."""
    packed = array.array("f", vector)
    if sys.byteorder != "little":
        packed.byteswap()
    return base64.b64encode(packed.tobytes()).decode("ascii")


def write_npy(path, blobs, pmid_index_path):
    """Write float32 .npy from base64 blobs, plus a JSON list of pmids in row order.

    float32 is the natural storage width: the API computes in float32, so this is
    effectively lossless (measured max cosine error 8e-9), it is half the size of
    float64, a third the size of 4-decimal JSON text, and numpy can mmap it without
    parsing. Blobs are written straight through, so --precision never touches it.
    """
    pmids = sorted(blobs, key=int)
    rows = len(pmids)
    dims = len(base64.b64decode(blobs[pmids[0]])) // 4
    dict_text = "{'descr': '<f4', 'fortran_order': False, 'shape': (%d, %d), }" % (rows, dims)
    # npy v1.0: 6-byte magic + 2 version + 2 length, padded so data starts 64-byte aligned.
    dict_text += " " * (64 - ((10 + len(dict_text) + 1) % 64)) + "\n"
    with open(path, "wb") as fh:
        fh.write(b"\x93NUMPY" + bytes([1, 0]))
        fh.write(struct.pack("<H", len(dict_text)))
        fh.write(dict_text.encode("latin1"))
        for pmid in pmids:
            fh.write(base64.b64decode(blobs[pmid]))
    with open(pmid_index_path, "w", encoding="utf-8") as fh:
        json.dump({"pmids": pmids, "shape": [rows, dims], "dtype": "float32"}, fh)
    return rows, dims


def build_texts(pubs, mesh, fields):
    """One embedding input string per publication, in stable pmid order."""
    names = {t["id"]: t["name"] for t in mesh["terms"]}
    terms_by_pmid = {
        a["pmid"]: [names[t["id"]] for t in a["terms"] if t["id"] in names]
        for a in mesh["annotations"]
    }
    docs = []
    for pub in pubs:
        parts = []
        if "title" in fields and pub.get("title"):
            parts.append(pub["title"])
        if "abstract" in fields and pub.get("abstract"):
            parts.append(pub["abstract"])
        if "mesh_terms" in fields:
            terms = terms_by_pmid.get(pub["pmid"])
            if terms:
                parts.append("MeSH: " + ", ".join(terms))
        text = "\n".join(parts).strip()
        if text:
            docs.append({"pmid": pub["pmid"], "text": text})
    return docs


def embed_batch(texts, dimensions=None, retries=5, encoding_format="float"):
    """POST one batch to the embeddings endpoint -> (vectors, prompt_tokens).

    encoding_format='base64' asks the API for packed little-endian float32 instead
    of JSON number text, which is a much smaller and faster-to-parse response for
    the same cost. 'float' is the plain JSON-array form.
    """
    payload = {"input": texts, "encoding_format": encoding_format}
    if PROVIDER != "azure":
        # Azure takes the model from the deployment in the URL.
        payload["model"] = MODEL
    if dimensions:
        payload["dimensions"] = dimensions
    body = json.dumps(payload).encode()
    pace(estimate_tokens(texts))
    for attempt in range(retries + 1):
        req = urllib.request.Request(API_URL, data=body, headers=API_HEADERS)
        try:
            with urllib.request.urlopen(req, timeout=180) as resp:
                data = json.load(resp)
                observe_limit(resp.headers)
            # The API may return items out of order; index puts them back.
            ordered = sorted(data["data"], key=lambda d: d["index"])
            vectors = [normalise(decode_embedding(d["embedding"])) for d in ordered]
            return vectors, data.get("usage", {}).get("prompt_tokens", 0)
        except urllib.error.HTTPError as err:
            detail = err.read().decode("utf-8", "replace")
            if "insufficient_quota" in detail:
                raise QuotaExhausted(detail[:300]) from err
            if "DeploymentNotFound" in detail:
                raise RuntimeError(
                    f"Azure deployment {AZURE_DEPLOYMENT!r} does not exist on "
                    f"{AZURE_BASE}. Deploy {MODEL} in Azure AI Foundry, then set "
                    f"AZURE_DEPLOYMENT in .env to the deployment name you chose."
                ) from err
            if err.code not in (408, 409, 429) and err.code < 500:
                raise RuntimeError(f"HTTP {err.code}: {detail[:300]}") from err
            if attempt == retries:
                raise RuntimeError(f"HTTP {err.code} after {retries} retries: {detail[:300]}") from err
            # 429 here is a rate limit rather than a quota problem. Azure tells us
            # how long to wait; trust that over blind exponential backoff.
            retry_after = err.headers.get("Retry-After") if err.headers else None
            wait = int(retry_after) if retry_after and retry_after.isdigit() else min(2**attempt, 60)
            print(f"    rate limited, waiting {wait}s (attempt {attempt + 1})", flush=True)
            time.sleep(wait)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as err:
            if attempt == retries:
                raise RuntimeError(f"network error after {retries} retries: {err}") from err
            time.sleep(min(2**attempt, 60))
    raise RuntimeError("unreachable")


def load_done(path):
    """PMIDs already embedded -> {pmid: base64 float32}; tolerates a truncated line.

    Keeping the job log (and memory) in packed float32 rather than Python float
    lists matters at this scale: 22,625 x 512 floats would be ~500 MB of list
    objects, versus ~15 MB of base64.
    """
    done = {}
    if not os.path.exists(path):
        return done
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            pmid = rec.get("pmid")
            if not pmid:
                continue
            if rec.get("f32"):
                done[pmid] = rec["f32"]
            elif rec.get("embedding"):  # logs written before float32 storage
                done[pmid] = encode_f32(rec["embedding"])
    return done


def count_tokens(docs):
    """Exact token counts if tiktoken is installed, else a 4-chars-per-token guess."""
    try:
        import tiktoken

        enc = tiktoken.get_encoding("cl100k_base")
        return [len(enc.encode(d["text"])) for d in docs], True
    except ImportError:
        return [max(1, len(d["text"]) // 4) for d in docs], False


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--publications", default=PUBS_JSON)
    ap.add_argument("--mesh", default=MESH_JSON)
    ap.add_argument("--jsonl", default=OUT_JSONL)
    ap.add_argument("--out", default=OUT_JSON)
    ap.add_argument(
        "--fields",
        default="title,abstract,mesh_terms",
        help="which parts to embed (default title,abstract,mesh_terms)",
    )
    ap.add_argument(
        "--dimensions",
        type=int,
        default=DEFAULT_DIMENSIONS,
        help=f"vector width (default {DEFAULT_DIMENSIONS}); cost is unchanged",
    )
    ap.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    ap.add_argument("--limit", type=int, help="only the first N publications")
    ap.add_argument(
        "--precision",
        type=int,
        default=DEFAULT_PRECISION,
        help=f"decimals kept per float in the JSON (0 = full, default {DEFAULT_PRECISION}); "
        "ignored for --npy, which keeps full float32",
    )
    ap.add_argument(
        "--npy",
        default=os.path.join("data", "embeddings.npy"),
        help="float32 binary archive (default data/embeddings.npy) + a pmid index",
    )
    ap.add_argument("--no-npy", action="store_true", help="skip the float32 archive")
    ap.add_argument("--no-json", action="store_true", help="skip the JSON view")
    ap.add_argument(
        "--bundle",
        nargs="?",
        const=os.path.join("data", "embeddings_bundle.zip"),
        help="zip the archive, pmid index, manifest and a README for sharing",
    )
    ap.add_argument(
        "--encoding-format",
        choices=("float", "base64"),
        default="float",
        help="wire format requested from the API; base64 is smaller and faster to parse",
    )
    ap.add_argument("--refetch", action="store_true", help="discard the job log and start over")
    ap.add_argument(
        "--resume-only", action="store_true", help="rebuild embeddings.json from the JSONL"
    )
    ap.add_argument("--dry-run", action="store_true", help="report tokens and cost, call nothing")
    args = ap.parse_args()

    fields = {f.strip() for f in args.fields.split(",") if f.strip()}
    with open(args.publications, encoding="utf-8") as fh:
        pubs = json.load(fh)
    with open(args.mesh, encoding="utf-8") as fh:
        mesh = json.load(fh)
    if args.limit:
        pubs = pubs[: args.limit]

    docs = build_texts(pubs, mesh, fields)
    tokens, exact = count_tokens(docs)
    total_tokens = sum(tokens)
    price = PRICE_PER_TOKEN.get(MODEL)
    oversized = [d["pmid"] for d, t in zip(docs, tokens) if t > MAX_INPUT_TOKENS]

    print(
        f"provider   {PROVIDER}"
        + (f" | deployment {AZURE_DEPLOYMENT} | api-version {AZURE_VERSION}"
           if PROVIDER == "azure" else "")
        + f"\nmodel      {MODEL}"
        + (f" (dimensions={args.dimensions})" if args.dimensions else "")
        + f"\nfields     {','.join(sorted(fields))}"
        f"\ndocuments  {len(docs)}"
        f"\ntokens     {total_tokens:,} ({'exact' if exact else 'estimated'}, "
        f"mean {total_tokens / max(len(docs), 1):.0f}, max {max(tokens or [0]):,})"
        f"\ncost       "
        + (f"${total_tokens * price:.2f}" if price else "unknown price for this model")
    )
    if oversized:
        print(f"WARNING {len(oversized)} documents exceed {MAX_INPUT_TOKENS} tokens: {oversized[:5]}")
    if args.dry_run:
        print("\ndry run -- no API calls made")
        return

    if not API_KEY:
        raise SystemExit("OPENAI_API_KEY missing from .env")

    if args.refetch and os.path.exists(args.jsonl):
        os.remove(args.jsonl)
    done = load_done(args.jsonl)
    todo = [] if args.resume_only else [d for d in docs if d["pmid"] not in done]
    if done:
        print(f"\n{len(done)} already embedded, {len(todo)} to go")

    batches = [todo[i : i + args.batch_size] for i in range(0, len(todo), args.batch_size)]
    started = time.monotonic()
    spent_tokens = embedded = 0

    try:
        with open(args.jsonl, "a", encoding="utf-8") as out:
            for n, batch in enumerate(batches, 1):
                vectors, used = embed_batch(
                    [d["text"] for d in batch],
                    dimensions=args.dimensions,
                    encoding_format=args.encoding_format,
                )
                if len(vectors) != len(batch):
                    raise RuntimeError(
                        f"batch {n}: asked for {len(batch)} vectors, got {len(vectors)}"
                    )
                spent_tokens += used
                for doc, vector in zip(batch, vectors):
                    # The log always holds exact float32; --precision is applied
                    # only when the JSON view is written.
                    blob = encode_f32(vector)
                    out.write(json.dumps({"pmid": doc["pmid"], "f32": blob}) + "\n")
                    done[doc["pmid"]] = blob
                    embedded += 1
                out.flush()
                elapsed = time.monotonic() - started
                rate = embedded / elapsed if elapsed else 0
                print(
                    f"  batch {n}/{len(batches)}  {embedded}/{len(todo)}  "
                    f"{rate:.0f} docs/s  {spent_tokens:,} tokens"
                    + (f"  ${spent_tokens * price:.3f}" if price else "")
                    + f"  eta {((len(todo) - embedded) / rate / 60) if rate else 0:.1f} min",
                    flush=True,
                )
    except QuotaExhausted as err:
        print(
            f"\nSTOPPED: the OpenAI account has no available quota.\n{err}\n"
            f"{embedded} embeddings were written to {args.jsonl}; add billing credit "
            f"and re-run to resume.",
            file=sys.stderr,
        )
    except (RuntimeError, KeyboardInterrupt) as err:
        print(f"\nSTOPPED: {err}\n{embedded} embeddings saved; re-run to resume.", file=sys.stderr)

    if not done:
        return
    dims = len(base64.b64decode(next(iter(done.values())))) // 4
    npy_path = None if args.no_npy else args.npy
    index_path = manifest_path = None

    if npy_path:
        index_path = os.path.splitext(npy_path)[0] + "_pmids.json"
        manifest_path = os.path.splitext(npy_path)[0] + "_manifest.json"
        rows, cols = write_npy(npy_path, done, index_path)
        manifest = {
            "model": MODEL,
            "dimensions": cols,
            "publications": rows,
            "fields": sorted(fields),
            "embedded_text": "title + abstract + MeSH descriptor names, newline joined",
            "dtype": "float32",
            "normalised": True,
            "matrix": os.path.basename(npy_path),
            "matrix_sha256": sha256_file(npy_path),
            "pmid_index": os.path.basename(index_path),
            "corpus_fingerprint_sha256": corpus_fingerprint(docs),
            "source": {
                "publications": os.path.basename(args.publications),
                "mesh": os.path.basename(args.mesh),
                "provider": "NCBI E-utilities (PubMed) + NLM MeSH release",
            },
            "tokens_this_run": spent_tokens or None,
        }
        with open(manifest_path, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, indent=1)
        print(
            f"\n{npy_path} ({os.path.getsize(npy_path) / 1e6:.0f} MB): "
            f"float32 {rows} x {cols}\n"
            f"{index_path}: row order\n"
            f"{manifest_path}: provenance, sha256 {manifest['matrix_sha256'][:16]}..."
        )

    if not args.no_json:
        rounded = []
        for pmid in sorted(done, key=int):
            vector = decode_embedding(done[pmid])
            if args.precision:
                vector = [round(v, args.precision) for v in vector]
            rounded.append({"pmid": pmid, "embedding": vector})
        payload = {
            "model": MODEL,
            "dimensions": dims,
            "fields": sorted(fields),
            "precision": args.precision or "full",
            "count": len(done),
            "embeddings": rounded,
        }
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
        print(
            f"{args.out} ({os.path.getsize(args.out) / 1e6:.0f} MB): "
            f"{len(done)} embeddings, {dims} dimensions"
        )
    if args.bundle:
        members = [npy_path, index_path, manifest_path]
        if not args.no_json:
            members.append(args.out)
        write_bundle(args.bundle, members)
        print(
            f"{args.bundle} ({os.path.getsize(args.bundle) / 1e6:.0f} MB): "
            f"shareable bundle of {sum(1 for m in members if m)} files + README"
        )

    if spent_tokens and price:
        print(f"this run: {spent_tokens:,} tokens, ${spent_tokens * price:.2f}")


if __name__ == "__main__":
    main()
