#!/usr/bin/env python3
"""Pull abstracts and MeSH terms for every PubMed publication in the graph.

PMIDs are read from the :Xref nodes (name = 'PubMed:<id>', id = integer pmid) and
fetched from NCBI EFetch in batches of 200. Three files are written to data/:

  pubmed.jsonl        raw fetched record per line -- the job log that makes the
                      run resumable; re-running only fetches what is missing
  publications.json   [{pmid, title, abstract, year, doi}]  -> :Publication nodes

The MeSH side of the JSONL is turned into data/mesh_terms.json by build_mesh.py,
which also pulls the NLM release for the term hierarchy.

Usage:

    python3 fetch_pubmed.py                       # all PubMed Xrefs in the graph
    python3 fetch_pubmed.py --limit 500           # try it on a small slice first
    python3 fetch_pubmed.py --pmids 25445424,26832966
    python3 fetch_pubmed.py --resume-only         # rebuild publications.json from the JSONL
    python3 fetch_pubmed.py --raw data/pubmed_full.json   # also dump every field

Rate limits: NCBI allows 3 requests/second without an API key and 10 with one.
pubmed.py enforces whichever applies, so this script needs no throttling of its
own; set NCBI_API_KEY and NCBI_EMAIL in .env to use the higher rate. There is no
documented daily cap, but NCBI asks that big jobs run outside US business hours.
"""

import argparse
import json
import os
import sys
import time

import pubmed

OUT_JSONL = os.path.join("data", "pubmed.jsonl")
OUT_PUBS = os.path.join("data", "publications.json")

# Fields kept in the JSONL job log: the graph properties plus the MeSH terms and
# a little citation context. --raw additionally dumps every parsed field.
LOG_FIELDS = (
    "pmid",
    "doi",
    "pmcid",
    "title",
    "abstract",
    "abstract_sections",
    "mesh_terms",
    "chemicals",
    "keywords",
    "journal",
    "journal_abbrev",
    "year",
    "pubdate",
    "publication_types",
)

# The :Publication node properties, exactly as loaded by load_publications.py.
PUBLICATION_FIELDS = ("pmid", "title", "abstract", "year", "doi")


def pmids_from_graph(limit=None):
    """Every distinct PMID referenced by an :Xref node, as a sorted list of str."""
    from db import NEO4J_DATABASE, get_driver

    cypher = (
        "MATCH (x:Xref) WHERE x.name STARTS WITH 'PubMed' "
        "WITH coalesce(toString(x.id), split(x.name, ':')[1]) AS pmid "
        "WHERE pmid =~ '\\\\d+' "
        "RETURN DISTINCT pmid ORDER BY pmid"
    )
    if limit:
        cypher += f" LIMIT {int(limit)}"
    with get_driver() as driver:
        records, _, _ = driver.execute_query(cypher, database_=NEO4J_DATABASE)
    return [r["pmid"] for r in records]


def load_done(path):
    """PMIDs already in the JSONL file -> {pmid: record}, skipping bad lines."""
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
                continue  # truncated final line from a killed run
            if rec.get("pmid"):
                done[rec["pmid"]] = rec
    return done


def write_publications(done, path):
    """Write [{pmid, title, abstract, year, doi}] for every record that exists."""
    pubs = [
        {f: rec.get(f) for f in PUBLICATION_FIELDS}
        for rec in done.values()
        if not rec.get("not_found")
    ]
    pubs.sort(key=lambda p: int(p["pmid"]))
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(pubs, fh, ensure_ascii=False, indent=1)
    return pubs


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pmids", help="comma-separated PMIDs instead of querying Neo4j")
    ap.add_argument("--limit", type=int, help="only the first N PMIDs from the graph")
    ap.add_argument(
        "--batch-size", type=int, default=pubmed.BATCH_SIZE, help="PMIDs per EFetch call"
    )
    ap.add_argument(
        "--refetch", action="store_true", help="ignore the existing JSONL and start over"
    )
    ap.add_argument(
        "--resume-only",
        action="store_true",
        help="rebuild the JSON files from the existing JSONL without fetching",
    )
    ap.add_argument("--jsonl", default=OUT_JSONL)
    ap.add_argument("--publications", default=OUT_PUBS)
    ap.add_argument("--raw", help="also dump every parsed field to this JSON path")
    args = ap.parse_args()

    os.makedirs(os.path.dirname(args.jsonl) or ".", exist_ok=True)

    if args.refetch and os.path.exists(args.jsonl):
        os.remove(args.jsonl)
    done = load_done(args.jsonl)

    if args.resume_only:
        todo = []
        print(f"{len(done)} records already in {args.jsonl}")
    else:
        if args.pmids:
            pmids = pubmed.normalise_pmids(args.pmids.split(","))
        else:
            pmids = pmids_from_graph(args.limit)
            print(f"{len(pmids)} distinct PubMed ids in the graph")
        todo = [p for p in pmids if p not in done]
        if done:
            print(f"{len(done)} already fetched, {len(todo)} to go")

    batches = [
        todo[i : i + args.batch_size] for i in range(0, len(todo), args.batch_size)
    ]
    started = time.monotonic()
    fetched = missing = 0

    with open(args.jsonl, "a", encoding="utf-8") as out:
        for n, batch in enumerate(batches, 1):
            try:
                records = pubmed.fetch_records(batch)
            except Exception as err:  # noqa: BLE001 - keep going, log the batch
                print(f"  batch {n}/{len(batches)} FAILED: {err}", file=sys.stderr)
                continue
            for pmid in batch:
                rec = records.get(pmid)
                if rec is None:
                    # PubMed returned nothing for this id (deleted or wrong id).
                    # Record it so a resumed run does not ask again.
                    rec = {"pmid": pmid, "abstract": None, "mesh_terms": [], "not_found": True}
                    missing += 1
                else:
                    rec = {k: rec.get(k) for k in LOG_FIELDS}
                out.write(json.dumps(rec, ensure_ascii=False) + "\n")
                done[pmid] = rec
                fetched += 1
            out.flush()
            elapsed = time.monotonic() - started
            rate = fetched / elapsed if elapsed else 0
            eta = (len(todo) - fetched) / rate if rate else 0
            print(
                f"  batch {n}/{len(batches)}  {fetched}/{len(todo)} records  "
                f"{rate:.0f}/s  eta {eta / 60:.1f} min",
                flush=True,
            )

    pubs = write_publications(done, args.publications)
    if args.raw:
        with open(args.raw, "w", encoding="utf-8") as fh:
            json.dump(done, fh, ensure_ascii=False, indent=1)

    def mb(path):
        return os.path.getsize(path) / 1e6

    with_abstract = sum(1 for p in pubs if p.get("abstract"))
    with_title = sum(1 for p in pubs if p.get("title"))
    with_doi = sum(1 for p in pubs if p.get("doi"))
    with_year = sum(1 for p in pubs if p.get("year"))
    not_found = sum(1 for r in done.values() if r.get("not_found"))
    pct = lambda n: f"{100 * n / max(len(pubs), 1):.0f}%"  # noqa: E731
    print(
        f"\n{args.publications} ({mb(args.publications):.1f} MB): {len(pubs)} publications\n"
        f"  title    {with_title} ({pct(with_title)})\n"
        f"  abstract {with_abstract} ({pct(with_abstract)})\n"
        f"  year     {with_year} ({pct(with_year)})\n"
        f"  doi      {with_doi} ({pct(with_doi)})\n"
        f"{args.jsonl} ({mb(args.jsonl):.1f} MB): {len(done)} fetched, "
        f"{not_found} not in PubMed"
    )
    if missing:
        print(f"  ({missing} ids returned no record this run)")


if __name__ == "__main__":
    main()
