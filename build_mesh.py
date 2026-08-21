#!/usr/bin/env python3
"""Build the MeSH vocabulary, hierarchy and annotations JSON for the graph load.

Two inputs are combined:

  data/desc<year>.xml, data/qual<year>.xml   the NLM MeSH releases -- the only
      source of TREE NUMBERS, which is what actually encodes the hierarchy
      (Breast Neoplasms = C04.588.180 + C17.800.090.500, so it has two parents)
  data/pubmed.jsonl                          the fetched PubMed records, which
      supply per-publication annotations: descriptor, its qualifiers and the
      major-topic flag

Output data/mesh_terms.json:

  terms      [{id, name, type, tree_numbers, publication_count}]  descriptors AND
             qualifiers, one :MeshTerm label for both, distinguished by `type`
  hierarchy  [{child, parent}]  derived by stripping the last tree-number element
  annotations[{pmid, terms: [{id, major_topic, qualifier_ids}]}]

By default only the terms used by the corpus plus all of their ancestors are
emitted, so every term still reaches a tree root. --all-terms emits the complete
MeSH release instead.

    python3 build_mesh.py --download     # fetch the NLM XML if not present
    python3 build_mesh.py
    python3 build_mesh.py --all-terms
"""

import argparse
import collections
import json
import os
import urllib.request
import xml.etree.ElementTree as ET

MESH_YEAR = 2026
NLM_BASE = "https://nlmpubs.nlm.nih.gov/projects/mesh/MESH_FILES/xmlmesh"

DESC_XML = os.path.join("data", f"desc{MESH_YEAR}.xml")
QUAL_XML = os.path.join("data", f"qual{MESH_YEAR}.xml")
PUBMED_JSONL = os.path.join("data", "pubmed.jsonl")
OUT_MESH = os.path.join("data", "mesh_terms.json")


def download(path, url):
    if os.path.exists(path):
        print(f"  {path} already present ({os.path.getsize(path) / 1e6:.0f} MB)")
        return
    print(f"  downloading {url} -> {path}")
    urllib.request.urlretrieve(url, path)
    print(f"  got {os.path.getsize(path) / 1e6:.0f} MB")


def parse_mesh_xml(path, record_tag, ui_tag, name_path, kind):
    """Stream one NLM MeSH file -> {ui: {id, name, type, tree_numbers}}.

    iterparse + clear() keeps the 313 MB descriptor file off the heap.
    """
    terms = {}
    for _, el in ET.iterparse(path, events=("end",)):
        if el.tag != record_tag:
            continue
        ui = el.findtext(ui_tag)
        if ui:
            terms[ui] = {
                "id": ui,
                "name": el.findtext(name_path),
                "type": kind,
                "tree_numbers": sorted(
                    t.text for t in el.findall("TreeNumberList/TreeNumber") if t.text
                ),
            }
        el.clear()
    return terms


def build_hierarchy(terms):
    """child -> parent edges from tree numbers, e.g. C04.588.180 -> C04.588.

    A term with several tree numbers gets several parents; MeSH is a poly-hierarchy,
    not a tree. Top-level numbers like 'C04' have no descriptor parent (the bare
    category letter is not a descriptor), so those terms become roots.
    """
    by_tree = {}
    for term in terms.values():
        for tn in term["tree_numbers"]:
            by_tree[tn] = term["id"]
    edges = set()
    for term in terms.values():
        for tn in term["tree_numbers"]:
            if "." not in tn:
                continue
            parent = by_tree.get(tn.rsplit(".", 1)[0])
            if parent and parent != term["id"]:
                edges.add((term["id"], parent))
    return by_tree, edges


def ancestors_of(term_ids, terms, by_tree):
    """Every term reachable upwards from term_ids, via tree-number prefixes."""
    keep = set()
    for tid in term_ids:
        term = terms.get(tid)
        if not term:
            continue
        keep.add(tid)
        for tn in term["tree_numbers"]:
            parts = tn.split(".")
            for i in range(1, len(parts)):
                ancestor = by_tree.get(".".join(parts[:i]))
                if ancestor:
                    keep.add(ancestor)
    return keep


def read_annotations(path):
    """pubmed.jsonl -> (annotations, publication_count per term id).

    Qualifiers are kept per descriptor, so 'Breast Neoplasms/genetics' survives as
    a pair rather than collapsing into two unrelated facts.
    """
    annotations = []
    counts = collections.Counter()
    qualifier_counts = collections.Counter()
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if rec.get("not_found"):
                continue
            seen = {}
            for mh in rec.get("mesh_terms") or []:
                uid = mh.get("id")
                if not uid:
                    continue
                quals = [q["id"] for q in mh.get("qualifiers") or [] if q.get("id")]
                entry = seen.setdefault(
                    uid, {"id": uid, "major_topic": False, "qualifier_ids": []}
                )
                entry["major_topic"] = entry["major_topic"] or bool(mh.get("major_topic"))
                for q in quals:
                    if q not in entry["qualifier_ids"]:
                        entry["qualifier_ids"].append(q)
                qualifier_counts.update(set(quals))
            if seen:
                counts.update(seen.keys())
                annotations.append(
                    {"pmid": rec["pmid"], "terms": list(seen.values())}
                )
    annotations.sort(key=lambda a: int(a["pmid"]))
    return annotations, counts, qualifier_counts


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--download", action="store_true", help="fetch the NLM XML releases")
    ap.add_argument(
        "--all-terms",
        action="store_true",
        help="emit the whole MeSH release, not just used terms plus their ancestors",
    )
    ap.add_argument("--jsonl", default=PUBMED_JSONL)
    ap.add_argument("--out", default=OUT_MESH)
    args = ap.parse_args()

    if args.download:
        download(DESC_XML, f"{NLM_BASE}/desc{MESH_YEAR}.xml")
        download(QUAL_XML, f"{NLM_BASE}/qual{MESH_YEAR}.xml")
    for path in (DESC_XML, QUAL_XML):
        if not os.path.exists(path):
            raise SystemExit(f"{path} missing -- rerun with --download")

    print("parsing MeSH release...")
    terms = parse_mesh_xml(
        DESC_XML, "DescriptorRecord", "DescriptorUI", "DescriptorName/String", "descriptor"
    )
    quals = parse_mesh_xml(
        QUAL_XML, "QualifierRecord", "QualifierUI", "QualifierName/String", "qualifier"
    )
    terms.update(quals)
    by_tree, edges = build_hierarchy(terms)
    print(
        f"  {len(terms) - len(quals)} descriptors, {len(quals)} qualifiers, "
        f"{len(edges)} parent/child edges in the release"
    )

    print("reading annotations...")
    annotations, counts, qualifier_counts = read_annotations(args.jsonl)
    used = set(counts) | set(qualifier_counts)
    print(
        f"  {len(annotations)} publications, {sum(len(a['terms']) for a in annotations)} "
        f"annotations, {len(counts)} descriptors and {len(qualifier_counts)} qualifiers used"
    )

    unknown = used - set(terms)
    if unknown:
        # Descriptors retired between the article's indexing year and this release.
        print(f"  {len(unknown)} annotated ids are not in the {MESH_YEAR} release")

    keep = set(terms) if args.all_terms else ancestors_of(used, terms, by_tree)
    out_terms = [
        {**terms[tid], "publication_count": counts.get(tid, 0) or qualifier_counts.get(tid, 0)}
        for tid in sorted(keep)
    ]
    out_edges = [
        {"child": c, "parent": p} for c, p in sorted(edges) if c in keep and p in keep
    ]

    payload = {
        "mesh_year": MESH_YEAR,
        "terms": out_terms,
        "hierarchy": out_edges,
        "annotations": annotations,
    }
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=1)

    have_parent = {e["child"] for e in out_edges}
    print(
        f"\n{args.out} ({os.path.getsize(args.out) / 1e6:.1f} MB)\n"
        f"  terms      {len(out_terms)} "
        f"({sum(1 for t in out_terms if t['type'] == 'descriptor')} descriptors, "
        f"{sum(1 for t in out_terms if t['type'] == 'qualifier')} qualifiers)\n"
        f"  hierarchy  {len(out_edges)} child->parent edges, "
        f"{len(keep) - len(have_parent)} tree roots\n"
        f"  annotated  {len(used & keep)} terms carry publications\n"
        f"  with quals {sum(1 for a in annotations for t in a['terms'] if t['qualifier_ids'])} "
        f"descriptor annotations have qualifiers"
    )


if __name__ == "__main__":
    main()
