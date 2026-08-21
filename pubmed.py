#!/usr/bin/env python3
"""Pull publication metadata, abstracts and full text for PubMed identifiers.

All public functions take a PubMed id (int or str, with or without a "PubMed:"
prefix) or a list of them. Three NCBI services are used, none of which needs a
key -- an optional NCBI_API_KEY in .env just raises the rate limit from 3 to 10
requests per second:

  EFetch (E-utilities)  metadata + abstract + MeSH, up to 200 ids per call
  ID Converter (PMC)    PMID -> PMCID / DOI, up to 200 ids per call
  BioC (PMC OA)         section-wise full text, one id per call, OA subset only

Run directly to inspect a single record:

    python3 pubmed.py 25445424
    python3 pubmed.py 30150713 --fulltext
"""

import json
import os
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

from dotenv import load_dotenv

load_dotenv()

EUTILS = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"
IDCONV = "https://pmc.ncbi.nlm.nih.gov/tools/idconv/api/v1/articles/"
BIOC = "https://www.ncbi.nlm.nih.gov/research/bionlp/RESTful/pmcoa.cgi/BioC_json"

# NCBI asks every client to identify itself; tool/email are appended to requests.
TOOL = "biomarkerKB"
EMAIL = os.getenv("NCBI_EMAIL", "")
API_KEY = os.getenv("NCBI_API_KEY", "")

BATCH_SIZE = 200  # hard limit of both EFetch (practical) and the ID converter
_MIN_INTERVAL = 0.11 if API_KEY else 0.34  # 10/s with a key, 3/s without
_last_request = 0.0


def _get(url, params=None, retries=4):
    """Rate-limited GET returning the raw response body as text.

    Retries with exponential backoff on the transient failures NCBI throws under
    load (429 rate limit, 5xx, connection resets) so long bulk runs survive them.
    """
    global _last_request
    if params:
        params = {**params, "tool": TOOL}
        if EMAIL:
            params["email"] = EMAIL
        if API_KEY:
            params["api_key"] = API_KEY
        url = f"{url}?{urllib.parse.urlencode(params)}"
    for attempt in range(retries + 1):
        wait = _MIN_INTERVAL - (time.monotonic() - _last_request)
        if wait > 0:
            time.sleep(wait)
        _last_request = time.monotonic()
        try:
            with urllib.request.urlopen(url, timeout=120) as resp:
                return resp.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as err:
            transient = err.code == 429 or err.code >= 500
            if not transient or attempt == retries:
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            if attempt == retries:
                raise
        time.sleep(2**attempt)


def normalise_pmids(pmids):
    """Accept 25445424, '25445424', 'PubMed:25445424' or a list -> list of str."""
    if isinstance(pmids, (str, int)):
        pmids = [pmids]
    out = []
    for p in pmids:
        p = str(p).strip()
        if ":" in p:
            p = p.split(":", 1)[1]
        if p:
            out.append(p)
    return out


def _text(node):
    """Flatten an element's text, including inline markup like <i> or <sup>."""
    return "".join(node.itertext()).strip() if node is not None else None


def _parse_article(art):
    """Turn one <PubmedArticle> element into a flat dict."""
    cit = art.find("MedlineCitation")
    a = cit.find("Article")
    journal = a.find("Journal")
    pubdate = journal.find("JournalIssue/PubDate")

    authors = []
    for au in a.findall("AuthorList/Author"):
        name = _text(au.find("CollectiveName")) or " ".join(
            filter(None, [_text(au.find("ForeName")), _text(au.find("LastName"))])
        )
        if not name:
            continue
        authors.append(
            {
                "name": name,
                "last_name": _text(au.find("LastName")),
                "fore_name": _text(au.find("ForeName")),
                "initials": _text(au.find("Initials")),
                "orcid": next(
                    (
                        _text(i)
                        for i in au.findall("Identifier")
                        if i.get("Source") == "ORCID"
                    ),
                    None,
                ),
                "affiliations": [
                    _text(af) for af in au.findall("AffiliationInfo/Affiliation")
                ],
            }
        )

    # Structured abstracts split into several labelled <AbstractText> elements.
    sections = [
        {"label": ab.get("Label"), "text": _text(ab)}
        for ab in a.findall("Abstract/AbstractText")
    ]
    abstract = "\n\n".join(
        (f"{s['label']}: {s['text']}" if s["label"] else s["text"])
        for s in sections
        if s["text"]
    )

    mesh = []
    for mh in cit.findall("MeshHeadingList/MeshHeading"):
        desc = mh.find("DescriptorName")
        mesh.append(
            {
                "id": desc.get("UI"),
                "term": _text(desc),
                "major_topic": desc.get("MajorTopicYN") == "Y",
                "qualifiers": [
                    {"id": q.get("UI"), "term": _text(q)}
                    for q in mh.findall("QualifierName")
                ],
            }
        )

    ids = {
        i.get("IdType"): _text(i)
        for i in art.findall("PubmedData/ArticleIdList/ArticleId")
    }

    return {
        "pmid": _text(cit.find("PMID")),
        "doi": ids.get("doi"),
        "pmcid": ids.get("pmc"),
        "title": _text(a.find("ArticleTitle")),
        "abstract": abstract or None,
        "abstract_sections": sections,
        "journal": _text(journal.find("Title")),
        "journal_abbrev": _text(journal.find("ISOAbbreviation")),
        "issn": _text(journal.find("ISSN")),
        "volume": _text(journal.find("JournalIssue/Volume")),
        "issue": _text(journal.find("JournalIssue/Issue")),
        "pages": _text(a.find("Pagination/MedlinePgn")),
        "year": _text(pubdate.find("Year")) if pubdate is not None else None,
        "pubdate": " ".join(
            filter(
                None,
                [
                    _text(pubdate.find("Year")),
                    _text(pubdate.find("Month")),
                    _text(pubdate.find("Day")),
                ],
            )
        )
        if pubdate is not None
        else None,
        "language": [_text(l) for l in a.findall("Language")],
        "publication_types": [
            _text(t) for t in a.findall("PublicationTypeList/PublicationType")
        ],
        "authors": authors,
        "mesh_terms": mesh,
        "chemicals": [
            {
                "registry_number": _text(c.find("RegistryNumber")),
                "name": _text(c.find("NameOfSubstance")),
                "id": c.find("NameOfSubstance").get("UI"),
            }
            for c in cit.findall("ChemicalList/Chemical")
        ],
        "keywords": [_text(k) for k in cit.findall("KeywordList/Keyword")],
        "grants": [
            {
                "id": _text(g.find("GrantID")),
                "agency": _text(g.find("Agency")),
                "country": _text(g.find("Country")),
            }
            for g in a.findall("GrantList/Grant")
        ],
        "references": [
            {
                "citation": _text(r.find("Citation")),
                "pmid": next(
                    (
                        _text(i)
                        for i in r.findall("ArticleIdList/ArticleId")
                        if i.get("IdType") == "pubmed"
                    ),
                    None,
                ),
            }
            for r in art.findall(".//ReferenceList/Reference")
        ],
    }


def fetch_records(pmids):
    """Metadata + abstract for one or many PMIDs -> {pmid: record}."""
    pmids = normalise_pmids(pmids)
    records = {}
    for i in range(0, len(pmids), BATCH_SIZE):
        chunk = pmids[i : i + BATCH_SIZE]
        xml = _get(
            f"{EUTILS}/efetch.fcgi",
            {"db": "pubmed", "id": ",".join(chunk), "retmode": "xml"},
        )
        root = ET.fromstring(xml)
        for art in root.iter("PubmedArticle"):
            rec = _parse_article(art)
            records[rec["pmid"]] = rec
        # Retracted/withdrawn items come back as <PubmedBookArticle> instead.
        for art in root.iter("PubmedBookArticle"):
            pmid = art.findtext(".//PMID")
            records.setdefault(
                pmid,
                {"pmid": pmid, "title": art.findtext(".//BookTitle"), "abstract": None},
            )
    return records


def fetch_record(pmid):
    """Metadata + abstract for a single PMID, or None if PubMed has no record."""
    return fetch_records(pmid).get(normalise_pmids(pmid)[0])


def resolve_pmc(pmids):
    """Map PMIDs to PMCID/DOI -> {pmid: {'pmcid': ..., 'doi': ...}}.

    A missing pmcid means the article is not in PMC at all, so no full text can
    be retrieved.
    """
    pmids = normalise_pmids(pmids)
    out = {}
    for i in range(0, len(pmids), BATCH_SIZE):
        chunk = pmids[i : i + BATCH_SIZE]
        data = json.loads(
            _get(IDCONV, {"ids": ",".join(chunk), "format": "json", "idtype": "pmid"})
        )
        for rec in data.get("records", []):
            out[str(rec.get("pmid") or rec.get("requested-id"))] = {
                "pmcid": rec.get("pmcid"),
                "doi": rec.get("doi"),
                "error": rec.get("errmsg"),
            }
    return out


def fetch_fulltext(pmid):
    """Section-wise full text from the PMC Open Access subset, or None.

    Returns {'pmcid', 'license', 'sections': [{'section', 'type', 'text'}, ...],
    'text'}. None means the article is either not in PMC or in PMC but not in the
    Open Access subset -- roughly half of PMC articles fall in the latter group.
    """
    pmid = normalise_pmids(pmid)[0]
    body = _get(f"{BIOC}/{pmid}/unicode")
    if body.lstrip().startswith("[Error]"):
        return None
    data = json.loads(body)
    collection = data[0] if isinstance(data, list) else data
    docs = collection.get("documents") or []
    if not docs:
        return None
    doc = docs[0]
    sections = [
        {
            "section": p["infons"].get("section_type"),
            "type": p["infons"].get("type"),
            "text": p.get("text", ""),
        }
        for p in doc.get("passages", [])
        if p.get("text")
    ]
    return {
        "pmcid": doc.get("id"),
        "license": doc.get("infons", {}).get("license"),
        "sections": sections,
        "text": "\n\n".join(s["text"] for s in sections),
    }


def fetch_publication(pmid, with_fulltext=True):
    """Everything available for one PMID: metadata, abstract and full text."""
    rec = fetch_record(pmid) or {"pmid": normalise_pmids(pmid)[0]}
    ids = resolve_pmc(pmid).get(rec["pmid"], {})
    rec["pmcid"] = rec.get("pmcid") or ids.get("pmcid")
    rec["doi"] = rec.get("doi") or ids.get("doi")
    rec["fulltext"] = fetch_fulltext(pmid) if with_fulltext and rec["pmcid"] else None
    return rec


def _summarise(rec):
    print(f"PMID      {rec['pmid']}")
    print(f"Title     {rec.get('title')}")
    print(f"Journal   {rec.get('journal_abbrev')} {rec.get('pubdate')}")
    print(f"DOI/PMCID {rec.get('doi')} / {rec.get('pmcid')}")
    print(f"Authors   {len(rec.get('authors') or [])}")
    for au in rec.get("authors") or []:
        print(f"          {au['name']} -- {(au['affiliations'] or [''])[0][:70]}")
    abstract = rec.get("abstract")
    print(f"Abstract  {len(abstract) if abstract else 0} chars")
    if abstract:
        print(f"          {abstract[:400]}...")
    print(
        "MeSH      "
        + ", ".join(f"{m['term']} ({m['id']})" for m in rec.get("mesh_terms") or [])
    )
    print("Keywords  " + ", ".join(rec.get("keywords") or []))
    print("Chemicals " + ", ".join(c["name"] for c in rec.get("chemicals") or []))
    print("Types     " + ", ".join(rec.get("publication_types") or []))
    ft = rec.get("fulltext")
    if ft:
        print(f"Full text {len(ft['text'])} chars, {len(ft['sections'])} passages "
              f"({ft['pmcid']}, license {ft['license']})")
        for s in ft["sections"][:10]:
            print(f"          [{s['section']}/{s['type']}] {s['text'][:80]}")
    else:
        print("Full text not available (not in the PMC Open Access subset)")


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if not a.startswith("-")]
    if not args:
        sys.exit("usage: python3 pubmed.py <pmid> [<pmid> ...] [--json]")
    for pmid in args:
        rec = fetch_publication(pmid)
        if "--json" in sys.argv:
            print(json.dumps(rec, indent=2))
        else:
            _summarise(rec)
            print()
