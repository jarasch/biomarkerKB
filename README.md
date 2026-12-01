# BiomarkerKB → Graph Database

Tooling to download the [BiomarkerKB](https://data.biomarkerkb.org/) datasets and
(eventually) load them into a graph database (Neo4j).

**BiomarkerKB** is a [Common Fund Data Ecosystem (CFDE)](https://commonfund.nih.gov/dataecosystem)
sponsored project that organizes and integrates biomarker data from many public
sources, connecting it to contextual information for a systems-level view of
biomarkers. The goal of this repo is to turn that integrated data into a graph
database.

## Repository layout

```
biomarkerKB/
├── download_data.py     # downloads all datasets from data.biomarkerkb.org
├── data/                # downloaded datasets (git-ignored; ~800 MB)
│   ├── *.tsv            # 23 biomarker datasets
│   ├── *.tar.gz         # 2 graph/RDF archives
│   └── manifest.json    # generated index of everything fetched
└── README.md
```

## Getting the data

```bash
python3 download_data.py
```

If the site gives you an SSL cert error and you want to bypass:

```
uv run python download_data.py --insecure
```

### Dataset reference (direct download)

The reviewed datasets for the current release live under this directory:

```
https://data.biomarkerkb.org/ln2data/releases/data/current/reviewed/
```

They can be mirrored directly (bypassing the `/dsapi` API) with `wget`:

```bash
wget -r -l1 -np -nd -R "index.html*" https://data.biomarkerkb.org/ln2data/releases/data/current/reviewed/
```

Flags: `-r -l1` recurse one level, `-np` stay within the reviewed/ path, `-nd`
flatten (no directory tree), `-R "index.html*"` skip the auto-generated listing
pages.

No third-party dependencies — the script uses only the Python standard library
(Python 3.8+). Files are written to `./data/`, and a `data/manifest.json` is
generated recording the `bcoid`, title, filename, type, source URL, size, and
description of each dataset. Re-running is idempotent (files are overwritten), so
it picks up new releases.

### How it works

`data.biomarkerkb.org` is a React single-page app with no static file listing.
The script mirrors what the web app does against its JSON API (`/dsapi`):

1. `POST /dsapi/dataset/getall` → catalog of every dataset.
2. `POST /dsapi/dataset/detail {bcoid}` → per-dataset detail containing a static
   `downloadurl` (e.g. `/ln2data/releases/data/v-3.2.2/reviewed/xrefs.tsv`).
3. `GET <downloadurl>` → the actual data file.

## Datasets

The current release (**v-3.2.2**) publishes **23 TSV** files plus **2 gzipped
archives** — 25 datasets, ~804 MB total. There are no standalone CSV/JSON *data*
files in this release; everything is TSV plus the two graph archives.

| BCO ID | File | Type | Size (MB) | Description |
|--------|------|------|----------:|-------------|
| BMK_000007 | `masterlist.tsv` | tsv | 280.8 | BiomarkerKB Masterlist (integrated) |
| BMK_000016 | `biomarkers_clinvar.tsv` | tsv | 250.4 | ClinVar Biomarkers |
| BMK_000010 | `xrefs.tsv` | tsv | 139.3 | Cross-references for all biomarkers |
| BMK_000024 | `annotations.tsv` | tsv | 75.9 | Protein function annotations & cross-references |
| BMK_000004 | `biomarkers_gwas.tsv` | tsv | 16.0 | GWAS Biomarkers |
| BMK_000005 | `biomarkers_civic.tsv` | tsv | 3.7 | CIViC Biomarkers |
| BMK_000015 | `biomarkers_civic_metakb.tsv` | tsv | 1.9 | CIViC Biomarkers from MetaKB |
| BMK_000008 | `biomarkers_oncomx.tsv` | tsv | 0.6 | OncoMX Biomarkers |
| BMK_000014 | `biomarkers_mw_loinc.tsv` | tsv | 0.6 | MW LOINC Biomarkers |
| BMK_000018 | `biomarkers_PMC_biomarker_sets.tsv` | tsv | 0.5 | PubMed Central biomarker gene set curation |
| BMK_000013 | `biomarkers_cgi.tsv` | tsv | 0.2 | Cancer Genome Interpreter Biomarkers |
| BMK_000009 | `biomarkers_opentargets.tsv` | tsv | 0.2 | OpenTargets Biomarkers |
| BMK_000017 | `biomarkers_sennet.tsv` | tsv | 0.2 | SenNet Biomarkers |
| BMK_000001 | `biomarkers_mw_newborn_screening.tsv` | tsv | 0.2 | Metabolite Workbench newborn-screening biomarkers |
| BMK_000022 | `entity_normalranges_gwdc.tsv` | tsv | 0.1 | Reference ranges for clinical lab proteins (GWDC cohort) |
| BMK_000026 | `biomarkers_exposure_agents.tsv` | tsv | 0.1 | Chemical exposure biomarkers & metabolites |
| BMK_000003 | `biomarkers_llm_glycan.tsv` | tsv | 0.1 | LLM-extracted glycan biomarkers |
| BMK_000006 | `biomarkers_top_50.tsv` | tsv | 0.1 | Top 50 biomarkers |
| BMK_000002 | `biomarkers_upkb_reviewed_v2.tsv` | tsv | 0.0 | UniProtKB Biomarkers |
| BMK_000023 | `entity_normalranges_oracle_health_rwd.tsv` | tsv | 0.0 | Reference ranges for clinical lab metabolites (Oracle Health cohort) |
| BMK_000025 | `biomarkers_microplastics.tsv` | tsv | 0.0 | Microplastics exposure biomarkers across tissues |
| BMK_000012 | `biomarkers_edrn.tsv` | tsv | 0.0 | EDRN Biomarkers |
| BMK_000021 | `biomarkers_user_submitted.tsv` | tsv | 0.0 | Manually curated user-submitted biomarkers |
| BMK_000019 | `all-biomarkers-nt.tar.gz` | gz | 2.9 | RDF N-Triples for all biomarkers |
| BMK_000020 | `owlnets.tar.gz` | gz | 5.6 | OWLNETS ontology graph files |

See `data/manifest.json` for the full machine-readable index.

## Loading into Neo4j

`db.py` holds the connection helper (reads `.env`); `load_graph.py` streams the
TSVs and MERGEs a property graph.

```bash
uv run python db.py                       # verify connectivity
uv run python load_graph.py --constraints # create constraints/indexes only
uv run python load_graph.py --limit 5000  # smoke test on the first 5k rows
uv run python load_graph.py               # full masterlist load (~818k rows)
uv run python load_graph.py --snps        # add (:Biomarker)-[:IS]->(:SNP) from clinvar
uv run python load_graph.py --doid        # add (:DOID)-[:IS_A]->(:DOID) from doid.obo
uv run python load_graph.py --genes       # add (:Biomarker)-[:ASSOCIATED_WITH]->(:Gene)
uv run python load_graph.py --skip-masterlist --cgi   # load biomarkers_cgi.tsv (see below)
uv run python load_graph.py --xrefs       # also load xrefs.tsv (~5.3M rows)
uv run python load_graph.py --wipe        # DETACH DELETE everything first (danger)
```

The loader batches rows (`--batch-size`, default 5000) into `UNWIND ... MERGE`
statements, one per relationship kind, so the uniqueness constraints act as
index lookups. The long free-text `evidence` column is intentionally **not**
stored (it is most of the 280 MB); the supporting `PubMed:*` citation is kept
as a `:Citation` node instead.

### Graph model (from `masterlist.tsv`)

```
(:Biomarker:<EntityType> {id, name, tag, controlled_vocab, source})  # EntityType excl. Gene
    -[:ASSESSES]->    (:Entity {id, name, type})
    -[:INDICATES]->   (:Condition {id, name})
    -[:EXPOSED_TO]->  (:ExposureAgent {id, name})
    -[:MEASURED_IN]-> (:Specimen {id, name, loinc_code})
    -[:HAS_ROLE]->    (:Role {name})              # split from multi-valued field
    -[:CITED_BY]->    (:Citation {id, source})    # id=10914713, source=pubmed
    -[:IS]->          (:SNP {id, source})         # id="rs1800562" (str), source=dbsnp
    -[:ASSOCIATED_WITH]-> (:Gene {name})          # gene parsed from name, e.g. "PTEN"

(:Entity)-[:XREF {source_file}]->(:Xref {id})     # from xrefs.tsv (--xrefs)

(:DOID {id, name, definition, synonyms, xrefs, subsets,   # disease ontology, doid.obo
        alt_ids, comment, is_obsolete, pubmed_ids, ...})
    -[:IS_A]->  (:DOID {...})                              # (--doid)
    -[:XREF]->  (:Xref {id})                               # id="GARD:8468", "MESH:D006394", ...
```

The `--doid` step parses `data/doid.obo` (OBO format). Every `[Term]` becomes a
`:DOID` node carrying its properties — `name`, `definition`, `synonyms`, `xrefs`,
`subsets`, `alt_ids`, `comment`, `creation_date`, `is_obsolete` — and each
`is_a:` line becomes a `(:DOID)-[:IS_A]->(:DOID)` edge. PubMed ids found in any
term url (e.g. the `def` dbxref list) are extracted into a separate
`pubmed_ids` string-list property. A DOID term whose id already exists as a
`:Condition` (from the masterlist) gets a second `:DOID` label and the term
properties (its original `:Condition.name` is preserved); ontology-only terms
are `:DOID` alone. `id` is the full `DOID:...` string. Each term's `xrefs` are
also unwound into shared `:Xref {id}` nodes (same label the `xrefs.tsv` path
uses) via `(:DOID)-[:XREF]->(:Xref)`, `id` being the full prefixed string (e.g.
`GARD:8468`, `SNOMEDCT_US_2025_09_01:717968005`).

The `(:Biomarker)-[:IS]->(:SNP)` edges come from `biomarkers_clinvar.tsv`
(`--snps`): its `assessed_biomarker_entity_id` (e.g. `dbSNP:rs1800562`) is split
into `source=dbsnp` and the string rs-accession `id="rs1800562"`; keyed on
`(source, id)`.

Each `Biomarker` also carries a **second label** derived from its record's
`assessed_entity_type`, CamelCased (e.g. `protein complex`→`ProteinComplex`,
`amino acid`→`AminoAcid`, `metabolite`→`Metabolite`), applied via
`apoc.create.addLabels` during the masterlist load. The `gene` type is
deliberately **excluded** as a biomarker label — gene biomarkers are represented
instead by their `:Gene` node links below.

For gene biomarkers (`--genes`, identified as those assessing a `gene`-type
`:Entity`), the gene symbol is parsed from the biomarker `name` (e.g.
`presence of rs121909234 mutation in PTEN` → `PTEN`; multi-gene
`... in AREL1;MLH3` split on `;`) and linked as
`(:Biomarker)-[:ASSOCIATED_WITH]->(:Gene {name})`. The `:Gene` label is used
only for these gene nodes (never on biomarkers), with `name` unique — so a
biomarker whose name is itself a gene symbol (e.g. `PML-RARA`) is never conflated
with the gene node. ~97.9% of gene-biomarker names parse; the rest use phrasings
the heuristic doesn't cover.

### `biomarkers_cgi.tsv` (`--cgi`)

A dedicated per-file loader (all rows are `gene`). For each record it MERGEs a
`:Biomarker {id, name, description}` (description from `biomarker_controlled_vocab`),
and:
- **unifies the assessed gene entity with the gene-symbol node**: the existing
  `:Gene {name}` (from `--genes`) and `:Entity {id}` (from the masterlist) are
  folded via `apoc.refactor.mergeNodes` into one `:Gene:Entity {name, id}` node —
  so `ASSESSES` (cgi) and `ASSOCIATED_WITH` (`--genes`) point to the same node;
- `(:Biomarker)-[:ASSESSES]->(:Gene:Entity)`;
- `(:Biomarker)-[:INDICATES]->(:Condition {id, name})` (cgi conditions are MONDO ids);
- `(:Biomarker)-[:CITED_BY]->(:Xref {id, name})` where `id` = `evidence_source`
  (e.g. `PubMed:26537258`) and `name` = its prefix (`PubMed`).

Note: the cgi spec didn't name a relationship for the `:Xref`, so `CITED_BY` was
chosen (it coexists with the masterlist's `:Citation` `CITED_BY` for the same
biomarkers). The `--cgi` step assumes `--genes` and the masterlist have already
run (it unifies onto their nodes), and needs `--skip-masterlist` to avoid a full
masterlist reload.

The originating dataset is a `source` **property** on the `Biomarker` (not a
separate node). Citations store the bare identifier in `id` with the prefix
(`pubmed`, `clinvar`, `gwas`, `loinc`, ...) in `source`; the node key is the
`(source, id)` pair so identifiers can't collide across sources. All `source`
values (on both `Biomarker` and `Citation`) are lower-cased for consistency.

## Other graph inputs (not yet loaded)

- **`all-biomarkers-nt.tar.gz`** — RDF N-Triples; a ready-made graph representation
  that can be loaded via [neosemantics (n10s)](https://neo4j.com/labs/neosemantics/).
- **`annotations.tsv`** — protein function annotations to enrich entity nodes.

## Source

- Website: https://data.biomarkerkb.org/
- Source code (GitHub): https://github.com/clinical-biomarkers
- Release: v-3.2.2
- License / attribution: see the readme of each dataset via the `detail` API or the
  BiomarkerKB website.
