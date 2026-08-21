// =============================================================================
// BiomarkerKB — Neo4j Data Importer TEMPLATE (consolidated)
// -----------------------------------------------------------------------------
// Summary of 19 exported Data Importer scripts
// (neo4j_importer_cypher_script_2026-07-29 *.cypher) merged into one template.
//
// Every export shares the SAME shape: constraints -> indexes -> node LOAD CSV
// (one label at a time, MERGE) -> relationship LOAD CSV (one type at a time,
// MERGE), all in `CALL (row) { ... } IN TRANSACTIONS OF 10000 ROWS`.
// They differ only in (a) which dataset file, (b) the assessed-entity label,
// and (c) which optional nodes/rels/props appear. This file is the UNION
// (superset) of all of them — a reference template, not a run-as-is script.
//
// GRAPH MODEL
//   (:Biomarker {id, name, biomarker_controlled_vocab, flags, role?})
//   (:Xref {name})                         // name = evidence_source
//   (:<Entity> {id, name, loinc?})         // <Entity> = Gene|Protein|Metabolite
//   (:Variant {assessed_biomarker_entity_id})   // gwas only, 2nd ASSESSES edge
//   (:Condition {id, name})
//   (:Specimen {id, name})                 // optional
//   (:ExposureAgent {id, name})            // optional
//   (:Biomarker)-[:REFERENCES]->(:Xref)
//   (:Biomarker)-[:ASSESSES]->(:<Entity>)  // and ->(:Variant) for gwas
//   (:Biomarker)-[:INDICATES]->(:Condition)
//   (:Biomarker)-[:MEASURED_IN]->(:Specimen)      // optional
//   (:Biomarker)-[:EXPOSED_TO]->(:ExposureAgent)  // optional
//
// PER-DATASET MATRIX (entity label + optional features present)
//   dataset                              entity      spec exp var role loinc
//   biomarkers_cgi.tsv                   Gene         -    -   -   -    -
//   biomarkers_civic.tsv                 Gene         -    -   -   -    -
//   biomarkers_civic_metakb.tsv          Gene         -    -   -   -    -
//   biomarkers_clinvar.tsv               Gene         -    -   -   -    -
//   biomarkers_gwas.tsv                  Gene         -    -   yes -    -
//   biomarkers_opentargets.tsv           Gene         yes  -   -   yes  yes
//   biomarkers_PMC_biomarker_sets.tsv    Gene         yes  -   -   yes  yes
//   biomarkers_sennet.tsv                Gene         yes  -   -   yes  yes
//   biomarkers_top_50.tsv                Gene         yes  -   -   yes  yes
//   biomarkers_edrn.tsv                  Protein      yes  -   -   -    -
//   biomarkers_llm_glycan.tsv            Protein      yes  -   -   -    -
//   biomarkers_oncomx.tsv                Protein      yes  yes -   -    yes
//   biomarkers_upkb_reviewed_v2.tsv      Protein      yes  -   -   yes  yes
//   biomarkers_user_submitted.tsv        Protein      yes  -   -   yes  yes
//   biomarkers_exposure_agents.tsv       Metabolite   yes  yes -   -    -
//   biomarkers_microplastics.tsv         Metabolite   yes  yes -   -    -
//   biomarkers_mw_loinc.tsv              Metabolite   yes  yes -   yes  yes
//   biomarkers_mw_newborn_screening.tsv  Metabolite   yes  yes -   -    yes
//
// HOW TO USE
//   1. Pick ONE dataset: set $file_0 (and the aux file params if that export
//      used file_1/file_2 for some rel steps — see note at the rel section).
//   2. Set <Entity> to Gene, Protein, or Metabolite for that dataset.
//   3. Keep only the constraint/index/node/rel blocks marked for the features
//      that dataset has (see matrix). Blocks are tagged [core] / [optional: x].
//   4. Aura note: file:/// LOAD CSV is blocked on Aura — this is the
//      Data-Importer form. For Aura, load via load_importer.py (driver
//      translation of these same MERGE steps).
//
// NOTE: The following script syntax is valid for database version 5.0 and above.
// =============================================================================

:param {
  // Change file_path_root to the folder your script can access the files at.
  file_path_root: 'file:///',
  file_0: 'biomarkers_<dataset>.tsv'   // the dataset to load (see matrix)
  // Some exports also declared file_1/file_2 pointing at OTHER datasets for a
  // few relationship steps (a Data Importer artifact). Prefer file_0 for every
  // step so nodes and relationships come from the same file.
};


// =============================================================================
// CONSTRAINTS  (node keys — ensure id/name uniqueness, back the MERGE lookups)
// =============================================================================
// [core]
CREATE CONSTRAINT `id_Biomarker_key` IF NOT EXISTS
FOR (n: `Biomarker`) REQUIRE (n.`id`) IS NODE KEY;
CREATE CONSTRAINT `name_Xref_key` IF NOT EXISTS
FOR (n: `Xref`) REQUIRE (n.`name`) IS NODE KEY;
CREATE CONSTRAINT `id_Condition_key` IF NOT EXISTS
FOR (n: `Condition`) REQUIRE (n.`id`) IS NODE KEY;

// [core] the assessed entity — use exactly ONE of these to match <Entity>
CREATE CONSTRAINT `id_Gene_key` IF NOT EXISTS
FOR (n: `Gene`) REQUIRE (n.`id`) IS NODE KEY;
CREATE CONSTRAINT `id_Protein_key` IF NOT EXISTS
FOR (n: `Protein`) REQUIRE (n.`id`) IS NODE KEY;
CREATE CONSTRAINT `id_Metabolite_key` IF NOT EXISTS
FOR (n: `Metabolite`) REQUIRE (n.`id`) IS NODE KEY;

// [optional: specimen]
CREATE CONSTRAINT `id_Specimen_key` IF NOT EXISTS
FOR (n: `Specimen`) REQUIRE (n.`id`) IS NODE KEY;
// [optional: exposure]
CREATE CONSTRAINT `id_ExposureAgent_key` IF NOT EXISTS
FOR (n: `ExposureAgent`) REQUIRE (n.`id`) IS NODE KEY;
// [optional: variant]  keyed by the literal property assessed_biomarker_entity_id
CREATE CONSTRAINT `assessed_biomarker_entity_id_Variant_key` IF NOT EXISTS
FOR (n: `Variant`) REQUIRE (n.`assessed_biomarker_entity_id`) IS NODE KEY;


// =============================================================================
// INDEXES
// =============================================================================
// [core]
CREATE INDEX `name_Biomarker` IF NOT EXISTS FOR (n: `Biomarker`) ON (n.`name`);
CREATE INDEX `biomarker_controlled_vocab_Biomarker` IF NOT EXISTS
FOR (n: `Biomarker`) ON (n.`biomarker_controlled_vocab`);
CREATE INDEX `name_Condition` IF NOT EXISTS FOR (n: `Condition`) ON (n.`name`);
// [core] one of these, matching <Entity>
CREATE INDEX `name_Gene` IF NOT EXISTS FOR (n: `Gene`) ON (n.`name`);
CREATE INDEX `name_Protein` IF NOT EXISTS FOR (n: `Protein`) ON (n.`name`);
CREATE INDEX `name_Metabolite` IF NOT EXISTS FOR (n: `Metabolite`) ON (n.`name`);

:param {
  idsToSkip: [],
  bracketPairs: [["{","}"],["<",">"],["[","]"],["(",")"]]
};


// =============================================================================
// NODE LOAD  (one label at a time; MERGE keeps nodes unique, SET refreshes props)
// Rows whose key is in $idsToSkip or NULL are skipped.
// =============================================================================

// [core] Biomarker  (add `SET n.role` only for datasets with role=yes)
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`biomarker_id` IN $idsToSkip AND NOT row.`biomarker_id` IS NULL
CALL (row) {
  MERGE (n: `Biomarker` { `id`: row.`biomarker_id` })
  SET n.`name` = row.`biomarker`
  SET n.`biomarker_controlled_vocab` = row.`biomarker_controlled_vocab`
  SET n.`flags` = row.`flags`
  SET n.`role` = row.`best_biomarker_role`   // [optional: role] — drop otherwise
} IN TRANSACTIONS OF 10000 ROWS;

// [core] Xref  (name = evidence_source)
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`evidence_source` IN $idsToSkip AND NOT row.`evidence_source` IS NULL
CALL (row) {
  MERGE (n: `Xref` { `name`: row.`evidence_source` })
} IN TRANSACTIONS OF 10000 ROWS;

// [core] assessed entity — set the label to <Entity> (Gene|Protein|Metabolite)
// (add `SET n.loinc` only for datasets with loinc=yes)
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`assessed_biomarker_entity_id` IN $idsToSkip
  AND NOT row.`assessed_biomarker_entity_id` IS NULL
CALL (row) {
  MERGE (n: `Gene` { `id`: row.`assessed_biomarker_entity_id` })
  SET n.`name` = row.`assessed_biomarker_entity`
  SET n.`loinc` = row.`loinc_code`   // [optional: loinc] — drop otherwise
} IN TRANSACTIONS OF 10000 ROWS;

// [core] Condition
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`condition_id` IN $idsToSkip AND NOT row.`condition_id` IS NULL
CALL (row) {
  MERGE (n: `Condition` { `id`: row.`condition_id` })
  SET n.`name` = row.`condition`
} IN TRANSACTIONS OF 10000 ROWS;

// [optional: specimen]
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`specimen_id` IN $idsToSkip AND NOT row.`specimen_id` IS NULL
CALL (row) {
  MERGE (n: `Specimen` { `id`: row.`specimen_id` })
  SET n.`name` = row.`specimen`
} IN TRANSACTIONS OF 10000 ROWS;

// [optional: exposure]
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`exposure_agent_id` IN $idsToSkip AND NOT row.`exposure_agent_id` IS NULL
CALL (row) {
  MERGE (n: `ExposureAgent` { `id`: row.`exposure_agent_id` })
  SET n.`name` = row.`exposure_agent`
} IN TRANSACTIONS OF 10000 ROWS;

// [optional: variant] gwas — keyed by the property assessed_biomarker_entity_id
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`assessed_biomarker_entity_id` IN $idsToSkip
  AND NOT row.`assessed_biomarker_entity_id` IS NULL
CALL (row) {
  MERGE (n: `Variant` { `assessed_biomarker_entity_id`: row.`assessed_biomarker_entity_id` })
  SET n.`assessed_biomarker_entity_id` = row.`assessed_biomarker_entity_id`
} IN TRANSACTIONS OF 10000 ROWS;


// =============================================================================
// RELATIONSHIP LOAD  (one type at a time; MERGE keeps one rel per node pair)
// =============================================================================

// [core] Biomarker -> Xref
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
CALL (row) {
  MATCH (source: `Biomarker` { `id`: row.`biomarker_id` })
  MATCH (target: `Xref` { `name`: row.`evidence_source` })
  MERGE (source)-[r: `REFERENCES`]->(target)
} IN TRANSACTIONS OF 10000 ROWS;

// [core] Biomarker -> <Entity> (set label to Gene|Protein|Metabolite)
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
CALL (row) {
  MATCH (source: `Biomarker` { `id`: row.`biomarker_id` })
  MATCH (target: `Gene` { `id`: row.`assessed_biomarker_entity_id` })
  MERGE (source)-[r: `ASSESSES`]->(target)
} IN TRANSACTIONS OF 10000 ROWS;

// [core] Biomarker -> Condition
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
CALL (row) {
  MATCH (source: `Biomarker` { `id`: row.`biomarker_id` })
  MATCH (target: `Condition` { `id`: row.`condition_id` })
  MERGE (source)-[r: `INDICATES`]->(target)
} IN TRANSACTIONS OF 10000 ROWS;

// [optional: specimen] Biomarker -> Specimen
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
CALL (row) {
  MATCH (source: `Biomarker` { `id`: row.`biomarker_id` })
  MATCH (target: `Specimen` { `id`: row.`specimen_id` })
  MERGE (source)-[r: `MEASURED_IN`]->(target)
} IN TRANSACTIONS OF 10000 ROWS;

// [optional: exposure] Biomarker -> ExposureAgent
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
CALL (row) {
  MATCH (source: `Biomarker` { `id`: row.`biomarker_id` })
  MATCH (target: `ExposureAgent` { `id`: row.`exposure_agent_id` })
  MERGE (source)-[r: `EXPOSED_TO`]->(target)
} IN TRANSACTIONS OF 10000 ROWS;

// [optional: variant] gwas — SECOND ASSESSES edge, Biomarker -> Variant
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
CALL (row) {
  MATCH (source: `Biomarker` { `id`: row.`biomarker_id` })
  MATCH (target: `Variant` { `assessed_biomarker_entity_id`: row.`assessed_biomarker_entity_id` })
  MERGE (source)-[r: `ASSESSES`]->(target)
} IN TRANSACTIONS OF 10000 ROWS;
