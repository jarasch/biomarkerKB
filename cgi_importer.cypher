// NOTE: The following script syntax is valid for database version 5.0 and above.

:param {
  // Define the file path root and the individual file names required for loading.
  // https://neo4j.com/docs/operations-manual/current/configuration/file-locations/
  file_path_root: 'file:///', // Change this to the folder your script can access the files at.
  file_0: 'biomarkers_cgi.tsv'
};

// CONSTRAINT creation
// -------------------
//
// Create key and uniqueness constraints for node labels and relationship types. This ensures ID property uniqueness and prevents duplicate entries from being introduced.
//
CREATE CONSTRAINT `id_Biomarker_key` IF NOT EXISTS
FOR (n: `Biomarker`)
REQUIRE (n.`id`) IS NODE KEY;
CREATE CONSTRAINT `name_Xref_key` IF NOT EXISTS
FOR (n: `Xref`)
REQUIRE (n.`name`) IS NODE KEY;
CREATE CONSTRAINT `id_Gene_key` IF NOT EXISTS
FOR (n: `Gene`)
REQUIRE (n.`id`) IS NODE KEY;
CREATE CONSTRAINT `id_Condition_key` IF NOT EXISTS
FOR (n: `Condition`)
REQUIRE (n.`id`) IS NODE KEY;


// INDEX creation
// -------------------
//
// Create node indexes
//
CREATE INDEX `name_Biomarker` IF NOT EXISTS
FOR (n: `Biomarker`)
ON (n.`name`);
CREATE INDEX `biomarker_controlled_vocab_Biomarker` IF NOT EXISTS
FOR (n: `Biomarker`)
ON (n.`biomarker_controlled_vocab`);
CREATE INDEX `name_Gene` IF NOT EXISTS
FOR (n: `Gene`)
ON (n.`name`);
CREATE INDEX `name_Condition` IF NOT EXISTS
FOR (n: `Condition`)
ON (n.`name`);

:param {
  idsToSkip: [],
  bracketPairs: [["{","}"],["<",">"],["[","]"],["(",")"]]
};

// NODE load
// ---------
//
// Load nodes in batches, one node label at a time. Nodes will be created using a MERGE statement to ensure a node with the same label and ID property remains unique. Pre-existing nodes found by a MERGE statement will have their other properties set to the latest values encountered in a load file.
//
// NOTE: Any nodes with IDs in the 'idsToSkip' list parameter will not be loaded.
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`biomarker_id` IN $idsToSkip AND NOT row.`biomarker_id` IS NULL
CALL (row) {
  MERGE (n: `Biomarker` { `id`: row.`biomarker_id` })
  SET n.`id` = row.`biomarker_id`
  SET n.`name` = row.`biomarker`
  SET n.`biomarker_controlled_vocab` = row.`biomarker_controlled_vocab`
  SET n.`flags` = row.`flags`
} IN TRANSACTIONS OF 10000 ROWS;

LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`evidence_source` IN $idsToSkip AND NOT row.`evidence_source` IS NULL
CALL (row) {
  MERGE (n: `Xref` { `name`: row.`evidence_source` })
  SET n.`name` = row.`evidence_source`
} IN TRANSACTIONS OF 10000 ROWS;

LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`assessed_biomarker_entity_id` IN $idsToSkip AND NOT row.`assessed_biomarker_entity_id` IS NULL
CALL (row) {
  MERGE (n: `Gene` { `id`: row.`assessed_biomarker_entity_id` })
  SET n.`id` = row.`assessed_biomarker_entity_id`
  SET n.`name` = row.`assessed_biomarker_entity`
} IN TRANSACTIONS OF 10000 ROWS;

LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row
WHERE NOT row.`condition_id` IN $idsToSkip AND NOT row.`condition_id` IS NULL
CALL (row) {
  MERGE (n: `Condition` { `id`: row.`condition_id` })
  SET n.`id` = row.`condition_id`
  SET n.`name` = row.`condition`
} IN TRANSACTIONS OF 10000 ROWS;


// RELATIONSHIP load
// -----------------
//
// Load relationships in batches, one relationship type at a time. Relationships are created using a MERGE statement, meaning only one relationship of a given type will ever be created between a pair of nodes.
LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row 
CALL (row) {
  MATCH (source: `Biomarker` { `id`: row.`biomarker_id` })
  MATCH (target: `Xref` { `name`: row.`evidence_source` })
  MERGE (source)-[r: `REFERENCES`]->(target)
} IN TRANSACTIONS OF 10000 ROWS;

LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row 
CALL (row) {
  MATCH (source: `Biomarker` { `id`: row.`biomarker_id` })
  MATCH (target: `Gene` { `id`: row.`assessed_biomarker_entity_id` })
  MERGE (source)-[r: `ASSESSES`]->(target)
} IN TRANSACTIONS OF 10000 ROWS;

LOAD CSV WITH HEADERS FROM ($file_path_root + $file_0) AS row
WITH row 
CALL (row) {
  MATCH (source: `Biomarker` { `id`: row.`biomarker_id` })
  MATCH (target: `Condition` { `id`: row.`condition_id` })
  MERGE (source)-[r: `INDICATES`]->(target)
} IN TRANSACTIONS OF 10000 ROWS;
