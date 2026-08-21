#!/usr/bin/env python3
"""Neo4j connection helper for the BiomarkerKB graph.

Reads credentials from the local .env file and exposes a shared driver plus a
few small helpers. Run this module directly to verify connectivity:

    python3 db.py
"""

import os

from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

NEO4J_URI = os.getenv("NEO4J_URI")
NEO4J_USERNAME = os.getenv("NEO4J_USERNAME")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")
NEO4J_DATABASE = os.getenv("NEO4J_DATABASE", "neo4j")


def get_driver():
    """Return a Neo4j driver built from the .env credentials."""
    if not all([NEO4J_URI, NEO4J_USERNAME, NEO4J_PASSWORD]):
        raise RuntimeError(
            "Missing Neo4j credentials. Ensure NEO4J_URI, NEO4J_USERNAME and "
            "NEO4J_PASSWORD are set in your .env file."
        )
    return GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USERNAME, NEO4J_PASSWORD))


def run_query(cypher, parameters=None):
    """Run a Cypher query and return the result records as a list of dicts."""
    with get_driver() as driver:
        records, _, _ = driver.execute_query(
            cypher, parameters or {}, database_=NEO4J_DATABASE
        )
        return [r.data() for r in records]


def check_connection():
    """Verify connectivity and print server info."""
    with get_driver() as driver:
        driver.verify_connectivity()
        info = driver.execute_query(
            "CALL dbms.components() YIELD name, versions, edition "
            "RETURN name, versions[0] AS version, edition",
            database_=NEO4J_DATABASE,
        )
        for rec in info.records:
            print(
                f"Connected to {rec['name']} {rec['version']} ({rec['edition']}) "
                f"at {NEO4J_URI}, database='{NEO4J_DATABASE}'"
            )


if __name__ == "__main__":
    check_connection()
