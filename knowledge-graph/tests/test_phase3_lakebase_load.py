"""Phase 3 offline validation tests: Lakebase schema DDL, w.postgres usage, and pgvector formatting.

Runnable with either `pytest` or stdlib `python3 -m unittest`.
"""

from __future__ import annotations

import re
import sys
import unittest
from pathlib import Path

KG_DIR = Path(__file__).resolve().parent.parent
if str(KG_DIR) not in sys.path:
    sys.path.insert(0, str(KG_DIR))

from graph_pipeline import format_pgvector  # noqa: E402


class TestPhase3LakebaseLoad(unittest.TestCase):
    def test_schema_sql_extensions_and_idempotency(self) -> None:
        ddl_path = KG_DIR / "sql" / "schema.sql"
        self.assertTrue(ddl_path.is_file(), "Missing sql/schema.sql")
        sql = ddl_path.read_text(encoding="utf-8")

        # Only supported Lakebase extensions (no Apache AGE / unsupported extensions)
        ext_names = re.findall(
            r"CREATE\s+EXTENSION\s+IF\s+NOT\s+EXISTS\s+([a-zA-Z0-9_]+)", sql, re.IGNORECASE
        )
        self.assertEqual(set(ext_names), {"vector", "pg_trgm"})
        self.assertNotIn("age", {e.lower() for e in ext_names})

        # Every CREATE TABLE / INDEX / SCHEMA uses IF NOT EXISTS for idempotency
        for kw in ("SCHEMA", "TABLE", "INDEX"):
            matches = re.findall(rf"CREATE\s+{kw}\s+(?!IF\s+NOT\s+EXISTS)", sql, re.IGNORECASE)
            self.assertEqual(matches, [], f"Found non-idempotent CREATE {kw} without IF NOT EXISTS")

    def test_schema_sql_tables_fks_and_indexes(self) -> None:
        sql = (KG_DIR / "sql" / "schema.sql").read_text(encoding="utf-8")
        for table in ("graph.nodes", "graph.edges", "graph.node_embeddings", "graph.chunks"):
            self.assertIn(table, sql)

        # Foreign keys from edges and node_embeddings to graph.nodes
        fk_refs = re.findall(r"REFERENCES\s+graph\.nodes\s*\(\s*node_id\s*\)", sql, re.IGNORECASE)
        self.assertGreaterEqual(len(fk_refs), 3, "Expected FKs for edges(src_id, dst_id) and node_embeddings")

        # Vector + trigram indexes
        self.assertEqual(sql.count("VECTOR(__EMBEDDING_DIM__)"), 2)
        self.assertIn("USING hnsw (embedding vector_cosine_ops)", sql)
        self.assertIn("USING gin (name gin_trgm_ops)", sql)

    def test_graph_functions_sql_contract_and_idempotency(self) -> None:
        fn_path = KG_DIR / "sql" / "graph_functions.sql"
        self.assertTrue(fn_path.is_file(), "Missing sql/graph_functions.sql")
        sql = fn_path.read_text(encoding="utf-8")
        for obj in ("graph.edges_both", "graph.neighbors", "graph.shortest_path", "graph.follow"):
            self.assertIn(obj, sql)
        self.assertIn("CREATE OR REPLACE VIEW graph.edges_both", sql)
        self.assertEqual(len(re.findall(r"CREATE\s+OR\s+REPLACE\s+FUNCTION\s+graph\.", sql, re.IGNORECASE)), 3)
        self.assertIn("NOT (e.dst_id = ANY(", sql)

    def test_notebook_02_syntax_markers_and_autoscaling_api(self) -> None:
        nb = KG_DIR / "02_load_lakebase_graph.py"
        text = nb.read_text(encoding="utf-8")
        compile(text, str(nb), "exec")
        self.assertTrue(text.startswith("# Databricks notebook source"))
        self.assertGreaterEqual(text.count("# COMMAND ----------"), 5)

        code_lines = "\n".join(
            ln for ln in text.splitlines() if not ln.lstrip().startswith("#")
        )
        self.assertIn("w.postgres.get_endpoint", code_lines)
        self.assertIn("w.postgres.generate_database_credential", code_lines)
        self.assertIn('sslmode="require"', code_lines)
        self.assertNotIn("w.database", code_lines, "Must not use retired Provisioned w.database API")
        self.assertIn("ON CONFLICT", code_lines, "Expected idempotent synchronization upserts")
        self.assertIn("system.ai.gte-large-en", code_lines)
        self.assertIn("sql/graph_functions.sql", code_lines)
        self.assertIn("chunk_to_embed", code_lines)
        self.assertIn("1 <= EMBEDDING_DIM <= 2000", code_lines)
        self.assertIn("existing_vector_dimensions", code_lines)
        self.assertIn("CREATE TEMP TABLE current_edges", code_lines)
        self.assertIn("DELETE FROM graph.edges", code_lines)
        self.assertIn('"__EMBEDDING_DIM__": str(EMBEDDING_DIM)', code_lines)

    def test_format_pgvector_validates_dimension_and_finiteness(self) -> None:
        literal = format_pgvector([0.1, -0.25, 0.5], expected_dim=3)
        self.assertTrue(literal.startswith("[") and literal.endswith("]"))
        self.assertEqual(len(literal.strip("[]").split(",")), 3)

        with self.assertRaises(ValueError):
            format_pgvector([0.1, 0.2], expected_dim=1024)

        with self.assertRaises(ValueError):
            format_pgvector([0.1, float("nan"), 0.3], expected_dim=3)

        with self.assertRaises(ValueError):
            format_pgvector([0.1, float("inf"), 0.3], expected_dim=3)


if __name__ == "__main__":
    unittest.main()
