"""Phase 4 offline validation tests: retrieval SQL bind contract, offline GraphRAG twin, and full hygiene.

Runnable with either `pytest` or stdlib `python3 -m unittest`.
"""

from __future__ import annotations

import math
import re
import sys
import unittest
from pathlib import Path

KG_DIR = Path(__file__).resolve().parent.parent
if str(KG_DIR) not in sys.path:
    sys.path.insert(0, str(KG_DIR))

from graph_retrieve import format_graph_context, retrieve  # noqa: E402

# Mini 10-K fixture graph in a 4D semantic space:
# dim0 = NVIDIA/GPU, dim1 = Cloud/Azure, dim2 = Foundry/Supply Chain, dim3 = Distractor
FIXTURE_NODES = {
    "company:nvidia": {"node_type": "Company", "name": "NVIDIA Corporation", "props": {"aliases": ["NVIDIA"]}},
    "company:amd": {"node_type": "Company", "name": "Advanced Micro Devices, Inc.", "props": {"aliases": ["AMD"]}},
    "company:msft": {"node_type": "Company", "name": "Microsoft Corporation", "props": {}},
    "company:tsmc": {
        "node_type": "Company",
        "name": "Taiwan Semiconductor Manufacturing Company Limited",
        "props": {"aliases": ["TSMC"]},
    },
    "riskfactor:taiwan_export": {
        "node_type": "RiskFactor",
        "name": "Taiwan Geopolitical and Export Control Risk",
        "props": {},
    },
    "product:distractor": {"node_type": "Product", "name": "Legacy Office Clip Art", "props": {}},
}

FIXTURE_EDGES = [
    ("company:nvidia", "company:tsmc", "MANUFACTURED_BY", "GPUs fabricated by TSMC"),
    ("company:amd", "company:tsmc", "MANUFACTURED_BY", "CPUs and GPUs fabricated by TSMC"),
    ("company:tsmc", "riskfactor:taiwan_export", "EXPOSED_TO_RISK", "Concentrated wafer fabs in Taiwan"),
    ("company:msft", "company:nvidia", "PARTNERS_WITH", "Azure deploys NVIDIA AI accelerators"),
    # Cycle edge to verify cycle guard terminates cleanly
    ("company:amd", "company:nvidia", "COMPETES_WITH", "Competes in data center accelerators"),
]

FIXTURE_EMBEDDINGS = {
    "company:nvidia": [0.99, 0.05, 0.05, 0.0],
    "company:amd": [0.85, 0.20, 0.25, 0.0],
    "company:msft": [0.20, 0.96, 0.05, 0.0],
    "company:tsmc": [0.10, 0.05, 0.99, 0.0],
    "riskfactor:taiwan_export": [0.05, 0.0, 0.95, 0.0],
    "product:distractor": [0.0, 0.0, 0.0, 1.0],
}


class TestPhase4Retrieval(unittest.TestCase):
    def test_retrieval_sql_bind_contract_and_no_stray_percents(self) -> None:
        sql_path = KG_DIR / "sql" / "graphrag_retrieval.sql"
        self.assertTrue(sql_path.is_file(), "Missing sql/graphrag_retrieval.sql")
        sql = sql_path.read_text(encoding="utf-8")

        # Exact expected psycopg 3 named binds
        binds = set(re.findall(r"%\(([a-zA-Z0-9_]+)\)s", sql))
        self.assertEqual(binds, {"query_embedding", "seed_k", "max_hops", "seed_floor"})

        # No legacy SQLAlchemy/psql :name binds (excluding ::type casts)
        stripped_casts = re.sub(r"::[a-zA-Z0-9_\[\]]+", "", sql)
        self.assertEqual(re.findall(r":[a-zA-Z_][a-zA-Z0-9_]*", stripped_casts), [])

        # No stray unescaped `%` anywhere in the file (psycopg scans comments too!)
        without_valid_binds = re.sub(r"%\([a-zA-Z0-9_]+\)s", "", sql)
        without_escaped_pct = without_valid_binds.replace("%%", "")
        self.assertNotIn("%", without_escaped_pct, "Found stray unescaped '%' in sql/graphrag_retrieval.sql")

        # Core CTE elements present
        self.assertIn("WITH RECURSIVE", sql)
        self.assertIn("NOT (adj.next_id = ANY(w.visited))", sql)
        self.assertIn("POWER(0.5, hop)", sql)
        self.assertIn("'NaN'::float8", sql)

    def test_graph_expansion_surfaces_multi_hop_context_missed_by_flat_seed(self) -> None:
        # Question embeds close to NVIDIA/AMD GPUs (dim0), NOT directly to TSMC or Taiwan risk (dim2)
        q_emb = [1.0, 0.0, 0.0, 0.0]

        # Flat top-1 seed only gets NVIDIA; 2-hop GraphRAG pulls in TSMC (hop 1) and Taiwan risk (hop 2)!
        rows = retrieve(
            q_emb,
            FIXTURE_NODES,
            FIXTURE_EDGES,
            FIXTURE_EMBEDDINGS,
            seed_k=1,
            max_hops=2,
            seed_floor=-1.0,
        )
        by_id = {r["node_id"]: r for r in rows}

        self.assertIn("company:nvidia", by_id)
        self.assertEqual(by_id["company:nvidia"]["nearest_hop"], 0)

        # Hop 1: TSMC + AMD + MSFT connected directly to NVIDIA
        self.assertIn("company:tsmc", by_id)
        self.assertEqual(by_id["company:tsmc"]["nearest_hop"], 1)

        # Hop 2: Taiwan Export Risk reached via NVIDIA -> TSMC -> Taiwan Export Risk
        self.assertIn("riskfactor:taiwan_export", by_id)
        self.assertEqual(by_id["riskfactor:taiwan_export"]["nearest_hop"], 2)

        # Unconnected distractor is never pulled in
        self.assertNotIn("product:distractor", by_id)

        # Hop decay ordering: hop-0 seed outranks hop-1 neighbor which outranks hop-2 neighbor
        self.assertGreater(by_id["company:nvidia"]["score"], by_id["company:tsmc"]["score"])
        self.assertGreater(by_id["company:tsmc"]["score"], by_id["riskfactor:taiwan_export"]["score"])

        # Connecting edges include evidence phrases
        tsmc_edges = by_id["company:tsmc"]["connected_edges"]
        self.assertTrue(any(e["rel"] == "MANUFACTURED_BY" for e in tsmc_edges))

    def test_seed_floor_drops_distractors_and_handles_empty_and_nan(self) -> None:
        q_emb = [1.0, 0.0, 0.0, 0.0]

        # With seed_k=6 and floor=-1.0, distractor would enter as a 0-similarity seed;
        # raising seed_floor to 0.50 drops the distractor while keeping NVIDIA & AMD.
        rows = retrieve(
            q_emb,
            FIXTURE_NODES,
            FIXTURE_EDGES,
            FIXTURE_EMBEDDINGS,
            seed_k=6,
            max_hops=1,
            seed_floor=0.50,
        )
        returned_ids = {r["node_id"] for r in rows}
        self.assertNotIn("product:distractor", returned_ids)
        self.assertIn("company:nvidia", returned_ids)
        self.assertIn("company:tsmc", returned_ids)

        # Floor higher than every node returns empty list cleanly
        self.assertEqual(
            retrieve(q_emb, FIXTURE_NODES, FIXTURE_EDGES, FIXTURE_EMBEDDINGS, seed_floor=0.9999),
            [],
        )

        # NaN seed_floor returns empty list cleanly
        self.assertEqual(
            retrieve(q_emb, FIXTURE_NODES, FIXTURE_EDGES, FIXTURE_EMBEDDINGS, seed_floor=float("nan")),
            [],
        )

    def test_zero_norm_embedding_and_max_hops_bound(self) -> None:
        embs = dict(FIXTURE_EMBEDDINGS)
        embs["company:zero"] = [0.0, 0.0, 0.0, 0.0]
        nodes = dict(FIXTURE_NODES)
        nodes["company:zero"] = {"node_type": "Company", "name": "Zero Corp", "props": {}}

        rows = retrieve(
            [1.0, 0.0, 0.0, 0.0],
            nodes,
            FIXTURE_EDGES,
            embs,
            seed_k=2,
            max_hops=1,
            seed_floor=-1.0,
        )
        returned_ids = {r["node_id"] for r in rows}
        self.assertNotIn("company:zero", returned_ids)
        # With max_hops=1 from NVIDIA/AMD seeds, hop-2 Taiwan risk must NOT appear
        self.assertNotIn("riskfactor:taiwan_export", returned_ids)
        for r in rows:
            self.assertFalse(math.isnan(r["score"]))

    def test_format_graph_context_renders_entities_and_unique_edges(self) -> None:
        rows = retrieve(
            [1.0, 0.0, 0.0, 0.0],
            FIXTURE_NODES,
            FIXTURE_EDGES,
            FIXTURE_EMBEDDINGS,
            seed_k=1,
            max_hops=2,
        )
        ctx = format_graph_context(rows)
        self.assertIn("NVIDIA Corporation", ctx)
        self.assertIn("MANUFACTURED_BY", ctx)
        self.assertIn("EXPOSED_TO_RISK", ctx)
        # Each unique edge appears once in the Connected Relationships section
        self.assertEqual(ctx.count("NVIDIA Corporation --[MANUFACTURED_BY]--> Taiwan Semiconductor"), 1)

    def test_richer_edge_provenance_is_preserved_and_capped_in_context(self) -> None:
        edges = [
            {
                "src_id": "company:nvidia",
                "dst_id": "company:tsmc",
                "rel": "MANUFACTURED_BY",
                "props": {
                    "evidence": "primary evidence",
                    "evidences": ["primary evidence", "second filing"],
                    "mention_count": 4,
                    "max_confidence": 0.98,
                    "provenance": [
                        {"doc_id": f"filing-{i}", "evidence": f"evidence-{i}"}
                        for i in range(4)
                    ],
                },
            }
        ]
        rows = retrieve(
            [1.0, 0.0, 0.0, 0.0],
            FIXTURE_NODES,
            edges,
            FIXTURE_EMBEDDINGS,
            seed_k=1,
            max_hops=1,
        )
        edge = next(e for row in rows for e in row["connected_edges"])
        self.assertEqual(edge["mention_count"], 4)
        self.assertEqual(len(edge["provenance"]), 4)
        context = format_graph_context(rows)
        self.assertIn("evidence-0", context)
        self.assertIn("evidence-2", context)
        self.assertNotIn("evidence-3", context)

    def test_notebook_03_syntax_markers_and_unity_gateway_api(self) -> None:
        nb = KG_DIR / "03_graphrag_retrieval.py"
        text = nb.read_text(encoding="utf-8")
        compile(text, str(nb), "exec")
        self.assertTrue(text.startswith("# Databricks notebook source"))
        self.assertGreaterEqual(text.count("# COMMAND ----------"), 5)

        code_lines = "\n".join(
            ln for ln in text.splitlines() if not ln.lstrip().startswith("#")
        )
        self.assertIn("/ai-gateway/mlflow/v1", code_lines)
        self.assertIn(".responses.create(", code_lines)
        self.assertIn("system.ai.gte-large-en", code_lines)
        self.assertIn("graph.neighbors", code_lines)
        self.assertIn("graph.shortest_path", code_lines)
        self.assertIn("graph.follow", code_lines)
        self.assertIn("w.postgres.get_endpoint", code_lines)
        self.assertIn("w.postgres.generate_database_credential", code_lines)
        self.assertIn('sslmode="require"', code_lines)
        self.assertNotIn("w.database", code_lines)

    def test_full_folder_hygiene_and_notebook_compilation(self) -> None:
        expected_notebooks = [
            "00_setup_and_ingest.py",
            "01_extract_triplets.py",
            "02_load_lakebase_graph.py",
            "03_graphrag_retrieval.py",
        ]
        for fname in expected_notebooks:
            path = KG_DIR / fname
            self.assertTrue(path.is_file(), f"Missing notebook: {fname}")
            src = path.read_text(encoding="utf-8")
            compile(src, str(path), "exec")
            self.assertTrue(src.startswith("# Databricks notebook source"))
            # %pip and %restart_python are whole-cell magics and must never share a cell.
            for cell in src.split("# COMMAND ----------"):
                self.assertFalse(
                    "%pip" in cell and "%restart_python" in cell,
                    f"{fname} combines %pip and %restart_python in the same cell",
                )

        secret_patterns = [
            re.compile(r"dapi[0-9a-fA-F]{16,}"),
            re.compile(r"https://[a-z0-9-]+\.(cloud\.databricks\.com|azuredatabricks\.net)"),
            re.compile(r"[A-Za-z0-9._%+-]+@(?!example\.com\b)[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
        ]
        for path in KG_DIR.rglob("*"):
            if not path.is_file() or "__pycache__" in path.parts or ".test-results" in path.parts:
                continue
            content = path.read_text(encoding="utf-8", errors="ignore")
            for pat in secret_patterns:
                match = pat.search(content)
                self.assertIsNone(match, f"Potential secret/URL/email {match and match.group(0)!r} in {path}")


if __name__ == "__main__":
    unittest.main()
