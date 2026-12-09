"""Offline tests for the Databricks workspace test runner and results tracker."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
KG_DIR = TESTS_DIR.parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import run_workspace_tests as runner  # noqa: E402


class TestWorkspaceRunner(unittest.TestCase):
    def test_test_plan_and_template_files_exist(self) -> None:
        self.assertTrue((KG_DIR / "TEST_PLAN.md").is_file())
        self.assertTrue((KG_DIR / "TEST_RESULTS.template.md").is_file())
        self.assertTrue((KG_DIR / ".gitignore").is_file())
        self.assertIn(".test-results/", (KG_DIR / ".gitignore").read_text(encoding="utf-8"))

    def test_build_submit_payload_is_serverless_and_parameterized(self) -> None:
        cfg = {
            "catalog": "example_catalog",
            "schema": "kg_test",
            "volume": "raw_docs",
            "lakebase_endpoint": "projects/demo/branches/test/endpoints/primary",
            "lakebase_database": "databricks_postgres",
            "embedding_model": "databricks-gte-large-en",
            "chat_model": "system.ai.meta-llama-3-3-70b-instruct",
            "sec_user_agent": "DatabricksGenAIExample contact@example.com",
            "max_chars_per_section": "9000",
            "max_passages_per_doc": "15",
            "embedding_dim": "1024",
            "reset_graph_tables": "false",
            "seed_k": "4",
            "max_hops": "2",
            "seed_floor": "-1.0",
        }
        for phase in (1, 2, 3, 4):
            payload = runner.build_submit_payload(phase, "/Workspace/Users/u/kg-test", cfg)
            self.assertEqual(payload["performance_target"], "PERFORMANCE_OPTIMIZED")
            self.assertNotIn("new_cluster", json.dumps(payload))
            self.assertNotIn("job_clusters", json.dumps(payload))
            self.assertEqual(payload["tags"]["aidevkit_project"], "ai-dev-kit")
            task = payload["tasks"][0]
            self.assertIn("notebook_task", task)
            self.assertIn("base_parameters", task["notebook_task"])
            if phase != 2:
                self.assertEqual(payload["environments"][0]["spec"]["client"], "4")

    def test_save_run_results_writes_json_and_markdown_dashboard(self) -> None:
        record = {
            "timestamp_utc": "2026-12-08T23:30:00Z",
            "profile": "example-profile",
            "workspace_dir": "/Workspace/Users/demo/kg-test",
            "config": {
                "catalog": "example_catalog",
                "schema": "kg_test",
                "volume": "raw_docs",
                "lakebase_endpoint": "projects/demo/branches/test/endpoints/primary",
                "embedding_model": "databricks-gte-large-en",
                "chat_model": "system.ai.meta-llama-3-3-70b-instruct",
            },
            "results": [
                {
                    "phase": 1,
                    "name": "Phase 1",
                    "notebook": "00_setup_and_ingest.py",
                    "status": "PASS",
                    "result_state": "SUCCESS",
                    "run_id": 12345,
                    "task_run_id": 12346,
                    "run_page_url": "",
                    "started_at": "2026-12-08T23:28:00Z",
                    "duration_s": 42.3,
                    "metrics": {"phase": 1, "status": "PASS", "pdfs": 3, "lakebase_ok": True},
                    "error": "",
                    "error_trace": "",
                }
            ],
        }
        with tempfile.TemporaryDirectory() as tmp:
            json_path, md_path = runner.save_run_results(record, results_dir=Path(tmp))
            self.assertTrue(json_path.is_file())
            self.assertTrue(md_path.is_file())
            md = md_path.read_text(encoding="utf-8")
            self.assertIn("| Phase 1 | `00_setup_and_ingest.py` | **PASS** |", md)
            self.assertIn("- [x] `P1-01`", md)
            self.assertIn("- [ ] `P2-01`", md)


if __name__ == "__main__":
    unittest.main()
