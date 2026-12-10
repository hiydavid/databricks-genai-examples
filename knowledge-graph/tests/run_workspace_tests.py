#!/usr/bin/env python3
"""Databricks workspace test runner & results tracker for knowledge-graph/ (Phases 1-4).

Uses the Databricks CLI (`databricks >= v1.0.0`) with Serverless Jobs (`databricks jobs submit`),
uploads notebooks via `databricks workspace import-dir`, captures structured JSON validation
results from `dbutils.notebook.exit(...)`, and updates:
  - knowledge-graph/.test-results/run_<timestamp>.json
  - knowledge-graph/.test-results/TEST_RESULTS.md

Zero third-party local Python dependencies (stdlib + databricks CLI only).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

KG_DIR = Path(__file__).resolve().parent.parent
RESULTS_DIR = KG_DIR / ".test-results"

PHASE_SPECS: dict[int, dict] = {
    1: {
        "name": "Phase 1: Setup & SEC 10-K Ingestion",
        "notebook": "00_setup_and_ingest",
        "dependencies": [
            "psycopg[binary]>=3.2.0",
            "databricks-sdk>=0.81.0",
            "openai>=1.60.0",
            "fpdf2>=2.8.0",
            "requests>=2.31.0",
        ],
        "tests": ["P1-01", "P1-02", "P1-03", "P1-04", "P1-05"],
    },
    2: {
        "name": "Phase 2: AI Functions Extraction & Entity Resolution",
        "notebook": "01_extract_triplets",
        "dependencies": [],
        "tests": ["P2-01", "P2-02", "P2-03", "P2-04", "P2-05", "P2-06"],
    },
    3: {
        "name": "Phase 3: Lakebase Autoscaling Schema & Load",
        "notebook": "02_load_lakebase_graph",
        "dependencies": [
            "psycopg[binary]>=3.2.0",
            "databricks-sdk>=0.81.0",
            "openai>=1.60.0",
        ],
        "tests": ["P3-01", "P3-02", "P3-03", "P3-04", "P3-05"],
    },
    4: {
        "name": "Phase 4: Hybrid GraphRAG Retrieval & Flat-RAG Comparison",
        "notebook": "03_graphrag_retrieval",
        "dependencies": [
            "psycopg[binary]>=3.2.0",
            "databricks-sdk>=0.81.0",
            "openai>=1.60.0",
        ],
        "tests": ["P4-01", "P4-02", "P4-03", "P4-04", "P4-05", "P4-06"],
    },
}


def run_cli(args: list[str], profile: str, *, parse_json: bool = True) -> dict | list | str:
    """Invoke the Databricks CLI for the selected profile and return parsed JSON or text."""
    cmd = ["databricks", *args, "--profile", profile]
    if parse_json:
        cmd.extend(["-o", "json"])
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(
            f"CLI command failed (exit {proc.returncode}): {' '.join(cmd)}\n"
            f"STDERR: {proc.stderr.strip()}\nSTDOUT: {proc.stdout.strip()}"
        )
    out = proc.stdout.strip()
    if not parse_json:
        return out
    return json.loads(out) if out else {}


def build_base_parameters(phase: int, cfg: dict[str, str]) -> dict[str, str]:
    """Map CLI arguments to each notebook's exact widget names."""
    if phase == 1:
        return {
            "catalog": cfg["catalog"],
            "schema": cfg["schema"],
            "volume": cfg["volume"],
            "sec_user_agent": cfg["sec_user_agent"],
            "lakebase_endpoint": cfg["lakebase_endpoint"],
            "lakebase_database": cfg["lakebase_database"],
            "embedding_model": cfg["embedding_model"],
            "chat_model": cfg["chat_model"],
            "max_chars_per_section": cfg["max_chars_per_section"],
        }
    if phase == 2:
        return {
            "catalog": cfg["catalog"],
            "schema": cfg["schema"],
            "volume": cfg["volume"],
            "max_passages_per_doc": cfg["max_passages_per_doc"],
            "extraction_mode": cfg["extraction_mode"],
        }
    if phase == 3:
        return {
            "catalog": cfg["catalog"],
            "schema": cfg["schema"],
            "lakebase_endpoint": cfg["lakebase_endpoint"],
            "lakebase_database": cfg["lakebase_database"],
            "embedding_model": cfg["embedding_model"],
            "embedding_dim": cfg["embedding_dim"],
            "reset_graph_tables": cfg["reset_graph_tables"],
        }
    if phase == 4:
        return {
            "lakebase_endpoint": cfg["lakebase_endpoint"],
            "lakebase_database": cfg["lakebase_database"],
            "embedding_model": cfg["embedding_model"],
            "chat_model": cfg["chat_model"],
            "seed_k": cfg["seed_k"],
            "max_hops": cfg["max_hops"],
            "seed_floor": cfg["seed_floor"],
        }
    raise ValueError(f"Unsupported phase: {phase}")


def build_submit_payload(
    phase: int,
    workspace_dir: str,
    cfg: dict[str, str],
    timeout_seconds: int = 1200,
) -> dict:
    """Construct a Serverless `databricks jobs submit` JSON payload for one phase."""
    spec = PHASE_SPECS[phase]
    notebook_path = f"{workspace_dir.rstrip('/')}/{spec['notebook']}"
    task: dict = {
        "task_key": f"phase_{phase}",
        "notebook_task": {
            "notebook_path": notebook_path,
            "base_parameters": build_base_parameters(phase, cfg),
        },
        "timeout_seconds": timeout_seconds,
    }
    payload: dict = {
        "run_name": f"knowledge-graph-phase-{phase}-{spec['notebook']}",
        "performance_target": "PERFORMANCE_OPTIMIZED",
        "tasks": [task],
    }
    env_key = f"kg_phase_{phase}_env"
    env_spec: dict = {"environment_version": "4"}
    if spec["dependencies"]:
        env_spec["dependencies"] = spec["dependencies"]
    task["environment_key"] = env_key
    payload["environments"] = [
        {
            "environment_key": env_key,
            "spec": env_spec,
        }
    ]
    return payload


def run_preflight(profile: str, cfg: dict[str, str]) -> dict:
    """Verify CLI auth, catalog, Lakebase endpoint, and model availability without billing compute."""
    checks: dict[str, dict] = {}

    me = run_cli(["current-user", "me"], profile)
    user_name = me.get("userName", "")
    checks["auth"] = {"ok": bool(user_name), "user": user_name}

    catalogs = run_cli(["catalogs", "list"], profile)
    cat_names = {c.get("name") for c in catalogs} if isinstance(catalogs, list) else set()
    checks["catalog"] = {
        "ok": cfg["catalog"] in cat_names,
        "catalog": cfg["catalog"],
        "hint": "" if cfg["catalog"] in cat_names else f"Catalog '{cfg['catalog']}' not found in workspace",
    }

    if cfg["lakebase_endpoint"]:
        try:
            ep = run_cli(["postgres", "get-endpoint", cfg["lakebase_endpoint"]], profile)
            host = (ep.get("status") or {}).get("hosts", {}).get("host", "")
            state = (ep.get("status") or {}).get("current_state", "")
            checks["lakebase_endpoint"] = {
                "ok": bool(host),
                "endpoint": cfg["lakebase_endpoint"],
                "state": state,
            }
        except RuntimeError as exc:
            checks["lakebase_endpoint"] = {"ok": False, "endpoint": cfg["lakebase_endpoint"], "error": str(exc)}
    else:
        checks["lakebase_endpoint"] = {
            "ok": False,
            "endpoint": "",
            "hint": "Pass --lakebase-endpoint projects/<project>/branches/<branch>/endpoints/<ep> before Phase 3/4",
        }

    # Check Unity Gateway chat model service
    service_names: set[str] = set()
    try:
        ms_resp = run_cli(
            ["ai-gateway", "list-model-services", "--parent", "schemas/system.ai", "--view", "BASIC"],
            profile,
        )
        items = ms_resp if isinstance(ms_resp, list) else ms_resp.get("model_services", [])
        service_names = {m.get("name", "").removeprefix("model-services/") for m in items}
        checks["chat_model"] = {
            "ok": cfg["chat_model"] in service_names,
            "model": cfg["chat_model"],
        }
    except RuntimeError as exc:
        checks["chat_model"] = {"ok": False, "model": cfg["chat_model"], "error": str(exc)}

    # Check embedding model (either system.ai.* or serving endpoint)
    emb = cfg["embedding_model"]
    if len(emb.split(".")) == 3:
        checks["embedding_model"] = {
            "ok": emb in service_names,
            "model": emb,
        }
    else:
        eps = run_cli(["serving-endpoints", "list"], profile)
        ep_names = {e.get("name") for e in eps} if isinstance(eps, list) else set()
        checks["embedding_model"] = {"ok": emb in ep_names, "model": emb}

    return checks


def sync_workspace_folder(profile: str, workspace_dir: str) -> None:
    """Upload knowledge-graph/ notebooks, Python modules, and SQL files to the workspace."""
    with tempfile.TemporaryDirectory() as stage:
        stage_path = Path(stage)
        for rel in [
            "00_setup_and_ingest.py",
            "01_extract_triplets.py",
            "02_load_lakebase_graph.py",
            "03_graphrag_retrieval.py",
            "sec_ingest.py",
            "graph_pipeline.py",
            "graph_retrieve.py",
            "sql/schema.sql",
            "sql/graph_functions.sql",
            "sql/graphrag_retrieval.sql",
        ]:
            src = KG_DIR / rel
            dst = stage_path / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(src.read_bytes())

        run_cli(["workspace", "mkdirs", workspace_dir], profile, parse_json=False)
        run_cli(["workspace", "import-dir", str(stage_path), workspace_dir, "--overwrite"], profile, parse_json=False)


def execute_phase(
    phase: int,
    profile: str,
    workspace_dir: str,
    cfg: dict[str, str],
    poll_seconds: int = 10,
) -> dict:
    """Submit a single phase as a Serverless job, poll until terminal, and capture exit JSON."""
    payload = build_submit_payload(phase, workspace_dir, cfg)
    started_at = datetime.now(timezone.utc).isoformat()
    t0 = time.monotonic()

    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tf:
        json.dump(payload, tf, indent=2)
        submit_file = tf.name

    try:
        sub = run_cli(["jobs", "submit", "--no-wait", "--json", f"@{submit_file}"], profile)
    finally:
        Path(submit_file).unlink(missing_ok=True)

    run_id = sub["run_id"]
    print(f"[phase {phase}] Submitted serverless run_id={run_id} ({PHASE_SPECS[phase]['notebook']})")

    run_info: dict = {}
    while True:
        run_info = run_cli(["jobs", "get-run", str(run_id)], profile)
        state = run_info.get("state") or {}
        life_cycle = state.get("life_cycle_state", "UNKNOWN")
        result_state = state.get("result_state", "")
        print(f"  run_id={run_id} state={life_cycle} result={result_state or '...'}")
        if life_cycle in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            break
        time.sleep(poll_seconds)

    duration_s = round(time.monotonic() - t0, 1)
    tasks = run_info.get("tasks") or []
    task_run_id = tasks[0].get("run_id") if tasks else run_id

    output_info = run_cli(["jobs", "get-run-output", str(task_run_id)], profile)
    raw_exit = (output_info.get("notebook_output") or {}).get("result", "")
    metrics: dict = {}
    if raw_exit:
        try:
            metrics = json.loads(raw_exit)
        except json.JSONDecodeError:
            metrics = {"raw_output": raw_exit}

    result_state = (run_info.get("state") or {}).get("result_state", "UNKNOWN")
    passed = result_state == "SUCCESS"
    return {
        "phase": phase,
        "name": PHASE_SPECS[phase]["name"],
        "notebook": f"{PHASE_SPECS[phase]['notebook']}.py",
        "status": "PASS" if passed else "FAIL",
        "result_state": result_state,
        "run_id": run_id,
        "task_run_id": task_run_id,
        "run_page_url": run_info.get("run_page_url", ""),
        "started_at": started_at,
        "duration_s": duration_s,
        "metrics": metrics,
        "error": output_info.get("error", ""),
        "error_trace": output_info.get("error_trace", ""),
    }


def render_results_markdown(history: list[dict]) -> str:
    """Render a rolling Markdown dashboard from accumulated JSON run records."""
    latest_by_phase: dict[int, dict] = {}
    for run in history:
        for res in run.get("results", []):
            latest_by_phase[int(res["phase"])] = res

    latest_run = history[-1] if history else {}
    cfg = latest_run.get("config") or {}

    lines = [
        "# Knowledge Graph Workspace Test Results",
        "",
        f"_Last updated: {latest_run.get('timestamp_utc', 'n/a')}_",
        "",
        "## Latest Configuration",
        "",
        f"- **Profile:** `{latest_run.get('profile', 'n/a')}`",
        f"- **Unity Catalog:** `{cfg.get('catalog', '')}.{cfg.get('schema', '')}` (Volume: `{cfg.get('volume', '')}`)",
        f"- **Lakebase Endpoint:** `{cfg.get('lakebase_endpoint', '') or '(unset)'}`",
        f"- **Embedding Model:** `{cfg.get('embedding_model', '')}`",
        f"- **Chat Model:** `{cfg.get('chat_model', '')}`",
        "",
        "## Latest Phase Status",
        "",
        "| Phase | Notebook | Status | Duration (s) | Key Metrics | Run ID |",
        "| --- | --- | --- | --- | --- | --- |",
    ]

    for p in (1, 2, 3, 4):
        res = latest_by_phase.get(p)
        if not res:
            lines.append(f"| Phase {p} | `{PHASE_SPECS[p]['notebook']}.py` | PENDING | - | - | - |")
            continue
        metrics = res.get("metrics") or {}
        metric_summary = ", ".join(f"{k}={v}" for k, v in metrics.items() if k != "questions") or "-"
        run_link = f"[{res['run_id']}]({res['run_page_url']})" if res.get("run_page_url") else str(res.get("run_id", "-"))
        lines.append(
            f"| Phase {p} | `{res['notebook']}` | **{res['status']}** | {res['duration_s']} | `{metric_summary}` | {run_link} |"
        )

    lines.extend(["", "## Test Case Checklist (Latest)", ""])
    for p in (1, 2, 3, 4):
        res = latest_by_phase.get(p)
        mark = "x" if (res and res.get("status") == "PASS") else " "
        lines.append(f"### {PHASE_SPECS[p]['name']}")
        for tid in PHASE_SPECS[p]["tests"]:
            lines.append(f"- [{mark}] `{tid}`")
        if res and res.get("error"):
            lines.append(f"- **Error:** `{res['error']}`")
        lines.append("")

    lines.extend(["## Run History", ""])
    for run in reversed(history[-10:]):
        statuses = ", ".join(f"P{r['phase']}={r['status']}" for r in run.get("results", []))
        lines.append(f"- `{run.get('timestamp_utc', '')}` ({run.get('profile', '')}): {statuses or 'preflight only'}")

    return "\n".join(lines) + "\n"


def save_run_results(run_record: dict, results_dir: Path = RESULTS_DIR) -> tuple[Path, Path]:
    """Persist one JSON run record and regenerate the rolling TEST_RESULTS.md dashboard."""
    results_dir.mkdir(parents=True, exist_ok=True)
    ts_slug = run_record["timestamp_utc"].replace(":", "").replace("-", "").replace("T", "_").split(".")[0]
    json_path = results_dir / f"run_{ts_slug}.json"
    json_path.write_text(json.dumps(run_record, indent=2) + "\n", encoding="utf-8")

    history: list[dict] = []
    for p in sorted(results_dir.glob("run_*.json")):
        try:
            history.append(json.loads(p.read_text(encoding="utf-8")))
        except json.JSONDecodeError:
            continue

    md_path = results_dir / "TEST_RESULTS.md"
    md_path.write_text(render_results_markdown(history), encoding="utf-8")
    return json_path, md_path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run and track Knowledge Graph workspace tests (Phases 1-4).")
    parser.add_argument("--profile", required=True, help="Databricks CLI profile (e.g., genie-workbench)")
    parser.add_argument("--phase", default="all", choices=["1", "2", "3", "4", "all"], help="Phase to run")
    parser.add_argument("--catalog", required=True, help="Unity Catalog name")
    parser.add_argument("--schema", default="knowledge_graph_test", help="Unity Catalog schema")
    parser.add_argument("--volume", default="raw_docs", help="Unity Catalog volume")
    parser.add_argument("--lakebase-endpoint", default="", help="Lakebase Autoscaling endpoint resource path")
    parser.add_argument("--lakebase-database", default="databricks_postgres", help="Lakebase Postgres DB name")
    parser.add_argument("--embedding-model", default="system.ai.gte-large-en", help="1024d embeddings model")
    parser.add_argument("--chat-model", default="system.ai.claude-sonnet-4-6", help="Unity Gateway chat model")
    parser.add_argument(
        "--sec-user-agent",
        default="DatabricksGenAIExample contact@example.com",
        help="SEC EDGAR User-Agent header",
    )
    parser.add_argument("--max-chars-per-section", default="9000")
    parser.add_argument("--max-passages-per-doc", default="15")
    parser.add_argument("--extraction-mode", default="standard", choices=["standard", "precision"])
    parser.add_argument("--embedding-dim", default="1024")
    parser.add_argument("--reset-graph-tables", default="false", choices=["false", "true"])
    parser.add_argument("--seed-k", default="4")
    parser.add_argument("--max-hops", default="2")
    parser.add_argument("--seed-floor", default="-1.0")
    parser.add_argument("--workspace-dir", default="", help="Override target workspace folder")
    parser.add_argument("--sync", action="store_true", help="Upload knowledge-graph/ files to workspace first")
    parser.add_argument("--preflight", action="store_true", help="Run pre-flight checks only (no job submitted)")
    parser.add_argument("--dry-run", action="store_true", help="Print Serverless submit JSON without calling CLI")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = {
        "catalog": args.catalog,
        "schema": args.schema,
        "volume": args.volume,
        "lakebase_endpoint": args.lakebase_endpoint,
        "lakebase_database": args.lakebase_database,
        "embedding_model": args.embedding_model,
        "chat_model": args.chat_model,
        "sec_user_agent": args.sec_user_agent,
        "max_chars_per_section": args.max_chars_per_section,
        "max_passages_per_doc": args.max_passages_per_doc,
        "extraction_mode": args.extraction_mode,
        "embedding_dim": args.embedding_dim,
        "reset_graph_tables": args.reset_graph_tables,
        "seed_k": args.seed_k,
        "max_hops": args.max_hops,
        "seed_floor": args.seed_floor,
    }
    phases = [1, 2, 3, 4] if args.phase == "all" else [int(args.phase)]

    if args.dry_run:
        ws_dir = args.workspace_dir or "/Workspace/Users/<current_user>/knowledge-graph-test"
        payloads = [build_submit_payload(p, ws_dir, cfg) for p in phases]
        print(json.dumps(payloads, indent=2))
        return 0

    if args.preflight:
        checks = run_preflight(args.profile, cfg)
        print(json.dumps(checks, indent=2))
        all_ok = all(v.get("ok") for v in checks.values())
        return 0 if all_ok else 1

    me = run_cli(["current-user", "me"], args.profile)
    user_name = me["userName"]
    ws_dir = args.workspace_dir or f"/Workspace/Users/{user_name}/knowledge-graph-test"

    if args.sync:
        print(f"Syncing knowledge-graph/ -> {ws_dir} (profile={args.profile})...")
        sync_workspace_folder(args.profile, ws_dir)

    results: list[dict] = []
    exit_code = 0
    for p in phases:
        if p in (3, 4) and not cfg["lakebase_endpoint"]:
            print(f"[error] Phase {p} requires --lakebase-endpoint.", file=sys.stderr)
            exit_code = 1
            break
        res = execute_phase(p, args.profile, ws_dir, cfg)
        results.append(res)
        print(f"[phase {p}] {res['status']} in {res['duration_s']}s | metrics={res['metrics']}")
        if res["status"] != "PASS":
            if res.get("error"):
                print(f"[phase {p}] error: {res['error']}", file=sys.stderr)
            exit_code = 1
            break

    run_record = {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "profile": args.profile,
        "workspace_dir": ws_dir,
        "config": cfg,
        "results": results,
    }
    json_path, md_path = save_run_results(run_record)
    print(f"Saved results: {json_path}")
    print(f"Updated ledger: {md_path}")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
