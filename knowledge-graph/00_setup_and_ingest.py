# Databricks notebook source

# MAGIC %md
# MAGIC # 00 — Setup & SEC 10-K Ingestion
# MAGIC
# MAGIC This notebook prepares the shared foundation for the Knowledge Graph & GraphRAG example:
# MAGIC
# MAGIC 1. Configures all resource names via **widgets** (Unity Catalog, SEC EDGAR, Lakebase Autoscaling, and model endpoints).
# MAGIC 2. Idempotently creates the target **Unity Catalog schema and volume**.
# MAGIC 3. Downloads recent public **SEC EDGAR Form 10-K** filings for **NVIDIA, AMD, and Microsoft**, extracts focused Item 1 (Business) and Item 1A (Risk Factors) excerpts, and writes concise PDFs into the UC Volume for `ai_parse_document`.
# MAGIC 4. Defines a **Lakebase Autoscaling** connection helper (`w.postgres`, OAuth token, `sslmode="require"`) and validates connectivity if an endpoint is configured.
# MAGIC
# MAGIC Everything is **idempotent** — safe to rerun without duplicating files or resources.

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]>=3.2.0" "databricks-sdk>=0.81.0" "openai>=1.60.0" "fpdf2>=2.8.0" "requests>=2.31.0"

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration (Widgets)
# MAGIC
# MAGIC - Set `sec_user_agent` to a descriptive app name and contact email per [SEC EDGAR fair-access policy](https://www.sec.gov/os/webmaster-faq#developers).
# MAGIC - Set `lakebase_endpoint` to your Lakebase Autoscaling endpoint resource path, e.g. `projects/kg-graphrag/branches/production/endpoints/primary` (create one with `databricks postgres create-project`; see `README.md`).
# MAGIC - Confirm your workspace's `chat_model` name via `databricks ai-gateway list-model-services --parent schemas/system.ai --view BASIC`.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "Unity Catalog")
dbutils.widgets.text("schema", "knowledge_graph", "Schema")
dbutils.widgets.text("volume", "raw_docs", "UC Volume for PDFs")
dbutils.widgets.text("sec_user_agent", "DatabricksGenAIExample contact@example.com", "SEC EDGAR User-Agent")
dbutils.widgets.text("lakebase_endpoint", "", "Lakebase Endpoint Path (projects/.../endpoints/...)")
dbutils.widgets.text("lakebase_database", "databricks_postgres", "Lakebase Postgres DB")
dbutils.widgets.text("embedding_model", "databricks-gte-large-en", "Embeddings Model (1024d)")
dbutils.widgets.text("chat_model", "system.ai.meta-llama-3-3-70b-instruct", "Unity Gateway Chat Model")
dbutils.widgets.text("max_chars_per_section", "9000", "Max chars per 10-K section")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
VOLUME = dbutils.widgets.get("volume").strip()
SEC_USER_AGENT = dbutils.widgets.get("sec_user_agent").strip()
LAKEBASE_ENDPOINT = dbutils.widgets.get("lakebase_endpoint").strip()
LAKEBASE_DATABASE = dbutils.widgets.get("lakebase_database").strip() or "databricks_postgres"
EMBEDDING_MODEL = dbutils.widgets.get("embedding_model").strip()
CHAT_MODEL = dbutils.widgets.get("chat_model").strip()
MAX_CHARS_PER_SECTION = int(dbutils.widgets.get("max_chars_per_section") or "9000")

PDF_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/sec_10k"

print(f"UC Target:          {CATALOG}.{SCHEMA}")
print(f"UC PDF Volume Path: {PDF_DIR}")
print(f"Lakebase Endpoint:  {LAKEBASE_ENDPOINT or '(not set yet — set before Notebook 02)'}")
print(f"Embedding Model:    {EMBEDDING_MODEL}")
print(f"Chat Model:         {CHAT_MODEL}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create Unity Catalog Schema & Volume (Idempotent)

# COMMAND ----------

import os

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
os.makedirs(PDF_DIR, exist_ok=True)

print(f"Verified UC schema {CATALOG}.{SCHEMA} and volume directory {PDF_DIR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Download Public SEC EDGAR 10-K Filings & Render Concise PDFs
# MAGIC
# MAGIC Why these three companies?
# MAGIC - **NVIDIA (`NVDA`)**, **AMD (`AMD`)**, and **Microsoft (`MSFT`)** form an interconnected enterprise ecosystem in their public 10-K filings: shared foundry dependencies (TSMC), overlapping geopolitical / export-control risks, cloud infrastructure partnerships (Azure), and competing AI hardware products.
# MAGIC - Rendering focused Item 1 (Business) and Item 1A (Risk Factors) excerpts into 4–8 page PDFs keeps `ai_parse_document` and `ai_extract` fast and inexpensive while exercising the full PDF document pipeline.

# COMMAND ----------

from pathlib import Path
from sec_ingest import (
    DEFAULT_COMPANIES,
    extract_10k_sections,
    fetch_latest_10k_html,
    render_sections_to_pdf,
)

ingested_files = []

for company in DEFAULT_COMPANIES:
    ticker = company["ticker"]
    out_path = Path(PDF_DIR) / f"{ticker.lower()}_10k.pdf"

    print(f"Fetching latest Form 10-K for {company['name']} ({ticker}, CIK {company['cik']})...")
    html_text, filing_date = fetch_latest_10k_html(
        cik=company["cik"],
        user_agent=SEC_USER_AGENT,
    )
    sections = extract_10k_sections(html_text, max_chars_per_section=MAX_CHARS_PER_SECTION)
    pdf_path = render_sections_to_pdf(
        company_name=company["name"],
        ticker=ticker,
        filing_date=filing_date,
        sections=sections,
        output_path=out_path,
    )
    size_kb = pdf_path.stat().st_size / 1024
    ingested_files.append((ticker, filing_date, str(pdf_path), round(size_kb, 1)))
    print(f"  Wrote {pdf_path.name} ({size_kb:.1f} KB, filing date {filing_date}, sections={list(sections.keys())})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Lakebase Autoscaling Connection Helper
# MAGIC
# MAGIC Lakebase uses the **Autoscaling** API (`w.postgres`, not the retired `w.database` Provisioned API).
# MAGIC Always generate a short-lived OAuth credential for your endpoint and connect with `sslmode="require"`.

# COMMAND ----------

import psycopg
from databricks.sdk import WorkspaceClient


def connect_lakebase(endpoint_name: str, dbname: str = "databricks_postgres") -> psycopg.Connection:
    """Open an authenticated psycopg 3 connection to a Lakebase Autoscaling endpoint."""
    if not endpoint_name:
        raise ValueError(
            "Set the `lakebase_endpoint` widget to your endpoint resource path, e.g. "
            "'projects/<project-id>/branches/production/endpoints/primary'."
        )
    w = WorkspaceClient()
    endpoint = w.postgres.get_endpoint(name=endpoint_name)
    host = endpoint.status.hosts.host
    token = w.postgres.generate_database_credential(endpoint=endpoint.name).token
    username = w.current_user.me().user_name
    return psycopg.connect(
        host=host,
        dbname=dbname,
        user=username,
        password=token,
        sslmode="require",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Workspace Validation (Phase 1)
# MAGIC
# MAGIC Confirms all three SEC 10-K PDFs are present and non-empty in Unity Catalog, and verifies Lakebase Autoscaling connectivity when `lakebase_endpoint` is configured.

# COMMAND ----------

expected_pdfs = [f"{c['ticker'].lower()}_10k.pdf" for c in DEFAULT_COMPANIES]
for fname in expected_pdfs:
    fpath = Path(PDF_DIR) / fname
    assert fpath.exists(), f"Missing expected PDF in UC Volume: {fpath}"
    size = fpath.stat().st_size
    assert size > 1024, f"PDF {fpath} is unexpectedly small ({size} bytes)"
    with open(fpath, "rb") as fh:
        header = fh.read(5)
    assert header == b"%PDF-", f"File {fpath} does not start with valid %PDF- header"

print(f"[PASS] Verified {len(expected_pdfs)} valid SEC 10-K PDFs in {PDF_DIR}")

lakebase_ok = None
if LAKEBASE_ENDPOINT:
    with connect_lakebase(LAKEBASE_ENDPOINT, LAKEBASE_DATABASE) as conn:
        row = conn.execute("SELECT current_database(), version()").fetchone()
        assert row is not None and row[0] == LAKEBASE_DATABASE
        lakebase_ok = True
        print(f"[PASS] Lakebase Autoscaling connected: db={row[0]}, {row[1].splitlines()[0]}")
else:
    print("[SKIP] lakebase_endpoint widget is empty — set it before running 02_load_lakebase_graph.py")

import json

dbutils.notebook.exit(
    json.dumps(
        {
            "phase": 1,
            "status": "PASS",
            "pdfs": len(expected_pdfs),
            "lakebase_ok": lakebase_ok,
        }
    )
)
