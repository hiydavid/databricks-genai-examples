"""Phase 1 offline validation tests: scaffolding, notebook hygiene, and SEC 10-K PDF ingestion.

Runnable with either `pytest` or stdlib `python3 -m unittest`.
"""

from __future__ import annotations

import re
import sys
import tempfile
import unittest
from pathlib import Path

KG_DIR = Path(__file__).resolve().parent.parent
if str(KG_DIR) not in sys.path:
    sys.path.insert(0, str(KG_DIR))

from sec_ingest import (  # noqa: E402
    DEFAULT_COMPANIES,
    extract_10k_sections,
    render_sections_to_pdf,
    sanitize_pdf_text,
)

SAMPLE_10K_HTML = """
<html>
<head><title>Sample 10-K</title><style>.hidden { display: none; }</style></head>
<body>
  <div class="toc">
    <p>Table of Contents</p>
    <p>Item 1. Business ... 4</p>
    <p>Item 1A. Risk Factors ... 18</p>
    <p>Item 1B. Unresolved Staff Comments ... 32</p>
  </div>
  <div class="body">
    <h2>Item 1. Business</h2>
    <p>NVIDIA Corporation designs accelerated computing platforms, including Hopper and Blackwell GPUs,
    paired with the CUDA software platform. Our data center GPUs are manufactured by Taiwan Semiconductor
    Manufacturing Company Limited (TSMC) in Taiwan and deployed by cloud providers including Microsoft Azure.
    We acquired Mellanox Technologies to strengthen high-speed networking across AI clusters and compete with
    Advanced Micro Devices, Inc. in data center accelerators.</p>
    <h2>Item 1A. Risk Factors</h2>
    <p>We rely heavily on third-party foundries such as TSMC for wafer fabrication and advanced packaging.
    Geopolitical tensions in Taiwan, supply chain disruptions, and United States export control restrictions
    affecting China could materially reduce our revenue and limit product availability for cloud customers
    such as Microsoft Corporation.</p>
    <h2>Item 1B. Unresolved Staff Comments</h2>
    <p>None.</p>
  </div>
</body>
</html>
"""


class TestPhase1Setup(unittest.TestCase):
    def test_phase1_files_exist(self) -> None:
        for rel in [
            "README.md",
            "AGENTS.md",
            "PLAN.md",
            "requirements.txt",
            "sec_ingest.py",
            "00_setup_and_ingest.py",
        ]:
            self.assertTrue((KG_DIR / rel).is_file(), f"Missing Phase 1 file: {rel}")

    def test_notebook_00_syntax_and_markers(self) -> None:
        nb = KG_DIR / "00_setup_and_ingest.py"
        text = nb.read_text(encoding="utf-8")
        compile(text, str(nb), "exec")
        self.assertTrue(text.startswith("# Databricks notebook source"))
        self.assertGreaterEqual(text.count("# COMMAND ----------"), 5)
        self.assertIn("w.postgres.get_endpoint", text)
        self.assertIn("w.postgres.generate_database_credential", text)
        self.assertIn('sslmode="require"', text)
        code_lines = "\n".join(
            ln for ln in text.splitlines() if not ln.lstrip().startswith("#")
        )
        self.assertNotIn("w.database", code_lines, "Must not use retired Provisioned w.database API")

    def test_default_companies_have_valid_ciks(self) -> None:
        tickers = {c["ticker"] for c in DEFAULT_COMPANIES}
        self.assertTrue({"NVDA", "AMD", "MSFT"}.issubset(tickers))
        for c in DEFAULT_COMPANIES:
            self.assertTrue(c["cik"].isdigit() and len(c["cik"]) == 10)

    def test_extract_10k_sections_skips_toc(self) -> None:
        sections = extract_10k_sections(SAMPLE_10K_HTML, max_chars_per_section=5000)
        self.assertIn("Item 1. Business", sections)
        self.assertIn("Item 1A. Risk Factors", sections)
        self.assertIn("Taiwan Semiconductor Manufacturing Company Limited", sections["Item 1. Business"])
        self.assertIn("export control restrictions", sections["Item 1A. Risk Factors"])
        self.assertNotIn("... 4", sections["Item 1. Business"])

    def test_render_sections_to_pdf_produces_valid_pdf(self) -> None:
        sections = extract_10k_sections(SAMPLE_10K_HTML, max_chars_per_section=5000)
        with tempfile.TemporaryDirectory() as tmp:
            out_pdf = Path(tmp) / "nvda_10k.pdf"
            result = render_sections_to_pdf(
                company_name="NVIDIA Corporation",
                ticker="NVDA",
                filing_date="2025-02-26",
                sections=sections,
                output_path=out_pdf,
            )
            self.assertEqual(result, out_pdf)
            raw = out_pdf.read_bytes()
            self.assertTrue(raw.startswith(b"%PDF-"), "Generated file is not a valid PDF")
            self.assertIn(b"%%EOF", raw)
            self.assertGreater(len(raw), 500)

    def test_sanitize_pdf_text_handles_unicode_punctuation(self) -> None:
        raw = "NVIDIA\u2019s \u201cBlackwell\u201d GPU \u2014 built by TSMC\u00a0\u2022 2025"
        clean = sanitize_pdf_text(raw)
        self.assertIn("NVIDIA's", clean)
        self.assertIn('"Blackwell"', clean)
        self.assertIn("--", clean)
        clean.encode("latin-1")

    def test_no_secrets_or_real_emails_in_phase1_files(self) -> None:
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
