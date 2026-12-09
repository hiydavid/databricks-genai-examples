"""Pure-Python SEC EDGAR 10-K section extraction and PDF rendering helpers.

Kept dependency-free of Spark and Databricks SDK so Phase 1 ingestion logic is
unit-testable offline via pytest or unittest before running on a Databricks cluster.
"""

from __future__ import annotations

import re
import textwrap
import time
from html.parser import HTMLParser
from pathlib import Path

# Well-known, interconnected semiconductor / AI ecosystem filers whose 10-Ks share
# manufacturing partners (e.g., TSMC), cloud relationships, products, and risk factors.
DEFAULT_COMPANIES: list[dict[str, str]] = [
    {"ticker": "NVDA", "name": "NVIDIA Corporation", "cik": "0001045810"},
    {"ticker": "AMD", "name": "Advanced Micro Devices, Inc.", "cik": "0000002488"},
    {"ticker": "MSFT", "name": "Microsoft Corporation", "cik": "0000789019"},
]

_UNICODE_REPLACEMENTS: dict[str, str] = {
    "\u2018": "'",
    "\u2019": "'",
    "\u201c": '"',
    "\u201d": '"',
    "\u2013": "-",
    "\u2014": "--",
    "\u2022": "-",
    "\u00a0": " ",
    "\u200b": "",
    "\ufeff": "",
}

_SKIP_HTML_TAGS = frozenset({"script", "style", "noscript", "ix:header", "ix:hidden"})
_BLOCK_HTML_TAGS = frozenset({"p", "div", "br", "tr", "li", "h1", "h2", "h3", "h4", "h5", "h6", "section"})


class _PlainTextHTMLParser(HTMLParser):
    """Minimal stdlib HTML-to-text extractor that drops scripts, styles, and hidden XBRL."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._chunks: list[str] = []

    def handle_starttag(self, tag: str, attrs) -> None:
        lower = tag.lower()
        if lower in _SKIP_HTML_TAGS:
            self._skip_depth += 1
        elif self._skip_depth == 0 and lower in _BLOCK_HTML_TAGS:
            self._chunks.append("\n")

    def handle_endtag(self, tag: str) -> None:
        lower = tag.lower()
        if lower in _SKIP_HTML_TAGS and self._skip_depth > 0:
            self._skip_depth -= 1
        elif self._skip_depth == 0 and lower in _BLOCK_HTML_TAGS:
            self._chunks.append("\n")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            normalized = re.sub(r"\s+", " ", data)
            if normalized:
                self._chunks.append(normalized)

    def get_text(self) -> str:
        return "".join(self._chunks)


def sanitize_pdf_text(text: str) -> str:
    """Normalize SEC filing text to clean Latin-1 for standard PDF core fonts."""
    for src, dst in _UNICODE_REPLACEMENTS.items():
        text = text.replace(src, dst)
    lines = [re.sub(r"[ \t]+", " ", line).strip() for line in text.splitlines()]
    cleaned = "\n".join(lines)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    return cleaned.encode("latin-1", errors="ignore").decode("latin-1")


def _clean_html_to_text(html_text: str) -> str:
    """Strip scripts, styles, and hidden XBRL tags from a 10-K HTML document."""
    parser = _PlainTextHTMLParser()
    parser.feed(html_text)
    parser.close()
    raw = parser.get_text()
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in raw.splitlines()]
    non_empty = [ln for ln in lines if ln]
    return "\n".join(non_empty)


def _find_narrative_slice(
    text: str,
    start_pattern: str,
    end_pattern: str,
    max_chars: int,
    min_body_chars: int = 250,
) -> str:
    """Return the first substantial narrative section matching start..end regexes.

    10-K filings contain a Table of Contents where 'Item 1. Business' appears right
    next to 'Item 1A. Risk Factors' with only a few characters between them. Iterating
    through all start matches and requiring >= min_body_chars skips TOC entries.
    """
    start_re = re.compile(start_pattern, re.IGNORECASE)
    end_re = re.compile(end_pattern, re.IGNORECASE)

    best = ""
    for match in start_re.finditer(text):
        tail = text[match.start() :]
        end_match = end_re.search(tail, pos=len(match.group(0)))
        candidate = tail[: end_match.start()] if end_match else tail[:max_chars]
        candidate = candidate.strip()
        if len(candidate) >= min_body_chars:
            return candidate[:max_chars].strip()
        if len(candidate) > len(best):
            best = candidate
    return best[:max_chars].strip()


def extract_10k_sections(
    html_text: str,
    max_chars_per_section: int = 10000,
) -> dict[str, str]:
    """Extract focused Item 1 (Business) and Item 1A (Risk Factors) text from 10-K HTML.

    Capping each section keeps the demo PDFs concise (roughly 4-8 pages per filing) so
    downstream `ai_parse_document` and `ai_extract` calls complete quickly at low cost.
    """
    plain = _clean_html_to_text(html_text)

    item_1 = _find_narrative_slice(
        plain,
        start_pattern=r"\bItem\s+1\.?\s+Business\b",
        end_pattern=r"\bItem\s+1A\.?\s+Risk\s+Factors\b",
        max_chars=max_chars_per_section,
    )
    item_1a = _find_narrative_slice(
        plain,
        start_pattern=r"\bItem\s+1A\.?\s+Risk\s+Factors\b",
        end_pattern=r"\bItem\s+1B\.?\s+Unresolved\s+Staff\s+Comments\b|\bItem\s+1C\.?\s+Cybersecurity\b|\bItem\s+2\.?\s+Properties\b",
        max_chars=max_chars_per_section,
    )

    sections: dict[str, str] = {}
    if item_1:
        sections["Item 1. Business"] = item_1
    if item_1a:
        sections["Item 1A. Risk Factors"] = item_1a

    # Fallback if a filing uses atypical headings: take the opening narrative slice.
    if not sections and plain:
        sections["Form 10-K Excerpt"] = plain[:max_chars_per_section].strip()

    return sections


def _pdf_escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _render_minimal_pdf(lines: list[str], out: Path) -> None:
    """Dependency-free PDF 1.4 writer used when fpdf2 is not installed locally."""
    lines_per_page = 48
    pages = [lines[i : i + lines_per_page] for i in range(0, max(len(lines), 1), lines_per_page)]

    # Object layout: 1=Catalog, 2=Pages, 3=Font(Helvetica), then (page, content) pairs.
    objects: list[bytes] = []
    page_ids: list[int] = []
    next_id = 4
    page_objs: list[tuple[int, bytes, int, bytes]] = []

    for page_lines in pages:
        page_id, content_id = next_id, next_id + 1
        next_id += 2
        page_ids.append(page_id)

        stream_parts = ["BT", "/F1 10 Tf", "50 750 Td", "14 TL"]
        for idx, line in enumerate(page_lines):
            escaped = _pdf_escape(line)
            stream_parts.append(f"({escaped}) Tj" if idx == 0 else f"T* ({escaped}) Tj")
        stream_parts.append("ET")
        stream = "\n".join(stream_parts).encode("latin-1", errors="ignore")

        page_dict = (
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            f"/Resources << /Font << /F1 3 0 R >> >> /Contents {content_id} 0 R >>"
        ).encode("ascii")
        content_obj = (
            f"<< /Length {len(stream)} >>\nstream\n".encode("ascii") + stream + b"\nendstream"
        )
        page_objs.append((page_id, page_dict, content_id, content_obj))

    kids = " ".join(f"{pid} 0 R" for pid in page_ids)
    objects.append(b"<< /Type /Catalog /Pages 2 0 R >>")
    objects.append(f"<< /Type /Pages /Kids [{kids}] /Count {len(page_ids)} >>".encode("ascii"))
    objects.append(b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
    for _, page_dict, _, content_obj in page_objs:
        objects.append(page_dict)
        objects.append(content_obj)

    buf = bytearray(b"%PDF-1.4\n")
    offsets: list[int] = [0]
    for obj_num, body in enumerate(objects, start=1):
        offsets.append(len(buf))
        buf.extend(f"{obj_num} 0 obj\n".encode("ascii"))
        buf.extend(body)
        buf.extend(b"\nendobj\n")

    xref_pos = len(buf)
    buf.extend(f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii"))
    for off in offsets[1:]:
        buf.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    buf.extend(
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode(
            "ascii"
        )
    )
    out.write_bytes(bytes(buf))


def render_sections_to_pdf(
    company_name: str,
    ticker: str,
    filing_date: str,
    sections: dict[str, str],
    output_path: str | Path,
) -> Path:
    """Render extracted 10-K sections into a clean multi-page PDF for `ai_parse_document`.

    Uses `fpdf2` when available (installed in Databricks notebooks) and falls back to a
    built-in pure-Python PDF 1.4 writer so local offline tests work without extra packages.
    """
    if not sections:
        raise ValueError(f"No sections provided for {company_name} ({ticker})")

    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)

    title = sanitize_pdf_text(f"{company_name} ({ticker}) - Form 10-K Excerpt")
    subtitle = sanitize_pdf_text(f"SEC Filing Date: {filing_date}")

    try:
        from fpdf import FPDF
    except ImportError:
        wrapped: list[str] = [title, subtitle, ""]
        for heading, body in sections.items():
            wrapped.append(sanitize_pdf_text(heading))
            wrapped.append("-" * min(len(heading), 72))
            for para in sanitize_pdf_text(body).split("\n"):
                para = para.strip()
                if para:
                    wrapped.extend(textwrap.wrap(para, width=88))
                    wrapped.append("")
        _render_minimal_pdf(wrapped, out)
        return out

    pdf = FPDF(orientation="P", unit="mm", format="Letter")
    pdf.set_auto_page_break(auto=True, margin=15)
    pdf.add_page()

    pdf.set_font("Helvetica", "B", 15)
    pdf.multi_cell(0, 8, title)
    pdf.set_font("Helvetica", "I", 10)
    pdf.cell(0, 6, subtitle, new_x="LMARGIN", new_y="NEXT")
    pdf.ln(3)

    for heading, body in sections.items():
        pdf.set_font("Helvetica", "B", 12)
        pdf.multi_cell(0, 7, sanitize_pdf_text(heading))
        pdf.ln(1)

        pdf.set_font("Helvetica", "", 10)
        for para in sanitize_pdf_text(body).split("\n"):
            para = para.strip()
            if not para:
                continue
            pdf.multi_cell(0, 5.2, para)
            pdf.ln(1.5)
        pdf.ln(2)

    pdf.output(str(out))
    return out


def fetch_latest_10k_html(
    cik: str,
    user_agent: str,
    timeout: int = 30,
    pause_seconds: float = 0.25,
) -> tuple[str, str]:
    """Fetch the most recent Form 10-K HTML and filing date from SEC EDGAR.

    SEC fair-access policy requires a descriptive User-Agent header containing an
    application name and contact address.
    """
    import requests

    if not user_agent or not user_agent.strip():
        raise ValueError(
            "SEC EDGAR requires a non-empty User-Agent header (e.g., 'AppName contact@example.com')."
        )

    headers = {"User-Agent": user_agent.strip(), "Accept-Encoding": "gzip, deflate"}
    cik_padded = cik.zfill(10)
    submissions_url = f"https://data.sec.gov/submissions/CIK{cik_padded}.json"

    resp = requests.get(submissions_url, headers=headers, timeout=timeout)
    resp.raise_for_status()
    recent = resp.json()["filings"]["recent"]

    for idx, form in enumerate(recent["form"]):
        if form == "10-K":
            accession = recent["accessionNumber"][idx].replace("-", "")
            primary_doc = recent["primaryDocument"][idx]
            filing_date = recent["filingDate"][idx]
            doc_url = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession}/{primary_doc}"
            time.sleep(pause_seconds)
            doc_resp = requests.get(doc_url, headers=headers, timeout=timeout)
            doc_resp.raise_for_status()
            return doc_resp.text, filing_date

    raise RuntimeError(f"No Form 10-K filing found in SEC EDGAR submissions for CIK {cik_padded}")
