"""Pure-Python knowledge graph extraction helpers: chunking, schema, entity resolution, and assembly.

Kept dependency-free (no Spark, no Lakebase, no Databricks SDK) so all Phase 2 logic
can be unit-tested offline via pytest/unittest before running in Databricks.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field

# --------------------------------------------------------------------------- Ontology
ALLOWED_ENTITY_TYPES: tuple[str, ...] = (
    "Company",
    "Product",
    "Person",
    "Region",
    "RiskFactor",
    "Technology",
)

ALLOWED_PREDICATES: frozenset[str] = frozenset(
    {
        "OFFERS_PRODUCT",
        "MANUFACTURED_BY",
        "SUPPLIES_TO",
        "PARTNERS_WITH",
        "COMPETES_WITH",
        "ACQUIRED",
        "OPERATES_IN",
        "EXPOSED_TO_RISK",
        "DEPENDS_ON",
        "LED_BY",
    }
)

# Symmetric relations are stored once with sorted endpoints and walked in both
# directions by sql/graphrag_retrieval.sql. SAME_AS is intentionally NOT symmetric
# (it is directional: alias -> canonical).
SYMMETRIC_PREDICATES: frozenset[str] = frozenset({"COMPETES_WITH", "PARTNERS_WITH"})

# ai_extract v2.1 JSON schema.
# Uses ONLY supported ai_extract keywords (type, description, properties, items, labels)
# and supported lowercase types (string, enum, object, array). Standard JSON Schema
# keywords such as `required` or `additionalProperties` are NOT supported by ai_extract.
AI_EXTRACT_SCHEMA: dict = {
    "triplets": {
        "type": "array",
        "description": (
            "Explicitly stated factual entity-relation triplets from the SEC 10-K passage. "
            "Return an empty array if no clear factual relationships appear."
        ),
        "items": {
            "type": "object",
            "properties": {
                "subject": {
                    "type": "string",
                    "description": "Name of the subject entity as stated in the text",
                },
                "subject_type": {
                    "type": "enum",
                    "labels": list(ALLOWED_ENTITY_TYPES),
                },
                "predicate": {
                    "type": "enum",
                    "labels": sorted(ALLOWED_PREDICATES),
                },
                "object": {
                    "type": "string",
                    "description": "Name of the object entity as stated in the text",
                },
                "object_type": {
                    "type": "enum",
                    "labels": list(ALLOWED_ENTITY_TYPES),
                },
                "evidence": {
                    "type": "string",
                    "description": "Short verbatim phrase from the passage supporting the triplet",
                },
            },
        },
    }
}

AI_EXTRACT_INSTRUCTIONS: str = (
    "You are extracting an enterprise knowledge graph from SEC Form 10-K filings. "
    "Extract ONLY relationships explicitly stated in the passage — never infer or invent facts. "
    "Use canonical organization, product, region, and risk names where available. "
    "Use ONLY the allowed entity types and predicates; omit any statement that does not fit."
)


def get_ai_extract_schema_json() -> str:
    """Return the compact JSON schema string expected by Databricks `ai_extract` v2.1."""
    return json.dumps(AI_EXTRACT_SCHEMA, separators=(",", ":"))


# --------------------------------------------------------------------------- Chunking
@dataclass
class Passage:
    chunk_id: str
    doc_id: str
    company: str
    chunk_index: int
    text: str


def _split_oversized(segment: str, size: int) -> list[str]:
    """Hard-split a long segment without sentence terminators (tables, bullets, headers)."""
    if len(segment) <= size:
        return [segment]
    pieces: list[str] = []
    buf = ""
    for word in segment.split():
        if buf and len(buf) + len(word) + 1 > size:
            pieces.append(buf)
            buf = word
        else:
            buf = f"{buf} {word}".strip()
        while len(buf) > size:
            pieces.append(buf[:size])
            buf = buf[size:]
    if buf:
        pieces.append(buf)
    return pieces


def _tail_on_word_boundary(text: str, overlap: int) -> str:
    """Return the trailing <= `overlap` chars starting on a clean word boundary."""
    if overlap <= 0 or not text:
        return ""
    tail = text[-overlap:]
    if len(text) > overlap and not text[-overlap - 1].isspace():
        cut = tail.find(" ")
        tail = tail[cut + 1 :] if cut != -1 else ""
    return tail.strip()


def chunk_document(
    doc_id: str,
    text: str,
    company: str = "",
    size: int = 1400,
    overlap: int = 180,
) -> list[Passage]:
    """Split parsed document text into overlapping, sentence-aware passages."""
    if not text or not text.strip():
        return []

    segments: list[str] = []
    for sent in re.split(r"(?<=[.!?])\s+", text.strip()):
        cleaned = re.sub(r"\s+", " ", sent).strip()
        if cleaned:
            segments.extend(_split_oversized(cleaned, size))

    passages: list[Passage] = []
    buf = ""
    for seg in segments:
        if buf and len(buf) + len(seg) + 1 > size:
            idx = len(passages)
            passages.append(Passage(f"{doc_id}:c{idx}", doc_id, company, idx, buf.strip()))
            carried = _tail_on_word_boundary(buf, overlap)
            buf = f"{carried} {seg}".strip() if carried else seg
        else:
            buf = f"{buf} {seg}".strip()
    if buf.strip():
        idx = len(passages)
        passages.append(Passage(f"{doc_id}:c{idx}", doc_id, company, idx, buf.strip()))
    return passages


# --------------------------------------------------------------------------- Normalization & Resolution
@dataclass
class Mention:
    """One raw extracted triple carrying unresolved entity surface forms."""

    subject: str
    subject_type: str
    predicate: str
    object: str
    object_type: str
    confidence: float | None = None
    evidence: str = ""
    chunk_id: str = ""
    doc_id: str = ""
    citations: list[dict] = field(default_factory=list)


def normalize_predicate(raw: str) -> str:
    """Uppercase-snake a raw predicate ('manufactured by' -> 'MANUFACTURED_BY')."""
    return re.sub(r"[^A-Z0-9]+", "_", (raw or "").strip().upper()).strip("_")


def _trigrams(s: str) -> set[str]:
    norm = " " + re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip() + " "
    return {norm[i : i + 3] for i in range(len(norm) - 2)}


def trigram_sim(a: str, b: str) -> float:
    """Jaccard similarity over character trigrams — mirrors pg_trgm `similarity()`."""
    ta, tb = _trigrams(a), _trigrams(b)
    return len(ta & tb) / len(ta | tb) if (ta | tb) else 0.0


def trigram_containment(a: str, b: str) -> float:
    """How completely the shorter form is contained in the longer — mirrors `word_similarity()`."""
    ta, tb = _trigrams(a), _trigrams(b)
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / min(len(ta), len(tb))


_LEGAL_SUFFIX_WORDS = frozenset(
    {"inc", "incorporated", "corp", "corporation", "ltd", "limited", "llc", "co", "company", "plc"}
)
_ACRONYM_STOPWORDS = frozenset({"of", "the", "and", "for", "in", "on", "to"})


def _is_acronym_match(short_name: str, long_name: str) -> bool:
    """Check if an uppercase acronym (e.g., 'TSMC', 'AMD') matches the leading words of a full name.

    Handles common SEC 10-K alias pairs like:
    - 'TSMC' <-> 'Taiwan Semiconductor Manufacturing Company Limited'
    - 'AMD'  <-> 'Advanced Micro Devices, Inc.'
    """
    short = short_name.strip()
    if not (3 <= len(short) <= 6 and short.isalpha() and short.isupper()):
        return False

    words = [w for w in re.findall(r"[A-Za-z0-9]+", long_name) if w.lower() not in _ACRONYM_STOPWORDS]
    if len(words) < len(short):
        return False

    # Match against leading words (e.g., T-S-M-C in "Taiwan Semiconductor Manufacturing Company Limited")
    leading_initials = "".join(w[0].upper() for w in words[: len(short)])
    if leading_initials == short:
        # Ensure remaining words beyond the acronym are only legal suffixes (e.g., Limited, Inc.)
        trailing = [w.lower() for w in words[len(short) :]]
        if all(w in _LEGAL_SUFFIX_WORDS for w in trailing):
            return True

    # Also allow stripping legal suffixes first (e.g., "Advanced Micro Devices, Inc." -> A-M-D)
    core_words = [w for w in words if w.lower() not in _LEGAL_SUFFIX_WORDS]
    if len(core_words) == len(short) and "".join(w[0].upper() for w in core_words) == short:
        return True

    return False


def canonical_id(name: str, node_type: str) -> str:
    """Stable `type:slug` node identifier matching the Lakebase GraphRAG convention."""
    slug = re.sub(r"[^a-z0-9]+", "_", (name or "").lower()).strip("_")
    kind = re.sub(r"[^a-z0-9]+", "_", (node_type or "entity").lower()).strip("_") or "entity"
    return f"{kind}:{slug}"


@dataclass
class Resolution:
    """Entity resolution mapping keyed by `(surface_form, entity_type)`."""

    canonical_id: dict[tuple[str, str], str] = field(default_factory=dict)
    canonical_name: dict[str, str] = field(default_factory=dict)
    aliases: dict[str, list[str]] = field(default_factory=dict)
    same_as: list[tuple[str, str, str]] = field(default_factory=list)  # (surface, type, canon_id)


def resolve_entities(
    mentions: list[Mention],
    threshold: float = 0.55,
    containment_threshold: float = 0.80,
    min_trigrams: int = 4,
) -> Resolution:
    """Merge same-type surface forms via trigram Jaccard + containment + acronym matching + union-find."""
    keys: list[tuple[str, str]] = []
    seen_keys: set[tuple[str, str]] = set()
    for m in mentions:
        for surface, kind in ((m.subject, m.subject_type), (m.object, m.object_type)):
            cleaned = (surface or "").strip()
            if not cleaned or not (kind or "").strip():
                continue
            k = (cleaned, kind.strip())
            if k not in seen_keys:
                seen_keys.add(k)
                keys.append(k)

    parent: dict[tuple[str, str], tuple[str, str]] = {k: k for k in keys}

    def find(x: tuple[str, str]) -> tuple[str, str]:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def should_merge(a_name: str, b_name: str) -> bool:
        if trigram_sim(a_name, b_name) >= threshold:
            return True
        if (
            min(len(_trigrams(a_name)), len(_trigrams(b_name))) >= min_trigrams
            and trigram_containment(a_name, b_name) >= containment_threshold
        ):
            return True
        if _is_acronym_match(a_name, b_name) or _is_acronym_match(b_name, a_name):
            return True
        return False

    for i in range(len(keys)):
        for j in range(i + 1, len(keys)):
            a, b = keys[i], keys[j]
            if a[1] != b[1]:  # Only merge identical entity types.
                continue
            if should_merge(a[0], b[0]):
                parent[find(a)] = find(b)

    clusters: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for k in keys:
        clusters.setdefault(find(k), []).append(k)

    res = Resolution()
    for members in clusters.values():
        # Longest surface form is chosen as canonical display name (e.g., full corporate name).
        rep_surface, rep_type = max(members, key=lambda k: (len(k[0]), k[0]))
        cid = canonical_id(rep_surface, rep_type)
        res.canonical_name[cid] = rep_surface
        alias_list: list[str] = []
        for surface, kind in members:
            res.canonical_id[(surface, kind)] = cid
            if surface != rep_surface:
                alias_list.append(surface)
            if canonical_id(surface, kind) != cid:
                res.same_as.append((surface, kind, cid))
        if alias_list:
            res.aliases[cid] = sorted(set(alias_list))
    return res


# --------------------------------------------------------------------------- Assembly
def _clamp_confidence(value) -> float | None:
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    if f != f:  # NaN
        return None
    return round(f, 4) if 0.0 <= f <= 1.0 else None


def build_gold_triplets(
    mentions: list[Mention],
    res: Resolution,
    *,
    source_agent: str = "ai_extract_v2.1",
    allowed_predicates: frozenset[str] | None = ALLOWED_PREDICATES,
    on_unknown: str = "drop",
) -> list[dict]:
    """Rewrite mentions onto canonical IDs and aggregate provenance per logical relationship."""
    if on_unknown not in ("keep", "drop"):
        raise ValueError(f"on_unknown must be 'keep' or 'drop', got {on_unknown!r}")

    grouped: dict[tuple[str, str, str], list[dict]] = {}
    key_types: dict[tuple[str, str, str], tuple[str, str]] = {}

    for m in mentions:
        subj = (m.subject or "").strip()
        obj = (m.object or "").strip()
        pred = normalize_predicate(m.predicate)
        if not subj or not obj or not pred:
            continue
        if allowed_predicates is not None and on_unknown == "drop" and pred not in allowed_predicates:
            continue

        s_type = (m.subject_type or "Entity").strip()
        o_type = (m.object_type or "Entity").strip()
        s_id = res.canonical_id.get((subj, s_type), canonical_id(subj, s_type))
        o_id = res.canonical_id.get((obj, o_type), canonical_id(obj, o_type))

        if s_id == o_id:  # Avoid self-loops from resolved aliases.
            continue

        if pred in SYMMETRIC_PREDICATES and s_id > o_id:
            s_id, o_id = o_id, s_id
            s_type, o_type = o_type, s_type

        key = (s_id, pred, o_id)
        key_types[key] = (s_type, o_type)
        citations = []
        for citation in m.citations or []:
            if not isinstance(citation, dict):
                continue
            normalized = {
                k: citation[k]
                for k in ("id", "start", "stop")
                if k in citation and citation[k] is not None
            }
            if normalized:
                citations.append(normalized)
        grouped.setdefault(key, []).append(
            {
                "doc_id": (m.doc_id or "").strip(),
                "source_chunk_id": (m.chunk_id or "").strip(),
                "evidence": (m.evidence or "").strip(),
                "confidence": _clamp_confidence(m.confidence),
                "citations": sorted(citations, key=lambda c: json.dumps(c, sort_keys=True)),
            }
        )

    rows: list[dict] = []
    for key in sorted(grouped):
        s_id, pred, o_id = key
        s_type, o_type = key_types[key]
        unique: dict[str, dict] = {}
        for provenance in grouped[key]:
            unique[json.dumps(provenance, sort_keys=True)] = provenance
        provenance = sorted(
            unique.values(),
            key=lambda p: (
                -(p["confidence"] if p["confidence"] is not None else -1.0),
                p["doc_id"],
                p["source_chunk_id"],
                p["evidence"],
            ),
        )
        primary = next((p for p in provenance if p["evidence"]), provenance[0])
        confidences = [p["confidence"] for p in provenance if p["confidence"] is not None]
        rows.append(
            {
                "subject_id": s_id,
                "subject_type": s_type,
                "predicate": pred,
                "object_id": o_id,
                "object_type": o_type,
                "confidence": max(confidences) if confidences else None,
                "source_method": "llm_extract",
                "source_agent": source_agent,
                "evidence": primary["evidence"],
                "source_chunk_id": primary["source_chunk_id"],
                "mention_count": len(provenance),
                "provenance_json": json.dumps(provenance, sort_keys=True),
            }
        )

    for surface, kind, cid in res.same_as:
        alias_id = canonical_id(surface, kind)
        if alias_id == cid:
            continue
        evidence = f"Resolved alias '{surface}' -> '{res.canonical_name.get(cid, cid)}'"
        provenance = [
            {
                "doc_id": "",
                "source_chunk_id": "",
                "evidence": evidence,
                "confidence": 1.0,
                "citations": [],
            }
        ]
        rows.append(
            {
                "subject_id": alias_id,
                "subject_type": kind,
                "predicate": "SAME_AS",
                "object_id": cid,
                "object_type": kind,
                "confidence": 1.0,
                "source_method": "entity_resolution",
                "source_agent": source_agent,
                "evidence": evidence,
                "source_chunk_id": "",
                "mention_count": 1,
                "provenance_json": json.dumps(provenance, sort_keys=True),
            }
        )

    return sorted(rows, key=lambda row: (row["subject_id"], row["predicate"], row["object_id"]))


def assemble_nodes_and_edges(
    gold_triplets: list[dict],
    res: Resolution,
) -> tuple[list[dict], list[dict]]:
    """Build FK-safe `nodes` and `edges` lists ready for Unity Catalog Delta & Lakebase Postgres.

    Guarantees zero orphan edges: every edge's `src_id` and `dst_id` exists in `nodes`.
    Constructs rich `embedding_text` per node (type + name + aliases + brief relation summary)
    so pgvector semantic seeding matches natural-language questions accurately.
    """
    nodes_map: dict[str, dict] = {}
    alias_surface_by_id: dict[str, str] = {
        canonical_id(surface, kind): surface for surface, kind, _ in res.same_as
    }

    def ensure_node(node_id: str, node_type: str) -> None:
        if node_id in nodes_map:
            return
        display_name = (
            res.canonical_name.get(node_id)
            or alias_surface_by_id.get(node_id)
            or node_id.split(":", 1)[-1].replace("_", " ").title()
        )
        aliases = res.aliases.get(node_id, [])
        props: dict = {"source_method": "llm_extract"}
        if aliases:
            props["aliases"] = aliases
        nodes_map[node_id] = {
            "node_id": node_id,
            "node_type": node_type,
            "name": display_name,
            "props": props,
            "_facts": [],
        }

    # Materialize every referenced node first.
    for row in gold_triplets:
        ensure_node(row["subject_id"], row["subject_type"])
        ensure_node(row["object_id"], row["object_type"])

    edges_out: list[dict] = []
    seen_edges: set[tuple[str, str, str]] = set()
    for row in gold_triplets:
        src, dst, rel = row["subject_id"], row["object_id"], row["predicate"]
        if src not in nodes_map or dst not in nodes_map:
            continue
        ekey = (src, dst, rel)
        if ekey in seen_edges:
            continue
        seen_edges.add(ekey)

        props = {
            "source_method": row.get("source_method", "llm_extract"),
            "source_agent": row.get("source_agent", ""),
        }
        try:
            provenance = json.loads(row.get("provenance_json") or "[]")
        except (TypeError, json.JSONDecodeError):
            provenance = []
        if not provenance:
            provenance = [
                {
                    "doc_id": "",
                    "source_chunk_id": row.get("source_chunk_id", ""),
                    "evidence": row.get("evidence", ""),
                    "confidence": row.get("confidence"),
                    "citations": [],
                }
            ]
        evidences = sorted({p.get("evidence", "") for p in provenance if p.get("evidence")})
        source_chunk_ids = sorted(
            {p.get("source_chunk_id", "") for p in provenance if p.get("source_chunk_id")}
        )
        props["provenance"] = provenance
        props["mention_count"] = int(row.get("mention_count") or len(provenance))
        if row.get("confidence") is not None:
            props["confidence"] = row["confidence"]
            props["max_confidence"] = row["confidence"]
        if row.get("evidence"):
            props["evidence"] = row["evidence"]
        if evidences:
            props["evidences"] = evidences
        if row.get("source_chunk_id"):
            props["source_chunk_id"] = row["source_chunk_id"]
        if source_chunk_ids:
            props["source_chunk_ids"] = source_chunk_ids

        edges_out.append(
            {
                "src_id": src,
                "dst_id": dst,
                "rel": rel,
                "props_json": json.dumps(props, sort_keys=True),
            }
        )

        # Accumulate concise fact context for each node's embedding_text.
        if rel != "SAME_AS":
            src_name = nodes_map[src]["name"]
            dst_name = nodes_map[dst]["name"]
            fact = f"{src_name} {rel.lower().replace('_', ' ')} {dst_name}"
            if len(nodes_map[src]["_facts"]) < 6:
                nodes_map[src]["_facts"].append(fact)
            if len(nodes_map[dst]["_facts"]) < 6:
                nodes_map[dst]["_facts"].append(fact)

    nodes_out: list[dict] = []
    for nid in sorted(nodes_map.keys()):
        n = nodes_map[nid]
        parts = [f"{n['node_type']}: {n['name']}"]
        if n["props"].get("aliases"):
            parts.append("Aliases: " + ", ".join(n["props"]["aliases"]))
        if n["_facts"]:
            parts.append("Key facts: " + "; ".join(n["_facts"]))
        nodes_out.append(
            {
                "node_id": n["node_id"],
                "node_type": n["node_type"],
                "name": n["name"],
                "props_json": json.dumps(n["props"], sort_keys=True),
                "embedding_text": ". ".join(parts),
            }
        )

    return nodes_out, edges_out


def format_pgvector(values, expected_dim: int = 1024) -> str:
    """Validate and serialize a numeric embedding vector into a pgvector literal `[f1,f2,...]`."""
    floats = [float(v) for v in values]
    if expected_dim and len(floats) != expected_dim:
        raise ValueError(f"Expected embedding dimension {expected_dim}, got {len(floats)}")
    for v in floats:
        if v != v or v in (float("inf"), float("-inf")):
            raise ValueError("Embedding contains NaN or infinite values")
    return "[" + ",".join(f"{v:.8g}" for v in floats) + "]"
