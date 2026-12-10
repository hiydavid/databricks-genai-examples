"""Pure-Python GraphRAG retrieval twin of `sql/graphrag_retrieval.sql` + prompt context formatter.

Kept completely dependency-free so hybrid retrieval behavior (cosine seeding, seed_floor
distractor guard, NaN/zero-norm safety, bidirectional k-hop traversal, cycle guard, and
hop-decayed scoring) can be verified offline via pytest/unittest without Lakebase.
"""

from __future__ import annotations

import math


def cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        return float("nan")
    return dot / (na * nb)


def retrieve(
    query_embedding: list[float],
    nodes: dict[str, dict],
    edges: list[tuple[str, str, str] | tuple[str, str, str, str] | dict],
    embeddings: dict[str, list[float]],
    *,
    seed_k: int = 4,
    max_hops: int = 2,
    limit: int = 25,
    seed_floor: float = -1.0,
) -> list[dict]:
    """In-memory mirror of `sql/graphrag_retrieval.sql`.

    Args:
        query_embedding: Query vector matching the node embedding dimension.
        nodes: Mapping node_id -> {"node_type", "name", "props"?}.
        edges: Tuples for backward compatibility, or dictionaries with edge props/provenance.
        embeddings: Mapping node_id -> embedding vector.
        seed_k: Max semantic seed nodes.
        max_hops: Max recursive traversal depth.
        limit: Max returned nodes (SQL fixes this at 25).
        seed_floor: Minimum cosine similarity a seed must clear (-1.0 keeps all).
    """
    floor = float(seed_floor)
    if math.isnan(floor) or not any(query_embedding):
        return []

    # 1) Semantic seed — top-k by cosine similarity above seed_floor, excluding zero-norm vectors.
    candidates: list[tuple[str, float]] = []
    for nid, emb in embeddings.items():
        if not any(emb):
            continue
        sim = cosine(query_embedding, emb)
        if not math.isnan(sim) and sim >= floor:
            candidates.append((nid, sim))
    candidates.sort(key=lambda item: (-item[1], item[0]))
    seeds = candidates[:seed_k]

    if not seeds:
        return []

    # Normalize tuple/dictionary edges and build undirected adjacency.
    norm_edges: list[dict] = []
    adj: dict[str, list[tuple[str, str]]] = {}
    for edge in edges:
        if isinstance(edge, dict):
            src, dst, rel = edge["src_id"], edge["dst_id"], edge["rel"]
            props = edge.get("props") or {}
            max_confidence = edge.get("max_confidence")
            if max_confidence is None:
                max_confidence = props.get("max_confidence")
            normalized = {
                "src_id": src,
                "dst_id": dst,
                "rel": rel,
                "evidence": edge.get("evidence") or props.get("evidence") or "",
                "evidences": edge.get("evidences") or props.get("evidences") or [],
                "provenance": edge.get("provenance") or props.get("provenance") or [],
                "mention_count": edge.get("mention_count") or props.get("mention_count") or 1,
                "max_confidence": max_confidence,
            }
        else:
            src, dst, rel = edge[0], edge[1], edge[2]
            evidence = edge[3] if len(edge) > 3 else ""
            normalized = {
                "src_id": src,
                "dst_id": dst,
                "rel": rel,
                "evidence": evidence,
                "evidences": [evidence] if evidence else [],
                "provenance": [],
                "mention_count": 1,
                "max_confidence": None,
            }
        norm_edges.append(normalized)
        adj.setdefault(src, []).append((dst, rel))
        adj.setdefault(dst, []).append((src, rel))

    # 2) Bounded k-hop traversal with per-path cycle guard.
    best_score: dict[str, float] = {}
    nearest_hop: dict[str, int] = {}
    via_rels: dict[str, set[str]] = {}
    frontier: list[tuple[str, int, float, tuple[str, ...]]] = [
        (nid, 0, sim, (nid,)) for nid, sim in seeds
    ]

    while frontier:
        nid, hop, seed_sim, visited = frontier.pop()
        score = seed_sim * (0.5**hop)
        if nid not in best_score or score > best_score[nid]:
            best_score[nid] = score
        if nid not in nearest_hop or hop < nearest_hop[nid]:
            nearest_hop[nid] = hop
        if hop >= max_hops:
            continue
        for nxt, rel in adj.get(nid, []):
            if nxt in visited:
                continue
            via_rels.setdefault(nxt, set()).add(rel)
            frontier.append((nxt, hop + 1, seed_sim, visited + (nxt,)))

    # 3) Rank by unrounded score DESC, then node_id ASC, capped at limit.
    ranked_ids = sorted(
        (nid for nid in best_score if nid in nodes),
        key=lambda nid: (-best_score[nid], nid),
    )[:limit]
    top_set = set(ranked_ids)

    # 4) Attach connecting edges inside the retrieved subgraph.
    sub_edges = [
        {
            **edge,
            "src_name": nodes[edge["src_id"]]["name"],
            "dst_name": nodes[edge["dst_id"]]["name"],
        }
        for edge in norm_edges
        if edge["src_id"] in top_set and edge["dst_id"] in top_set
    ]
    sub_edges.sort(key=lambda e: (e["rel"], e["src_id"], e["dst_id"]))

    results: list[dict] = []
    for nid in ranked_ids:
        n = nodes[nid]
        connected = [e for e in sub_edges if e["src_id"] == nid or e["dst_id"] == nid]
        results.append(
            {
                "node_id": nid,
                "node_type": n["node_type"],
                "name": n["name"],
                "props": n.get("props") or {},
                "nearest_hop": nearest_hop[nid],
                "rels": sorted(via_rels.get(nid, set())),
                "score": round(best_score[nid], 4),
                "connected_edges": connected,
            }
        )
    return results


def format_graph_context(rows: list[dict]) -> str:
    """Serialize Lakebase GraphRAG rows and subgraph edges into a compact LLM context block."""
    if not rows:
        return "No relevant knowledge graph entities or relationships were retrieved."

    lines = ["Retrieved Knowledge Graph Entities (ranked by hop-decayed relevance):"]
    unique_edges: dict[tuple[str, str, str], dict] = {}
    for r in rows:
        aliases = (r.get("props") or {}).get("aliases") or []
        alias_str = f" (aliases: {', '.join(aliases)})" if aliases else ""
        lines.append(
            f"- [{r['node_type']}] {r['name']}{alias_str} "
            f"(hop={r['nearest_hop']}, score={r['score']})"
        )
        for edge in r.get("connected_edges") or []:
            key = (edge["src_id"], edge["rel"], edge["dst_id"])
            unique_edges[key] = edge

    if unique_edges:
        lines.append("\nConnected Relationships & Evidence:")
        for key in sorted(unique_edges.keys()):
            e = unique_edges[key]
            evidence_parts: list[str] = []
            provenance_items = sorted(
                e.get("provenance") or [],
                key=lambda item: (
                    -(item.get("confidence") if item.get("confidence") is not None else -1.0),
                    item.get("doc_id") or "",
                    item.get("source_chunk_id") or "",
                    item.get("evidence") or "",
                ),
            )
            for provenance in provenance_items[:3]:
                evidence = provenance.get("evidence") or ""
                source = provenance.get("doc_id") or provenance.get("source_chunk_id") or ""
                if evidence:
                    prefix = f"[{source}] " if source else ""
                    evidence_parts.append(f'{prefix}"{evidence}"')
            if not evidence_parts:
                evidence_parts = [f'"{value}"' for value in (e.get("evidences") or [])[:3] if value]
            if not evidence_parts and e.get("evidence"):
                evidence_parts = [f'"{e["evidence"]}"']
            evidence_text = f" | evidence: {'; '.join(evidence_parts)}" if evidence_parts else ""
            lines.append(f"- {e['src_name']} --[{e['rel']}]--> {e['dst_name']}{evidence_text}")

    return "\n".join(lines)
