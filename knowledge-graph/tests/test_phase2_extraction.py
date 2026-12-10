"""Phase 2 offline validation tests: ai_extract v2.1 schema, chunking, entity resolution, FK guard.

Runnable with either `pytest` or stdlib `python3 -m unittest`.
"""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

KG_DIR = Path(__file__).resolve().parent.parent
if str(KG_DIR) not in sys.path:
    sys.path.insert(0, str(KG_DIR))

from graph_pipeline import (  # noqa: E402
    AI_EXTRACT_SCHEMA,
    ALLOWED_ENTITY_TYPES,
    ALLOWED_PREDICATES,
    Mention,
    assemble_nodes_and_edges,
    build_gold_triplets,
    canonical_id,
    chunk_document,
    get_ai_extract_schema_json,
    normalize_predicate,
    resolve_entities,
    trigram_containment,
    trigram_sim,
)

SUPPORTED_AI_EXTRACT_TYPES = {"string", "integer", "number", "boolean", "enum", "object", "array"}
SUPPORTED_AI_EXTRACT_KEYS = {"type", "description", "properties", "items", "labels"}


def _assert_valid_ai_extract_schema(node: dict, path: str = "$") -> None:
    """Recursively verify a schema uses only keywords/types supported by `ai_extract` v2.1."""
    for field_name, spec in node.items():
        assert isinstance(spec, dict), f"{path}.{field_name} must be a dict"
        unsupported = set(spec.keys()) - SUPPORTED_AI_EXTRACT_KEYS
        assert not unsupported, f"{path}.{field_name} uses unsupported ai_extract keys: {unsupported}"
        typ = spec.get("type")
        assert typ in SUPPORTED_AI_EXTRACT_TYPES, f"{path}.{field_name} has invalid type: {typ!r}"
        if typ == "enum":
            labels = spec.get("labels")
            assert isinstance(labels, list) and len(labels) >= 2, f"{path}.{field_name} enum needs labels"
        elif typ == "object":
            assert isinstance(spec.get("properties"), dict)
            _assert_valid_ai_extract_schema(spec["properties"], f"{path}.{field_name}.properties")
        elif typ == "array":
            items = spec.get("items")
            assert isinstance(items, dict)
            _assert_valid_ai_extract_schema({"items": items}, f"{path}.{field_name}")


class TestPhase2Extraction(unittest.TestCase):
    def test_notebook_01_syntax_and_markers(self) -> None:
        nb = KG_DIR / "01_extract_triplets.py"
        text = nb.read_text(encoding="utf-8")
        compile(text, str(nb), "exec")
        self.assertTrue(text.startswith("# Databricks notebook source"))
        self.assertGreaterEqual(text.count("# COMMAND ----------"), 5)
        self.assertIn("ai_parse_document", text)
        self.assertIn("ai_prep_search", text)
        self.assertIn("variant_explode", text)
        self.assertIn("chunk_to_embed", text)
        self.assertIn("chunk_to_retrieve", text)
        self.assertIn("ai_extract", text)
        self.assertIn("is_variant_null", text)

    def test_ai_extract_schema_conforms_to_v21_contract(self) -> None:
        _assert_valid_ai_extract_schema(AI_EXTRACT_SCHEMA)
        parsed = json.loads(get_ai_extract_schema_json())
        self.assertEqual(parsed, AI_EXTRACT_SCHEMA)
        props = parsed["triplets"]["items"]["properties"]
        self.assertEqual(set(props["subject_type"]["labels"]), set(ALLOWED_ENTITY_TYPES))
        self.assertEqual(set(props["predicate"]["labels"]), set(ALLOWED_PREDICATES))

    def test_chunk_document_overlap_and_oversized_segment(self) -> None:
        # Sentence-aware chunking with overlap
        sentences = " ".join(f"Sentence number {i} discusses NVIDIA GPUs and TSMC." for i in range(12))
        passages = chunk_document("nvda_10k", sentences, company="NVDA", size=200, overlap=40)
        self.assertGreater(len(passages), 2)
        for p in passages:
            self.assertTrue(p.text.strip())
            self.assertEqual(p.company, "NVDA")
            self.assertTrue(p.chunk_id.startswith("nvda_10k:c"))
        # Word-boundary overlap: second passage starts with trailing words from first passage
        tail_word = passages[0].text.split()[-1]
        self.assertIn(tail_word, passages[1].text)

        # Oversized segment without sentence terminators (e.g., extracted table text)
        table_blob = " ".join(f"COL{i}" for i in range(120))
        hard_passages = chunk_document("amd_10k", table_blob, company="AMD", size=120, overlap=20)
        self.assertGreater(len(hard_passages), 3)
        for p in hard_passages:
            self.assertLessEqual(len(p.text), 150)

        # Empty input yields no passages
        self.assertEqual(chunk_document("empty", "   \n  "), [])

    def test_trigram_containment_catches_legal_suffixes(self) -> None:
        short = "Taiwan Semiconductor Manufacturing Company"
        full = "Taiwan Semiconductor Manufacturing Company Limited"
        self.assertGreater(trigram_containment(short, full), 0.90)
        # Jaccard alone misses abbreviated legal suffixes ("NVIDIA Corp." vs "NVIDIA Corporation"),
        # whereas trigram containment catches them cleanly (the exact reason both metrics are used).
        self.assertLess(trigram_sim("NVIDIA Corp.", "NVIDIA Corporation"), 0.55)
        self.assertGreaterEqual(trigram_containment("NVIDIA Corp.", "NVIDIA Corporation"), 0.80)
        self.assertGreater(trigram_sim("Microsoft Corp", "Microsoft Corp."), 0.95)

    def test_entity_resolution_merges_aliases_and_preserves_type_separation(self) -> None:
        mentions = [
            Mention("NVIDIA", "Company", "MANUFACTURED_BY", "TSMC", "Company", 0.94, "built by TSMC", "nvda:c0"),
            Mention(
                "NVIDIA Corporation",
                "Company",
                "MANUFACTURED_BY",
                "Taiwan Semiconductor Manufacturing Company",
                "Company",
                0.96,
                "manufactured by TSMC",
                "nvda:c1",
            ),
            Mention(
                "AMD",
                "Company",
                "MANUFACTURED_BY",
                "Taiwan Semiconductor Manufacturing Company Limited",
                "Company",
                0.95,
                "relies on TSMC",
                "amd:c0",
            ),
            Mention(
                "Advanced Micro Devices, Inc.",
                "Company",
                "COMPETES_WITH",
                "NVIDIA Corporation",
                "Company",
                0.91,
                "competes with NVIDIA",
                "amd:c1",
            ),
            # Same name as a Company ("Azure" vs product "Azure") — different types must NOT merge
            Mention("Microsoft Corporation", "Company", "OFFERS_PRODUCT", "Azure", "Product", 0.98, "", "msft:c0"),
            Mention("Azure", "Technology", "DEPENDS_ON", "NVIDIA Corporation", "Company", 0.85, "", "msft:c1"),
        ]

        res = resolve_entities(mentions)

        # All 3 TSMC spellings collapse to one canonical node ID
        tsmc_ids = {
            res.canonical_id[("TSMC", "Company")],
            res.canonical_id[("Taiwan Semiconductor Manufacturing Company", "Company")],
            res.canonical_id[("Taiwan Semiconductor Manufacturing Company Limited", "Company")],
        }
        self.assertEqual(len(tsmc_ids), 1)
        tsmc_cid = next(iter(tsmc_ids))
        self.assertEqual(res.canonical_name[tsmc_cid], "Taiwan Semiconductor Manufacturing Company Limited")

        # AMD and Advanced Micro Devices, Inc. collapse to one canonical node ID
        self.assertEqual(
            res.canonical_id[("AMD", "Company")],
            res.canonical_id[("Advanced Micro Devices, Inc.", "Company")],
        )

        # NVIDIA and NVIDIA Corporation collapse to one canonical node ID
        self.assertEqual(
            res.canonical_id[("NVIDIA", "Company")],
            res.canonical_id[("NVIDIA Corporation", "Company")],
        )

        # Same surface form with different entity types stays distinct
        self.assertNotEqual(
            res.canonical_id[("Azure", "Product")],
            res.canonical_id[("Azure", "Technology")],
        )

        # Auditable SAME_AS edges emitted for merged aliases
        same_as_targets = {cid for _, _, cid in res.same_as}
        self.assertIn(tsmc_cid, same_as_targets)

    def test_build_gold_triplets_filters_predicates_and_canonicalizes_symmetric(self) -> None:
        mentions = [
            Mention("NVIDIA", "Company", "competes with", "AMD", "Company", 0.9, "rival GPUs", "c0"),
            Mention("AMD", "Company", "COMPETES_WITH", "NVIDIA", "Company", 0.88, "duplicate reverse", "c1"),
            Mention("NVIDIA", "Company", "INVENTED_PREDICATE", "CUDA", "Technology", 0.95, "should drop", "c2"),
            Mention("NVIDIA", "Company", "OFFERS_PRODUCT", "Blackwell", "Product", 95.0, "out-of-range conf", "c3"),
        ]
        res = resolve_entities(mentions)
        triplets = build_gold_triplets(mentions, res, allowed_predicates=ALLOWED_PREDICATES, on_unknown="drop")

        preds = [t["predicate"] for t in triplets]
        self.assertNotIn("INVENTED_PREDICATE", preds)
        # Symmetric COMPETES_WITH appears exactly once with sorted endpoints
        competes = [t for t in triplets if t["predicate"] == "COMPETES_WITH"]
        self.assertEqual(len(competes), 1)
        self.assertLess(competes[0]["subject_id"], competes[0]["object_id"])
        self.assertEqual(competes[0]["mention_count"], 2)
        provenance = json.loads(competes[0]["provenance_json"])
        self.assertEqual({p["source_chunk_id"] for p in provenance}, {"c0", "c1"})

        reversed_triplets = build_gold_triplets(
            list(reversed(mentions)),
            resolve_entities(list(reversed(mentions))),
            allowed_predicates=ALLOWED_PREDICATES,
            on_unknown="drop",
        )
        self.assertEqual(triplets, reversed_triplets)

        # Out-of-range confidence (95.0) becomes None instead of polluting provenance
        offers = [t for t in triplets if t["predicate"] == "OFFERS_PRODUCT"]
        self.assertEqual(len(offers), 1)
        self.assertIsNone(offers[0]["confidence"])

    def test_assemble_nodes_and_edges_has_zero_orphan_edges(self) -> None:
        mentions = [
            Mention("NVIDIA", "Company", "MANUFACTURED_BY", "TSMC", "Company", 0.92, "wafer fab", "c0"),
            Mention(
                "AMD",
                "Company",
                "MANUFACTURED_BY",
                "Taiwan Semiconductor Manufacturing Company Limited",
                "Company",
                0.93,
                "foundry partner",
                "c1",
            ),
        ]
        res = resolve_entities(mentions)
        gold = build_gold_triplets(mentions, res)
        nodes, edges = assemble_nodes_and_edges(gold, res)

        node_ids = {n["node_id"] for n in nodes}
        self.assertGreaterEqual(len(node_ids), 3)
        self.assertGreater(len(edges), 0)
        for e in edges:
            self.assertIn(e["src_id"], node_ids)
            self.assertIn(e["dst_id"], node_ids)
            props = json.loads(e["props_json"])
            self.assertIn("provenance", props)
            self.assertEqual(props["mention_count"], len(props["provenance"]))

        for n in nodes:
            json.loads(n["props_json"])
            self.assertTrue(n["embedding_text"])

    def test_normalize_predicate_and_canonical_id(self) -> None:
        self.assertEqual(normalize_predicate(" manufactured by "), "MANUFACTURED_BY")
        self.assertEqual(canonical_id("NVIDIA Corp.", "Company"), "company:nvidia_corp")

    def test_citation_spans_survive_provenance_aggregation(self) -> None:
        mentions = [
            Mention(
                "NVIDIA",
                "Company",
                "MANUFACTURED_BY",
                "TSMC",
                "Company",
                0.91,
                "fabricated by TSMC",
                "nvda:c1",
                "nvda_10k.pdf",
                [{"id": 2, "start": 14, "stop": 32}],
            )
        ]
        triplets = build_gold_triplets(mentions, resolve_entities(mentions))
        provenance = json.loads(
            next(t for t in triplets if t["predicate"] == "MANUFACTURED_BY")["provenance_json"]
        )
        self.assertEqual(provenance[0]["doc_id"], "nvda_10k.pdf")
        self.assertEqual(provenance[0]["citations"], [{"id": 2, "start": 14, "stop": 32}])


if __name__ == "__main__":
    unittest.main()
