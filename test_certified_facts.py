"""Certified facts in search and evidence-backed relations, on a scripted connection.

The SQL itself (bonus only above the score floor, cache invalidation by the
certification trigger, evidence counts) is checked against PostgreSQL in
test_certified_live.py.
"""
import unittest
from unittest.mock import AsyncMock, patch

import agent_memory
from test_search_bounds import FakeConnection, base_rules, scored


class CertifiedSearchTests(unittest.IsolatedAsyncioTestCase):
    async def run_search(self, conn, **kwargs):
        with patch.object(agent_memory, "connect", AsyncMock(return_value=conn)):
            return await agent_memory.search_events_async("memory hooks", limit=2, **kwargs)

    def calls(self, conn, marker, kind="fetch"):
        return [(sql, args) for call_kind, sql, args in conn.calls if call_kind == kind and marker in sql]

    async def test_certified_leg_adds_old_certified_events_to_the_pool(self):
        conn = FakeConnection(base_rules(
            text_recent=[900], certified=[12], partial=[{"id": 900, "partial_score": 0.9}, {"id": 12, "partial_score": 0.8}],
            score_rows=[scored(12, 0.95, base_score=0.75, certified=True), scored(900, 0.9, base_score=0.9)],
        ))
        results = await self.run_search(conn, space="workspace/a")
        self.assertEqual([row["id"] for row in results], [12, 900])
        ids_sql, ids_args = self.calls(conn, "FROM agent_memory_certifications WHERE revoked_at IS NULL")[0]
        self.assertIn("event_id > $1 AND event_id <= $2 ORDER BY event_id DESC LIMIT $3", ids_sql)
        self.assertNotIn("agent_memory_events", ids_sql)
        self.assertEqual(ids_args, (0, 1000, 5000))
        rows_sql, rows_args = self.calls(conn, "WHERE id = ANY($1::BIGINT[])")[0]
        self.assertIn("WHERE id = ANY($1::BIGINT[]) AND space = $3 ORDER BY id DESC LIMIT $2", rows_sql)
        self.assertEqual(rows_args[0], [12])
        self.assertEqual(rows_args[2], "workspace/a")
        score_sql, score_args = self.calls(conn, "AS score")[0]
        self.assertIn("LEFT JOIN agent_memory_certifications cert ON cert.event_id = e.id AND cert.revoked_at IS NULL",
                      score_sql)
        self.assertIn("s.base_score + CASE WHEN s.certified AND s.base_score >= $6 THEN $5::FLOAT8 ELSE 0.0 END AS score",
                      score_sql)
        self.assertEqual(sorted(score_args[2]), [12, 900])
        self.assertEqual(score_args[4:], (agent_memory.DEFAULT_CERTIFIED_BONUS, agent_memory.DEFAULT_MIN_SEARCH_SCORE))
        partial_sql, partial_args = self.calls(conn, "partial_score")[0]
        self.assertIn("partial_upper", partial_sql)
        self.assertEqual(partial_args[3:], (agent_memory.DEFAULT_CERTIFIED_BONUS, agent_memory.DEFAULT_MIN_SEARCH_SCORE))

    async def test_score_floor_uses_the_score_without_the_bonus(self):
        conn = FakeConnection(base_rules(
            text_recent=[900, 800], partial=[{"id": 900, "partial_score": 0.5}, {"id": 800, "partial_score": 0.4}],
            score_rows=[scored(900, 0.30, base_score=0.10, certified=True), scored(800, 0.25, base_score=0.25)],
        ))
        results = await self.run_search(conn, space="workspace/a")
        self.assertEqual([row["id"] for row in results], [800])

    async def test_pruning_keeps_rows_whose_upper_bound_reaches_the_cutoff(self):
        # 3 rows, limit 2: the cutoff is the 2nd best lower bound (0.6). Row 700 has a
        # low lower bound but could still reach the top with the bonus, so it is kept.
        conn = FakeConnection(base_rules(
            text_recent=[900, 800, 700],
            partial=[{"id": 900, "partial_score": 0.9, "partial_upper": 1.0},
                     {"id": 800, "partial_score": 0.6, "partial_upper": 0.7},
                     {"id": 700, "partial_score": 0.3, "partial_upper": 0.6},
                     ],
            score_rows=[scored(900, 0.95)],
        ))
        await self.run_search(conn, space="workspace/a")
        self.assertEqual(sorted(self.calls(conn, "AS score")[0][1][2]), [700, 800, 900])
        conn = FakeConnection(base_rules(
            text_recent=[900, 800, 700],
            partial=[{"id": 900, "partial_score": 0.9, "partial_upper": 1.0},
                     {"id": 800, "partial_score": 0.6, "partial_upper": 0.7},
                     {"id": 700, "partial_score": 0.3, "partial_upper": 0.5}],
            score_rows=[scored(900, 0.95)],
        ))
        await self.run_search(conn, space="workspace/a")
        self.assertEqual(sorted(self.calls(conn, "AS score")[0][1][2]), [800, 900])

    async def test_schema_without_certifications_searches_as_before(self):
        conn = FakeConnection(base_rules(
            certifications=False, text_recent=[950], partial=[{"id": 950, "partial_score": 0.9}],
            score_rows=[scored(950, 0.9)],
        ))
        results = await self.run_search(conn, all_spaces=True)
        self.assertEqual([row["id"] for row in results], [950])
        joined = " ".join(conn.sql())
        self.assertNotIn("agent_memory_certifications cert", joined)
        self.assertNotIn("FROM agent_memory_certifications", joined)
        self.assertIn("FALSE AS certified", self.calls(conn, "AS score")[0][0])

    async def test_delta_search_limits_the_certified_leg_to_new_ids(self):
        cached = {"revision": 48, "mutation_revision": 0, "max_event_id": 900, "results": [scored(300, 0.8)]}
        conn = FakeConnection(base_rules(
            cache_row=cached, in_range=2, text_recent=[950], certified=[960],
            partial=[{"id": 950, "partial_score": 0.9}, {"id": 960, "partial_score": 0.85}],
            score_rows=[scored(950, 0.9), scored(960, 0.85)],
        ))
        await self.run_search(conn, space="workspace/a")
        _sql, args = self.calls(conn, "FROM agent_memory_certifications WHERE revoked_at IS NULL")[0]
        self.assertEqual(args[:2], (900, 1000))

    async def test_no_certifications_skip_the_events_lookup(self):
        conn = FakeConnection(base_rules(text_recent=[950], partial=[{"id": 950, "partial_score": 0.9}],
                                         score_rows=[scored(950, 0.9)]))
        await self.run_search(conn, space="workspace/a")
        self.assertTrue(self.calls(conn, "FROM agent_memory_certifications WHERE revoked_at IS NULL"))
        self.assertFalse(self.calls(conn, "WHERE id = ANY($1::BIGINT[])"))

    def test_cache_key_depends_on_the_bonus(self):
        common = dict(limit=5, space="a", all_spaces=False, agent="", event_type="", memory_kind="", tags=None,
                      min_score=0.18, candidate_limit=400, phrase_candidates=False)
        self.assertNotEqual(agent_memory.search_cache_key("q", certified_bonus=0.2, **common),
                            agent_memory.search_cache_key("q", certified_bonus=0.0, **common))
        self.assertEqual(agent_memory.search_cache_key("q", **common),
                         agent_memory.search_cache_key("q", certified_bonus=agent_memory.certified_search_bonus(), **common))

    def test_bonus_setting_is_clamped(self):
        for raw, expected in (("0.5", 0.5), ("7", 1.0), ("-1", 0.0), ("junk", agent_memory.DEFAULT_CERTIFIED_BONUS)):
            with patch.dict("os.environ", {"AGENT_MEMORY_CERTIFIED_BONUS": raw}):
                self.assertEqual(agent_memory.certified_search_bonus(), expected)


class CertifyTests(unittest.IsolatedAsyncioTestCase):
    async def test_certify_upserts_and_clears_a_revocation(self):
        conn = FakeConnection([
            ("unnest($1::TEXT[]) AS name", True),
            ("FROM agent_memory_events WHERE id = $1", {"id": 7, "space": "a", "memory_kind": "decision", "summary": "s"}),
            ("INSERT INTO agent_memory_certifications", {"event_id": 7, "certified_by": "Reviewer", "certified_note": "n",
                                                         "certified_at": None, "revoked_at": None, "revoked_by": None}),
        ])
        with patch.object(agent_memory, "connect", AsyncMock(return_value=conn)):
            result = await agent_memory.certify_event_async(7, certified_by="Reviewer", note="n")
        self.assertTrue(result["ok"])
        self.assertTrue(result["certified"])
        sql, args = [(sql, args) for kind, sql, args in conn.calls if "INSERT INTO agent_memory_certifications" in sql][0]
        self.assertIn("revoked_at = NULL", sql)
        self.assertEqual(args, (7, "Reviewer", "n"))

    async def test_revoke_keeps_the_row(self):
        conn = FakeConnection([
            ("unnest($1::TEXT[]) AS name", True),
            ("FROM agent_memory_events WHERE id = $1", {"id": 7, "space": "a", "memory_kind": "decision", "summary": "s"}),
            ("UPDATE agent_memory_certifications", None),
        ])
        with patch.object(agent_memory, "connect", AsyncMock(return_value=conn)):
            result = await agent_memory.certify_event_async(7, certified_by="Reviewer", revoke=True)
        self.assertFalse(result["ok"])
        self.assertIn("not certified", result["error"])
        self.assertFalse([sql for sql in conn.sql() if "DELETE" in sql])

    async def test_missing_event_and_old_schema_are_refused(self):
        conn = FakeConnection([("unnest($1::TEXT[]) AS name", True), ("FROM agent_memory_events WHERE id = $1", None)])
        with patch.object(agent_memory, "connect", AsyncMock(return_value=conn)):
            result = await agent_memory.certify_event_async(99)
        self.assertEqual(result, {"ok": False, "error": "event 99 not found"})
        conn = FakeConnection([("unnest($1::TEXT[]) AS name", False)])
        with patch.object(agent_memory, "connect", AsyncMock(return_value=conn)):
            result = await agent_memory.certify_event_async(99)
        self.assertIn("run python agent_memory.py init", result["error"])

    def test_cli_parses_certify_and_certified(self):
        parser = agent_memory.build_parser()
        args = parser.parse_args(["certify", "--event-id", "5", "--by", "Reviewer", "--note", "checked"])
        self.assertEqual((args.event_id, args.by, args.note, args.revoke), (5, "Reviewer", "checked", False))
        args = parser.parse_args(["certified", "--all-spaces", "--include-revoked"])
        self.assertTrue(args.all_spaces and args.include_revoked)


class RelationEvidenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_missing_evidence_events_fail_before_any_write(self):
        conn = FakeConnection([
            ("unnest($1::TEXT[]) AS name", True),
            ("SELECT id FROM agent_memory_events WHERE id = ANY", [{"id": 3}]),
        ])
        with patch.object(agent_memory, "connect", AsyncMock(return_value=conn)):
            result = await agent_memory.relate_entities_async(
                source="A", target="B", space="a", evidence_event_ids=[3, 4, 4],
            )
        self.assertEqual(result["missing_event_ids"], [4])
        self.assertFalse([sql for sql in conn.sql() if "INSERT" in sql])

    async def test_relation_without_evidence_needs_no_new_schema(self):
        conn = FakeConnection([("RETURNING id", {"id": 11})])
        with (
            patch.object(agent_memory, "connect", AsyncMock(return_value=conn)),
            patch.object(agent_memory, "ensure_space_async", AsyncMock(return_value="a")),
            patch.object(agent_memory, "upsert_entity_async", AsyncMock(side_effect=[1, 2])),
        ):
            result = await agent_memory.relate_entities_async(source="A", target="B", space="a")
        self.assertEqual(result["id"], 11)
        self.assertFalse([sql for sql in conn.sql() if "to_regclass" in sql or "edge_evidence" in sql])

    async def test_graph_orders_confirmed_first_and_filters(self):
        conn = FakeConnection([("unnest($1::TEXT[]) AS name", True), ("FROM agent_memory_entity_edges edge", [])])
        with patch.object(agent_memory, "connect", AsyncMock(return_value=conn)):
            await agent_memory.graph_neighbors_async("A", space="a", confirmed_only=True, min_evidence=3)
        sql, args = [(sql, args) for kind, sql, args in conn.calls if "FROM agent_memory_entity_edges edge" in sql][0]
        self.assertIn("CROSS JOIN LATERAL", sql)
        self.assertIn("WHERE lower(src.name) = lower($1) AND edge.space = $2 AND "
                      "(support.evidence_events >= $3::INT OR support.certified_evidence > 0)", sql)
        self.assertIn("ORDER BY confirmed DESC, evidence_events DESC, edge.updated_at DESC LIMIT $4", sql)
        self.assertEqual(args, ("A", "a", 3, 30))

    async def test_graph_on_an_old_schema_reports_nothing_confirmed(self):
        conn = FakeConnection([("unnest($1::TEXT[]) AS name", False), ("FROM agent_memory_entity_edges edge", [])])
        with patch.object(agent_memory, "connect", AsyncMock(return_value=conn)):
            await agent_memory.graph_neighbors_async("A", all_spaces=True)
        sql = [sql for sql in conn.sql("fetch") if "FROM agent_memory_entity_edges edge" in sql][0]
        self.assertNotIn("LATERAL", sql)
        self.assertIn("0 AS evidence_events", sql)


if __name__ == "__main__":
    unittest.main()
