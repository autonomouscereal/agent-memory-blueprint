"""Live check of certified facts and evidence-backed relations.

Opt-in: runs only with AGENT_MEMORY_LIVE_TESTS=1, against whatever MEMORY_DB_*
points at. Use a throwaway database (see test_search_live.py for a docker
command): the test runs init and writes rows in its own "live-test/<run>" spaces.
"""
import asyncio
import os
import unittest
import unittest.mock
import uuid

import agent_memory

LIVE = os.getenv("AGENT_MEMORY_LIVE_TESTS", "").strip() == "1"


async def add(space, content):
    result = await agent_memory.add_event_async(
        agent="LiveTest", event_type="note", space=space, memory_kind="note", source="test_certified_live",
        content=content, index_entities=False,
    )
    return int(result["id"])


async def fetchval(sql, *args):
    conn = await agent_memory.connect()
    try:
        return await conn.fetchval(sql, *args)
    finally:
        await conn.close()


async def mutation_revision(space):
    return int(await fetchval(
        "SELECT mutation_revision FROM agent_memory_space_search_state WHERE space = $1", space,
    ) or 0)


@unittest.skipUnless(LIVE, "set AGENT_MEMORY_LIVE_TESTS=1 and point MEMORY_DB_* at a throwaway database")
class LiveCertifiedTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        asyncio.run(agent_memory.init_db_async())
        # A second init must not fail or add a second trigger.
        asyncio.run(agent_memory.init_db_async())

    def setUp(self):
        self.space = f"live-test/{uuid.uuid4().hex[:10]}/facts"

    async def search(self, query, limit=5):
        return await agent_memory.search_events_async(query, space=self.space, limit=limit)

    async def test_one_trigger_after_two_inits(self):
        count = await fetchval(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid = 'agent_memory_certifications'::regclass AND NOT tgisinternal"
        )
        self.assertEqual(count, 1)

    async def test_certified_fact_ranks_above_a_closer_guess(self):
        query = "nightly postgres dump window for the memory database"
        guess = await add(self.space, "nightly postgres dump window for the memory database starts at 05:10Z")
        fact = await add(self.space, "memory database: the nightly postgres dump window starts 05:10Z")
        unrelated = await add(self.space, "palworld server restart procedure uses the maintenance timer")
        before = {row["id"]: row for row in await self.search(query)}
        self.assertIn(guess, before)
        self.assertIn(fact, before)
        self.assertNotIn(unrelated, before)
        self.assertGreater(before[guess]["score"], before[fact]["score"])
        gap = before[guess]["base_score"] - before[fact]["base_score"]
        self.assertLess(gap, agent_memory.DEFAULT_CERTIFIED_BONUS, "fixture texts must be close in score")
        self.assertFalse(before[fact]["certified"])

        revision = await mutation_revision(self.space)
        result = await agent_memory.certify_event_async(fact, certified_by="LiveTest", note="checked")
        self.assertTrue(result["ok"])
        await agent_memory.certify_event_async(unrelated, certified_by="LiveTest")
        self.assertEqual(await mutation_revision(self.space), revision + 2, "each certification invalidates the cache")

        after = await self.search(query)
        self.assertEqual(after[0]["id"], fact)
        self.assertTrue(after[0]["certified"])
        self.assertEqual(after[0]["certified_by"], "LiveTest")
        self.assertAlmostEqual(after[0]["score"], after[0]["base_score"] + agent_memory.DEFAULT_CERTIFIED_BONUS, places=6)
        # A certified but unrelated event stays out: the floor uses the score without the bonus.
        self.assertNotIn(unrelated, [row["id"] for row in after])
        # The repeat is served from the cache and matches.
        again = await self.search(query)
        self.assertEqual([row["id"] for row in again], [row["id"] for row in after])

        listed = await agent_memory.list_certified_async(space=self.space)
        self.assertEqual({row["id"] for row in listed}, {fact, unrelated})

        revoked = await agent_memory.certify_event_async(fact, certified_by="LiveTest", revoke=True)
        self.assertTrue(revoked["ok"])
        self.assertIsNotNone(revoked["revoked_at"])
        reverted = await self.search(query)
        self.assertEqual(reverted[0]["id"], guess)
        self.assertEqual(
            {row["id"] for row in await agent_memory.list_certified_async(space=self.space, include_revoked=True)},
            {fact, unrelated},
        )
        self.assertEqual({row["id"] for row in await agent_memory.list_certified_async(space=self.space)}, {unrelated})

    async def test_certified_leg_brings_in_a_fact_the_other_legs_miss(self):
        # With the vector leg off and a query word the fact lacks, neither the
        # full-text nor the vector leg finds the fact; only the certified leg can.
        fact = await add(self.space, "zebra gateway restart uses systemd-run from inside the chat")
        await add(self.space, "zebra gateway restart notes from the old box")
        query = "zebra gateway restart systemd unicorn"
        with unittest.mock.patch.dict(os.environ, {"AGENT_MEMORY_SEARCH_VECTOR": "0", "AGENT_MEMORY_SEARCH_CACHE": "0"}):
            self.assertEqual(await self.search(query), [])
            await agent_memory.certify_event_async(fact, certified_by="LiveTest")
            rows = await self.search(query)
        self.assertEqual([row["id"] for row in rows], [fact])
        self.assertTrue(rows[0]["certified"])

    async def test_relation_is_confirmed_by_two_events_or_one_certified(self):
        first = await add(self.space, "the relay hook mitigates lost mid-turn mail")
        second = await add(self.space, "after the relay hook, mid-turn mail arrived in every test")
        one = await agent_memory.relate_entities_async(
            source="Relay Hook", target="Lost Mail", relation="mitigates", space=self.space,
            evidence_event_ids=[first], evidence_note="first sighting",
        )
        self.assertTrue(one["ok"])
        self.assertEqual((one["evidence_events"], one["confirmed"]), (1, False))
        graph = await agent_memory.graph_neighbors_async("Relay Hook", space=self.space)
        self.assertFalse(graph[0]["confirmed"])
        self.assertEqual(await agent_memory.graph_neighbors_async("Relay Hook", space=self.space, confirmed_only=True), [])

        two = await agent_memory.relate_entities_async(
            source="Relay Hook", target="Lost Mail", relation="mitigates", space=self.space,
            evidence_event_ids=[second, first],
        )
        self.assertEqual(two["id"], one["id"], "relate again adds evidence to the same edge")
        self.assertEqual((two["evidence_events"], two["confirmed"]), (2, True))
        graph = await agent_memory.graph_neighbors_async("Relay Hook", space=self.space, confirmed_only=True)
        self.assertEqual(len(graph), 1)
        self.assertEqual(sorted(graph[0]["evidence_event_ids"]), sorted([first, second]))
        self.assertEqual(
            await agent_memory.graph_neighbors_async("Relay Hook", space=self.space, confirmed_only=True, min_evidence=3), [],
        )

        guess_source = await add(self.space, "the spool hook might cause the slow writer")
        await agent_memory.relate_entities_async(
            source="Spool Hook", target="Slow Writer", relation="causes", space=self.space,
            evidence_event_ids=[guess_source],
        )
        self.assertFalse((await agent_memory.graph_neighbors_async("Spool Hook", space=self.space))[0]["confirmed"])
        await agent_memory.certify_event_async(guess_source, certified_by="LiveTest")
        edge = (await agent_memory.graph_neighbors_async("Spool Hook", space=self.space))[0]
        self.assertEqual((edge["evidence_events"], edge["certified_evidence"], edge["confirmed"]), (1, 1, True))

        missing = await agent_memory.relate_entities_async(
            source="Relay Hook", target="Lost Mail", relation="mitigates", space=self.space,
            evidence_event_ids=[2 ** 62],
        )
        self.assertFalse(missing["ok"])
        self.assertEqual(missing["missing_event_ids"], [2 ** 62])

    async def test_deleting_an_event_removes_its_certification_and_evidence(self):
        event = await add(self.space, "temporary fact for the cascade check")
        await agent_memory.certify_event_async(event, certified_by="LiveTest")
        await agent_memory.relate_entities_async(
            source="Cascade A", target="Cascade B", space=self.space, evidence_event_ids=[event],
        )
        conn = await agent_memory.connect()
        try:
            await conn.execute("DELETE FROM agent_memory_events WHERE id = $1", event)
            self.assertEqual(await conn.fetchval(
                "SELECT count(*) FROM agent_memory_certifications WHERE event_id = $1", event), 0)
            self.assertEqual(await conn.fetchval(
                "SELECT count(*) FROM agent_memory_entity_edge_evidence WHERE event_id = $1", event), 0)
        finally:
            await conn.close()


if __name__ == "__main__":
    unittest.main()
