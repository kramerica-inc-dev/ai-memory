#!/usr/bin/env python3
"""
Unit test for the reclaim of stalled deliveries in queue_service_durable.py
(QueueService._reclaim_stalled and its place in _consume).

Runs anywhere with Python 3.11+, stdlib only: Redis and graphiti-core are replaced by the fakes
of test_queue_refusal_fallback.py plus a pending list (PEL) with a fake clock:

    python3 migrate/test_queue_reclaim.py

Cases:
  1. an entry pending longer than the idle threshold is claimed and processed, then acked
  2. a fresh pending entry is left alone
  3. an entry a fresh heartbeat reports in progress is left alone; a stale one is not
  4. the PEL delivery count is the attempt counter (attempt field + deliveries)
  5. an entry that keeps stalling goes to the dead-letter with reason `stalled`; one whose
     failure handling hit a Redis error is retried up to MAX_ATTEMPTS
  6. no claim while a bulk run holds the writer lock
  7. an entry already landed (key in the processed set) is only acked
  8. a pending id whose entry was deleted from the stream is acked (Redis < 7 reply)
  9. the reclaim log line carries the id and counters, never name or content
 10. a Redis error on the processed-set check requeues instead of leaving the entry pending
 11. _consume runs the reclaim in the live phase and processes the stuck entry
"""
from __future__ import annotations

import asyncio
import json
import logging
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_queue_refusal_fallback import (  # noqa: E402
    ENTRY, FakeGraphiti, FakeRedis, qsd,
)

MIN = 60 * 1000


class PelRedis(FakeRedis):
    """FakeRedis plus the consumer group's pending list, on a clock in milliseconds."""

    def __init__(self):
        super().__init__()
        self.now_ms = 10_000_000_000
        self.pel: dict[str, dict] = {}       # id -> {delivered_ms, count}
        self.legacy_deleted_reply = False    # Redis < 7: XCLAIM answers a deleted id with nil
        self.fail_queue_xadd = False         # Redis error on XADD aimem:queue (failure handling)
        self.fail_sismember = 0              # raise on the next n SISMEMBER calls

    def deliver(self, eid: str, fields: dict, idle_ms: int, count: int = 1) -> None:
        self.streams.setdefault(qsd.STREAM, []).append((eid, dict(fields)))
        self.pel[eid] = {'delivered_ms': self.now_ms - idle_ms, 'count': count}

    async def xadd(self, stream, fields, maxlen=None, approximate=False):
        if stream == qsd.STREAM and self.fail_queue_xadd:
            raise ConnectionError('Connection reset by peer')
        return await super().xadd(stream, fields, maxlen, approximate)

    async def xack(self, stream, group, eid):
        return 1 if self.pel.pop(eid, None) else 0

    async def sismember(self, key, member):
        if self.fail_sismember:
            self.fail_sismember -= 1
            raise ConnectionError('Error while reading from socket')
        return await super().sismember(key, member)

    async def xpending_range(self, name, groupname, min, max, count, consumername=None, idle=None):
        rows = []
        for eid in sorted(self.pel, key=lambda i: int(i.split('-')[0])):
            p = self.pel[eid]
            age = self.now_ms - p['delivered_ms']
            if idle is None or age >= idle:
                rows.append({'message_id': eid, 'consumer': qsd.CONSUMER,
                             'time_since_delivered': age, 'times_delivered': p['count']})
        return rows[:count]

    async def xclaim(self, name, groupname, consumername, min_idle_time, message_ids):
        out = []
        stream = dict(self.streams.get(name, []))
        for eid in message_ids:
            p = self.pel.get(eid)
            if p is None or self.now_ms - p['delivered_ms'] < min_idle_time:
                continue
            if eid not in stream:
                if self.legacy_deleted_reply:
                    out.append((None, None))
                else:
                    del self.pel[eid]          # Redis 7: deleted entries leave the PEL silently
                continue
            p['delivered_ms'] = self.now_ms
            p['count'] += 1
            out.append((eid, dict(stream[eid])))
        return out

    def advance(self, ms: int) -> None:
        self.now_ms += ms


def make(graphiti=None):
    svc = qsd.QueueService()
    svc._redis = PelRedis()
    svc._graphiti_client = graphiti or FakeGraphiti({'extractie': [None]})
    return svc, svc._redis, svc._graphiti_client


def heartbeat(state: str, entry: str, age_s: float) -> str:
    ts = datetime.now(timezone.utc) - timedelta(seconds=age_s)
    return json.dumps({'state': state, 'ts': ts.isoformat(), 'count': 3, 'name': 'x', 'entry': entry})


IDLE = qsd.RECLAIM_IDLE_S * 1000


class ReclaimTest(unittest.TestCase):
    def setUp(self):
        self._sleep = asyncio.sleep
        qsd.asyncio.sleep = self._no_sleep

    def tearDown(self):
        qsd.asyncio.sleep = self._sleep

    @staticmethod
    async def _no_sleep(_s):
        return None

    def test_reclaims_after_idle_threshold(self):
        svc, r, g = make()
        r.deliver('5-0', ENTRY, idle_ms=IDLE + MIN)
        n = asyncio.run(svc._reclaim_stalled())
        self.assertEqual(n, 1)                                                                 # 1
        self.assertEqual(len(g.calls), 1)
        self.assertEqual(r.pel, {})
        self.assertEqual(r.streams[qsd.STREAM], [])
        self.assertIn('k1', r.sets[qsd._processed_set('personal')])

    def test_fresh_entry_is_left_alone(self):
        svc, r, g = make()
        r.deliver('5-0', ENTRY, idle_ms=IDLE - MIN)
        self.assertEqual(asyncio.run(svc._reclaim_stalled()), 0)                               # 2
        self.assertEqual(g.calls, [])
        self.assertEqual(r.pel['5-0']['count'], 1)

    def test_fresh_processing_heartbeat_protects_its_entry(self):
        svc, r, g = make()
        r.deliver('5-0', ENTRY, idle_ms=IDLE + MIN)
        r.kv[qsd.HEARTBEAT] = heartbeat('processing', '5-0', age_s=60)
        self.assertEqual(asyncio.run(svc._reclaim_stalled()), 0)                               # 3
        self.assertEqual(g.calls, [])
        self.assertIn('5-0', r.pel)
        # another entry in progress, or a stale heartbeat, does not protect it
        r.kv[qsd.HEARTBEAT] = heartbeat('processing', '9-0', age_s=60)
        self.assertEqual(asyncio.run(svc._reclaim_stalled()), 1)

    def test_stale_processing_heartbeat_does_not_protect(self):
        svc, r, g = make()
        r.deliver('5-0', ENTRY, idle_ms=IDLE + MIN)
        r.kv[qsd.HEARTBEAT] = heartbeat('processing', '5-0', age_s=qsd.RECLAIM_IDLE_S + 60)
        self.assertEqual(asyncio.run(svc._reclaim_stalled()), 1)
        self.assertEqual(len(g.calls), 1)

    def test_delivery_count_is_the_attempt_counter(self):
        g = FakeGraphiti({'extractie': ['Invalid JSON: EOF while parsing']})
        svc, r, g = make(g)
        r.deliver('5-0', {**ENTRY, 'attempt': '1'}, idle_ms=IDLE + MIN, count=2)
        asyncio.run(svc._reclaim_stalled())
        requeued = r.streams[qsd.STREAM]
        self.assertEqual(len(requeued), 1)                                                     # 4
        self.assertEqual(requeued[0][1]['attempt'], '4')   # 1 + 2 deliveries, then +1 for the failure
        self.assertEqual(r.pel, {})

    def test_repeated_stall_ends_in_dead_letter(self):
        # Every delivery ends without ack, requeue or dead-letter (whatever the cause): the
        # delivery count climbs one per reclaim and the entry is parked as `stalled`.
        svc, r, g = make()
        handled: list[str] = []

        async def escape(eid, f):
            handled.append(f['attempt'])
            raise ConnectionError('Error while reading from socket')

        svc._handle = escape
        r.deliver('5-0', ENTRY, idle_ms=IDLE + MIN)
        for _ in range(qsd.MAX_ATTEMPTS + 2):
            asyncio.run(svc._reclaim_stalled())
            r.advance(IDLE + MIN)
        self.assertEqual(handled, [str(a) for a in range(1, qsd.MAX_ATTEMPTS)])               # 5
        dead = r.streams[qsd.DEAD]
        self.assertEqual(len(dead), 1)
        self.assertEqual(dead[0][1]['reason'], 'stalled')
        self.assertTrue(dead[0][1]['error'].startswith(f'stalled: delivered {qsd.MAX_ATTEMPTS}x'))
        self.assertEqual(r.pel, {})
        self.assertEqual(r.streams[qsd.STREAM], [])

    def test_falkordb_restart_mid_episode_is_retried_to_the_limit(self):
        # add_episode fails AND the requeue XADD fails (FalkorDB restarting): the entry is
        # neither acked nor requeued. The reclaim retries it; the last attempt's own failure
        # handling parks it (the dead-letter XADD works again in this scenario).
        g = FakeGraphiti({'extractie': ['Connection reset by peer'] * 10})
        svc, r, g = make(g)
        r.fail_queue_xadd = True
        r.deliver('5-0', ENTRY, idle_ms=IDLE + MIN)
        for _ in range(qsd.MAX_ATTEMPTS + 2):
            asyncio.run(svc._reclaim_stalled())
            r.advance(IDLE + MIN)
        self.assertEqual(len(g.calls), qsd.MAX_ATTEMPTS - 1)
        self.assertEqual([f['reason'] for _, f in r.streams[qsd.DEAD]], ['connection'])
        self.assertEqual(r.pel, {})

    def test_no_claim_while_bulk_holds_the_writer_lock(self):
        svc, r, g = make()
        r.deliver('5-0', ENTRY, idle_ms=IDLE + MIN)
        r.kv[qsd.WRITER_LOCK] = 'bulk:host:123'
        self.assertEqual(asyncio.run(svc._reclaim_stalled()), 0)                               # 6
        self.assertEqual(g.calls, [])
        self.assertEqual(r.pel['5-0']['count'], 1)

    def test_already_landed_entry_is_only_acked(self):
        svc, r, g = make()
        r.sets[qsd._processed_set('personal')] = {'k1'}
        r.deliver('5-0', ENTRY, idle_ms=IDLE + MIN)
        asyncio.run(svc._reclaim_stalled())
        self.assertEqual(g.calls, [])                                                          # 7
        self.assertEqual(r.pel, {})
        self.assertEqual(r.streams[qsd.STREAM], [])

    def test_deleted_entry_is_acked(self):
        svc, r, g = make()
        r.deliver('5-0', ENTRY, idle_ms=IDLE + MIN)
        r.streams[qsd.STREAM] = []
        r.legacy_deleted_reply = True
        self.assertEqual(asyncio.run(svc._reclaim_stalled()), 0)                               # 8
        self.assertEqual(r.pel, {})
        self.assertEqual(g.calls, [])

    def test_log_line_has_no_content(self):
        svc, r, g = make()
        r.deliver('5-0', {**ENTRY, 'content': 'GEHEIM-INHOUD'}, idle_ms=IDLE + MIN)
        with self.assertLogs(qsd.logger, level='WARNING') as cm:
            asyncio.run(svc._reclaim_stalled())
        lines = [ln for ln in cm.output if 'Reclaimed' in ln]
        self.assertEqual(len(lines), 1)                                                        # 9
        self.assertIn('5-0', lines[0])
        self.assertIn('delivered 1x', lines[0])
        self.assertNotIn('Diagnose B', lines[0])
        self.assertNotIn('GEHEIM', lines[0])
        self.assertNotIn('personal', lines[0])

    def test_sismember_error_requeues(self):
        svc, r, g = make()
        r.fail_sismember = 1
        r.deliver('5-0', ENTRY, idle_ms=0)
        asyncio.run(svc._handle('5-0', dict(ENTRY)))                                          # 10
        self.assertEqual(r.pel, {})
        self.assertEqual([f['attempt'] for _, f in r.streams[qsd.STREAM]], ['1'])
        self.assertEqual(g.calls, [])

    def test_heartbeat_names_the_entry(self):
        svc, r, g = make()
        r.deliver('5-0', ENTRY, idle_ms=0)
        asyncio.run(svc._handle('5-0', dict(ENTRY)))
        self.assertEqual(json.loads(r.kv[qsd.HEARTBEAT])['entry'], '5-0')


class ConsumeLoopTest(unittest.TestCase):
    """_consume picks a stuck entry up in the live phase, without a restart."""

    def test_live_loop_reclaims(self):
        svc, r, g = make()
        r.deliver('5-0', ENTRY, idle_ms=IDLE + MIN)
        reads: list[str] = []

        async def xreadgroup(group, consumer, streams, count=None, block=None):
            cursor = streams[qsd.STREAM]
            reads.append(cursor)
            await asyncio.sleep(0)
            return []   # the start-up pass finds nothing (as after 24 days), live finds nothing

        r.xreadgroup = xreadgroup
        clock = iter(range(0, 10**9, qsd.RECLAIM_INTERVAL_S + 1))
        saved_time = qsd.time
        qsd.time = types.SimpleNamespace(monotonic=lambda: next(clock))   # qsd's clock only

        async def scenario():
            task = asyncio.create_task(svc._consume())
            for _ in range(200):
                await asyncio.sleep(0)
                if g.calls:
                    break
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        try:
            asyncio.run(scenario())
        finally:
            qsd.time = saved_time
        self.assertEqual(reads[0], '0')                                                        # 11
        self.assertEqual(len(g.calls), 1)
        self.assertEqual(r.pel, {})


if __name__ == '__main__':
    logging.basicConfig(level=logging.CRITICAL)
    unittest.main(verbosity=2)
