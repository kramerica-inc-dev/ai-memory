#!/usr/bin/env python3
"""
Unit test for dating in queue_service_durable.py (submitted_at, valid_at, reference_time) and
for its carry-over in migrate/dead_letter.py, migrate/enqueue.py and migrate/bulk_ingest.py.

Runs anywhere with Python 3.11+, stdlib only, on the fakes of test_queue_refusal_fallback.py and
test_queue_reclaim.py:

    python3 migrate/test_queue_dating.py

Cases:
  1. add_episode stamps submitted_at (ISO UTC); valid_at is normalised and stored only when
     given; an invalid valid_at raises and enqueues nothing; valid_at is not part of the key
  2. normalize_valid_at: dates, date-times, offsets, Z, naive = UTC, blank = None; refuses
     non-strings, garbage, overlong input, pre-1900 and more than a day ahead
  3. reference_time = submitted_at without valid_at (no marker), = valid_at with it (marker
     `[submitted: <ISO>]`), also when processing happens days later
  4. a requeue keeps submitted_at and valid_at; the retry is dated like the first try
  5. the dead-letter keeps them (failed_at is extra, not a replacement)
  6. a reclaim keeps them; a legacy stalled entry at attempt 0 is dated by its own stream id
     even though the reclaim raises its attempt
  7. legacy entries without submitted_at: attempt 0 -> stream-id time; a requeue copy or an
     implausible id -> now, marked `[submitted: unknown]`
  8. dead_letter.py --replay carries submitted_at / valid_at; a legacy dead entry is replayed
     as unknown, never with failed_at or the dead-letter's stream id; --list shows the dates
  9. enqueue.py stamps submitted_at; bulk_ingest.py's dead-letter entries carry it
"""
from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import io
import json
import logging
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from test_queue_refusal_fallback import ENTRY, FakeGraphiti, FakeRedis, qsd  # noqa: E402
from test_queue_reclaim import IDLE, MIN, PelRedis  # noqa: E402

SUBMITTED = '2026-12-02T10:15:00+00:00'
NOW = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)


def stream_id(dt: datetime, seq: int = 0) -> str:
    return f'{int(dt.timestamp() * 1000)}-{seq}'


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, HERE / f'{name}.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class Base(unittest.TestCase):
    def setUp(self):
        self._sleep = asyncio.sleep
        qsd.asyncio.sleep = self._no_sleep

    def tearDown(self):
        qsd.asyncio.sleep = self._sleep

    @staticmethod
    async def _no_sleep(_s):
        return None

    def service(self, outcomes=None, redis=None):
        svc = qsd.QueueService()
        svc._redis = redis or FakeRedis()
        svc._graphiti_client = FakeGraphiti(outcomes or {'extractie': [None]})
        return svc, svc._redis, svc._graphiti_client


class Enqueue(Base):
    def add(self, svc, **kw):
        return asyncio.run(svc.add_episode(group_id='personal', name='Accu', content='x',
                                           source_description='sessie', episode_type='text',
                                           entity_types=None, uuid=None, **kw))

    def test_submitted_at_stamped(self):
        svc, r, _ = self.service()
        before = datetime.now(timezone.utc)
        self.add(svc)
        (_, f), = r.streams[qsd.STREAM]
        t = datetime.fromisoformat(f['submitted_at'])
        self.assertEqual(t.utcoffset(), timedelta(0))                                         # 1
        self.assertTrue(before <= t <= datetime.now(timezone.utc))
        self.assertNotIn('valid_at', f)
        self.assertNotIn('submitted_at_source', f)

    def test_valid_at_normalised_and_not_in_key(self):
        svc, r, _ = self.service()
        self.add(svc)
        self.add(svc, valid_at='2026-12-02')
        (_, plain), (_, dated) = r.streams[qsd.STREAM]
        self.assertEqual(dated['valid_at'], '2026-12-02T00:00:00+00:00')
        self.assertEqual(plain['key'], dated['key'])

    def test_invalid_valid_at_enqueues_nothing(self):
        svc, r, _ = self.service()
        with self.assertRaises(ValueError):
            self.add(svc, valid_at='vorige week')
        self.assertEqual(r.streams.get(qsd.STREAM, []), [])


class NormalizeValidAt(unittest.TestCase):
    def n(self, v):
        return qsd.normalize_valid_at(v, now=NOW)

    def test_accepted(self):
        self.assertIsNone(self.n(None))                                                       # 2
        self.assertIsNone(self.n('  '))
        self.assertEqual(self.n('2026-12-02'), '2026-12-02T00:00:00+00:00')
        self.assertEqual(self.n('2026-12-02T14:30:00+01:00'), '2026-12-02T13:30:00+00:00')
        self.assertEqual(self.n('2026-12-02T14:30:00Z'), '2026-12-02T14:30:00+00:00')
        self.assertEqual(self.n('2026-12-02T14:30'), '2026-12-02T14:30:00+00:00')
        self.assertEqual(self.n(' 2026-12-25 '), '2026-12-25T00:00:00+00:00')   # < 1 day ahead
        self.assertEqual(self.n('1930-05-01'), '1930-05-01T00:00:00+00:00')

    def test_refused(self):
        for bad in ('vorige week', '02-12-2026', '2026-13-01', '2026-12-02T25:00', 'x' * 100,
                    '1899-12-31', '2026-12-26', '2027-01-01T00:00:00+00:00', 20261202, ['2026']):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.n(bad)

    def test_error_names_the_problem(self):
        with self.assertRaisesRegex(ValueError, 'future'):
            self.n('2030-01-01')
        with self.assertRaisesRegex(ValueError, 'ISO 8601'):
            self.n('gisteren')


class ReferenceTime(Base):
    def test_submitted_at_without_valid_at(self):
        svc, r, g = self.service()
        asyncio.run(svc._handle('0-1', {**ENTRY, 'submitted_at': SUBMITTED}))
        self.assertEqual(g.calls[0]['reference_time'], datetime.fromisoformat(SUBMITTED))     # 3
        self.assertEqual(g.calls[0]['source_description'], 'sessie')

    def test_valid_at_wins_and_marks_submission(self):
        svc, r, g = self.service()
        asyncio.run(svc._handle('0-1', {**ENTRY, 'submitted_at': SUBMITTED,
                                        'valid_at': '2026-11-30T00:00:00+00:00'}))
        self.assertEqual(g.calls[0]['reference_time'], datetime(2026, 11, 30, tzinfo=timezone.utc))
        self.assertEqual(g.calls[0]['source_description'], f'sessie [submitted: {SUBMITTED}]')

    def test_unparseable_stored_valid_at_falls_back_to_submission(self):
        svc, r, g = self.service()
        asyncio.run(svc._handle('0-1', {**ENTRY, 'submitted_at': SUBMITTED, 'valid_at': 'kapot'}))
        self.assertEqual(g.calls[0]['reference_time'], datetime.fromisoformat(SUBMITTED))
        self.assertEqual(g.calls[0]['source_description'], 'sessie')

    def test_dating_and_fallback_markers_both_present(self):
        qsd.REFUSAL_FALLBACK_MODEL, saved = 'extractie-terugval', qsd.REFUSAL_FALLBACK_MODEL
        try:
            svc, r, g = self.service({'extractie-terugval': [None]})
            asyncio.run(svc._handle('0-1', {**ENTRY, 'llm': 'fallback', 'submitted_at': SUBMITTED,
                                            'valid_at': '2026-11-30T00:00:00+00:00'}))
        finally:
            qsd.REFUSAL_FALLBACK_MODEL = saved
        self.assertEqual(g.calls[0]['source_description'],
                         f'sessie [submitted: {SUBMITTED}] [llm-fallback: extractie-terugval]')


class CarryOver(Base):
    def test_requeue_keeps_dating(self):
        svc, r, g = self.service({'extractie': ['Request timed out', None]})
        entry = {**ENTRY, 'submitted_at': SUBMITTED, 'valid_at': '2026-11-30T00:00:00+00:00'}
        r.streams[qsd.STREAM] = [('0-1', entry)]
        asyncio.run(svc._handle('0-1', entry))
        (rid, requeued), = r.streams[qsd.STREAM]
        self.assertEqual(requeued['attempt'], '1')                                            # 4
        self.assertEqual(requeued['submitted_at'], SUBMITTED)
        self.assertEqual(requeued['valid_at'], '2026-11-30T00:00:00+00:00')
        asyncio.run(svc._handle(rid, requeued))
        self.assertEqual(g.calls[0]['reference_time'], g.calls[1]['reference_time'])
        self.assertEqual(g.calls[0]['source_description'], g.calls[1]['source_description'])

    def test_dead_letter_keeps_dating(self):
        svc, r, g = self.service({'extractie': ['Invalid JSON: EOF while parsing']})
        entry = {**ENTRY, 'attempt': str(qsd.MAX_ATTEMPTS - 1), 'submitted_at': SUBMITTED,
                 'valid_at': '2026-11-30T00:00:00+00:00'}
        asyncio.run(svc._handle('0-1', entry))
        (_, dead), = r.streams[qsd.DEAD]
        self.assertEqual(dead['submitted_at'], SUBMITTED)                                     # 5
        self.assertEqual(dead['valid_at'], '2026-11-30T00:00:00+00:00')
        self.assertIn('failed_at', dead)

    def test_reclaim_keeps_dating(self):
        svc, r, g = self.service(redis=PelRedis())
        r.deliver('5-0', {**ENTRY, 'submitted_at': SUBMITTED}, idle_ms=IDLE + MIN)
        asyncio.run(svc._reclaim_stalled())
        self.assertEqual(g.calls[0]['reference_time'], datetime.fromisoformat(SUBMITTED))     # 6

    def test_reclaim_dates_legacy_entry_by_its_stream_id(self):
        svc, r, g = self.service(redis=PelRedis())
        legacy = {k: v for k, v in ENTRY.items() if k != 'submitted_at'}
        t = datetime(2026, 12, 2, 9, 0, 1, tzinfo=timezone.utc)
        r.deliver(stream_id(t), legacy, idle_ms=IDLE + MIN, count=2)   # attempt becomes 2
        asyncio.run(svc._reclaim_stalled())
        self.assertEqual(g.calls[0]['reference_time'], t)
        self.assertEqual(g.calls[0]['source_description'], 'sessie')

    def test_reclaim_dead_letter_keeps_dating(self):
        svc, r, g = self.service(redis=PelRedis())
        r.deliver('5-0', {**ENTRY, 'submitted_at': SUBMITTED}, idle_ms=IDLE + MIN,
                  count=qsd.MAX_ATTEMPTS)
        asyncio.run(svc._reclaim_stalled())
        (_, dead), = r.streams[qsd.DEAD]
        self.assertEqual((dead['reason'], dead['submitted_at']), ('stalled', SUBMITTED))


class Legacy(Base):
    def test_attempt_zero_uses_stream_id(self):
        svc, r, g = self.service()
        legacy = {k: v for k, v in ENTRY.items() if k != 'submitted_at'}
        t = datetime(2026, 12, 2, 9, 0, 1, tzinfo=timezone.utc)
        with self.assertLogs(qsd.logger, 'WARNING') as logs:
            asyncio.run(svc._handle(stream_id(t), legacy))
        self.assertEqual(g.calls[0]['reference_time'], t)                                     # 7
        self.assertEqual(g.calls[0]['source_description'], 'sessie')
        self.assertTrue(any('using stream-id' in m for m in logs.output))

    def test_requeue_copy_without_field_is_unknown(self):
        svc, r, g = self.service()
        legacy = {**{k: v for k, v in ENTRY.items() if k != 'submitted_at'}, 'attempt': '2'}
        t = datetime(2026, 12, 2, 9, 0, 1, tzinfo=timezone.utc)   # a failure moment, not submission
        before = datetime.now(timezone.utc)
        with self.assertLogs(qsd.logger, 'WARNING') as logs:
            asyncio.run(svc._handle(stream_id(t), legacy))
        self.assertGreaterEqual(g.calls[0]['reference_time'], before)
        self.assertEqual(g.calls[0]['source_description'], 'sessie [submitted: unknown]')
        self.assertTrue(any('using unknown' in m for m in logs.output))

    def test_unknown_is_carried_by_a_requeue(self):
        svc, r, g = self.service({'extractie': ['Request timed out']})
        legacy = {k: v for k, v in ENTRY.items() if k != 'submitted_at'}
        asyncio.run(svc._handle('0-1', legacy))    # implausible id -> unknown
        (_, requeued), = r.streams[qsd.STREAM]
        self.assertEqual(requeued['submitted_at_source'], 'unknown')
        self.assertIn('submitted_at', requeued)


class ReplayRedis(FakeRedis):
    async def xrange(self, stream):
        return list(self.streams.get(stream, []))

    async def aclose(self):
        return None


class DeadLetterTool(unittest.TestCase):
    def run_tool(self, r, *args):
        dl = load('dead_letter')
        dl.redis_connect = lambda: r
        saved, sys.argv = sys.argv, ['dead_letter.py', *args]
        out = io.StringIO()
        try:
            with contextlib.redirect_stdout(out):
                rc = asyncio.run(dl.main())
        finally:
            sys.argv = saved
        return rc, out.getvalue()

    def test_replay_carries_dating_and_marks_legacy_unknown(self):
        r = ReplayRedis()
        dated = {**ENTRY, 'key': 'k1', 'submitted_at': SUBMITTED,
                 'valid_at': '2026-11-30T00:00:00+00:00', 'attempt': '4', 'reason': 'refusal',
                 'failed_at': '2026-12-24T08:00:00+00:00'}
        legacy = {k: v for k, v in {**ENTRY, 'key': 'k2', 'name': 'sample project',
                                    'reason': 'refusal',
                                    'failed_at': '2026-12-24T08:00:00+00:00'}.items()
                  if k != 'submitted_at'}
        r.streams[qsd.DEAD] = [(stream_id(NOW), dated), (stream_id(NOW, 1), legacy)]
        before = datetime.now(timezone.utc)
        rc, out = self.run_tool(r, '--replay')
        self.assertEqual(rc, 0)
        (_, a), (_, b) = r.streams[qsd.STREAM]
        self.assertEqual((a['submitted_at'], a['valid_at'], a['attempt']),                  # 8
                         (SUBMITTED, '2026-11-30T00:00:00+00:00', '0'))
        self.assertNotIn('submitted_at_source', a)
        self.assertEqual(b['submitted_at_source'], 'unknown')
        self.assertGreaterEqual(datetime.fromisoformat(b['submitted_at']), before)
        self.assertNotEqual(b['submitted_at'], legacy['failed_at'])
        self.assertIn('1 without a recorded submission time', out)
        self.assertEqual(r.streams[qsd.DEAD], [])

    def test_list_shows_dates(self):
        r = ReplayRedis()
        r.streams[qsd.DEAD] = [(stream_id(NOW), {**ENTRY, 'reason': 'refusal',
                                                 'valid_at': '2026-11-30T00:00:00+00:00'})]
        _, out = self.run_tool(r, '--list')
        self.assertIn('submitted 2026-12-24T09:00:00', out)
        self.assertIn('valid_at 2026-11-30T00:00:00', out)


class OtherProducers(unittest.TestCase):
    def test_enqueue_stamps_submitted_at(self):
        enq = load('enqueue')
        r = ReplayRedis()
        enq.redis_connect = lambda: r
        with tempfile.NamedTemporaryFile('w', suffix='.jsonl', delete=False) as fh:
            fh.write(json.dumps({'group': 'personal', 'name': 'n', 'content': 'c'}) + '\n')
        saved, sys.argv = sys.argv, ['enqueue.py', fh.name]
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                asyncio.run(enq.main())
        finally:
            sys.argv = saved
            Path(fh.name).unlink()
        (_, f), = r.streams[qsd.STREAM]
        self.assertEqual(datetime.fromisoformat(f['submitted_at']).utcoffset(), timedelta(0))  # 9

    def test_bulk_ingest_dead_letter_carries_submitted_at(self):
        src = (HERE / 'bulk_ingest.py').read_text(encoding='utf-8')
        start = src.index('await r.xadd(DEAD, {')
        self.assertIn('"submitted_at": now.astimezone(timezone.utc).isoformat()',
                      src[start:start + 800])


if __name__ == '__main__':
    logging.basicConfig(level=logging.CRITICAL)
    unittest.main(verbosity=2)
