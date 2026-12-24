#!/usr/bin/env python3
"""
Unit test for the refusal fallback in queue_service_durable.py (QueueService._handle).

Runs anywhere with Python 3.11+: Redis and graphiti-core are replaced by small fakes, so no
container, FalkorDB or LLM is needed (inside the graphiti-mcp container the real modules are
imported instead of the stubs):

    python3 migrate/test_queue_refusal_fallback.py

Cases:
  1. a refusal on the primary model requeues the entry with llm=fallback, no dead-letter
  2. the fallback attempt runs on the fallback model, restores the primary model afterwards,
     marks source_description and writes aimem:llm-fallback
  3. a refusal on the fallback goes to the dead-letter at once (two attempts, not MAX_ATTEMPTS)
  4. without a fallback model: one retry on the primary model, then the dead-letter
  5. other failures are unchanged: requeue on the primary model until MAX_ATTEMPTS
  6. the primary model is restored when the fallback attempt raises
  7. a refusal raised as a gateway content-policy error is classified as refusal too
  8. a fallback below the queue (gateway or API: a call answered by another model, seen in the
     client's `aimem-llm ... model=` log line) marks the landed episode and aimem:llm-fallback
  9. calls answered by the configured model leave the episode unmarked
"""
from __future__ import annotations

import asyncio
import importlib.util
import logging
import sys
import types
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
QUEUE_PY = HERE.parent / 'queue_service_durable.py'


def _stub_missing_modules() -> None:
    """Stand-ins for redis.asyncio and graphiti_core.nodes when they are not installed."""
    try:
        import redis.asyncio  # noqa: F401
    except ImportError:
        redis_mod = types.ModuleType('redis')
        aio = types.ModuleType('redis.asyncio')
        aio.Redis = object
        aio.ResponseError = Exception
        redis_mod.asyncio = aio
        sys.modules['redis'] = redis_mod
        sys.modules['redis.asyncio'] = aio
    try:
        import graphiti_core.nodes  # noqa: F401
    except ImportError:
        import enum
        gc = types.ModuleType('graphiti_core')
        nodes = types.ModuleType('graphiti_core.nodes')
        nodes.EpisodeType = enum.Enum('EpisodeType', 'message json text')
        gc.nodes = nodes
        sys.modules['graphiti_core'] = gc
        sys.modules['graphiti_core.nodes'] = nodes


_stub_missing_modules()
_spec = importlib.util.spec_from_file_location('queue_service_durable', QUEUE_PY)
qsd = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(qsd)

REFUSAL = 'content policy refusal (stop_reason=refusal, path=parse)'
GATEWAY_REFUSAL = ("Error code: 400 - litellm.ContentPolicyViolationError: Anthropic safeguard "
                   "refusal (category: None).")


class FakeRedis:
    def __init__(self):
        self.streams: dict[str, list[tuple[str, dict]]] = {}
        self.sets: dict[str, set] = {}
        self.kv: dict[str, str] = {}
        self._n = 0

    async def xadd(self, stream, fields, maxlen=None, approximate=False):
        self._n += 1
        eid = f'{self._n}-0'
        self.streams.setdefault(stream, []).append((eid, {k: str(v) for k, v in fields.items()}))
        return eid

    async def xack(self, stream, group, eid):
        return 1

    async def xdel(self, stream, eid):
        self.streams[stream] = [e for e in self.streams.get(stream, []) if e[0] != eid]
        return 1

    async def xlen(self, stream):
        return len(self.streams.get(stream, []))

    async def sismember(self, key, member):
        return member in self.sets.get(key, set())

    async def sadd(self, key, member):
        self.sets.setdefault(key, set()).add(member)
        return 1

    async def set(self, key, value):
        self.kv[key] = value

    async def get(self, key):
        return self.kv.get(key)


class FakeLLM:
    def __init__(self, model):
        self.model = model


CLIENT_LOG = logging.getLogger('graphiti_core.llm_client.anthropic_client')


class FakeEpisode:
    def __init__(self, source_description):
        self.uuid = 'ep-1'
        self.source_description = source_description
        self.saved_with: list = []

    async def save(self, driver):
        self.saved_with.append((driver, self.source_description))


class FakeResult:
    def __init__(self, episode):
        self.episode = episode


class FakeGraphiti:
    """add_episode fails with the scripted error for the model the LLM client is set to, and
    logs one aimem-llm line per served model in `served` (default: the client's model)."""

    def __init__(self, outcomes: dict[str, list[str | None]], served: list[str] | None = None):
        self.llm_client = FakeLLM('extractie')
        self.driver = 'driver-personal'
        self.outcomes = outcomes   # model -> list of error messages (None = success), consumed in order
        self.served = served
        self.calls: list[dict] = []
        self.episodes: list[FakeEpisode] = []

    async def add_episode(self, **kw):
        model = self.llm_client.model
        self.calls.append({'model': model, 'source_description': kw['source_description'],
                           'reference_time': kw.get('reference_time')})
        for m in (self.served or [model]):
            CLIENT_LOG.info(f'aimem-llm path=parse effort=medium tool_choice=- model={m} stop=end_turn '
                            f'in=10 out=10 blocks=text')
        err = self.outcomes[model].pop(0)
        if err:
            raise RuntimeError(err)
        ep = FakeEpisode(kw['source_description'])
        self.episodes.append(ep)
        return FakeResult(ep)


def make_service(graphiti) -> tuple:
    svc = qsd.QueueService()
    svc._redis = FakeRedis()
    svc._graphiti_client = graphiti
    return svc, svc._redis


# As add_episode writes it, submitted_at included (test_queue_dating.py covers entries without).
ENTRY = {'group_id': 'personal', 'name': 'Diagnose B', 'content': 'x', 'source_description': 'sessie',
         'source': 'text', 'uuid': '', 'key': 'k1', 'attempt': '0',
         'submitted_at': '2026-12-24T09:00:00+00:00'}


async def drive(svc, r, max_steps=10) -> None:
    """Feed the queue's own requeues back into _handle until the stream is empty."""
    r.streams[qsd.STREAM] = [('0-1', dict(ENTRY))]
    for _ in range(max_steps):
        if not r.streams.get(qsd.STREAM):
            return
        eid, f = r.streams[qsd.STREAM][0]
        await svc._handle(eid, f)
    raise AssertionError('queue did not drain')


class RefusalFallbackTest(unittest.TestCase):
    def setUp(self):
        CLIENT_LOG.setLevel(logging.INFO)
        self._sleep = asyncio.sleep
        qsd.asyncio.sleep = self._no_sleep
        self._model = qsd.REFUSAL_FALLBACK_MODEL
        qsd.REFUSAL_FALLBACK_MODEL = 'extractie-terugval'

    def tearDown(self):
        qsd.asyncio.sleep = self._sleep
        qsd.REFUSAL_FALLBACK_MODEL = self._model

    @staticmethod
    async def _no_sleep(_s):
        return None

    def test_refusal_then_fallback_lands(self):
        g = FakeGraphiti({'extractie': [REFUSAL], 'extractie-terugval': [None]})
        svc, r = make_service(g)
        asyncio.run(drive(svc, r))
        self.assertEqual([c['model'] for c in g.calls], ['extractie', 'extractie-terugval'])   # 1, 2
        self.assertEqual(g.calls[0]['source_description'], 'sessie')
        self.assertEqual(g.calls[1]['source_description'], 'sessie [llm-fallback: extractie-terugval]')
        self.assertEqual(g.llm_client.model, 'extractie')                                      # restored
        self.assertEqual(r.streams.get(qsd.DEAD, []), [])
        self.assertIn('k1', r.sets[qsd._processed_set('personal')])
        log = r.streams[qsd.FALLBACK_LOG]
        self.assertEqual(len(log), 1)
        self.assertEqual(log[0][1]['model'], 'extractie-terugval')
        self.assertEqual(log[0][1]['via'], 'queue')
        self.assertEqual(log[0][1]['name'], 'Diagnose B')
        self.assertEqual(g.episodes[0].saved_with, [])   # marked before add_episode, no second save

    def test_refusal_on_fallback_goes_to_dead_letter_at_once(self):
        g = FakeGraphiti({'extractie': [REFUSAL], 'extractie-terugval': [REFUSAL]})
        svc, r = make_service(g)
        asyncio.run(drive(svc, r))
        self.assertEqual(len(g.calls), 2)                                                      # 3
        dead = r.streams[qsd.DEAD]
        self.assertEqual(len(dead), 1)
        self.assertEqual(dead[0][1]['reason'], 'refusal')
        self.assertEqual(dead[0][1]['llm'], 'fallback')
        self.assertEqual(g.llm_client.model, 'extractie')
        self.assertNotIn(qsd.FALLBACK_LOG, r.streams)

    def test_without_fallback_one_retry_then_dead_letter(self):
        qsd.REFUSAL_FALLBACK_MODEL = ''
        g = FakeGraphiti({'extractie': [REFUSAL, REFUSAL]})
        svc, r = make_service(g)
        asyncio.run(drive(svc, r))
        self.assertEqual([c['model'] for c in g.calls], ['extractie', 'extractie'])           # 4
        self.assertEqual(r.streams[qsd.DEAD][0][1]['reason'], 'refusal')
        self.assertNotIn('llm', r.streams[qsd.DEAD][0][1])

    def test_without_fallback_retry_can_land(self):
        qsd.REFUSAL_FALLBACK_MODEL = ''
        g = FakeGraphiti({'extractie': [REFUSAL, None]})
        svc, r = make_service(g)
        asyncio.run(drive(svc, r))
        self.assertEqual(r.streams.get(qsd.DEAD, []), [])
        self.assertEqual(g.calls[1]['source_description'], 'sessie')

    def test_other_failures_unchanged(self):
        g = FakeGraphiti({'extractie': ['Invalid JSON: EOF while parsing'] * qsd.MAX_ATTEMPTS})
        svc, r = make_service(g)
        asyncio.run(drive(svc, r))
        self.assertEqual(len(g.calls), qsd.MAX_ATTEMPTS)                                      # 5
        self.assertTrue(all(c['model'] == 'extractie' for c in g.calls))
        self.assertEqual(r.streams[qsd.DEAD][0][1]['reason'], 'truncation')

    def test_transient_error_on_fallback_stays_on_fallback(self):
        g = FakeGraphiti({'extractie': [REFUSAL], 'extractie-terugval': ['429 rate limit', None]})
        svc, r = make_service(g)
        asyncio.run(drive(svc, r))
        self.assertEqual([c['model'] for c in g.calls],
                         ['extractie', 'extractie-terugval', 'extractie-terugval'])
        self.assertEqual(g.llm_client.model, 'extractie')                                      # 6
        self.assertEqual(r.streams.get(qsd.DEAD, []), [])
        self.assertEqual(len(r.streams[qsd.FALLBACK_LOG]), 1)

    def test_fallback_below_the_queue_marks_the_episode(self):
        g = FakeGraphiti({'extractie': [None]},
                         served=['extractie', 'extractie', 'claude-sonnet-5-6', 'extractie'])
        svc, r = make_service(g)
        asyncio.run(drive(svc, r))
        self.assertEqual(len(g.calls), 1)                                                      # 8
        self.assertEqual(g.calls[0]['source_description'], 'sessie')
        ep = g.episodes[0]
        self.assertEqual(ep.source_description, 'sessie [llm-fallback: claude-sonnet-5-6]')
        self.assertEqual(ep.saved_with, [('driver-personal', 'sessie [llm-fallback: claude-sonnet-5-6]')])
        log = r.streams[qsd.FALLBACK_LOG][0][1]
        self.assertEqual((log['model'], log['via'], log['uuid']), ('claude-sonnet-5-6', 'llm', 'ep-1'))
        self.assertEqual(logging.getLogger(qsd.LLM_LOGGER).handlers, [])                       # detached

    def test_configured_model_only_leaves_episode_unmarked(self):
        g = FakeGraphiti({'extractie': [None]}, served=['extractie', 'extractie'])
        svc, r = make_service(g)
        asyncio.run(drive(svc, r))
        self.assertEqual(g.episodes[0].saved_with, [])                                        # 9
        self.assertNotIn(qsd.FALLBACK_LOG, r.streams)

    def test_gateway_content_policy_error_is_a_refusal(self):
        self.assertEqual(qsd._classify_failure(GATEWAY_REFUSAL), 'refusal')                   # 7
        self.assertEqual(qsd._classify_failure(REFUSAL), 'refusal')
        self.assertEqual(qsd._classify_failure('Connection reset by peer'), 'connection')


if __name__ == '__main__':
    unittest.main(verbosity=2)
