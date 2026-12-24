#!/usr/bin/env python3
"""
Unit test for patch-mcp-valid-at.py: the optional `valid_at` of the MCP tool add_memory.

Runs anywhere with Python 3.11+, stdlib only. The upstream server file comes from, in order:
$GRAPHITI_MCP_SERVER_PY, /app/mcp/src/graphiti_mcp_server.py (inside the container, already
patched) or migrate/fixtures/graphiti_mcp_server-upstream-mcp-1.0.2.py. An unpatched file is
patched in memory with the build patches in Dockerfile order. add_memory is then cut out of it
(ast) and run against stubs, with normalize_valid_at from queue_service_durable.py:

    python3 migrate/test_mcp_valid_at.py

Cases:
  1. the patch applies to upstream after the other MCP patches, is idempotent, and refuses drift
  2. without valid_at the queue call gets valid_at=None and the response is unchanged
  3. a valid date or date-time is normalised to ISO UTC, passed to the queue and echoed
  4. nonsense and far-future values are refused before anything is queued
  5. the tool signature and docstring expose valid_at (what MCP clients see)
"""
from __future__ import annotations

import ast
import asyncio
import enum
import importlib.util
import inspect
import logging
import os
import sys
import types
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
sys.path.insert(0, str(HERE))
from test_queue_refusal_fallback import qsd  # noqa: E402

FIXTURE = HERE / 'fixtures' / 'graphiti_mcp_server-upstream-mcp-1.0.2.py'
CONTAINER = Path('/app/mcp/src/graphiti_mcp_server.py')
# Patches that touch graphiti_mcp_server.py, in Dockerfile order (optional-group-id also patches
# config/schema.py; only its server fragments matter here).
CHAIN = ('patch-durable-queue', 'patch-mcp-episode-tools', 'patch-mcp-search-tools',
         'patch-mcp-strict-group-id', 'patch-mcp-optional-group-id', 'patch-mcp-valid-at')


def load(name: str):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), REPO / f'{name}.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def source() -> str:
    for p in (os.environ.get('GRAPHITI_MCP_SERVER_PY'), CONTAINER, FIXTURE):
        if p and Path(p).is_file():
            return Path(p).read_text(encoding='utf-8')
    raise unittest.SkipTest('no graphiti_mcp_server.py found')


def run_patch(name: str, src: str) -> tuple[int, str]:
    """Run one build patch on `src` through a temporary file; returns (exit code, result)."""
    import tempfile
    mod = load(name)
    with tempfile.TemporaryDirectory() as d:
        server = Path(d) / 'graphiti_mcp_server.py'
        server.write_text(src, encoding='utf-8')
        if hasattr(mod, 'SERVER_PATH'):          # optional-group-id: server fragments only
            mod.FILES = ((str(server), 'graphiti_mcp_server.py', mod.FILES[1][2]),)
        else:
            mod.PATH = str(server)
        rc = mod.main()
        return rc, server.read_text(encoding='utf-8')


def patched_source() -> str:
    src = source()
    if load('patch-mcp-valid-at').MARKER in src:
        return src
    for name in CHAIN:
        rc, src = run_patch(name, src)
        assert rc == 0, name
    return src


class _Resp:
    def __init__(self, message=None, error=None):
        self.message, self.error = message, error


class FakeQueue:
    def __init__(self):
        self.calls = []

    async def add_episode(self, **kw):
        self.calls.append(kw)
        return 1


def add_memory_fn(src: str):
    """add_memory from the patched server, without its decorator, bound to stubs."""
    tree = ast.parse(src)
    fn = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef) and n.name == 'add_memory')
    fn.decorator_list = []
    module = ast.Module(body=[fn], type_ignores=[])
    queue = FakeQueue()
    ns = {
        'SuccessResponse': lambda message: _Resp(message=message),
        'ErrorResponse': lambda error: _Resp(error=error),
        'EpisodeType': enum.Enum('EpisodeType', 'message json text'),
        'config': types.SimpleNamespace(graphiti=types.SimpleNamespace(group_id=None)),
        'graphiti_service': types.SimpleNamespace(entity_types=None),
        'queue_service': queue,
        'logger': logging.getLogger('test-mcp'),
        'os': os,
        'normalize_valid_at': qsd.normalize_valid_at,
    }
    exec(compile(module, 'graphiti_mcp_server.py', 'exec'), ns)
    return ns['add_memory'], queue


class Patch(unittest.TestCase):
    def test_applies_idempotent_and_refuses_drift(self):
        src = patched_source()
        marker = load('patch-mcp-valid-at').MARKER
        self.assertIn(marker, src)                                                            # 1
        self.assertIn('from services.queue_service import normalize_valid_at', src)
        compile(src, 'graphiti_mcp_server.py', 'exec')
        rc, again = run_patch('patch-mcp-valid-at', src)
        self.assertEqual((rc, again), (0, src))
        if FIXTURE.is_file():
            upstream = FIXTURE.read_text(encoding='utf-8')
            drifted = upstream.replace('            uuid=uuid or None,', '            uuid=uuid,')
            rc, out = run_patch('patch-mcp-valid-at', drifted)
            self.assertEqual((rc, out), (1, drifted))   # nothing written when one anchor is gone


class AddMemory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.src = patched_source()

    def call(self, **kw):
        fn, queue = add_memory_fn(self.src)
        resp = asyncio.run(fn(name='Accu', episode_body='x', group_id='personal', **kw))
        return resp, queue

    def test_without_valid_at_unchanged(self):
        resp, q = self.call()
        self.assertIsNone(resp.error)                                                         # 2
        self.assertEqual(q.calls[0]['valid_at'], None)
        self.assertEqual(resp.message, "Episode 'Accu' queued for processing in group 'personal'")

    def test_valid_date_is_normalised_and_passed(self):
        resp, q = self.call(valid_at='2026-12-02')
        self.assertIsNone(resp.error)                                                         # 3
        self.assertEqual(q.calls[0]['valid_at'], '2026-12-02T00:00:00+00:00')
        self.assertTrue(resp.message.endswith('(valid_at 2026-12-02T00:00:00+00:00)'))
        resp, q = self.call(valid_at='2026-12-02T14:30:00+01:00')
        self.assertEqual(q.calls[0]['valid_at'], '2026-12-02T13:30:00+00:00')

    def test_nonsense_refused_before_queueing(self):
        for bad in ('vorige week', '2026-02-30', '2099-01-01', '1066-10-14'):
            resp, q = self.call(valid_at=bad)
            self.assertIsNotNone(resp.error, bad)                                             # 4
            self.assertTrue(resp.error.startswith('add_memory refused: valid_at'), resp.error)
            self.assertEqual(q.calls, [], bad)

    def test_signature_and_docstring(self):
        fn, _ = add_memory_fn(self.src)
        sig = inspect.signature(fn)
        self.assertIn('valid_at', sig.parameters)                                             # 5
        self.assertIsNone(sig.parameters['valid_at'].default)
        self.assertIn('valid_at (str, optional): When the content held', fn.__doc__)


if __name__ == '__main__':
    logging.basicConfig(level=logging.CRITICAL)
    unittest.main(verbosity=2)
