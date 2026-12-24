"""Durable episode queue for the Graphiti MCP server — replaces services/queue_service.py.

Why (three production incidents in two days):
  1. The stock queue is a plain asyncio.Queue: a container restart silently drops
     every queued episode (the ledger/UX already said "queued OK").
  2. Provider rate limits (429/quota) dropped episodes after two sub-second retries.
  3. Concurrent per-group workers corrupted graphs cross-group because graphiti-core
     0.28.2 mutates the shared driver per group_id (graphiti.py:889).

This replacement keeps the exact public interface of the original QueueService but:
  - persists episodes in a Redis STREAM (`aimem:queue`) in the same FalkorDB/Redis the
    graphs live in (AOF-durable) — a restart resumes exactly where it left off via the
    consumer-group pending list;
  - processes with ONE global consumer → strict serialization across all groups, which
    removes the cross-group corruption class entirely (no shared-driver interleaving);
  - deduplicates via an idempotency key (sha256 of group|name|source_description|content)
    tracked in a PER-GROUP set `aimem:processed:<group_id>` — re-submitting the same
    episode is a no-op, and wiping one namespace never clears another group's keys;
  - retries transient failures (rate limit / timeout / connection) with real backoff,
    and parks poison episodes in a dead-letter stream (`aimem:dead`) after MAX_ATTEMPTS
    instead of losing them — inspect/replay with XRANGE / a small script;
  - enforces the hygiene gate on the MCP write path when SANITIZER_URL is set:
    episode content is scrubbed (secrets/PII) at consume time, BEFORE it reaches the
    extraction LLM or the graph. Fail-closed: a sanitizer failure is a transient
    error (backoff → dead-letter), never an unscrubbed pass-through;
  - publishes a heartbeat (`aimem:heartbeat:consumer`) so a stalled consumer is
    observable (reconcile shows its age + processed count) instead of looking identical
    to a slow-but-healthy one;
  - reclaims its own stalled deliveries: an entry that was delivered but never acked,
    requeued or dead-lettered stays in the consumer group's pending list (PEL), and the
    live read (`>`) never returns it again. Every AIMEM_QUEUE_RECLAIM_INTERVAL_S (default
    300 s) the consumer claims back pending entries idle for more than
    AIMEM_QUEUE_RECLAIM_IDLE_S (default 1800 s) and handles them as one more attempt (the
    PEL delivery count is the durable counter); one that keeps stalling goes to the
    dead-letter with reason `stalled` after MAX_ATTEMPTS. Before this, such an entry waited
    for the next container restart (2026-12-02 .. 12-24: 22 days, and the queue looked
    busy the whole time, which suppressed reconcile's orphan sweep);
  - cooperates with the mass-ingest tool via a cross-process writer lock
    (`aimem:writer-lock`): when a bulk_ingest run holds it, this consumer PAUSES (it
    stops reading/writing) so the two never write the same graph concurrently — the
    corruption class that a single in-process consumer alone cannot prevent.

  - optionally passes extra extraction instructions to graphiti-core
    (`custom_extraction_instructions`, appended to the extract_nodes and extract_edges
    prompts) from a text file named by AIMEM_EXTRACTION_INSTRUCTIONS_FILE; unset or empty
    = no instructions, the request is unchanged.

  - routes refusals to a fallback model instead of repeating them: when the extraction
    LLM declines an episode (reason `refusal`: Claude's safety classifiers answer with
    stop_reason=refusal, which the client patch raises as a content-policy error), the
    next attempt runs the whole episode on AIMEM_REFUSAL_FALLBACK_MODEL (a model name or
    gateway alias served by the same client, e.g. `extractie-terugval`). A refusal on the
    fallback, or a second refusal without a fallback, goes to the dead-letter at once
    instead of after MAX_ATTEMPTS identical tries. An episode extracted by the fallback
    carries its model in source_description (`[llm-fallback: <model>]`), in the log and
    in the stream `aimem:llm-fallback`, so its provenance stays traceable.
    The same marker is set when the fallback happens further down, per LLM call (a gateway
    such as LiteLLM with content_policy_fallbacks, or the API's server-side fallback): the
    LLM client logs one `aimem-llm ... model=<served model>` line per call
    (patch-anthropic-effort.py in the deploy), and a served model other than the configured
    one marks the episode after it landed.

  - dates every episode by when it was submitted, not when it was processed: add_episode
    stamps `submitted_at` (ISO 8601 UTC) on the stream entry, and every later copy of the
    entry (requeue, reclaim, dead-letter, dead_letter.py --replay) carries it unchanged. The
    caller may also pass `valid_at`, the moment the content held ("as of ..."; the MCP tool
    add_memory takes it via patch-mcp-valid-at.py). Graphiti's reference_time, which becomes
    the episode's valid_at and anchors relative dates and context retrieval, is `valid_at`
    when given and `submitted_at` otherwise; graphiti sets created_at itself (processing
    time). Before this, a retry, reclaim or replay got the processing moment as its date: an
    episode parked for 22 days was dated on the day it finally landed. Where reference_time
    no longer shows the submission time, source_description says it: `[submitted: <ISO>]`
    when valid_at was given, `[submitted: unknown]` for a legacy entry whose submission time
    was lost (see _ensure_submitted_at). Building a timeline from these fields: docs/dating.md
    (a Dutch deployment may carry it as docs/datering.md).

Installed by the Dockerfile as /app/mcp/src/services/queue_service.py. The companion
patch-durable-queue.py passes entity_types to initialize() at the server call site.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import time
import urllib.request
from pathlib import Path
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlparse

import redis.asyncio as aioredis
from graphiti_core.nodes import EpisodeType

logger = logging.getLogger(__name__)

STREAM = 'aimem:queue'
DEAD = 'aimem:dead'
PROCESSED_PREFIX = 'aimem:processed:'    # per-group idempotency sets (see _processed_set)
HEARTBEAT = 'aimem:heartbeat:consumer'   # {state, ts, count, name, entry}, refreshed each step
FALLBACK_LOG = 'aimem:llm-fallback'      # one entry per episode extracted by the fallback model
WRITER_LOCK = 'aimem:writer-lock'        # held by bulk_ingest during a mass run
GROUP = 'workers'
CONSUMER = 'main'
MAX_ATTEMPTS = int(os.environ.get('QUEUE_MAX_ATTEMPTS', '5'))
# Reclaim of stalled deliveries (see the module docstring). The idle threshold must stay well
# above the longest normal add_episode (1-4 min typical, reconcile's stall warning at 10 min,
# LLM calls time out at 300 s each). Within this process a reclaim can never hit an entry in
# progress: it runs in the consumer loop between two entries. The threshold (and the heartbeat
# check in _reclaim_stalled) guards against a second process that would hold one. Interval 0
# turns the reclaim off; the start-up pass over the pending list stays.
RECLAIM_IDLE_S = int(os.environ.get('AIMEM_QUEUE_RECLAIM_IDLE_S', '1800'))
RECLAIM_INTERVAL_S = int(os.environ.get('AIMEM_QUEUE_RECLAIM_INTERVAL_S', '300'))
RECLAIM_BATCH = 10
TRANSIENT_MARKERS = ('rate limit', '429', 'timeout', 'timed out', 'connection',
                     'overloaded', '503', '529', 'temporarily', 'sanitizer')
SANITIZER_URL = os.environ.get('SANITIZER_URL', '').rstrip('/')
SANITIZER_DEPTH = os.environ.get('SANITIZER_DEPTH', 'quick')
# Extra extraction instructions for graphiti-core's `custom_extraction_instructions` (0.28.x:
# appended to the extract_nodes and extract_edges prompts). The variable names a UTF-8 text
# file; lines starting with '#' are comments and are not sent. Unset or empty = None, which is
# exactly the stock request. A path that is set but unreadable or empty fails the import (and
# so the container start): a run that silently lost its instructions would look like one that
# had them.
EXTRACTION_INSTRUCTIONS_FILE = os.environ.get('AIMEM_EXTRACTION_INSTRUCTIONS_FILE', '').strip()
# Refusal fallback. The model name the queue puts on the LLM client for an episode the primary
# model refused; it goes through the same client (same base URL and key), so behind a gateway it
# is a route alias. Empty = no fallback: a refusal gets one more try on the primary model (refusals
# are stochastic) and then goes to the dead-letter.
REFUSAL_FALLBACK_MODEL = os.environ.get('AIMEM_REFUSAL_FALLBACK_MODEL', '').strip()
REFUSAL_MAX_ATTEMPTS = 2   # without a fallback: the first try plus one retry on the primary model
FALLBACK_LOG_MAXLEN = 1000
# The LLM client's per-call log line (`aimem-llm path=... model=<served model> ...`). Collected
# from the graphiti_core.llm_client logger hierarchy while one episode runs, which is unambiguous
# because episodes run strictly one at a time.
LLM_LOGGER = 'graphiti_core.llm_client'
_SERVED_MODEL = re.compile(r'\baimem-llm\b.*?\bmodel=(\S+)')
# Dating (see the module docstring). valid_at may lie at most this far ahead: "as of tomorrow"
# from a client a few time zones east is plausible, anything later is a mistake. Before
# VALID_AT_MIN_YEAR it is a typo or a parse accident, not the date a stored fact held.
VALID_AT_MAX_AHEAD = timedelta(days=1)
VALID_AT_MIN_YEAR = 1900
# A stream id's millisecond part is the time Redis appended the entry. Earlier than this it is
# no wall-clock time (hand-made ids, test fixtures) and is not used as a submission time.
STREAM_ID_MIN = datetime(2020, 1, 1, tzinfo=timezone.utc)


def _load_extraction_instructions(path: str) -> str | None:
    if not path:
        return None
    lines = Path(path).read_text(encoding='utf-8').splitlines()
    text = '\n'.join(ln for ln in lines if not ln.lstrip().startswith('#')).strip()
    if not text:
        raise ValueError(f'AIMEM_EXTRACTION_INSTRUCTIONS_FILE={path} has no instruction text')
    return text


EXTRACTION_INSTRUCTIONS = _load_extraction_instructions(EXTRACTION_INSTRUCTIONS_FILE)


def _idempotency_key(group_id: str, name: str, source_description: str, content: str) -> str:
    raw = f'{group_id}|{name}|{source_description}|{content}'
    return hashlib.sha256(raw.encode('utf-8')).hexdigest()[:32]


def _processed_set(group_id: str) -> str:
    """Idempotency keys live in one set PER group, so a namespace wipe clears exactly its
    own keys. A single global set made `memctl wipe --groups X` collateral-delete every
    other group's keys (members are opaque hashes — not attributable to a group), after
    which a replay/re-enqueue could re-ingest already-landed episodes as duplicates."""
    return f'{PROCESSED_PREFIX}{group_id}'


# Deterministic, provider-agnostic failure categories for the dead-letter — so a quarantined
# episode is self-documenting (truncation vs refusal vs rate-limit vs …) instead of a mystery.
# Order matters: more specific categories first. Match on any provider's error string.
_FAILURE_MARKERS = (
    ('truncation', ('eof while parsing', 'unterminated', 'max_tokens', 'truncat', 'unexpected end')),
    ('sanitizer', ('sanitizer',)),
    ('rate_limit', ('rate limit', '429', 'overloaded', '529', 'quota', 'temporarily')),
    ('timeout', ('timeout', 'timed out')),
    ('connection', ('connection', 'econnrefused', 'connect')),
    ('refusal', ('refusalerror', 'content policy', 'content_policy', 'contentpolicy',
                 'safeguard refusal', 'stop_reason=refusal', 'blocked by')),
    ('validation', ('validation error', 'field required', 'pydantic', 'value_error')),
)


def _utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _parse_iso(value: str) -> datetime | None:
    """An ISO 8601 date or date-time as an aware UTC datetime; naive values count as UTC.
    None when it does not parse."""
    try:
        dt = datetime.fromisoformat(value.strip())
    except (AttributeError, TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def normalize_valid_at(value: Any, now: datetime | None = None) -> str | None:
    """Validate the optional `valid_at` of add_memory: the moment the content held.

    Accepts an ISO 8601 date (`2026-12-02`, read as 00:00 UTC) or date-time
    (`2026-12-02T14:30:00+01:00`, `...Z`; without an offset it counts as UTC). Returns it as
    ISO 8601 UTC, or None when not given (None or blank). Raises ValueError, fail-closed, for
    anything else: not a string, not parseable, before VALID_AT_MIN_YEAR, or more than
    VALID_AT_MAX_AHEAD in the future. The MCP patch turns that into a refusal of the call."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f'valid_at must be an ISO 8601 date or date-time string, '
                         f'got {type(value).__name__}')
    text = value.strip()
    if not text:
        return None
    dt = _parse_iso(text) if len(text) <= 64 else None
    if dt is None:
        raise ValueError(f'valid_at {text[:64]!r} is not an ISO 8601 date or date-time '
                         f'(e.g. 2026-12-02 or 2026-12-02T14:30:00+01:00)')
    if dt.year < VALID_AT_MIN_YEAR:
        raise ValueError(f'valid_at {text!r} lies before {VALID_AT_MIN_YEAR}')
    now = now or datetime.now(timezone.utc)
    if dt > now + VALID_AT_MAX_AHEAD:
        raise ValueError(f'valid_at {text!r} lies in the future (more than '
                         f'{VALID_AT_MAX_AHEAD.days} day ahead of {_utc_iso(now)[:16]}Z); '
                         f'it is the moment the content held, not a deadline')
    return _utc_iso(dt)


def _stream_id_time(entry_id: str) -> datetime | None:
    """Wall-clock time in a stream id (`<ms>-<seq>`), or None when it is not plausible."""
    try:
        dt = datetime.fromtimestamp(int(str(entry_id).split('-', 1)[0]) / 1000, tz=timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None
    if dt < STREAM_ID_MIN or dt > datetime.now(timezone.utc) + timedelta(minutes=5):
        return None
    return dt


def _ensure_submitted_at(entry_id: str, f: dict) -> dict:
    """The entry with `submitted_at` (and `submitted_at_source` when it was not recorded at
    submission). Entries written before submitted_at existed get the first available of:
      1. the field itself (source `field`, the normal case; the entry is returned unchanged);
      2. the time in the entry's own stream id, but only while it is still the original
         submission: attempt 0 and not stored by a replay (source `stream-id`). A requeue,
         a dead-letter and a replay each get a new id, which is a failure or replay moment;
      3. now (source `unknown`; the episode is marked `[submitted: unknown]`).
    Must see the fields as stored in the stream, before a reclaim raises `attempt`."""
    if f.get('submitted_at'):
        return f
    t = _stream_id_time(entry_id) if f.get('attempt', '0') == '0' else None
    source = 'stream-id' if t else 'unknown'
    t = t or datetime.now(timezone.utc)
    logger.warning(f'Queue entry {entry_id} has no submitted_at; using {source} ({_utc_iso(t)})')
    return {**f, 'submitted_at': _utc_iso(t), 'submitted_at_source': source}


def _dating(f: dict) -> tuple[datetime, str, str]:
    """(reference_time, basis, source_description suffix) for an entry that has submitted_at.

    reference_time is valid_at when given, else submitted_at. The submission time stays
    findable in the graph: without valid_at it IS the episode's valid_at (and created_at minus
    valid_at is the queue delay), so no marker; with valid_at it is lost unless written down,
    hence `[submitted: <ISO>]`. An unknown submission time is marked as such."""
    submitted = _parse_iso(f.get('submitted_at', '')) or datetime.now(timezone.utc)
    unknown = f.get('submitted_at_source') == 'unknown'
    valid = _parse_iso(f['valid_at']) if f.get('valid_at') else None
    if f.get('valid_at') and valid is None:
        logger.error(f'Queue entry carries an unparseable valid_at {f["valid_at"][:40]!r}; '
                     f'dated by its submission time instead')
    marker = ''
    if unknown:
        marker = ' [submitted: unknown]'
    elif valid is not None:
        marker = f' [submitted: {_utc_iso(submitted)}]'
    if valid is not None:
        return valid, 'valid_at', marker
    return submitted, 'submitted_at', marker


def _classify_failure(msg: str) -> str:
    m = (msg or '').lower()
    for tag, needles in _FAILURE_MARKERS:
        if any(n in m for n in needles):
            return tag
    return 'other'


class _ServedModels(logging.Handler):
    """Collects the served model of every `aimem-llm` line logged during one add_episode."""

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.models: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        try:
            m = _SERVED_MODEL.search(record.getMessage())
        except Exception:  # noqa: BLE001 — a log handler must never raise
            return
        if m:
            self.models.append(m.group(1))


def _fallback_marker(model: str) -> str:
    """Suffix on source_description of an episode the fallback model extracted."""
    return f' [llm-fallback: {model}]'


def _refusal_step(on_fallback: bool, attempt: int, fallback_model: str) -> str:
    """What follows a refusal: 'fallback' (next attempt on the fallback model), 'retry' (once
    more on the primary model, only without a fallback) or 'dead' (dead-letter now)."""
    if on_fallback:
        return 'dead'
    if fallback_model:
        return 'fallback'
    return 'retry' if attempt + 1 < REFUSAL_MAX_ATTEMPTS else 'dead'


class QueueService:
    """Durable, idempotent, strictly-serialized episode queue (Redis Streams)."""

    def __init__(self):
        self._graphiti_client: Any = None
        self._entity_types: Any = None
        self._redis: aioredis.Redis | None = None
        self._consumer_task: asyncio.Task | None = None
        # Serializes episode execution; also honored by the add_episode_task shim.
        self._exec_lock = asyncio.Lock()
        self._count = 0   # episodes processed since start (for the heartbeat)

    # ── wiring ───────────────────────────────────────────────────────────────

    async def initialize(self, graphiti_client: Any, entity_types: Any = None) -> None:
        self._graphiti_client = graphiti_client
        self._entity_types = entity_types
        uri = os.environ.get('FALKORDB_URI', 'redis://falkordb:6379')
        parsed = urlparse(uri)
        self._redis = aioredis.Redis(
            host=parsed.hostname or 'falkordb', port=parsed.port or 6379,
            password=os.environ.get('FALKORDB_PASSWORD') or None,
            decode_responses=True,
        )
        try:
            await self._redis.xgroup_create(STREAM, GROUP, id='0', mkstream=True)
        except aioredis.ResponseError as e:
            if 'BUSYGROUP' not in str(e):
                raise
        self._consumer_task = asyncio.create_task(self._consume())
        backlog = await self._redis.xlen(STREAM)
        logger.info(f'Durable queue service initialized (stream={STREAM}, backlog={backlog})')
        if EXTRACTION_INSTRUCTIONS:
            digest = hashlib.sha256(EXTRACTION_INSTRUCTIONS.encode('utf-8')).hexdigest()[:12]
            logger.info(f'Extraction instructions ACTIVE: {EXTRACTION_INSTRUCTIONS_FILE} '
                        f'({len(EXTRACTION_INSTRUCTIONS)} chars, sha256 {digest})')
        if REFUSAL_FALLBACK_MODEL:
            logger.info(f'Refusal fallback ACTIVE: a refused episode is retried on '
                        f'{REFUSAL_FALLBACK_MODEL!r}')
        if SANITIZER_URL:
            logger.info(f'Hygiene gate ACTIVE: content sanitized via {SANITIZER_URL} '
                        f'(depth={SANITIZER_DEPTH}) before extraction')
        else:
            logger.warning('SANITIZER_URL not set — MCP episodes are ingested UNSANITIZED '
                           '(secrets/PII reach the extraction LLM and the graph)')

    # ── public interface (parity with the stock QueueService) ───────────────

    async def add_episode(self, group_id: str, name: str, content: str,
                          source_description: str, episode_type: Any,
                          entity_types: Any, uuid: str | None,
                          valid_at: str | None = None) -> int:
        """Enqueue one episode. `valid_at` (optional, ISO 8601) is the moment the content held;
        invalid values raise ValueError (see normalize_valid_at). Not part of the idempotency
        key: the same content re-sent with another date is still the same episode."""
        if self._redis is None:
            raise RuntimeError('Queue service not initialized. Call initialize() first.')
        valid_at = normalize_valid_at(valid_at)
        if entity_types is not None:
            self._entity_types = entity_types
        key = _idempotency_key(group_id, name, source_description, content)
        if await self._redis.sismember(_processed_set(group_id), key):
            logger.info(f'Skipping duplicate episode (idempotency key {key}) for group {group_id}')
            return await self._redis.xlen(STREAM)
        await self._redis.xadd(STREAM, {
            'group_id': group_id, 'name': name, 'content': content,
            'source_description': source_description,
            'source': getattr(episode_type, 'name', str(episode_type)),
            'uuid': uuid or '', 'key': key, 'attempt': '0',
            'submitted_at': _utc_iso(datetime.now(timezone.utc)),
            **({'valid_at': valid_at} if valid_at else {}),
        })
        return await self._redis.xlen(STREAM)

    def get_queue_size(self, group_id: str) -> int:  # noqa: ARG002 — interface parity
        # Async size lives in Redis; expose a cheap best-effort snapshot.
        return 0 if self._redis is None else -1

    def is_worker_running(self, group_id: str) -> bool:  # noqa: ARG002 — interface parity
        return self._consumer_task is not None and not self._consumer_task.done()

    async def add_episode_task(self, group_id: str,
                               process_func: Callable[[], Awaitable[None]]) -> int:
        """Compatibility shim for callers that enqueue a bare closure: execute it
        under the same execution lock so serialization guarantees hold."""
        async with self._exec_lock:
            await process_func()
        return 0

    # ── hygiene gate ─────────────────────────────────────────────────────────

    @staticmethod
    async def _sanitize(text: str) -> str:
        """Scrub secrets/PII before content reaches the extraction LLM or the graph.
        Fail-closed by raising: the error message contains 'sanitizer', which the
        transient classifier matches → backoff and eventually dead-letter, never an
        unscrubbed pass-through."""
        if not SANITIZER_URL or not text.strip():
            return text

        def _call() -> str:
            req = urllib.request.Request(
                f'{SANITIZER_URL}/api/sanitize',
                data=json.dumps({'text': text, 'depth': SANITIZER_DEPTH}).encode('utf-8'),
                headers={'Content-Type': 'application/json'}, method='POST')
            with urllib.request.urlopen(req, timeout=90) as resp:
                body = json.loads(resp.read().decode('utf-8'))
                return body['sanitized']

        try:
            return await asyncio.to_thread(_call)
        except Exception as e:  # noqa: BLE001 — any failure must stay fail-closed
            raise RuntimeError(f'sanitizer failed ({type(e).__name__}): {e}') from e

    # ── observability + cross-process cooperation ────────────────────────────

    async def _heartbeat(self, state: str, name: str = '', entry: str = '') -> None:
        """Publish liveness so a stall is visible. `state` is processing|idle|paused; `entry` is
        the stream id being processed (the reclaim never takes that one while it is fresh)."""
        if self._redis is None:
            return
        try:
            await self._redis.set(HEARTBEAT, json.dumps({
                'state': state, 'ts': datetime.now(timezone.utc).isoformat(),
                'count': self._count, 'name': name[:80], 'entry': entry,
            }))
        except Exception:  # noqa: BLE001 — heartbeat must never break the consumer
            pass

    async def _bulk_holds_lock(self) -> bool:
        """True while a bulk_ingest run holds the writer lock — we then pause writing."""
        if self._redis is None:
            return False
        try:
            owner = await self._redis.get(WRITER_LOCK)
        except Exception:  # noqa: BLE001
            return False
        return bool(owner) and str(owner).startswith('bulk:')

    # ── consumer ─────────────────────────────────────────────────────────────

    async def _consume(self) -> None:
        assert self._redis is not None
        logger.info('Durable queue consumer started (crash recovery first, then live)')
        cursor = '0'          # '0' = this consumer's pending (pre-crash) entries first
        last_reclaim = time.monotonic()
        while True:
            handling = None   # entry id while _handle runs, for the error log below
            try:
                # Yield the graph entirely while a mass-ingest run holds the writer lock:
                # do not even read an entry (an unacked read would stall a pending entry).
                if await self._bulk_holds_lock():
                    await self._heartbeat('paused')
                    await asyncio.sleep(5)
                    continue
                # Live phase only: the start-up pass ('0') walks the pending list anyway.
                if (cursor == '>' and RECLAIM_INTERVAL_S > 0
                        and time.monotonic() - last_reclaim >= RECLAIM_INTERVAL_S):
                    last_reclaim = time.monotonic()
                    await self._reclaim_stalled()
                    continue
                resp = await self._redis.xreadgroup(
                    GROUP, CONSUMER, {STREAM: cursor}, count=1,
                    block=5000 if cursor == '>' else None)
                if not resp or not resp[0][1]:
                    if cursor != '>':
                        cursor = '>'  # pending backlog drained -> switch to live entries
                        logger.info('Crash-recovery backlog drained; consuming live entries')
                    else:
                        await self._heartbeat('idle')
                    continue
                entry_id, fields = resp[0][1][0]
                if cursor != '>':
                    cursor = entry_id  # walk the pending list
                handling = entry_id
                await self._handle(entry_id, fields)
                handling = None
            except asyncio.CancelledError:
                logger.info('Durable queue consumer cancelled')
                return
            except Exception as e:  # noqa: BLE001 — consumer must never die
                # Self-heal the stream/group if it was deleted out from under us (a graph wipe
                # or `memctl wipe` DELs aimem:queue, which drops the consumer group -> every
                # xreadgroup then errors NOGROUP forever). Recreate it and carry on.
                if 'NOGROUP' in str(e):
                    try:
                        await self._redis.xgroup_create(STREAM, GROUP, id='0', mkstream=True)
                        cursor = '>'
                        logger.warning(f'Recreated missing stream/group {STREAM}/{GROUP} (was DELeted); resuming')
                        continue
                    except Exception as e2:  # noqa: BLE001
                        if 'BUSYGROUP' in str(e2):
                            cursor = '>'
                            continue
                        logger.error(f'Failed to recreate {STREAM}/{GROUP}: {e2}')
                logger.error(f'Queue consumer error (continuing): {e}')
                if handling:
                    # The entry was neither acked, requeued nor dead-lettered: it stays in the
                    # pending list until the reclaim (or a restart) picks it up again. It is no
                    # longer in progress, so the heartbeat must not keep claiming it is.
                    logger.error(f'Queue entry {handling} left pending by that error; reclaimed '
                                 f'after {RECLAIM_IDLE_S}s idle')
                    await self._heartbeat('idle')
                await asyncio.sleep(5)

    async def _reclaim_stalled(self) -> int:
        """Claim back this group's pending entries idle for more than RECLAIM_IDLE_S and handle
        them, one more attempt each. Returns the number of entries claimed.

        A pending entry was delivered and never acked, requeued or dead-lettered: an error
        outside _handle's retry path (a Redis error in the failure handling, or a reply of
        XREADGROUP lost after the server had delivered). The live read ('>') never returns it
        again, so without this it waits for the next restart. The PEL delivery count is the
        attempt counter: the entry's own `attempt` field cannot change, a delivery that ended
        without an ack counts as one try, and at MAX_ATTEMPTS the entry goes to the
        dead-letter with reason `stalled`. No episode content is logged."""
        assert self._redis is not None
        idle_ms = RECLAIM_IDLE_S * 1000
        pending = await self._redis.xpending_range(STREAM, GROUP, min='-', max='+',
                                                   count=RECLAIM_BATCH, idle=idle_ms)
        if not pending:
            return 0
        hb = await self._heartbeat_state()
        claimed = 0
        for p in pending:
            eid = p['message_id']
            delivered = int(p.get('times_delivered') or 1)
            idle_s = int(p.get('time_since_delivered') or 0) // 1000
            if (hb.get('state') == 'processing' and hb.get('entry') == eid
                    and hb.get('age', RECLAIM_IDLE_S) < RECLAIM_IDLE_S):
                logger.info(f'Queue entry {eid} pending {idle_s}s but a fresh heartbeat has it '
                            f'in progress; not reclaimed')
                continue
            # Never take an entry while a bulk run holds the writer lock (single writer).
            if await self._bulk_holds_lock():
                break
            # XCLAIM re-checks the idle time atomically: an entry touched since XPENDING is
            # not returned. It resets the idle time and raises the delivery count.
            got = await self._redis.xclaim(STREAM, GROUP, CONSUMER, idle_ms, [eid])
            if not got:
                continue    # claimed elsewhere, or gone (Redis 7 drops a deleted entry itself)
            cid, fields = got[0]
            if cid is None or not fields:
                # pending but deleted from the stream (Redis < 7): nothing left to process
                await self._redis.xack(STREAM, GROUP, eid)
                logger.warning(f'Reclaimed queue entry {eid} no longer exists in {STREAM}; acked')
                continue
            claimed += 1
            fields = _ensure_submitted_at(eid, fields)   # before `attempt` changes below
            attempt = int(fields.get('attempt', '0')) + delivered
            logger.warning(f'Reclaimed stalled queue entry {eid} (idle {idle_s}s, delivered '
                           f'{delivered}x without ack; attempt {attempt + 1})')
            f = {**fields, 'attempt': str(attempt)}
            if attempt >= MAX_ATTEMPTS:
                await self._dead_letter(
                    eid, f, f'stalled: delivered {delivered}x without ack or requeue '
                            f'(idle {idle_s}s)', 'stalled', attempt - 1)
                continue
            try:
                await self._handle(eid, f)
            except Exception as e:  # noqa: BLE001 — the next round reclaims it again
                logger.error(f'Queue entry {eid} left pending again after reclaim: {e}')
                await self._heartbeat('idle')
        return claimed

    async def _heartbeat_state(self) -> dict:
        """Current heartbeat with its age in seconds under 'age'; {} when absent/unreadable."""
        try:
            raw = await self._redis.get(HEARTBEAT)
            hb = json.loads(raw) if raw else {}
            hb['age'] = (datetime.now(timezone.utc)
                         - datetime.fromisoformat(hb['ts'])).total_seconds()
            return hb
        except Exception:  # noqa: BLE001
            return {}

    async def _handle(self, entry_id: str, f: dict) -> None:
        assert self._redis is not None
        # Every copy made below (requeue, dead-letter) carries submitted_at from here on.
        f = _ensure_submitted_at(entry_id, f)
        reference_time, dated_by, dating_marker = _dating(f)
        group_id, key = f.get('group_id', ''), f.get('key', '')
        attempt = int(f.get('attempt', '0'))
        try:
            episode_type = EpisodeType[f.get('source', 'text')]
        except KeyError:
            episode_type = EpisodeType.text
        # An entry the primary model refused carries llm=fallback (set below); it stays on the
        # fallback model for every later attempt, also after a transient error.
        fallback = f.get('llm', '') == 'fallback' and REFUSAL_FALLBACK_MODEL or ''
        source_description = f.get('source_description', '') + dating_marker
        if fallback:
            source_description += _fallback_marker(fallback)
        try:
            # Inside the try: a Redis error here is a transient failure (requeue with backoff),
            # not an escape that leaves the entry pending.
            if key and await self._redis.sismember(_processed_set(group_id), key):
                await self._ack(entry_id)
                return
            logger.info(f'Processing episode {f.get("name", "?")[:60]!r} for group {group_id} '
                        f'(attempt {attempt + 1}, reference_time {_utc_iso(reference_time)} '
                        f'from {dated_by}'
                        + (f', fallback model {fallback!r}' if fallback else '') + ')')
            # Heartbeat BEFORE the (up to minutes-long) add_episode, so a slow episode
            # is distinguishable from a hang: readers see state=processing + a fresh ts.
            await self._heartbeat('processing', f.get('name', ''), entry_id)
            content = await self._sanitize(f.get('content', ''))
            async with self._exec_lock:
                # The model is swapped on the shared client for this one episode and restored in
                # `finally`. Safe because every LLM call of the server runs under _exec_lock.
                llm = getattr(self._graphiti_client, 'llm_client', None) if fallback else None
                if fallback and not hasattr(llm, 'model'):
                    # never mark an episode as fallback-extracted that the primary model extracted
                    raise RuntimeError('refusal fallback: the graphiti client has no llm_client.model')
                primary = getattr(llm, 'model', None)
                if llm is not None:
                    llm.model = fallback
                configured = getattr(getattr(self._graphiti_client, 'llm_client', None), 'model', None)
                served = _ServedModels()
                llm_logger = logging.getLogger(LLM_LOGGER)
                llm_logger.addHandler(served)
                try:
                    result = await self._graphiti_client.add_episode(
                        name=f.get('name', ''),
                        episode_body=content,
                        source_description=source_description,
                        source=episode_type,
                        group_id=group_id,
                        reference_time=reference_time,
                        entity_types=self._entity_types,
                        uuid=f.get('uuid') or None,
                        custom_extraction_instructions=EXTRACTION_INSTRUCTIONS,
                    )
                finally:
                    llm_logger.removeHandler(served)
                    if llm is not None:
                        llm.model = primary
                # A model other than the configured one answered a call: a fallback below the
                # queue (gateway or API). Mark the landed episode as the queue marks its own.
                other = sorted({m for m in served.models if m and m != configured})
                if other and not fallback:
                    await self._mark_episode(result, ','.join(other))
            if key:
                await self._redis.sadd(_processed_set(group_id), key)
            await self._ack(entry_id)
            self._count += 1
            provenance = fallback or ','.join(other)
            if provenance:
                via = 'queue' if fallback else 'llm'
                episode_uuid = getattr(getattr(result, 'episode', None), 'uuid', '') or ''
                await self._log_fallback(f, provenance, via, episode_uuid)
                logger.warning(f'Episode {f.get("name", "?")[:60]!r} for group {group_id} '
                               f'extracted with fallback model {provenance!r} ({via} fallback after '
                               f'a refusal of {configured if not fallback else primary!r})')
            logger.info(f'Successfully processed episode for group {group_id}')
        except Exception as e:  # noqa: BLE001
            msg = str(e)
            reason = _classify_failure(msg)
            transient = any(m in msg.lower() for m in TRANSIENT_MARKERS)
            logger.error(f'Failed to process episode for group_id {group_id} '
                         f'(attempt {attempt + 1}, transient={transient}, reason={reason}'
                         + (f', fallback model {fallback!r}' if fallback else '') + f'): {msg[:200]}')
            requeue = {**f, 'attempt': str(attempt + 1)}
            if reason == 'refusal':
                step = _refusal_step(bool(fallback), attempt, REFUSAL_FALLBACK_MODEL)
                if step == 'fallback':
                    requeue['llm'] = 'fallback'
                    logger.warning(f'Refusal on the primary model; next attempt on fallback '
                                   f'model {REFUSAL_FALLBACK_MODEL!r}')
                elif step == 'dead':
                    await self._dead_letter(entry_id, f, msg, reason, attempt)
                    return
            elif attempt + 1 >= MAX_ATTEMPTS:
                await self._dead_letter(entry_id, f, msg, reason, attempt)
                return
            # Requeue with attempt+1, then back off — long enough to ride out rate limits.
            await self._redis.xadd(STREAM, requeue)
            await self._ack(entry_id)
            await asyncio.sleep(min(30 * (attempt + 1), 300) if transient else 5)

    async def _dead_letter(self, entry_id: str, f: dict, msg: str, reason: str, attempt: int) -> None:
        assert self._redis is not None
        await self._redis.xadd(DEAD, {**f, 'error': msg[:500], 'reason': reason,
                                      'failed_at': datetime.now(timezone.utc).isoformat()})
        await self._ack(entry_id)
        logger.error(f'Episode moved to dead-letter stream {DEAD} '
                     f'after {attempt + 1} attempts (reason={reason})')

    async def _mark_episode(self, result: Any, model: str) -> None:
        """Append the fallback marker to source_description of an episode that already landed,
        through graphiti's own EpisodicNode.save (an upsert on the uuid)."""
        episode = getattr(result, 'episode', None)
        if episode is None:
            logger.error('fallback provenance: add_episode returned no episode; marker not set')
            return
        try:
            episode.source_description = (episode.source_description or '') + _fallback_marker(model)
            await episode.save(self._graphiti_client.driver)
        except Exception as e:  # noqa: BLE001 — the episode landed; only the marker is missing
            logger.error(f'fallback provenance: could not mark episode {getattr(episode, "uuid", "?")}: {e}')

    async def _log_fallback(self, f: dict, model: str, via: str, episode_uuid: str = '') -> None:
        """Provenance of a fallback extraction, next to the marker in source_description."""
        assert self._redis is not None
        try:
            await self._redis.xadd(FALLBACK_LOG, {
                'group_id': f.get('group_id', ''), 'name': f.get('name', ''),
                'uuid': episode_uuid or f.get('uuid', ''), 'key': f.get('key', ''), 'model': model,
                'via': via,
                'ts': datetime.now(timezone.utc).isoformat(),
            }, maxlen=FALLBACK_LOG_MAXLEN, approximate=True)
        except Exception as e:  # noqa: BLE001 — provenance log must not fail a landed episode
            logger.error(f'Could not write {FALLBACK_LOG}: {e}')

    async def _ack(self, entry_id: str) -> None:
        assert self._redis is not None
        await self._redis.xack(STREAM, GROUP, entry_id)
        await self._redis.xdel(STREAM, entry_id)
