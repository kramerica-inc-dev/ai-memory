#!/usr/bin/env python3
"""
invalidation_digest.py — daily digest of freshly invalidated facts.

Graphiti's temporal logic invalidates existing RELATES_TO edges when a new fact is
judged to contradict them. That judgement is an LLM call and sometimes wrong
(observed 2026-07-22: registering context-inject.sh as a second SessionStart-hook
wrongly invalidated the memory-namespace.sh fact — the hooks coexist). An
invalidated fact is not deleted, but recall treats it as no longer true: a silent
degradation you only notice when an answer misses it.

This digest makes those events visible: it lists every edge whose expired_at falls
inside the recency window, per namespace, so the operator can review them and
counter wrongful ones with a correction episode. reconcile-cron.sh runs it daily
after reconcile.py and folds the exit code into the same DSM alert mail.

TWO CLASSES (split added 2026-07-26). An edge whose expired_at follows its own
created_at within minutes was created AND invalidated by the same episode run:
the extractor turns a past-tense narrative ("X failed, then we fixed it") into
facts and the temporal step immediately expires them. Those edges never fed
recall, so they are not knowledge loss — they are intra-episode noise. Measured
that day: 392 of 810 expired edges across all 7 graphs (48%) fell in that class,
and 74% of everything created since 2026-07-20. Reporting both classes the same
way buries the real evictions, so only edges that were invalidated LONG after
creation are listed per fact; the intra-episode ones are counted in one line.

Robustness notes:
  - No redis-cli --json dependency: each result row is returned as ONE string
    prefixed with a sentinel, so any redis-cli output format parses the same way.
  - Timestamps are parsed in Python (ISO-8601 or epoch); unparseable stamps are
    reported as fresh evictions — visible noise beats a silent format regression.

Exit codes: 0 = no freshly evicted facts (intra-episode churn alone does not
alert) · 1 = pre-existing facts were invalidated and need review, or the digest
itself could not observe the graphs (visible failure beats silence).

Config (env, or memctl.conf via mapping_config.apply_conf):
  MEMORY_HOST / MEMORY_DIR / DOCKER / FALKOR_SVC — same semantics as reconcile.py.
  AIMEM_DIGEST_WINDOW_H  recency window in hours (default 26: daily cron + margin).
  AIMEM_DIGEST_SELF_WINDOW_S  max age at invalidation for an edge to count as
    intra-episode noise (default 600: episode processing runs well under 10 min).
"""
from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mapping_config import load_mapping, apply_conf  # noqa: E402

apply_conf()

MEMORY_HOST = os.environ.get("MEMORY_HOST", "")
MEMORY_DIR = os.environ.get("MEMORY_DIR", "/opt/ai-memory")
DOCKER = os.environ.get("DOCKER", "docker")
FALKOR_SVC = os.environ.get("FALKOR_SVC", "ai-memory-falkordb-1")
WINDOW_H = int(os.environ.get("AIMEM_DIGEST_WINDOW_H", "26"))
SELF_WINDOW_S = int(os.environ.get("AIMEM_DIGEST_SELF_WINDOW_S", "600"))
SENTINEL = "AIMEMROW|"
FACT_TRUNC = 160


def _onhost(cmd: str, timeout: int = 40) -> str:
    if MEMORY_HOST:
        full = ["ssh", "-o", "ConnectTimeout=15", "-o", "LogLevel=ERROR", MEMORY_HOST, cmd]
    else:
        full = ["bash", "-c", cmd]
    try:
        return subprocess.run(full, capture_output=True, timeout=timeout, text=True).stdout
    except (subprocess.TimeoutExpired, OSError):
        return ""


def _redis(args: str) -> str:
    return _onhost(
        f'set -a; . {MEMORY_DIR}/.env; set +a; '
        f'{DOCKER} exec {FALKOR_SVC} redis-cli -a "$FALKORDB_PASSWORD" --no-auth-warning {args} 2>/dev/null'
    )


def _parse_ts(s: str) -> datetime | None:
    s = s.strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        pass
    try:
        v = float(s)
        if v > 1e12:  # epoch millis
            v /= 1000.0
        return datetime.fromtimestamp(v, tz=timezone.utc)
    except (ValueError, OSError):
        return None


def _invalidated_rows(graph: str) -> list[list[str]]:
    """[expired_at, invalid_at, created_at, name, uuid, fact] per invalidated edge."""
    # Sentinel split as 'AIMEM' + 'ROW|': redis-cli echoes the RETURN expression as
    # a header row, and a contiguous sentinel in the query text would match itself.
    q = (
        "MATCH (:Entity)-[r:RELATES_TO]->(:Entity) WHERE r.expired_at IS NOT NULL "
        "RETURN 'AIMEM' + 'ROW|' + coalesce(toString(r.expired_at),'') + '|' + "
        "coalesce(toString(r.invalid_at),'') + '|' + coalesce(toString(r.created_at),'') "
        "+ '|' + coalesce(r.name,'') + '|' + "
        "coalesce(r.uuid,'') + '|' + coalesce(r.fact,'')"
    )
    rows = []
    for line in _redis(f'GRAPH.QUERY {graph} "{q}"').splitlines():
        i = line.find(SENTINEL)
        if i < 0:
            continue
        parts = line[i + len(SENTINEL):].rstrip().rstrip('"').split("|", 5)
        if len(parts) == 6:
            rows.append(parts)
    return rows


def _age(seconds: float) -> str:
    """Compact lifespan of the fact: how long it stood before being invalidated."""
    if seconds >= 86400:
        return f"{seconds / 86400:.0f}d"
    if seconds >= 3600:
        return f"{seconds / 3600:.0f}h"
    return f"{seconds / 60:.0f}m"


def main() -> int:
    if "PONG" not in _redis("PING"):
        print("✗ invalidation-digest: FalkorDB unreachable (no PONG) — cannot observe")
        return 1

    cutoff = datetime.now(timezone.utc) - timedelta(hours=WINDOW_H)
    print(f"▸ invalidation-digest — facts invalidated in the last {WINDOW_H}h "
          f"(since {cutoff.strftime('%Y-%m-%d %H:%M')}Z)")

    evicted_total = intra_total = 0
    for g in load_mapping().groups:
        evicted, intra = [], 0
        for expired_at, invalid_at, created_at, name, uuid, fact in _invalidated_rows(g):
            ts = _parse_ts(expired_at)
            if not (ts is None or ts >= cutoff):  # outside the window
                continue
            born = _parse_ts(created_at)
            lifespan = (ts - born).total_seconds() if (ts and born) else None
            if lifespan is not None and 0 <= lifespan <= SELF_WINDOW_S:
                intra += 1  # same episode run created and expired it — never fed recall
                continue
            note = "" if ts else "  (unparseable expired_at!)"
            evicted.append((expired_at, invalid_at, name, uuid, fact,
                            _age(lifespan) if lifespan is not None else "?", note))
        if not evicted and not intra:
            continue
        evicted_total += len(evicted)
        intra_total += intra
        extra = (f" (+{intra} intra-episode, created and expired by the same episode "
                 f"run — no knowledge loss)" if intra else "")
        print(f"  {g}: {len(evicted)} evicted fact(s){extra}")
        for expired_at, invalid_at, name, uuid, fact, age, note in evicted:
            body = fact if len(fact) <= FACT_TRUNC else fact[:FACT_TRUNC] + "…"
            print(f"    · [{name or '?'}] \"{body}\"{note}")
            print(f"      stood={age}  invalid_at={invalid_at or '-'}  "
                  f"expired_at={expired_at or '-'}  uuid={uuid or '?'}")

    if evicted_total:
        print(f"→ {evicted_total} evicted fact(s) — review: wrongful ones need a "
              f"correction episode (add_memory: named entities + 'aanvullend op, niet "
              f"ter vervanging van'). Intra-episode this window: {intra_total} "
              f"(not listed; AIMEM_DIGEST_SELF_WINDOW_S=0 lists them).")
        return 1
    print(f"✓ no evicted facts ({intra_total} intra-episode invalidation(s), "
          f"no knowledge loss)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
