#!/usr/bin/env python3
"""
Behaviour test for reconcile.py's exit code and summary line, with every probe stubbed —
nothing touches docker, redis or a graph. Focus: the dead-letter 24-hour rule (a fresh
entry is a finding, an older one a REVIEW line that does not count in the exit code), the
stalled-delivery finding (a pending queue entry idle for more than an hour) and the
`→ summary:` line a scheduler forwards to its monitor.

Stdlib only:  python3 migrate/test_reconcile.py
"""
from __future__ import annotations

import contextlib
import io
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

os.environ["MEMCTL_CONF"] = "/nonexistent/memctl.conf"   # apply_conf() at import = no-op
sys.path.insert(0, str(Path(__file__).resolve().parent))
import reconcile  # noqa: E402

NOW = datetime.now(timezone.utc)
SPACE = "test-embedder/768"


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def _sid(dt: datetime) -> str:
    return f"{int(dt.timestamp() * 1000)}-0"


class Fake:
    """Scenario state; `redis()` answers the way redis-cli does in raw mode."""

    def __init__(self, dead=(), eval_ok=True, sanitizer="ok", pong=True, pending=(),
                 pending_ok=True):
        self.dead = list(dead)          # (stream id, failed_at, reason)
        self.pending = list(pending)    # (stream id, idle ms, deliveries) — all, before IDLE
        self.pending_ok = pending_ok
        self.eval_ok = eval_ok
        self.sanitizer = sanitizer
        self.pong = pong
        self.calls: list[str] = []

    def redis(self, args: str) -> str:
        self.calls.append(args)
        if args == "PING":
            return "PONG\n" if self.pong else ""
        if args.startswith("GET aimem:writer-lock") or args.startswith("GET aimem:heartbeat"):
            return ""
        if args.startswith("XLEN aimem:queue"):
            return "0\n"
        if args.startswith("XLEN aimem:dead"):
            return f"{len(self.dead)}\n"
        if args.startswith("EVAL ") and " 1 aimem:queue " in args:
            if not self.pending_ok:
                return "ERR unknown command 'EVAL'\n"
            min_idle = int(args.rsplit(" ", 1)[1])
            return "AIMEMPQ|OK\n" + "".join(f"AIMEMPQ|{i}|{ms}|{n}\n" for i, ms, n in self.pending
                                            if ms > min_idle)
        if args.startswith("EVAL "):
            if not self.eval_ok:
                return "ERR unknown command 'EVAL'\n"
            return "".join(f"AIMEMDL|{i}|{a}|{r}\n" for i, a, r in self.dead)
        if args.startswith("GRAPH.QUERY"):
            return "0\n"
        if args == "INFO persistence":
            return "# Persistence\nrdb_last_bgsave_status:ok\naof_last_write_status:ok\naof_enabled:1\n"
        if args.startswith(f"GET {reconcile.SPACE_KEY}"):
            return SPACE + "\n"
        return ""

    def probe(self):
        if self.sanitizer == "ok":
            return "ok", "http://sanitizer:8080", "HTTP 200 in 5ms, depth=quick"
        return "fail", "http://sanitizer:8080", "URLError: connection refused (after 3ms)"


def run(fake: Fake) -> tuple[int, str]:
    patches = {
        "_redis": fake.redis,
        "_sanitizer_probe": fake.probe,
        "_mcp_liveness": lambda: [("ok", "✓ mcp container: running/healthy")],
        "_newest_episode": lambda groups: (NOW - timedelta(hours=1), "tooling"),
        "_last_enqueue": lambda: NOW - timedelta(hours=1),
        "_live_embedder": lambda: SPACE,
        "_all_graphs": lambda: ["tooling", "home"],
        "load_mapping": lambda: SimpleNamespace(groups=["tooling", "home"]),
    }
    saved = {k: getattr(reconcile, k) for k in patches}
    try:
        for k, v in patches.items():
            setattr(reconcile, k, v)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = reconcile.main([])
        return rc, buf.getvalue()
    finally:
        for k, v in saved.items():
            setattr(reconcile, k, v)


def summary(out: str) -> str:
    lines = [ln for ln in out.splitlines() if ln.startswith("→ summary: ")]
    return lines[-1] if lines else ""


class DeadLetterRule(unittest.TestCase):
    def test_clean(self):
        rc, out = run(Fake())
        self.assertEqual(rc, 0, out)
        self.assertIn("✓ all invariants hold", out)
        self.assertEqual(summary(out), "")

    def test_fresh_dead_letter_is_finding(self):
        at = NOW - timedelta(hours=2)
        rc, out = run(Fake(dead=[(_sid(at), _iso(at), "refusal")]))
        self.assertEqual(rc, 1, out)
        self.assertIn("✗ DEAD-LETTER: 1 episode(s) parked in aimem:dead within the last 24h", out)
        self.assertNotIn("REVIEW dead-letter", out)
        self.assertIn("findings=DEAD-LETTER 1 new (refusal=1)", summary(out))

    def test_old_dead_letter_is_review_not_finding(self):
        at = NOW - timedelta(days=10)
        rc, out = run(Fake(dead=[(_sid(at), _iso(at), "refusal")]))
        self.assertEqual(rc, 0, out)
        self.assertNotIn("✗ DEAD-LETTER", out)
        review = [ln for ln in out.splitlines() if ln.startswith("REVIEW dead-letter: ")]
        self.assertEqual(len(review), 1, out)
        self.assertIn("1 episode(s)", review[0])
        self.assertIn("(refusal=1)", review[0])
        self.assertIn("not counted in the exit code", review[0])
        self.assertEqual(summary(out), "→ summary: review=DEAD-LETTER 1 older than 24h (refusal=1)")

    def test_mixed_counts_and_reasons(self):
        old1, old2 = NOW - timedelta(hours=30), NOW - timedelta(days=3)
        new = NOW - timedelta(minutes=5)
        rc, out = run(Fake(dead=[(_sid(old1), _iso(old1), "refusal"),
                                 (_sid(old2), _iso(old2), "timeout"),
                                 (_sid(new), _iso(new), "sanitizer")]))
        self.assertEqual(rc, 1, out)
        s = summary(out)
        self.assertIn("findings=DEAD-LETTER 1 new (sanitizer=1)", s)
        self.assertIn("review=DEAD-LETTER 2 older than 24h (refusal=1 timeout=1)", s)

    def test_boundary_just_under_24h_is_fresh(self):
        at = NOW - timedelta(hours=23, minutes=59)
        rc, _ = run(Fake(dead=[(_sid(at), _iso(at), "refusal")]))
        self.assertEqual(rc, 1)

    def test_missing_failed_at_falls_back_to_stream_id(self):
        at = NOW - timedelta(days=2)
        rc, out = run(Fake(dead=[(_sid(at), "", "refusal")]))
        self.assertEqual(rc, 0, out)
        self.assertIn("REVIEW dead-letter: 1", out)

    def test_unreadable_age_counts_as_new(self):
        rc, out = run(Fake(dead=[("garbage", "not-a-date", "refusal")]))
        self.assertEqual(rc, 1, out)

    def test_eval_failure_counts_all_as_new(self):
        at = NOW - timedelta(days=10)
        rc, out = run(Fake(dead=[(_sid(at), _iso(at), "refusal")], eval_ok=False))
        self.assertEqual(rc, 1, out)
        self.assertIn("age unreadable", out)
        self.assertIn("DEAD-LETTER 1 new (unknown=1)", summary(out))

    def test_reason_is_sanitised(self):
        at = NOW - timedelta(days=2)
        _, out = run(Fake(dead=[(_sid(at), _iso(at), "Re fu$al!")]))
        self.assertIn("(refual=1)", out)

    def test_threshold_is_configurable(self):
        at = NOW - timedelta(hours=3)
        saved = reconcile.DEAD_REVIEW_AFTER_H
        try:
            reconcile.DEAD_REVIEW_AFTER_H = 2
            rc, out = run(Fake(dead=[(_sid(at), _iso(at), "refusal")]))
        finally:
            reconcile.DEAD_REVIEW_AFTER_H = saved
        self.assertEqual(rc, 0, out)
        self.assertIn("older than 2h", out)


class Summary(unittest.TestCase):
    def test_critical_label_first_and_no_detail(self):
        old = NOW - timedelta(days=10)
        rc, out = run(Fake(dead=[(_sid(old), _iso(old), "refusal")], sanitizer="fail"))
        self.assertEqual(rc, 2, out)
        s = summary(out)
        self.assertTrue(s.startswith("→ summary: critical=SANITIZER UNREACHABLE"), s)
        self.assertIn("review=DEAD-LETTER 1 older than 24h", s)
        # the ✗ line carries URL and exception text; the summary must not
        self.assertNotIn("http://", s)
        self.assertNotIn("connection refused", s)

    def test_falkordb_unreachable(self):
        rc, out = run(Fake(pong=False))
        self.assertEqual(rc, 2)
        self.assertEqual(summary(out), "→ summary: critical=FalkorDB UNREACHABLE")

    def test_label_helper(self):
        self.assertEqual(reconcile._label("✗ MCP LOG STREAM HUNG: `docker logs` …"), "MCP LOG STREAM HUNG")
        self.assertEqual(reconcile._label("no cross here"), "UNLABELLED")


HOUR_MS = 3600 * 1000


class StalledDelivery(unittest.TestCase):
    def test_entry_pending_over_an_hour_is_finding(self):
        rc, out = run(Fake(pending=[("1764633600000-0", 22 * 24 * HOUR_MS, 1)]))
        self.assertEqual(rc, 1, out)
        self.assertIn("✗ STALLED: 1 queue entry delivered but not acknowledged for more than "
                      "3600s (oldest 528.0h, deliveries 1)", out)
        self.assertEqual(summary(out), "→ summary: findings=STALLED 1")

    def test_recent_pending_entry_is_not_a_finding(self):
        # an episode in progress, or one the consumer's reclaim (30 min) is about to take
        rc, out = run(Fake(pending=[("1-0", 40 * 60 * 1000, 1)]))
        self.assertEqual(rc, 0, out)
        self.assertNotIn("STALLED", out)

    def test_counts_only_entries_over_the_threshold(self):
        rc, out = run(Fake(pending=[("1-0", 2 * HOUR_MS, 1), ("2-0", 5 * HOUR_MS, 3),
                                    ("3-0", 60 * 1000, 1)]))
        self.assertEqual(rc, 1, out)
        self.assertIn("2 queue entries", out)
        self.assertIn("oldest 5.0h, deliveries 3", out)
        self.assertEqual(summary(out), "→ summary: findings=STALLED 2")

    def test_unreadable_pending_list_is_finding(self):
        rc, out = run(Fake(pending_ok=False))
        self.assertEqual(rc, 1, out)
        self.assertEqual(summary(out), "→ summary: findings=PENDING UNOBSERVED")

    def test_threshold_is_configurable(self):
        saved = reconcile.PENDING_STALE_S
        try:
            reconcile.PENDING_STALE_S = 600
            rc, out = run(Fake(pending=[("1-0", 15 * 60 * 1000, 1)]))
        finally:
            reconcile.PENDING_STALE_S = saved
        self.assertEqual(rc, 1, out)
        self.assertIn("more than 600s", out)


class LuaProjection(unittest.TestCase):
    def test_script_survives_single_quoted_shell_argument(self):
        self.assertNotIn("'", reconcile.DEAD_LUA)
        self.assertNotIn("AIMEMDL|", reconcile.DEAD_LUA)   # sentinel must be split

    def test_eval_call_shape(self):
        f = Fake()
        f.dead = [("1-0", "", "x")]
        reconcile._redis, saved = f.redis, reconcile._redis
        try:
            reconcile._dead_letter_entries()
        finally:
            reconcile._redis = saved
        self.assertTrue(f.calls[-1].startswith("EVAL '"), f.calls[-1])
        self.assertTrue(f.calls[-1].endswith("' 1 aimem:dead"), f.calls[-1])

    def test_pending_script_quoting_and_sentinel(self):
        self.assertNotIn("'", reconcile.PENDING_LUA)
        self.assertNotIn("AIMEMPQ|", reconcile.PENDING_LUA)

    def test_pending_call_shape_carries_no_content(self):
        f = Fake(pending=[("7-0", 2 * HOUR_MS, 2)])
        reconcile._redis, saved = f.redis, reconcile._redis
        try:
            rows = reconcile._stalled_pending(3600)
        finally:
            reconcile._redis = saved
        self.assertEqual(rows, [("7-0", 7200, 2)])
        self.assertTrue(f.calls[-1].startswith("EVAL '"), f.calls[-1])
        self.assertTrue(f.calls[-1].endswith("' 1 aimem:queue workers 3600000"), f.calls[-1])
        # XPENDING only — never a range read of the stream itself
        self.assertIn('"XPENDING"', reconcile.PENDING_LUA)
        self.assertNotIn("XRANGE", reconcile.PENDING_LUA)
        self.assertNotIn("XREAD", reconcile.PENDING_LUA)


if __name__ == "__main__":
    unittest.main(verbosity=2)
