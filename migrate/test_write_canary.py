#!/usr/bin/env python3
"""
Behaviour test for write_canary.py against a fake MCP server, a fake Uptime Kuma and a
fake `docker` that plays redis-cli in the FalkorDB container — nothing touches a real
graph. The fake MCP speaks the streamable-HTTP shape the real server uses
(mcp-session-id header, SSE `data:` lines, structuredContent wrapped in `result`),
enforces the bearer token, and lets each scenario decide when (or whether) the canary
episode "lands". The fake docker answers from a JSON state per scenario, logs every
call, and refuses anything that is not a read.

Stdlib only:  python3 migrate/test_write_canary.py
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

SCRIPT = Path(__file__).resolve().parent / "write_canary.py"
TOKEN = "test-token"
REDIS_PW = "redis-secret-pw"

# Fake `docker exec [-e REDISCLI_AUTH] <svc> redis-cli --raw <args…>`. Output follows
# real redis-cli --raw: error replies on stdout with exit code 0.
FAKE_DOCKER = r'''#!/usr/bin/env python3
import json, os, re, sys
st = json.load(open(os.environ["FAKE_REDIS_STATE"]))
argv = sys.argv[1:]
with open(os.environ["FAKE_REDIS_CALLS"], "a") as f:
    f.write(json.dumps({"argv": argv, "auth": os.environ.get("REDISCLI_AUTH", "")}) + "\n")
if st.get("down"):
    sys.stderr.write("Error response from daemon: container is not running\n")
    sys.exit(1)
i = argv.index("redis-cli")
cmd = argv[i + 2:]  # skip --raw
if st.get("noauth"):
    print("NOAUTH Authentication required."); sys.exit(0)
op = cmd[0].upper()
if op == "XLEN":
    key = {"aimem:dead": "dead", "aimem:queue": "queue"}[cmd[1]]
    print(len(st.get(key, [])) if key == "dead" else st.get("queue", 0))
elif op == "XREVRANGE":
    for ms in sorted(st.get("dead", []), reverse=True)[:1]:
        print(f"{ms}-0"); print("group_id"); print("x"); print("content"); print("multi\nline")
elif op == "GET":
    hb = st.get("heartbeat")
    print(json.dumps(hb) if hb else "")
elif op == "GRAPH.LIST":
    for g in st.get("graphs", {}):
        print(g)
elif op == "GRAPH.RO_QUERY":
    g, q = cmd[1], cmd[2]
    if st.get("query_error"):
        print("ERR " + st["query_error"]); sys.exit(0)
    since = re.search(r">= '([^']+)'", q).group(1)
    print("'AIMEM' + 'EP|' + toString(e.created_at)")  # header echo must not match
    for ep in st["graphs"][g]:
        if ep["created_at"] >= since:
            print("AIMEMEP|" + ep["created_at"] + "|" + ep.get("group_id", g))
    print("Cached execution: 0")
    print("Query internal execution time: 0.5 milliseconds")
else:
    print("ERR fake: refused non-read command " + op)
    with open(os.environ["FAKE_REDIS_CALLS"], "a") as f:
        f.write(json.dumps({"violation": cmd}) + "\n")
'''


def _iso(minutes_ago: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).isoformat()


def _ms(minutes_ago: float) -> int:
    return int((datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).timestamp() * 1000)


def _redis_state(**kw) -> dict:
    """Healthy queue, fresh idle heartbeat, no recent real episodes (→ active probe)."""
    st = {"dead": [], "queue": 0, "heartbeat": {"state": "idle", "ts": _iso(0.1), "count": 3},
          "graphs": {"_canary": [], "tooling": [{"created_at": _iso(60 * 24)}]}}
    st.update(kw)
    return st


class FakeState:
    def __init__(self, land_after_polls=1, add_error=None, status=200, preexisting=()):
        self.land_after_polls = land_after_polls  # None = never lands
        self.add_error = add_error
        self.status = status
        self.episodes = list(preexisting)
        self.pending = None
        self.polls = 0
        self.deleted = []
        self.added = []
        self.pushes = []
        self.bad_auth = 0


def _make_handler(state: FakeState):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _sse(self, payload, extra_headers=None):
            body = f"event: message\ndata: {json.dumps(payload)}\n\n".encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):  # Kuma push
            u = urlparse(self.path)
            if u.path.startswith("/api/push/"):
                state.pushes.append({k: v[0] for k, v in parse_qs(u.query).items()})
                body = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self):
            if self.headers.get("Authorization") != f"Bearer {TOKEN}" or state.status != 200:
                state.bad_auth += 1
                self.send_response(state.status if state.status != 200 else 401)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            msg = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = msg.get("method")
            if method == "initialize":
                return self._sse({"jsonrpc": "2.0", "id": msg["id"], "result": {}},
                                 {"mcp-session-id": "sid-1"})
            if method == "notifications/initialized":
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            assert self.headers.get("mcp-session-id") == "sid-1"
            name, args = msg["params"]["name"], msg["params"]["arguments"]
            if name == "add_memory":
                state.added.append(args)
                if state.add_error:
                    out = {"error": state.add_error}
                else:
                    state.pending = {"uuid": f"u-{len(state.added)}", "name": args["name"],
                                     "created_at": "2099-01-01T00:00:00+00:00",
                                     "group_id": args["group_id"]}
                    state.polls = 0
                    out = {"message": "queued"}
            elif name == "get_episodes":
                state.polls += 1
                if (state.pending and state.land_after_polls is not None
                        and state.polls >= state.land_after_polls):
                    state.episodes.append(state.pending)
                    state.pending = None
                out = {"message": "ok", "episodes": list(state.episodes)}
            elif name == "delete_episode":
                state.deleted.append(args)
                state.episodes = [e for e in state.episodes if e["uuid"] != args["uuid"]]
                out = {"message": "deleted"}
            else:
                out = {"error": f"unknown tool {name}"}
            res = {"content": [{"type": "text", "text": json.dumps(out)}],
                   "structuredContent": {"result": out}, "isError": False}
            return self._sse({"jsonrpc": "2.0", "id": msg["id"], "result": res})
    return H


class Harness(unittest.TestCase):
    def _run(self, state: FakeState, env_extra=None, args=(), push_file=None, redis=None):
        srv = HTTPServer(("127.0.0.1", 0), _make_handler(state))
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        port = srv.server_address[1]
        tmp = tempfile.mkdtemp()
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("MCP_", "KUMA_", "CANARY_", "MEMCTL"))}
        env.update({
            "MEMORY_DIR": tmp, "MEMCTL_CONF": os.path.join(tmp, "absent.conf"),
            "CANARY_MCP_URL": f"http://127.0.0.1:{port}/mcp",
            "KUMA_PUSH_URL": f"http://127.0.0.1:{port}/api/push/abc?status=up&msg=OK&ping=",
            "CANARY_POLL_S": "0", "CANARY_TIMEOUT_S": "2",
            "CANARY_LOG": os.path.join(tmp, "canary.log"),
            "DOCKER": f"{sys.executable} {os.path.join(tmp, 'docker')}",
            "FAKE_REDIS_STATE": os.path.join(tmp, "redis.json"),
            "FAKE_REDIS_CALLS": os.path.join(tmp, "redis-calls.jsonl"),
        })
        Path(tmp, "docker").write_text(FAKE_DOCKER)
        Path(tmp, "redis.json").write_text(json.dumps(redis or _redis_state()))
        Path(tmp, ".env.active").write_text(
            f"FOO=1\nMCP_TOKEN={TOKEN}\nFALKORDB_PASSWORD={REDIS_PW}\n")
        env.update(env_extra or {})
        if push_file is not None:
            push_file.write_text(
                "# Kuma site A\n"
                f"http://127.0.0.1:{port}/api/push/site-a?status=up&msg=OK&ping=\n"
                f"http://127.0.0.1:{port}/api/push/site-b?status=up&msg=OK&ping=\n"
                "http://127.0.0.1:9/api/push/dead?status=up\n")
        try:
            p = subprocess.run([sys.executable, str(SCRIPT), *args], env=env,
                               capture_output=True, text=True, timeout=60)
        finally:
            srv.shutdown()
            srv.server_close()
        log = Path(tmp, "canary.log").read_text() if Path(tmp, "canary.log").exists() else ""
        cf = Path(tmp, "redis-calls.jsonl")
        self.calls = [json.loads(x) for x in cf.read_text().splitlines()] if cf.exists() else []
        self.assertFalse([c for c in self.calls if "violation" in c], "non-read redis command")
        return p, log


class CanaryBehaviour(Harness):
    """The active probe (no recent real episode, so no passive shortcut)."""

    def test_lands_pushes_up_and_cleans_old_canaries(self):
        old = [{"uuid": "old-1", "name": "write-canary 2026-10-01T00:00:00Z",
                "created_at": "2026-10-01T00:00:00+00:00"},
               {"uuid": "old-2", "name": "write-canary 2026-10-02T00:00:00Z",
                "created_at": "2026-10-02T00:00:00+00:00"},
               {"uuid": "other", "name": "manual test episode",
                "created_at": "2026-10-03T00:00:00+00:00"}]
        st = FakeState(land_after_polls=3, preexisting=old)
        p, log = self._run(st)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(st.added[0]["group_id"], "_canary")
        self.assertTrue(st.added[0]["name"].startswith("write-canary "))
        self.assertEqual(sorted(d["uuid"] for d in st.deleted), ["old-1", "old-2"])
        self.assertTrue(all(d["group_id"] == "_canary" for d in st.deleted))
        self.assertIn("other", [e["uuid"] for e in st.episodes])  # non-canary untouched
        self.assertEqual(len(st.pushes), 1)
        self.assertEqual(st.pushes[0]["status"], "up")
        self.assertIn("ping", st.pushes[0])
        self.assertIn("landed in", log)
        self.assertNotIn(TOKEN, p.stdout + p.stderr + log)

    def test_never_lands_pushes_down(self):
        st = FakeState(land_after_polls=None)
        p, log = self._run(st)
        self.assertEqual(p.returncode, 1)
        self.assertEqual(st.pushes[0]["status"], "down")
        self.assertIn("not landed", st.pushes[0]["msg"])
        self.assertEqual(st.deleted, [])

    def test_add_memory_refusal_pushes_down(self):
        st = FakeState(add_error="add_memory refused: something")
        p, _log = self._run(st)
        self.assertEqual(p.returncode, 1)
        self.assertEqual(st.pushes[0]["status"], "down")
        self.assertIn("refused", st.pushes[0]["msg"])

    def test_unauthorized_endpoint_pushes_down(self):
        st = FakeState()
        p, _log = self._run(st, {"MCP_TOKEN": "wrong"})
        self.assertEqual(p.returncode, 1)
        self.assertIn("HTTP 401", st.pushes[0]["msg"])

    def test_upstream_502_pushes_down(self):
        st = FakeState(status=502)
        p, _log = self._run(st)
        self.assertEqual(p.returncode, 1)
        self.assertIn("HTTP 502", st.pushes[0]["msg"])

    def test_no_token_is_config_error_without_push(self):
        st = FakeState()
        p, _log = self._run(st, {"MEMORY_DIR": tempfile.mkdtemp()})
        self.assertEqual(p.returncode, 2)
        self.assertEqual(st.pushes, [])
        self.assertEqual(st.added, [])

    def test_group_without_underscore_refused(self):
        st = FakeState()
        p, _log = self._run(st, {"CANARY_GROUP": "tooling"})
        self.assertEqual(p.returncode, 2)
        self.assertEqual(st.added, [])

    def test_two_kumas_from_file_one_dead(self):
        st = FakeState()
        d = tempfile.mkdtemp()
        f = Path(d, "kuma-canary.url")
        # two live push URLs (site A, site B) on the fake plus one closed port (dead Kuma)
        env = {"KUMA_PUSH_URL": "", "KUMA_PUSH_URL_FILE": str(f)}
        p, log = self._run(st, env, push_file=f)
        self.assertEqual(p.returncode, 3, p.stdout)
        self.assertEqual(len(st.pushes), 2)  # both lines of the file pushed to the fake...
        self.assertTrue(all(x["status"] == "up" for x in st.pushes))
        self.assertIn("127.0.0.1:9", log)  # ...and the dead third one is logged by host only
        self.assertNotIn("/api/push/dead", log)

    def test_no_push_flag(self):
        st = FakeState()
        p, _log = self._run(st, args=("--no-push",))
        self.assertEqual(p.returncode, 0, p.stdout)
        self.assertEqual(st.pushes, [])

    def test_token_file(self):
        st = FakeState()
        tf = Path(tempfile.mkdtemp(), "token")
        tf.write_text(TOKEN + "\n")
        p, _log = self._run(st, {"MEMORY_DIR": tempfile.mkdtemp(), "MCP_TOKEN_FILE": str(tf)})
        self.assertEqual(p.returncode, 0, p.stdout)


class SmartCanary(Harness):
    """Down / passive up / active, decided from read-only Redis checks."""

    def _no_write(self, st):
        self.assertEqual(st.added, [], "must not write")
        self.assertEqual(st.deleted, [], "must not delete")

    # ── passive ──────────────────────────────────────────────────────────────
    def test_passive_up_without_writing(self):
        st = FakeState()
        r = _redis_state(graphs={"tooling": [{"created_at": _iso(30)}, {"created_at": _iso(95)},
                                             {"created_at": _iso(60 * 5)}],
                                 "home": [{"created_at": _iso(10)}], "_canary": []})
        p, log = self._run(st, redis=r)
        self.assertEqual(p.returncode, 0, p.stdout)
        self._no_write(st)
        self.assertEqual(len(st.pushes), 1)
        self.assertEqual(st.pushes[0]["status"], "up")
        self.assertIn("passive: 3 episode(s) processed in the last 180 min", st.pushes[0]["msg"])
        self.assertNotIn("ping", st.pushes[0])
        self.assertIn("passive: 3", log)
        # one graph query per non-_ graph; the _ graph is never even queried
        queried = [c["argv"][-2] for c in self.calls if "GRAPH.RO_QUERY" in c.get("argv", [])]
        self.assertEqual(sorted(queried), ["home", "tooling"])

    def test_only_underscore_episodes_is_not_passive(self):
        st = FakeState()
        r = _redis_state(graphs={"_canary": [{"created_at": _iso(5)}],
                                 "_canary_o55_high": [{"created_at": _iso(5)}],
                                 "tooling": [{"created_at": _iso(5), "group_id": "_stray"}]})
        p, log = self._run(st, redis=r)
        self.assertEqual(p.returncode, 0, p.stdout)
        self.assertEqual(len(st.added), 1)  # active probe ran
        self.assertIn("landed in", st.pushes[0]["msg"])
        self.assertIn("no episode outside _* groups", log)

    def test_empty_graph_list_goes_active(self):
        st = FakeState()
        p, _log = self._run(st, redis=_redis_state(graphs={}))
        self.assertEqual(p.returncode, 0, p.stdout)
        self.assertEqual(len(st.added), 1)
        self.assertEqual(st.pushes[0]["status"], "up")

    def test_graph_without_episodes_goes_active(self):
        st = FakeState()
        p, _log = self._run(st, redis=_redis_state(graphs={"tooling": []}))
        self.assertEqual(p.returncode, 0, p.stdout)
        self.assertEqual(len(st.added), 1)

    def test_episode_just_outside_window_goes_active(self):
        st = FakeState()
        r = _redis_state(graphs={"tooling": [{"created_at": _iso(181)}]})
        p, _log = self._run(st, redis=r)
        self.assertEqual(len(st.added), 1)
        p, _log = self._run(FakeState(), redis=r, env_extra={"CANARY_WINDOW_S": "21600"})
        self.assertIn("passive: 1", p.stdout)  # configurable window

    def test_stale_heartbeat_without_backlog_goes_active(self):
        st = FakeState()
        r = _redis_state(graphs={"tooling": [{"created_at": _iso(30)}]},
                         heartbeat={"state": "idle", "ts": _iso(60), "count": 1})
        p, log = self._run(st, redis=r)
        self.assertEqual(p.returncode, 0, p.stdout)
        self.assertEqual(len(st.added), 1)
        self.assertIn("heartbeat 3600s old", log)

    def test_busy_queue_with_fresh_heartbeat_is_passive(self):
        st = FakeState()
        r = _redis_state(queue=40, graphs={"tooling": [{"created_at": _iso(2)}]},
                         heartbeat={"state": "processing", "ts": _iso(3), "count": 9})
        p, _log = self._run(st, redis=r)
        self.assertEqual(p.returncode, 0, p.stdout)
        self._no_write(st)
        self.assertEqual(st.pushes[0]["status"], "up")

    def test_passive_but_mcp_endpoint_dead_is_down(self):
        st = FakeState(status=502)
        p, _log = self._run(st, redis=_redis_state(graphs={"tooling": [{"created_at": _iso(5)}]}))
        self.assertEqual(p.returncode, 1)
        self.assertIn("HTTP 502", st.pushes[0]["msg"])

    def test_active_flag_skips_passive(self):
        st = FakeState()
        r = _redis_state(graphs={"tooling": [{"created_at": _iso(5)}]})
        p, _log = self._run(st, redis=r, args=("--active",))
        self.assertEqual(p.returncode, 0, p.stdout)
        self.assertEqual(len(st.added), 1)

    # ── down ─────────────────────────────────────────────────────────────────
    def test_recent_dead_letter_is_down_without_writing(self):
        st = FakeState()
        r = _redis_state(dead=[_ms(60 * 24 * 3), _ms(40)],
                         graphs={"tooling": [{"created_at": _iso(5)}]})
        p, log = self._run(st, redis=r)
        self.assertEqual(p.returncode, 1)
        self._no_write(st)
        self.assertEqual(st.pushes[0]["status"], "down")
        self.assertIn("dead-letter: 2 entries in aimem:dead", st.pushes[0]["msg"])
        self.assertNotIn("multi", log)  # dead-letter content never logged

    def test_old_dead_letter_does_not_block_passive(self):
        st = FakeState()
        r = _redis_state(dead=[_ms(60 * 4)], graphs={"tooling": [{"created_at": _iso(5)}]})
        p, _log = self._run(st, redis=r)
        self.assertEqual(p.returncode, 0, p.stdout)
        self.assertEqual(st.pushes[0]["status"], "up")
        self._no_write(st)

    def test_hung_queue_is_down(self):
        st = FakeState()
        r = _redis_state(queue=7, heartbeat={"state": "processing", "ts": _iso(30), "count": 1},
                         graphs={"tooling": [{"created_at": _iso(31)}]})
        p, _log = self._run(st, redis=r)
        self.assertEqual(p.returncode, 1)
        self._no_write(st)
        self.assertIn("queue hung: backlog 7", st.pushes[0]["msg"])

    def test_backlog_without_heartbeat_is_down(self):
        st = FakeState()
        p, _log = self._run(st, redis=_redis_state(queue=3, heartbeat=None))
        self.assertEqual(p.returncode, 1)
        self._no_write(st)
        self.assertIn("heartbeat absent", st.pushes[0]["msg"])

    def test_redis_unreachable_is_down_never_up(self):
        st = FakeState()
        r = _redis_state(down=True, graphs={"tooling": [{"created_at": _iso(5)}]})
        p, _log = self._run(st, redis=r)
        self.assertEqual(p.returncode, 1)
        self._no_write(st)
        self.assertEqual([x["status"] for x in st.pushes], ["down"])
        self.assertIn("RedisError", st.pushes[0]["msg"])

    def test_redis_error_reply_is_down(self):
        st = FakeState()
        p, _log = self._run(st, redis=_redis_state(noauth=True))
        self.assertEqual(p.returncode, 1)
        self._no_write(st)
        self.assertIn("NOAUTH", st.pushes[0]["msg"])

    def test_graph_query_error_is_down(self):
        st = FakeState()
        r = _redis_state(query_error="Query timed out", graphs={"tooling": [{"created_at": _iso(5)}]})
        p, _log = self._run(st, redis=r)
        self.assertEqual(p.returncode, 1)
        self._no_write(st)
        self.assertEqual(st.pushes[0]["status"], "down")

    def test_password_goes_through_env_not_argv(self):
        st = FakeState()
        p, log = self._run(st, redis=_redis_state(graphs={"tooling": [{"created_at": _iso(5)}]}))
        self.assertTrue(self.calls)
        for c in self.calls:
            self.assertEqual(c["auth"], REDIS_PW)
            self.assertNotIn(REDIS_PW, " ".join(c["argv"]))
            self.assertIn("REDISCLI_AUTH", c["argv"])
        self.assertNotIn(REDIS_PW, p.stdout + p.stderr + log)

    # ── dry run and host guard ───────────────────────────────────────────────
    def test_dry_run_passive(self):
        st = FakeState()
        p, log = self._run(st, redis=_redis_state(graphs={"tooling": [{"created_at": _iso(5)}]}),
                           args=("--dry-run",))
        self.assertEqual(p.returncode, 0, p.stdout)
        self._no_write(st)
        self.assertEqual(st.pushes, [])
        self.assertEqual(log, "")  # no log file on a dry run
        self.assertIn("passive: 1", p.stdout)

    def test_dry_run_would_write(self):
        st = FakeState()
        p, _log = self._run(st, args=("--dry-run",))
        self.assertEqual(p.returncode, 4, p.stdout)
        self._no_write(st)
        self.assertEqual(st.pushes, [])

    def test_dry_run_down(self):
        st = FakeState()
        p, _log = self._run(st, redis=_redis_state(dead=[_ms(1)]), args=("--dry-run",))
        self.assertEqual(p.returncode, 1)
        self._no_write(st)
        self.assertEqual(st.pushes, [])

    def test_other_hostname_never_pushes(self):
        st = FakeState()
        p, log = self._run(st, {"CANARY_PUSH_HOSTNAME": "some-other-host.invalid"},
                           redis=_redis_state(graphs={"tooling": [{"created_at": _iso(5)}]}))
        self.assertEqual(p.returncode, 0, p.stdout)
        self.assertEqual(st.pushes, [])
        self.assertIn("not CANARY_PUSH_HOSTNAME", log)

    def test_own_hostname_pushes(self):
        import socket
        st = FakeState()
        p, _log = self._run(st, {"CANARY_PUSH_HOSTNAME": socket.gethostname()},
                            redis=_redis_state(graphs={"tooling": [{"created_at": _iso(5)}]}))
        self.assertEqual(len(st.pushes), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
