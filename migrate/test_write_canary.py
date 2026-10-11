#!/usr/bin/env python3
"""
Behaviour test for write_canary.py against a fake MCP server and a fake Uptime Kuma —
nothing touches a real graph. The fake MCP speaks the streamable-HTTP shape the real
server uses (mcp-session-id header, SSE `data:` lines, structuredContent wrapped in
`result`), enforces the bearer token, and lets each scenario decide when (or whether)
the canary episode "lands".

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
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

SCRIPT = Path(__file__).resolve().parent / "write_canary.py"
TOKEN = "test-token"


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


class CanaryBehaviour(unittest.TestCase):
    def _run(self, state: FakeState, env_extra=None, args=(), push_file=None):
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
        })
        Path(tmp, ".env.active").write_text(f"FOO=1\nMCP_TOKEN={TOKEN}\n")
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
        return p, log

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


if __name__ == "__main__":
    unittest.main(verbosity=2)
