#!/usr/bin/env python3
"""
write_canary.py — end-to-end write probe for the memory service, with an Uptime Kuma push.

Every check the deployment had before this one looked at a component (container health,
graph invariants, queue length). None of them proved that an add_memory call actually
becomes an episode in the graph, and the write path failed silently for weeks more than
once while every component looked fine. This probe exercises the whole path the way a
session does:

  1. add_memory of a FIXED test episode into a dedicated group (default `_canary`),
     through the same HTTP endpoint and bearer auth the clients use;
  2. polls get_episodes until that episode has landed (queue → sanitizer → extraction
     LLM → embedder → graph), up to CANARY_TIMEOUT_S;
  3. deletes older canary episodes, keeping the newest CANARY_KEEP;
  4. pushes the outcome to one or more Uptime Kuma push monitors: status=up with the
     landing time as `ping`, or status=down with the reason. When the probe does not run
     at all (host down, scheduler broken), the missing push turns the monitor red by
     itself. Push to a Kuma on another site as well: a Kuma that shares a host or site
     with the probe goes dark together with it and then reports nothing.

The episode body is constant and only the name carries the timestamp: the queue's
idempotency key includes the name, so every run is a real write, while extraction keeps
resolving to the same handful of entities — the canary graph does not grow with runs.
Graphs named `_*` are excluded from the group-less search fan-out
(patch-mcp-search-tools.py), so ordinary sessions do not see canary facts.

Runs on any host that reaches the MCP endpoint: the NAS today, a Linux container later.
Stdlib only, python 3.8+.

Config (env; memctl.conf via mapping_config.apply_conf when present):
  CANARY_MCP_URL     MCP endpoint (default: $MCP_URL, else http://127.0.0.1:8000/mcp)
  MCP_TOKEN          bearer token; else read from MCP_TOKEN_FILE (a file holding only the
                     token, or KEY=VALUE lines with MCP_TOKEN=), else from
                     $MEMORY_DIR/.env.active, else $MEMORY_DIR/.env. Never printed.
  KUMA_PUSH_URL      push URL(s) as Kuma shows them (query string is replaced), separated
                     by spaces or commas; else every non-empty, non-# line of
                     KUMA_PUSH_URL_FILE (default $MEMORY_DIR/kuma-canary.url). Every URL
                     gets the same result. Missing = run without pushing (logged).
  CANARY_GROUP       default `_canary` (underscore = excluded from search fan-out)
  CANARY_TIMEOUT_S   landing deadline, default 900
  CANARY_POLL_S      poll interval, default 15
  CANARY_KEEP        canary episodes kept after cleanup, default 1 (the newest)
  CANARY_LOG         log file, default $MEMORY_DIR/canary.log (bounded to 2000 lines);
                     empty string = stdout only

Exit codes: 0 = landed (pushed up) · 1 = did not land or a tool call failed (pushed
down) · 2 = configuration error (no token, bad group) · 3 = probe ok but at least one
Kuma push failed.

Usage:
  python3 migrate/write_canary.py [--no-push] [--cleanup-only]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
try:
    from mapping_config import apply_conf  # noqa: E402
    apply_conf()
except Exception:  # noqa: BLE001 — the probe must run without the mapping tooling too
    pass

MEMORY_DIR = os.environ.get("MEMORY_DIR", "/opt/ai-memory")
MCP_URL = (os.environ.get("CANARY_MCP_URL") or os.environ.get("MCP_URL")
           or "http://127.0.0.1:8000/mcp")
GROUP = os.environ.get("CANARY_GROUP", "_canary")
TIMEOUT_S = int(os.environ.get("CANARY_TIMEOUT_S", "900"))
POLL_S = int(os.environ.get("CANARY_POLL_S", "15"))
KEEP = max(1, int(os.environ.get("CANARY_KEEP", "1")))
LOG = os.environ.get("CANARY_LOG", str(Path(MEMORY_DIR, "canary.log")))
LOG_LINES = 2000

NAME_PREFIX = "write-canary "
SOURCE_DESC = "write-canary (synthetic probe, not knowledge)"
BODY = ("Write-canary of the memory service. This fixed test episode proves that the "
        "write path works end to end: MCP endpoint, durable queue, sanitizer, extraction "
        "model, embedder and graph. It carries no knowledge and is deleted automatically "
        "by the next canary run.")


def _read_kv(path: Path, key: str) -> str:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return ""
    val = ""
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("export "):
            line = line[len("export "):]
        if line.startswith(key + "="):
            val = line.split("=", 1)[1].strip().strip('"').strip("'")  # last one wins
    return val


def _token() -> str:
    if os.environ.get("MCP_TOKEN"):
        return os.environ["MCP_TOKEN"]
    tf = os.environ.get("MCP_TOKEN_FILE")
    if tf:
        p = Path(tf)
        val = _read_kv(p, "MCP_TOKEN")
        if val:
            return val
        try:
            lines = [ln.strip() for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
            if len(lines) == 1 and "=" not in lines[0]:
                return lines[0]
        except OSError:
            pass
    for fname in (".env.active", ".env"):
        val = _read_kv(Path(MEMORY_DIR, fname), "MCP_TOKEN")
        if val:
            return val
    return ""


def _push_urls() -> list:
    raw = os.environ.get("KUMA_PUSH_URL", "").replace(",", " ").split()
    if not raw:
        f = Path(os.environ.get("KUMA_PUSH_URL_FILE", str(Path(MEMORY_DIR, "kuma-canary.url"))))
        try:
            raw = [ln.strip() for ln in f.read_text(encoding="utf-8").splitlines()
                   if ln.strip() and not ln.strip().startswith("#")]
        except OSError:
            raw = []
    return [u.split("?", 1)[0] for u in raw]


class MCP:
    """Minimal streamable-HTTP MCP client. Unlike backfill.py's client, every failure
    raises: for a probe, 'the call failed' and 'nothing there yet' must never look alike."""

    def __init__(self, url: str, token: str):
        self.url, self.token, self.sid, self._id = url, token, None, 0

    def _post(self, payload: dict, timeout: int = 60):
        headers = {"Content-Type": "application/json",
                   "Accept": "application/json, text/event-stream"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if self.sid:
            headers["mcp-session-id"] = self.sid
        req = urllib.request.Request(self.url, data=json.dumps(payload).encode("utf-8"),
                                     headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            rh = {k.lower(): v for k, v in resp.headers.items()}
        parsed = {}
        for line in body.splitlines():
            if line.startswith("data:"):
                parsed = json.loads(line[5:].strip())
                break
        else:
            if body.strip():
                parsed = json.loads(body)
        return parsed, rh

    def initialize(self) -> None:
        _, rh = self._post({"jsonrpc": "2.0", "id": 0, "method": "initialize",
                            "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                                       "clientInfo": {"name": "write-canary", "version": "1"}}})
        self.sid = rh.get("mcp-session-id")
        if not self.sid:
            raise RuntimeError("initialize: no mcp-session-id")
        self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def call(self, tool: str, args: dict) -> dict:
        self._id += 1
        msg, _ = self._post({"jsonrpc": "2.0", "id": self._id, "method": "tools/call",
                             "params": {"name": tool, "arguments": args}})
        if "error" in msg:
            raise RuntimeError(f"{tool}: JSON-RPC error {msg['error']}")
        res = msg.get("result") or {}
        out = res.get("structuredContent")
        if out is None:
            try:
                out = json.loads(res["content"][0]["text"])
            except (KeyError, IndexError, TypeError, ValueError):
                raise RuntimeError(f"{tool}: unparseable result {json.dumps(res)[:200]}")
        if isinstance(out, dict) and set(out) == {"result"}:
            out = out["result"]  # FastMCP wraps union return types
        if res.get("isError") or (isinstance(out, dict) and out.get("error")):
            raise RuntimeError(f"{tool}: {json.dumps(out)[:300]}")
        return out


def _canaries(mcp: MCP) -> list:
    out = mcp.call("get_episodes", {"group_ids": [GROUP], "max_episodes": 100})
    eps = out.get("episodes") if isinstance(out, dict) else None
    if not isinstance(eps, list):
        raise RuntimeError(f"get_episodes: no episode list in {json.dumps(out)[:200]}")
    return [e for e in eps if isinstance(e, dict) and str(e.get("name", "")).startswith(NAME_PREFIX)]


def _cleanup(mcp: MCP, keep_name: str = "") -> tuple:
    """Delete all canary episodes except the newest KEEP (and never keep_name)."""
    eps = sorted(_canaries(mcp), key=lambda e: str(e.get("created_at", "")), reverse=True)
    keep = [e for e in eps if e.get("name") == keep_name][:1] or eps[:1]
    for e in eps:
        if len(keep) >= KEEP:
            break
        if e not in keep:
            keep.append(e)
    deleted, failed = 0, 0
    for e in eps:
        if e in keep or not e.get("uuid"):
            continue
        try:
            mcp.call("delete_episode", {"uuid": e["uuid"], "group_id": GROUP})
            deleted += 1
        except Exception:  # noqa: BLE001 — counted and reported, not fatal
            failed += 1
    return deleted, failed


def _push(url: str, status: str, msg: str, ping_ms: int | None) -> None:
    q = {"status": status, "msg": msg[:250]}
    if ping_ms is not None:
        q["ping"] = str(ping_ms)
    with urllib.request.urlopen(f"{url}?{urllib.parse.urlencode(q)}", timeout=20) as resp:
        body = resp.read().decode("utf-8", errors="replace")
    if '"ok":true' not in body.replace(" ", ""):
        raise RuntimeError(f"Kuma answered {body[:120]}")


def _log(line: str) -> None:
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    full = f"{stamp} {line}"
    print(full, flush=True)
    if not LOG:
        return
    try:
        p = Path(LOG)
        lines = p.read_text(encoding="utf-8").splitlines() if p.exists() else []
        lines = (lines + [full])[-LOG_LINES:]
        p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    except OSError as e:
        print(f"(log not writable: {e})", file=sys.stderr)


def probe(mcp: MCP) -> tuple:
    """(ok, message, seconds_to_land)."""
    name = NAME_PREFIX + datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    t0 = time.monotonic()
    mcp.call("add_memory", {"name": name, "episode_body": BODY, "group_id": GROUP,
                            "source": "text", "source_description": SOURCE_DESC})
    deadline = t0 + TIMEOUT_S
    while True:
        if any(e.get("name") == name for e in _canaries(mcp)):
            secs = int(time.monotonic() - t0)
            break
        if time.monotonic() >= deadline:
            return False, f"not landed within {TIMEOUT_S}s (queued but not in graph '{GROUP}')", None
        time.sleep(POLL_S)
    deleted, failed = _cleanup(mcp, keep_name=name)
    extra = f"; cleanup FAILED for {failed}" if failed else ""
    return True, f"landed in {secs}s; {deleted} old canary episode(s) deleted{extra}", secs


def main() -> int:
    ap = argparse.ArgumentParser(description="End-to-end write canary with Kuma push.")
    ap.add_argument("--no-push", action="store_true", help="do not push to Kuma")
    ap.add_argument("--cleanup-only", action="store_true",
                    help="only delete old canary episodes (keeps the newest CANARY_KEEP)")
    a = ap.parse_args()

    if not GROUP.startswith("_"):
        _log(f"✗ config: CANARY_GROUP={GROUP!r} must start with '_' (search fan-out exclusion)")
        return 2
    token = _token()
    if not token:
        _log("✗ config: no MCP_TOKEN (env, MCP_TOKEN_FILE, $MEMORY_DIR/.env.active or .env)")
        return 2
    pushes = [] if a.no_push else _push_urls()

    mcp = MCP(MCP_URL, token)
    try:
        mcp.initialize()
        if a.cleanup_only:
            deleted, failed = _cleanup(mcp)
            _log(f"· cleanup-only: {deleted} deleted, {failed} failed")
            return 1 if failed else 0
        ok, msg, secs = probe(mcp)
    except urllib.error.HTTPError as e:
        ok, msg, secs = False, f"HTTP {e.code} from {MCP_URL}", None
    except Exception as e:  # noqa: BLE001 — any failure is a red canary, never a crash
        ok, msg, secs = False, f"{type(e).__name__}: {e}", None

    _log(f"{'✓' if ok else '✗'} canary {GROUP}: {msg}")
    if not pushes:
        if not a.no_push:
            _log("· no Kuma push URL configured (KUMA_PUSH_URL / kuma-canary.url) — not pushed")
        return 0 if ok else 1
    push_failed = 0
    for url in pushes:
        host = urllib.parse.urlsplit(url).netloc  # the push token stays out of the log
        try:
            _push(url, "up" if ok else "down", msg, secs * 1000 if secs is not None else None)
        except Exception as e:  # noqa: BLE001 — one dead Kuma must not starve the other
            push_failed += 1
            _log(f"✗ Kuma push to {host} failed: {type(e).__name__}: {e}")
    if not ok:
        return 1
    return 3 if push_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
