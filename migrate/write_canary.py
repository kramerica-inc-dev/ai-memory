#!/usr/bin/env python3
"""
write_canary.py — end-to-end write probe for the memory service, with an Uptime Kuma push.

Every check the deployment had before this one looked at a component (container health,
graph invariants, queue length). None of them proved that an add_memory call actually
becomes an episode in the graph, and the write path failed silently for weeks more than
once while every component looked fine.

Each run decides between three outcomes, cheapest first:

  DOWN (no write) — read-only pre-checks on the durable queue in Redis:
     * a dead-letter in `aimem:dead` newer than the lookback window (default the window
       below + 15 min, so consecutive runs overlap and none is missed). Stateless: the
       stream entry id carries its arrival time. Older dead-letters do not turn the canary
       red again — reconcile reports a non-empty dead-letter stream every day anyway;
     * a hung queue: backlog in `aimem:queue` while the consumer heartbeat
       (`aimem:heartbeat:consumer`) is missing or older than CANARY_STALL_S;
     * Redis itself unreachable or answering with an error. Never a reason for `up`.
  UP, PASSIVE (no write) — at least one real episode landed in the last CANARY_WINDOW_S
     in a graph outside the `_*` groups, the consumer heartbeat is fresh, and the MCP
     endpoint answers an `initialize`. Source: `created_at` of Episodic nodes, read with
     GRAPH.RO_QUERY. graphiti-core writes the Episodic node only after extraction and
     embedding succeeded, so an episode that ends in the dead-letter never has one.
  ACTIVE (one write) — in every other case, the full probe:
     1. add_memory of a FIXED test episode into a dedicated group (default `_canary`),
        through the same HTTP endpoint and bearer auth the clients use;
     2. polls get_episodes until that episode has landed (queue → sanitizer → extraction
        LLM → embedder → graph), up to CANARY_TIMEOUT_S;
     3. deletes older canary episodes, keeping the newest CANARY_KEEP.

The outcome goes to one or more Uptime Kuma push monitors: status=up (with the landing
time as `ping` on an active run), or status=down with the reason. When the probe does not
run at all (host down, scheduler broken), the missing push turns the monitor red by
itself. Push to a Kuma on another site as well: a Kuma that shares a host or site with the
probe goes dark together with it and then reports nothing.

Cost: only the active path calls the extraction model. On a day with regular sessions
most runs are passive; active runs fall in quiet stretches (nights, weekends).

The episode body is constant and only the name carries the timestamp: the queue's
idempotency key includes the name, so every active run is a real write, while extraction
keeps resolving to the same handful of entities — the canary graph does not grow with
runs. Graphs named `_*` are excluded from the group-less search fan-out
(patch-mcp-search-tools.py), so ordinary sessions do not see canary facts.

Runs on the host that runs the stack: the MCP endpoint over HTTP, Redis through the local
docker (`docker exec <falkordb> redis-cli`). Stdlib only, python 3.8+. The pre-checks and
the passive check only read (XLEN, XREVRANGE, GET, GRAPH.LIST, GRAPH.RO_QUERY); the
Redis password goes to the container through the environment, never on a command line.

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
  CANARY_WINDOW_S    passive window, default 10800 (3 h; keep it equal to the timer interval)
  CANARY_DEAD_LOOKBACK_S  dead-letter lookback, default CANARY_WINDOW_S + 900
  CANARY_STALL_S     max consumer-heartbeat age, default 900: older with a backlog = hung
                     queue (down); older without a backlog = no passive verdict (active)
  CANARY_PUSH_HOSTNAME  when set, push only if the hostname equals it — a cloned host
                     (trial container) then never reports to the production monitors
  DOCKER             docker binary (default `docker`)
  FALKOR_SVC         FalkorDB container (default ai-memory-falkordb-1)
  FALKORDB_PASSWORD  Redis password; else read from $MEMORY_DIR/.env.active, then .env;
                     none = rely on the container's own REDISCLI_AUTH

Exit codes: 0 = up (landed, or passive) · 1 = down (pre-check, not landed, tool call
failed) · 2 = configuration error (no token, bad group) · 3 = up but at least one Kuma
push failed · 4 = --dry-run only: an active write would be needed.

Usage:
  python3 migrate/write_canary.py [--no-push] [--active] [--cleanup-only]
  python3 migrate/write_canary.py --dry-run   # pre-checks + passive check; never writes
                                              # the graph or the log file, never pushes
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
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
WINDOW_S = int(os.environ.get("CANARY_WINDOW_S", "10800"))
DEAD_LOOKBACK_S = int(os.environ.get("CANARY_DEAD_LOOKBACK_S", str(WINDOW_S + 900)))
STALL_S = int(os.environ.get("CANARY_STALL_S", "900"))
PUSH_HOSTNAME = os.environ.get("CANARY_PUSH_HOSTNAME", "")
DOCKER = os.environ.get("DOCKER", "docker")
FALKOR_SVC = os.environ.get("FALKOR_SVC", "ai-memory-falkordb-1")
REDIS_TIMEOUT_S = 30

QUEUE_STREAM = "aimem:queue"
DEAD_STREAM = "aimem:dead"
HEARTBEAT = "aimem:heartbeat:consumer"
# Split so that redis-cli echoing the column header can never match the sentinel itself.
EP_SENTINEL = "AIMEMEP|"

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


class RedisError(RuntimeError):
    """Redis could not be read. Always a red canary, never a reason to skip a check."""


def _falkor_password() -> str:
    if os.environ.get("FALKORDB_PASSWORD"):
        return os.environ["FALKORDB_PASSWORD"]
    for fname in (".env.active", ".env"):
        val = _read_kv(Path(MEMORY_DIR, fname), "FALKORDB_PASSWORD")
        if val:
            return val
    return ""


_REDIS_ERR = ("ERR", "NOAUTH", "WRONGPASS", "WRONGTYPE", "NOPERM", "LOADING", "BUSY",
              "MISCONF", "Could not connect", "Error:")


def _redis(*args: str) -> str:
    """One read-only redis-cli call in the FalkorDB container → its raw output.
    Raises RedisError on anything that is not a normal reply: redis-cli exits 0 on an
    error reply, so the reply text is checked as well."""
    cmd = shlex.split(DOCKER) + ["exec"]
    env = dict(os.environ)
    pw = _falkor_password()
    if pw:  # `-e NAME` without a value: docker copies it from its own environment
        cmd += ["-e", "REDISCLI_AUTH"]
        env["REDISCLI_AUTH"] = pw
    cmd += [FALKOR_SVC, "redis-cli", "--raw", *args]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=REDIS_TIMEOUT_S, env=env)
    except subprocess.TimeoutExpired:
        raise RedisError(f"redis {args[0]}: no answer within {REDIS_TIMEOUT_S}s") from None
    except OSError as e:
        raise RedisError(f"redis {args[0]}: {type(e).__name__}: {e}") from None
    out = p.stdout
    first = out.strip().splitlines()[0].strip() if out.strip() else ""
    if p.returncode != 0 or first.startswith(_REDIS_ERR):
        detail = " ".join((first or p.stderr.strip() or f"rc={p.returncode}").split())[:160]
        raise RedisError(f"redis {args[0]}: {detail}")
    return out


def _redis_int(*args: str) -> int:
    out = _redis(*args).strip()
    if not re.fullmatch(r"\d+", out):
        raise RedisError(f"redis {args[0]}: unexpected reply {out[:60]!r}")
    return int(out)


def _parse_ts(s: str):
    try:
        dt = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _stamp(dt) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")


def _heartbeat(now) -> tuple:
    """(age_s or None when absent/unreadable, state)."""
    raw = _redis("GET", HEARTBEAT).strip()
    if not raw:
        return None, "absent"
    try:
        hb = json.loads(raw)
        ts = _parse_ts(str(hb["ts"]))
    except (ValueError, KeyError, TypeError):
        return None, "unreadable"
    if ts is None:
        return None, "unreadable"
    return max(0, int((now - ts).total_seconds())), str(hb.get("state", "?"))


def precheck(now) -> tuple:
    """Read-only queue checks → (down_reason or '', heartbeat_age_s or None, state)."""
    dead = _redis_int("XLEN", DEAD_STREAM)
    if dead:
        newest = _redis("XREVRANGE", DEAD_STREAM, "+", "-", "COUNT", "1").strip().splitlines()
        m = re.fullmatch(r"(\d+)-\d+", newest[0].strip()) if newest else None
        if not m:
            raise RedisError(f"redis XREVRANGE {DEAD_STREAM}: unexpected reply")
        at = datetime.fromtimestamp(int(m.group(1)) / 1000.0, tz=timezone.utc)
        if (now - at).total_seconds() <= DEAD_LOOKBACK_S:
            return (f"dead-letter: {dead} entr{'y' if dead == 1 else 'ies'} in {DEAD_STREAM}, "
                    f"newest at {_stamp(at)} (within {DEAD_LOOKBACK_S // 60} min)"), None, ""
    backlog = _redis_int("XLEN", QUEUE_STREAM)
    age, state = _heartbeat(now)
    if backlog and (age is None or age > STALL_S):
        hb = f"heartbeat {state}" if age is None else f"heartbeat {age}s old ({state})"
        return (f"queue hung: backlog {backlog} in {QUEUE_STREAM}, consumer {hb} "
                f"(> {STALL_S}s)"), age, state
    return "", age, state


def passive_check(now) -> tuple:
    """Episodes that landed in the window outside the `_*` groups → (count, newest dt)."""
    since = now - timedelta(seconds=WINDOW_S)
    # created_at is an ISO-8601 UTC string; the string filter is coarse (cheap), the exact
    # cut is made below on the parsed value.
    q = ("MATCH (e:Episodic) WHERE e.created_at >= '" + since.strftime("%Y-%m-%dT%H:%M:%S")
         + "' RETURN 'AIMEM' + 'EP|' + toString(e.created_at) + '|' + "
         "coalesce(e.group_id, '')")
    count, newest = 0, None
    graphs = [g.strip() for g in _redis("GRAPH.LIST").splitlines() if g.strip()]
    for g in graphs:
        if g.startswith("_"):
            continue
        out = _redis("GRAPH.RO_QUERY", g, q)
        if "Query internal execution time" not in out:
            if "empty key" in out:  # graph deleted between LIST and QUERY
                continue
            raise RedisError(f"redis GRAPH.RO_QUERY on a graph: unexpected reply "
                             f"{' '.join(out.split())[:80]!r}")
        for line in out.splitlines():
            i = line.find(EP_SENTINEL)
            if i < 0:
                continue
            ts_s, _, grp = line[i + len(EP_SENTINEL):].strip().partition("|")
            ts = _parse_ts(ts_s)
            if ts is None or ts < since or grp.startswith("_"):
                continue
            count += 1
            newest = ts if newest is None or ts > newest else newest
    return count, newest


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


def decide(mcp: MCP, active: bool, dry_run: bool) -> tuple:
    """(verdict, message, seconds_to_land); verdict is up|down|active-needed.
    Raises on any failure; main() turns that into a red canary."""
    now = datetime.now(timezone.utc)
    down, hb_age, hb_state = precheck(now)
    if down:
        return "down", down, None
    if not active:
        count, newest = passive_check(now)
        if count and hb_age is not None and hb_age <= STALL_S:
            mcp.initialize()  # proves the endpoint answers; no write
            return "up", (f"passive: {count} episode(s) processed in the last "
                          f"{WINDOW_S // 60} min, newest at {_stamp(newest)}"), None
        why = ("no episode outside _* groups in the last " f"{WINDOW_S // 60} min" if not count
               else f"consumer heartbeat {hb_state if hb_age is None else f'{hb_age}s old'}")
        _log(f"· passive check: {why} → active probe")
    else:
        _log("· --active: passive check skipped")
    if dry_run:
        return "active-needed", "dry run: an active write probe would run now", None
    mcp.initialize()
    ok, msg, secs = probe(mcp)
    return ("up" if ok else "down"), msg, secs


def main() -> int:
    global LOG
    ap = argparse.ArgumentParser(description="End-to-end write canary with Kuma push.")
    ap.add_argument("--no-push", action="store_true", help="do not push to Kuma")
    ap.add_argument("--active", action="store_true",
                    help="skip the passive shortcut: always write the test episode")
    ap.add_argument("--dry-run", action="store_true",
                    help="pre-checks and passive check only: never add_memory/delete, "
                         "never push, no log file; exit 4 = an active write would be needed")
    ap.add_argument("--cleanup-only", action="store_true",
                    help="only delete old canary episodes (keeps the newest CANARY_KEEP)")
    a = ap.parse_args()
    if a.dry_run:
        LOG = ""

    if not GROUP.startswith("_"):
        _log(f"✗ config: CANARY_GROUP={GROUP!r} must start with '_' (search fan-out exclusion)")
        return 2
    token = _token()
    if not token:
        _log("✗ config: no MCP_TOKEN (env, MCP_TOKEN_FILE, $MEMORY_DIR/.env.active or .env)")
        return 2
    pushes = [] if (a.no_push or a.dry_run) else _push_urls()
    host = socket.gethostname()
    if pushes and PUSH_HOSTNAME and host != PUSH_HOSTNAME:
        _log(f"· host {host!r} is not CANARY_PUSH_HOSTNAME={PUSH_HOSTNAME!r} — not pushed")
        pushes, a.no_push = [], True

    mcp = MCP(MCP_URL, token)
    try:
        if a.cleanup_only:
            mcp.initialize()
            deleted, failed = _cleanup(mcp)
            _log(f"· cleanup-only: {deleted} deleted, {failed} failed")
            return 1 if failed else 0
        verdict, msg, secs = decide(mcp, a.active, a.dry_run)
    except urllib.error.HTTPError as e:
        verdict, msg, secs = "down", f"HTTP {e.code} from {MCP_URL}", None
    except Exception as e:  # noqa: BLE001 — any failure is a red canary, never a crash
        verdict, msg, secs = "down", f"{type(e).__name__}: {e}", None

    mark = {"up": "✓", "down": "✗"}.get(verdict, "·")
    _log(f"{mark} canary {GROUP}: {msg}" + (" [dry run]" if a.dry_run else ""))
    if verdict == "active-needed":
        return 4
    ok = verdict == "up"
    if not pushes:
        if not a.no_push and not a.dry_run:
            _log("· no Kuma push URL configured (KUMA_PUSH_URL / kuma-canary.url) — not pushed")
        return 0 if ok else 1
    push_failed = 0
    for url in pushes:
        netloc = urllib.parse.urlsplit(url).netloc  # the push token stays out of the log
        try:
            _push(url, "up" if ok else "down", msg, secs * 1000 if secs is not None else None)
        except Exception as e:  # noqa: BLE001 — one dead Kuma must not starve the other
            push_failed += 1
            _log(f"✗ Kuma push to {netloc} failed: {type(e).__name__}: {e}")
    if not ok:
        return 1
    return 3 if push_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
