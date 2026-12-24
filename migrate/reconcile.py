#!/usr/bin/env python3
"""
reconcile.py — level-triggered self-heal checks for the knowledge-graph memory.

The write path can drop or misplace work (in-memory queue, provider rate limits,
upstream bugs). Instead of trusting every write, this reconciler checks the graphs
against their invariants and repairs what is safe to repair — the k8s-controller
pattern: observe → diff → converge. Run it periodically (cron) or after incidents.

Checks per namespace (groups come from config/mapping.yaml):
  1. foreign episodes  — e.group_id != the graph they live in. CRITICAL: cross-group
     leakage should be impossible with the queue lock (patch-queue-lock.py); a nonzero
     count means the lock regressed or an unpatched writer is active.
  2. orphaned entities — Entity nodes without any incoming MENTIONS edge (debris from
     deleted episodes / failed extractions). Safe to remove: --fix sweeps them.
  3. pending embeddings — nodes flagged embedding_pending=true (deferred-embedding
     fallback wrote them without vectors). Reported so the backlog is visible.

Global:
  4. embedding-space drift — the `aimem:embedding_space` marker (written by
     memctl switch/reindex) vs the live embedder env. CRITICAL on mismatch: stored
     vectors are invalid for the live embedder; searches will silently degrade.
  5. dead-letter depth — episodes parked in `aimem:dead` after exhausting their
     retries (durable queue). They are safe but INERT until an operator inspects
     and replays them. An entry is a finding while it is FRESH (its `failed_at` less
     than DEAD_LETTER_REVIEW_AFTER_H, default 24h, ago); after that it is reported on a
     `REVIEW dead-letter:` line with count and reasons and no longer counts in the exit
     code. One refused episode used to keep a daily monitor red for as long as nobody
     replayed it (2026-12-14 .. 12-24), which hid the CRITICAL that arrived on top of it.
     Daily runs 24h apart see every new entry as fresh exactly once. An entry whose age
     cannot be read (no failed_at, no parseable stream id, or the server-side read failed)
     stays a finding: never green on what could not be observed.
  6. queue backlog — `aimem:queue` length above QUEUE_BACKLOG_WARN (default 50)
     means the consumer is stalled or the provider is degraded. Next to it, stalled
     deliveries: an entry in the consumer group's pending list (delivered, never acked)
     idle for more than QUEUE_PENDING_STALE_S (default 3600) is a finding, `STALLED n` in
     the summary. The consumer claims such entries back after 30 min; one that is still
     pending an hour later means that reclaim is not running. On 2026-12-02 .. 12-24 one
     such entry sat there for 22 days, visible only as backlog=1, and kept --fix (the
     orphan sweep) suppressed the whole time. Read through XPENDING inside a Lua script:
     ids and idle times only, never episode content. A read that fails is a finding too.
  7. reachability — FalkorDB must answer PING; an unreachable DB is CRITICAL
     (a monitoring run that cannot observe anything must not report green).
  8. sanitizer reachability — the hygiene gate on the MCP write path is FAIL-CLOSED:
     while the sanitizer is down every add_memory exhausts its retries and parks in
     `aimem:dead`, so writing stops completely. The probe POSTs to /api/sanitize from
     INSIDE the MCP container using that container's own SANITIZER_URL, so it crosses
     exactly the hops the write path crosses (mcp → proxy → sanitizer); probing the
     upstream host directly would stay green while the first hop is broken. CRITICAL
     on a non-2xx/timeout.
  9. throughput — the newest Episodic node across all namespaces, next to the arrival
     time of the newest queue entry (XINFO STREAM last-generated-id, which survives the
     entry being consumed). The graphs only show what LANDED; the queue's high-water mark
     shows what was SENT. Together they separate the two silences: nothing sent for as
     long as nothing landed is a client-side quiet period (2026-09-24 .. 10-09: 14.7d
     without a single add_memory call, the path itself intact), while entries that
     arrived but never landed anywhere is a broken write path. Graphs outside the
     mapping (test/canary) count as proof of a working path when they received the
     newest landing.
 10. container liveness — the MCP container must be running AND healthy, its log stream
     must still flow, and its health probes must not pile up. The only check here that looks
     at the process itself instead of at what it wrote: on 2026-10-07 22:05 CEST the Synology
     `db` log driver wedged after a large `docker logs` read, every line was lost from then
     on while the container stayed healthy and every graph invariant held, until the pipes
     between the process and the daemon filled (2026-10-10 09:35) and the server blocked on
     a write — healthchecks dead, MCP 502, add_memory lost. A silent log window is the
     2.5-day warning that preceded that outage; a hung `docker logs`/`docker inspect` on this
     one container while `docker ps` works is the daemon-side signature of the same wedge.
     Unhealthy/not running = CRITICAL (every add_memory fails); silent/hung stream and
     piled-up probes = findings.

Artifact-level reconciliation (ledger vs landed chunks) lives in verify_index.py —
run that alongside this when artifact completeness matters.
For scheduling, reconcile-cron.sh wraps this with logging + a DSM notification.

Exit codes: 0 = clean (REVIEW lines possible) · 1 = findings (fixable/informational) ·
2 = critical.

Last line before the verdict, when anything was flagged: `→ summary: critical=… | findings=…
| review=…` — short, fixed labels per check (never graph content, URLs or error text), for a
scheduler that forwards one line to a monitor (reconcile-cron.sh → Uptime Kuma).

Config (env, or memctl.conf next to the repo root via mapping_config.apply_conf):
  MEMORY_HOST  SSH target "user@host"; empty = local docker.
  MEMORY_DIR   Dir holding .env on the target (default: /opt/ai-memory).
  DOCKER       Docker binary on the target (default: docker).
  FALKOR_SVC   FalkorDB container name (default: ai-memory-falkordb-1).
  MCP_SVC      graphiti-mcp container name (default: ai-memory-graphiti-mcp-1).
  DEAD_LETTER_REVIEW_AFTER_H  age (hours, on failed_at) after which a dead-letter entry
               moves from finding to REVIEW (default: 24).

Usage:
  python3 migrate/reconcile.py            # report only
  python3 migrate/reconcile.py --fix      # also sweep orphaned entities
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mapping_config import load_mapping, apply_conf  # noqa: E402

apply_conf()

MEMORY_HOST = os.environ.get("MEMORY_HOST", "")
MEMORY_DIR = os.environ.get("MEMORY_DIR", "/opt/ai-memory")
DOCKER = os.environ.get("DOCKER", "docker")
FALKOR_SVC = os.environ.get("FALKOR_SVC", "ai-memory-falkordb-1")
MCP_SVC = os.environ.get("MCP_SVC", "ai-memory-graphiti-mcp-1")
SPACE_KEY = "aimem:embedding_space"
QUEUE_STREAM = "aimem:queue"
DEAD_STREAM = "aimem:dead"
WRITER_LOCK = "aimem:writer-lock"
HEARTBEAT = "aimem:heartbeat:consumer"
QUEUE_GROUP = "workers"
BACKLOG_WARN = int(os.environ.get("QUEUE_BACKLOG_WARN", "50"))
STALL_WARN = int(os.environ.get("CONSUMER_STALL_WARN", "600"))  # s; > worst-case episode
DEAD_REVIEW_AFTER_H = float(os.environ.get("DEAD_LETTER_REVIEW_AFTER_H", "24"))
# Twice the consumer's reclaim threshold (AIMEM_QUEUE_RECLAIM_IDLE_S, 1800 s).
PENDING_STALE_S = int(os.environ.get("QUEUE_PENDING_STALE_S", "3600"))
DL_SENTINEL = "AIMEMDL|"
# Server-side projection of the dead-letter stream to `id|failed_at|reason` per entry. The
# entries carry the full episode content, which can span lines and must not pass through
# here at all; Lua returns only the three short fields. The sentinel is built as
# "AIMEM".."DL|" so an echoed script could never match itself. Passed inside a
# SINGLE-quoted shell argument (bash -c / ssh), so it must not contain a single quote.
DEAD_LUA = (
    'local o={} '
    'for _,e in ipairs(redis.call("XRANGE",KEYS[1],"-","+","COUNT",10000)) do '
    'local f,a,r=e[2],"","" '
    'for i=1,#f,2 do '
    'if f[i]=="failed_at" then a=f[i+1] elseif f[i]=="reason" then r=f[i+1] end '
    'end '
    'o[#o+1]="AIMEM".."DL|"..e[1].."|"..a.."|"..r '
    'end '
    'return o'
)
PQ_SENTINEL = "AIMEMPQ|"
# Server-side projection of the queue's pending list: `OK` first (the read worked), then
# `id|idle-ms|deliveries` per entry idle longer than ARGV[2] ms. XPENDING returns metadata
# only; the script keeps it that way and makes "nothing pending" distinguishable from "read
# failed" (no OK line). A missing stream counts as nothing pending (the consumer recreates
# it). Same quoting constraints as DEAD_LUA.
PENDING_LUA = (
    'if redis.call("EXISTS",KEYS[1])==0 then return {"AIMEM".."PQ|OK"} end '
    'local r=redis.pcall("XPENDING",KEYS[1],ARGV[1],"IDLE",tonumber(ARGV[2]),"-","+",1000) '
    'if type(r)=="table" and r.err then return {"AIMEM".."PQ|ERR"} end '
    'local o={"AIMEM".."PQ|OK"} '
    'for _,e in ipairs(r) do '
    'o[#o+1]="AIMEM".."PQ|"..e[1].."|"..tostring(e[3]).."|"..tostring(e[4]) '
    'end '
    'return o'
)
TS_SENTINEL = "AIMEMTS|"
# Days without a single new episode in ANY namespace before that is reported. NOT a guessed
# number: measured over the created_at spread of the 887 episodes actually in the graphs
# (2026-07-07 .. 2026-08-02, all 7 namespaces) — median gap 0.08h, p90 0.53h, p95 1.1h, and
# the longest LEGITIMATE quiet stretch 5.1d (2026-07-15 .. 07-20, a holiday-shaped gap; 4
# calendar days with no episode at all). 7d clears that stretch with margin while still
# catching a stopped write path within a week — the 2026-08-02 sanitizer outage ran 16.6d
# unnoticed because nothing here looked at throughput at all.
STALE_WARN_D = float(os.environ.get("THROUGHPUT_STALE_WARN_DAYS", "7"))
# Grace between an entry ARRIVING in the queue and it LANDING somewhere before the gap is
# read as a broken path: an episode takes 1-4 min end to end (sanitizer, extraction, dedup);
# a dead-letter takes 5 attempts with backoff, up to ~15 min. 1h clears both with margin.
ENQUEUE_LAND_GRACE_S = int(os.environ.get("ENQUEUE_LAND_GRACE_S", "3600"))
# Check 10 — `docker logs --since` window. The image's healthcheck (curl /health every 10s)
# writes one access line per probe, so a running, healthy container emits >= 90 lines per
# 15 minutes on stdout alone; 0 lines in that window means the daemon stopped persisting
# this container's output. Widen it if the access log is ever silenced for /health.
MCP_LOG_WINDOW = os.environ.get("MCP_LOG_WINDOW", "15m")
# Health probes docker could not reap pile up inside the container once the server stops
# answering (375 in a row on 2026-10-10, each a live curl); more than a few concurrent
# probes = the server is not answering, whatever the health status says right now.
MCP_PROBE_PILEUP = int(os.environ.get("MCP_PROBE_PILEUP", "3"))
# Probe program, run INSIDE the MCP container so it inherits the write path's own
# SANITIZER_URL/SANITIZER_DEPTH. It is passed to `python -c` inside a SINGLE-quoted shell
# argument that must survive both `bash -c` and ssh, so the source must not contain a single
# quote. Output contract: PROBE|<ok|off|bad|fail>|<url>|<detail>.
PROBE_SRC = "\n".join((
    "import json,os,sys,time,urllib.request",
    "u=os.environ.get(\"SANITIZER_URL\",\"\").rstrip(\"/\")",
    "d=os.environ.get(\"SANITIZER_DEPTH\",\"quick\")",
    "if not u:",
    "    print(\"PROBE|off||SANITIZER_URL empty\")",
    "    sys.exit(0)",
    "t=time.time()",
    "try:",
    "    rq=urllib.request.Request(u+\"/api/sanitize\",data=json.dumps("
    "{\"text\":\"reconcile sanitizer probe\",\"depth\":d}).encode(\"utf-8\"),"
    "headers={\"Content-Type\":\"application/json\"},method=\"POST\")",
    "    with urllib.request.urlopen(rq,timeout=20) as r:",
    "        body=json.loads(r.read().decode(\"utf-8\"))",
    "        code=r.getcode()",
    "    ms=int((time.time()-t)*1000)",
    "    if \"sanitized\" in body:",
    "        print(\"PROBE|ok|%s|HTTP %s in %dms, depth=%s\"%(u,code,ms,d))",
    "    else:",
    "        print(\"PROBE|bad|%s|HTTP %s in %dms, response has no sanitized field\""
    "%(u,code,ms))",
    "except Exception as e:",
    "    ms=int((time.time()-t)*1000)",
    "    print(\"PROBE|fail|%s|%s: %s (after %dms)\"%(u,type(e).__name__,"
    "\" \".join(str(e).split()).replace(\"|\",\"/\")[:120],ms))",
))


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


def _graph_count(graph: str, query: str) -> int | None:
    """Run a RETURN count(...) query; None when the graph/query is unavailable."""
    out = _redis(f'GRAPH.QUERY {graph} "{query}"')
    for line in out.splitlines():
        if re.fullmatch(r"\d+", line.strip()):
            return int(line.strip())
    return None


_MCP_ENV: dict[str, str] | None = None


def _mcp_env() -> dict[str, str]:
    """Environment of the live MCP container — the write path's OWN view of its config.
    Cached: the embedder check and the sanitizer probe both read from it."""
    global _MCP_ENV
    if _MCP_ENV is None:
        _MCP_ENV = {}
        for line in _onhost(f"{DOCKER} exec {MCP_SVC} printenv 2>/dev/null").splitlines():
            key, sep, val = line.partition("=")
            if sep and key not in _MCP_ENV:
                _MCP_ENV[key] = val
    return _MCP_ENV


def _live_embedder() -> str:
    env = _mcp_env()
    model, dims = env.get("EMBEDDER_MODEL", ""), env.get("EMBEDDER_DIMENSIONS", "")
    return f"{model}/{dims}" if model and dims else ""


def _parse_ts(s: str) -> datetime | None:
    """ISO-8601 (with or without Z/offset) or epoch seconds/millis → aware UTC datetime."""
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


def _dead_letter_entries() -> list[tuple[str, str, str]] | None:
    """(stream id, failed_at, reason) per dead-letter entry; None when the read failed."""
    out = _redis(f"EVAL '{DEAD_LUA}' 1 {DEAD_STREAM}")
    rows = []
    for line in out.splitlines():
        i = line.find(DL_SENTINEL)
        if i < 0:
            continue
        parts = line[i + len(DL_SENTINEL):].rstrip().split("|")
        if len(parts) >= 3:
            rows.append((parts[0], parts[1], parts[2]))
    return rows if rows else None


def _dead_letter_split(entries: list[tuple[str, str, str]], now: datetime,
                       review_after_h: float) -> tuple[Counter, Counter]:
    """Split dead-letter entries into (fresh, old) reason counters.

    Age is taken from failed_at; a missing/unparseable failed_at falls back to the stream id
    (epoch-ms of the XADD into the dead-letter, written in the same breath as failed_at).
    An entry whose age cannot be read at all counts as fresh.
    """
    fresh: Counter = Counter()
    old: Counter = Counter()
    for eid, failed_at, reason in entries:
        at = _parse_ts(failed_at)
        if at is None:
            ms = eid.split("-", 1)[0]
            at = (datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc)
                  if ms.isdigit() and int(ms) > 0 else None)
        tag = re.sub(r"[^a-z0-9_-]", "", (reason or "other").lower())[:20] or "other"
        if at is not None and (now - at).total_seconds() > review_after_h * 3600:
            old[tag] += 1
        else:
            fresh[tag] += 1
    return fresh, old


def _stalled_pending(min_idle_s: int) -> list[tuple[str, int, int]] | None:
    """(stream id, idle seconds, deliveries) per pending queue entry idle > min_idle_s;
    None when the read failed (no OK line from the script)."""
    out = _redis(f"EVAL '{PENDING_LUA}' 1 {QUEUE_STREAM} {QUEUE_GROUP} {int(min_idle_s) * 1000}")
    ok, rows = False, []
    for line in out.splitlines():
        i = line.find(PQ_SENTINEL)
        if i < 0:
            continue
        parts = line[i + len(PQ_SENTINEL):].rstrip().split("|")
        if parts == ["OK"]:
            ok = True
        elif len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
            rows.append((parts[0], int(parts[1]) // 1000, int(parts[2])))
    return rows if ok else None


def _reasons(c: Counter) -> str:
    return " ".join(f"{k}={v}" for k, v in sorted(c.items(), key=lambda kv: (-kv[1], kv[0])))


def _label(line: str) -> str:
    """Short, content-free label of a ✗ line: its upper-case head ("MCP NOT RUNNING")."""
    m = re.search(r"✗ ([A-Z][A-Z0-9 -]*[A-Z0-9])", line)
    return m.group(1) if m else "UNLABELLED"


def _sanitizer_probe() -> tuple[str, str, str]:
    """POST /api/sanitize from inside the MCP container → (status, url, detail).

    status: ok | off (gate disabled) | bad (2xx, wrong body) | fail (non-2xx/timeout) |
    unknown (the probe itself could not run — never reported as green).
    """
    # The app's own interpreter first; the bare names are a fallback for a rebased image.
    for py in ("/app/mcp/.venv/bin/python", "python3", "python"):
        out = _onhost(f"{DOCKER} exec {MCP_SVC} {py} -c '{PROBE_SRC}' 2>/dev/null", timeout=45)
        for line in out.splitlines():
            if line.startswith("PROBE|"):
                parts = line.split("|", 3)
                if len(parts) == 4:
                    return parts[1], parts[2], parts[3].strip()
    return ("unknown", _mcp_env().get("SANITIZER_URL", ""),
            f"no interpreter answered in {MCP_SVC}")


def _mcp_liveness() -> list[tuple[str, str]]:
    """Check 10 → [(severity, line)], severity in ok | finding | critical.

    Every docker call is bounded by `timeout`: on the wedged log driver of 2026-10-07..10
    `docker logs` and `docker inspect` of this ONE container hung forever while `docker ps`
    kept answering, so a hang is reported as a finding, never silently skipped.
    """
    out: list[tuple[str, str]] = []
    raw = _onhost(f"timeout 20 {DOCKER} inspect --format '{{{{json .State}}}}' {MCP_SVC} 2>/dev/null",
                  timeout=30)
    state: dict = {}
    for line in raw.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                state = json.loads(line)
            except ValueError:
                state = {}
            break
    if not state:
        out.append(("finding",
                    f"✗ MCP UNOBSERVABLE: `{DOCKER} inspect {MCP_SVC}` answered nothing within "
                    f"20s — a hung inspect on this one container while `docker ps` works is the "
                    f"daemon-side signature of a wedged log driver (2026-10-10): the container "
                    f"lock is held in Reset()->LogDriver.Close(); only a daemon restart frees it"))
        return out
    status = state.get("Status", "?")
    health = state.get("Health") or {}
    hstatus, streak = health.get("Status", "-"), health.get("FailingStreak", 0)
    if status != "running":
        out.append(("critical", f"✗ MCP NOT RUNNING: {MCP_SVC} state={status} — every add_memory "
                                f"and every search fails until it is started"))
        return out
    if hstatus not in ("healthy", "-"):
        out.append(("critical", f"✗ MCP UNHEALTHY: {MCP_SVC} health={hstatus} failing_streak="
                                f"{streak} — the server is not answering /health; add_memory "
                                f"fails (502 via caddy). On 2026-10-10 this meant a process "
                                f"blocked on a full stdout pipe: check `{DOCKER} top {MCP_SVC}` "
                                f"for piled-up curl probes and /proc/<pid>/task/*/wchan for "
                                f"pipe_wait before restarting anything"))
    else:
        out.append(("ok", f"✓ mcp container: {status}/{hstatus}"))

    # log stream — rc=124 is `timeout` killing a hung `docker logs`; 0 lines = silent.
    res = _onhost(
        f"o=$(timeout 60 {DOCKER} logs --since {MCP_LOG_WINDOW} {MCP_SVC} 2>&1); rc=$?; "
        f"printf 'LOGPROBE rc=%s lines=%s\\n' \"$rc\" \"$(printf '%s' \"$o\" | grep -c .)\"",
        timeout=80)
    m = re.search(r"LOGPROBE rc=(\d+) lines=(\d+)", res)
    if not m:
        out.append(("finding", f"✗ MCP LOG STREAM UNOBSERVED: the `{DOCKER} logs` probe itself "
                               f"did not run (ssh/host error) — not green until it does"))
    elif m.group(1) == "124":
        out.append(("finding", f"✗ MCP LOG STREAM HUNG: `{DOCKER} logs --since {MCP_LOG_WINDOW} "
                               f"{MCP_SVC}` gave no answer within 60s — the log driver of this "
                               f"container is wedged (2026-10-07..10 signature); lines are being "
                               f"lost NOW and the server blocks on write once the pipes fill "
                               f"(~8h at idle volume): recreate graphiti-mcp before that"))
    elif int(m.group(2)) == 0:
        out.append(("finding", f"✗ MCP LOG STREAM SILENT: 0 lines in the last {MCP_LOG_WINDOW} "
                               f"while the container is running and the healthcheck probes every "
                               f"10s — the daemon stopped persisting this container's output "
                               f"(2026-10-07 22:05 .. 10-10 12:37 looked exactly like this): "
                               f"lines are being lost NOW and the server blocks on write once "
                               f"the pipes fill (~8h at idle volume): recreate graphiti-mcp"))
    else:
        out.append(("ok", f"✓ mcp log stream: {m.group(2)} lines in the last {MCP_LOG_WINDOW}"))

    # health-probe pile-up — docker does not reap a curl that outlives the probe timeout.
    top = _onhost(f"timeout 20 {DOCKER} top {MCP_SVC} -eo pid,args 2>/dev/null", timeout=30)
    probes = sum(1 for ln in top.splitlines()[1:]
                 if ln.split(None, 1)[-1].lstrip().startswith("curl "))
    if probes > MCP_PROBE_PILEUP:
        out.append(("finding", f"✗ MCP HEALTH PROBES PILING UP: {probes} concurrent curl probes "
                               f"inside {MCP_SVC} (> {MCP_PROBE_PILEUP}) — the server is not "
                               f"answering /health in time; see the UNHEALTHY note above"))
    return out


def _newest_episode(groups: list[str]) -> tuple[datetime | None, str]:
    """Newest Episodic node over ALL namespaces → (timestamp, group)."""
    # Sentinel split as 'AIMEM' + 'TS|' for the same reason as in invalidation_digest.py:
    # redis-cli echoes the column header, so a contiguous sentinel could match itself.
    q = ("MATCH (e:Episodic) WHERE e.created_at IS NOT NULL "
         "RETURN 'AIMEM' + 'TS|' + toString(e.created_at) AS ts ORDER BY ts DESC LIMIT 1")
    best: tuple[datetime | None, str] = (None, "")
    for g in groups:
        for line in _redis(f'GRAPH.QUERY {g} "{q}"').splitlines():
            i = line.find(TS_SENTINEL)
            if i < 0:
                continue
            ts = _parse_ts(line[i + len(TS_SENTINEL):].rstrip().rstrip('"'))
            if ts and (best[0] is None or ts > best[0]):
                best = (ts, g)
            break
    return best


def _last_enqueue() -> datetime | None:
    """Arrival time of the newest entry ever added to the queue stream → aware UTC datetime.

    Read from XINFO STREAM's last-generated-id (<epoch-ms>-<seq>): the stream keeps that
    high-water mark after the entry is consumed (the consumer XACKs and XDELs every entry,
    so XLEN is 0 almost always), which makes it the only durable trace of the last
    add_memory/enqueue call. A DEL of the whole stream (memctl wipe) resets it to 0-0 → None.
    """
    lines = [ln.strip() for ln in _redis(f"XINFO STREAM {QUEUE_STREAM}").splitlines()]
    for i, ln in enumerate(lines):
        if ln == "last-generated-id" and i + 1 < len(lines):
            ms = lines[i + 1].split("-", 1)[0]
            if ms.isdigit() and int(ms) > 0:
                return datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc)
            return None
    return None


def _all_graphs() -> list[str]:
    """Every graph FalkorDB holds — mapped namespaces, test/canary graphs and strays alike."""
    return [ln.strip() for ln in _redis("GRAPH.LIST").splitlines()
            if ln.strip() and not ln.startswith("(")]


def main(argv) -> int:
    ap = argparse.ArgumentParser(description="Self-heal checks for the memory graphs.")
    ap.add_argument("--fix", action="store_true", help="sweep orphaned entities")
    a = ap.parse_args(argv)

    groups = load_mapping().groups
    findings = 0
    critical = 0
    crit_l: list[str] = []   # short labels for the summary line — never graph content
    find_l: list[str] = []
    review_l: list[str] = []

    if "PONG" not in _redis("PING"):
        print("✗ CRITICAL: FalkorDB unreachable (no PONG) — nothing can be verified")
        print("→ summary: critical=FalkorDB UNREACHABLE")
        return 2

    # An active ingest (writer lock held, or a nonzero backlog) means entities can exist
    # mid-extraction WITHOUT their MENTIONS edge yet — they look like orphans but aren't.
    # Suppress --fix then, so a scheduled reconcile never deletes in-flight work.
    writer = _redis(f"GET {WRITER_LOCK}").strip()
    q0 = _redis(f"XLEN {QUEUE_STREAM}").strip()
    backlog0 = int(q0) if q0.isdigit() else 0
    drain_active = bool(writer) or backlog0 > 0
    fix = a.fix and not drain_active
    if a.fix and not fix:
        print(f"  · --fix SUPPRESSED: ingest active (writer-lock={writer or '-'}, "
              f"backlog={backlog0}) — orphan sweep would delete mid-extraction entities")

    print("▸ reconcile — invariants per namespace")
    for g in groups:
        foreign = _graph_count(
            g, f"MATCH (e:Episodic) WHERE e.group_id IS NOT NULL AND e.group_id <> \\\"{g}\\\" RETURN count(e)")
        orphans = _graph_count(g, "MATCH (n:Entity) WHERE NOT (n)<-[:MENTIONS]-() RETURN count(n)")
        pending = _graph_count(g, "MATCH (n) WHERE n.embedding_pending = true RETURN count(n)")
        line = f"  {g:<14} foreign={foreign if foreign is not None else '?'}  " \
               f"orphans={orphans if orphans is not None else '?'}  " \
               f"pending={pending if pending is not None else '?'}"
        if foreign:
            line += "   ✗ CROSS-GROUP LEAK — queue lock regressed or unpatched writer active"
            critical += 1
            crit_l.append(f"CROSS-GROUP LEAK {g}")
        if orphans:
            findings += 1
            find_l.append(f"orphans {g}={orphans}")
            if fix:
                _redis(f'GRAPH.QUERY {g} "MATCH (n:Entity) WHERE NOT (n)<-[:MENTIONS]-() DETACH DELETE n"')
                line += f"   → swept {orphans} orphans"
        if pending:
            findings += 1
            find_l.append(f"pending embeddings {g}={pending}")
        print(line)

    # write-path health (durable queue) — surface parked/stalled work early
    dead_raw = _redis(f"XLEN {DEAD_STREAM}").strip()
    queue_raw = _redis(f"XLEN {QUEUE_STREAM}").strip()
    dead = int(dead_raw) if dead_raw.isdigit() else None
    queued = int(queue_raw) if queue_raw.isdigit() else None
    print(f"  queue: backlog={queued if queued is not None else '?'}  "
          f"dead-letter={dead if dead is not None else '?'}")

    # consumer heartbeat — a stall is a stale ts, distinct from a legitimately slow episode
    hb_raw = _redis(f"GET {HEARTBEAT}").strip()
    if hb_raw:
        try:
            hb = json.loads(hb_raw)
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(hb["ts"])).total_seconds()
            print(f"  consumer: state={hb.get('state','?')} processed={hb.get('count','?')} "
                  f"heartbeat_age={int(age)}s")
            if hb.get("state") == "processing" and age > STALL_WARN:
                print(f"  ✗ STALL: consumer stuck 'processing' for {int(age)}s (> {STALL_WARN}s) "
                      f"— check the graphiti-mcp logs")
                findings += 1
                find_l.append("STALL consumer")
        except Exception:  # noqa: BLE001
            pass

    # hygiene gate — the sanitizer sits IN the MCP write path and is fail-closed, so while
    # it is down every add_memory quietly turns into a dead-letter instead of a graph write.
    san_state, san_url, san_detail = _sanitizer_probe()
    if san_state == "ok":
        print(f"  ✓ sanitizer reachable ({san_url}/api/sanitize — {san_detail})")
    elif san_state == "off":
        print("  · hygiene gate OFF: SANITIZER_URL empty in the MCP container — episodes are "
              "ingested UNSANITIZED (secrets/PII reach the extraction LLM and the graph)")
        findings += 1
        find_l.append("hygiene gate OFF")
    elif san_state == "unknown":
        print(f"  ✗ SANITIZER UNOBSERVED: {san_detail} — the gate's state is unknown, which "
              f"must not read as green (see check 8)")
        findings += 1
        find_l.append("SANITIZER UNOBSERVED")
    else:
        print(f"  ✗ SANITIZER {'BROKEN' if san_state == 'bad' else 'UNREACHABLE'}: "
              f"{san_url}/api/sanitize — {san_detail} — the write path is fail-closed, so "
              f"every add_memory exhausts its retries and parks in {DEAD_STREAM}")
        critical += 1
        crit_l.append("SANITIZER BROKEN" if san_state == "bad" else "SANITIZER UNREACHABLE")

    # container liveness — the process itself, not what it wrote: every invariant above held
    # for the 2.5 days the log driver was wedged (2026-10-07..10) and the MCP then went 502.
    for sev, line in _mcp_liveness():
        print(f"  {line}")
        if sev == "critical":
            critical += 1
            crit_l.append(_label(line))
        elif sev == "finding":
            findings += 1
            find_l.append(_label(line))

    # throughput — nothing landing is the failure mode the other invariants cannot see: they
    # all hold perfectly on a graph that simply stopped growing.
    now = datetime.now(timezone.utc)
    newest, newest_group = _newest_episode(groups)
    last_enq = _last_enqueue()
    enq_txt = (f"last enqueue {(now - last_enq).total_seconds() / 86400:.1f}d ago "
               f"({last_enq.strftime('%Y-%m-%dT%H:%MZ')})" if last_enq
               else "last enqueue unknown (queue stream recreated)")
    if newest is None:
        print("  ✗ THROUGHPUT UNKNOWN: no Episodic node with a parseable created_at in any "
              f"namespace — cannot tell whether anything is landing; {enq_txt}")
        findings += 1
        find_l.append("THROUGHPUT UNKNOWN")
    else:
        age_d = (now - newest).total_seconds() / 86400
        stamp = newest.strftime("%Y-%m-%dT%H:%MZ")
        if age_d > STALE_WARN_D:
            # The mapped namespaces stopped growing. Which silence is it? The queue's
            # high-water mark says whether anything was SENT at all, and a landing in a
            # graph outside the mapping (test/canary) proves the path even while the mapped
            # namespaces received nothing. 2026-09-24 .. 10-09 was the first kind: 14.7d of
            # NO THROUGHPUT with every component intact, because no session called add_memory.
            extra = [g for g in _all_graphs() if g not in groups]
            newest_x, newest_x_group = _newest_episode(extra) if extra else (None, "")
            landed_any = max((t for t in (newest, newest_x) if t), default=None)
            if last_enq is None:
                verdict = "cause UNDECIDED: last enqueue unknown (queue stream was recreated)"
            elif (now - last_enq).total_seconds() / 86400 > STALE_WARN_D:
                verdict = ("nothing was SENT either → client-side quiet period: no add_memory "
                           "call reached the queue since then; the write path is unexercised, "
                           "not proven broken (a test episode in a test group settles it)")
            elif landed_any and landed_any >= last_enq - timedelta(seconds=ENQUEUE_LAND_GRACE_S):
                verdict = (f"recent entries DID land, outside the mapping "
                           f"({newest_x_group} {newest_x.strftime('%Y-%m-%dT%H:%MZ')}) → the "
                           f"write path works; the mapped namespaces simply received nothing")
            elif (now - last_enq).total_seconds() < ENQUEUE_LAND_GRACE_S:
                verdict = "newest entry is still within the landing grace window — recheck later"
            else:
                verdict = ("entries ARRIVED but nothing landed anywhere since → WRITE PATH "
                           "BROKEN or every entry parked: check dead-letter, consumer "
                           "heartbeat, sanitizer and the graphiti-mcp log")
            print(f"  ✗ NO THROUGHPUT: no episode landed in any namespace for {age_d:.1f}d "
                  f"(> {STALE_WARN_D:g}d) — newest={stamp} ({newest_group}); {enq_txt}; "
                  f"queue={queued if queued is not None else '?'} "
                  f"dead-letter={dead if dead is not None else '?'} "
                  f"sanitizer={san_state} — {verdict}")
            findings += 1
            find_l.append(f"NO THROUGHPUT {age_d:.1f}d")
        else:
            print(f"  ✓ throughput: newest episode {age_d:.1f}d ago ({stamp}, {newest_group}); "
                  f"{enq_txt}")

    # persistence health — with stop-writes-on-bgsave-error=no a failed save no longer blocks
    # writes (nor warns), so a failing BGSAVE/AOF would otherwise be invisible. Surface it here.
    pvals = {}
    for line in _redis("INFO persistence").splitlines():
        if ":" in line and not line.startswith("#"):
            k, _, v = line.partition(":")
            pvals[k.strip()] = v.strip()
    rdb_status, aof_status = pvals.get("rdb_last_bgsave_status", ""), pvals.get("aof_last_write_status", "")
    if rdb_status or aof_status:
        print(f"  persistence: rdb_last_bgsave={rdb_status or '?'}  "
              f"aof_last_write={aof_status or '?'}  aof_enabled={pvals.get('aof_enabled', '?')}")
    if rdb_status and rdb_status != "ok":
        print(f"  ✗ PERSISTENCE: last BGSAVE status '{rdb_status}' (not ok) — check disk/memory "
              f"(stop-writes is off, so this no longer blocks writes)")
        critical += 1
        crit_l.append("PERSISTENCE BGSAVE")
    if aof_status and aof_status != "ok":
        print(f"  ✗ PERSISTENCE: AOF last-write status '{aof_status}' (not ok) — durability at risk")
        critical += 1
        crit_l.append("PERSISTENCE AOF")

    if dead:
        # 24-hour rule: a fresh entry is a finding, an older one is review material. Without
        # it one refused episode kept the daily monitor red until someone replayed it.
        entries = _dead_letter_entries()
        if entries is None:
            fresh, old = Counter({"unknown": dead}), Counter()
            age_note = " (age unreadable — counted as new)"
        else:
            fresh, old = _dead_letter_split(entries, now, DEAD_REVIEW_AFTER_H)
            age_note = ""
        win = f"{DEAD_REVIEW_AFTER_H:g}h"
        if fresh:
            n = sum(fresh.values())
            print(f"  ✗ DEAD-LETTER: {n} episode(s) parked in {DEAD_STREAM} within the last {win}"
                  f"{age_note} ({_reasons(fresh)}) — not lost, but inert until replayed "
                  f"(inspect: memctl dead-letter --list)")
            findings += 1
            find_l.append(f"DEAD-LETTER {n} new ({_reasons(fresh)})")
        if old:
            n = sum(old.values())
            print(f"REVIEW dead-letter: {n} episode(s) parked in {DEAD_STREAM} for more than "
                  f"{win} ({_reasons(old)}) — not counted in the exit code; inspect with "
                  f"memctl dead-letter --list, then replay or purge")
            review_l.append(f"DEAD-LETTER {n} older than {win} ({_reasons(old)})")
    # stalled deliveries — delivered but never acked; the live read never returns them again
    stalled = _stalled_pending(PENDING_STALE_S)
    if stalled is None:
        print(f"  ✗ PENDING UNOBSERVED: the pending list of {QUEUE_STREAM} could not be read — "
              f"a stalled delivery would go unseen; not green until it can")
        findings += 1
        find_l.append("PENDING UNOBSERVED")
    elif stalled:
        oldest = max(s[1] for s in stalled)
        print(f"  ✗ STALLED: {len(stalled)} queue entr{'y' if len(stalled) == 1 else 'ies'} "
              f"delivered but not acknowledged for more than {PENDING_STALE_S}s (oldest "
              f"{oldest / 3600:.1f}h, deliveries {max(s[2] for s in stalled)}) — the consumer's "
              f"reclaim did not pick {'it' if len(stalled) == 1 else 'them'} up (image without "
              f"the reclaim, or AIMEM_QUEUE_RECLAIM_INTERVAL_S=0); a restart of graphiti-mcp "
              f"processes it. While it stays, the backlog is nonzero and --fix stays suppressed")
        findings += 1
        find_l.append(f"STALLED {len(stalled)}")
    if queued is not None and queued > BACKLOG_WARN:
        print(f"  ✗ BACKLOG: {queued} queued episodes (> {BACKLOG_WARN}) — consumer stalled "
              f"or provider degraded; check the graphiti-mcp logs")
        findings += 1
        find_l.append(f"BACKLOG {queued}")

    marker = _redis(f"GET {SPACE_KEY}").strip()
    live = _live_embedder()
    if not marker:
        print("  · embedding-space marker not set — run memctl switch/reindex once to record it")
        findings += 1
        find_l.append("embedding-space marker not set")
    elif marker != live:
        print(f"  ✗ EMBEDDING-SPACE DRIFT: graphs='{marker}' vs live='{live}' — stored vectors invalid")
        critical += 1
        crit_l.append("EMBEDDING-SPACE DRIFT")
    else:
        print(f"  ✓ embedding space consistent ({marker})")

    parts = [f"{k}={', '.join(v)}" for k, v in
             (("critical", crit_l), ("findings", find_l), ("review", review_l)) if v]
    if parts:
        print(f"→ summary: {' | '.join(parts)}")
    if critical:
        print(f"→ CRITICAL: {critical} invariant(s) broken — stop bulk writes, investigate first")
        return 2
    if findings:
        print(f"→ {findings} finding(s){' (fixed where safe)' if fix else ' — rerun with --fix to sweep orphans'}")
        return 1
    print("✓ all invariants hold")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
