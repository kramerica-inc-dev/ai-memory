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
     and replays them; any nonzero count is a finding.
  6. queue backlog — `aimem:queue` length above QUEUE_BACKLOG_WARN (default 50)
     means the consumer is stalled or the provider is degraded.
  7. reachability — FalkorDB must answer PING; an unreachable DB is CRITICAL
     (a monitoring run that cannot observe anything must not report green).
  8. sanitizer reachability — the hygiene gate on the MCP write path is FAIL-CLOSED:
     while the sanitizer is down every add_memory exhausts its retries and parks in
     `aimem:dead`, so writing stops completely. The probe POSTs to /api/sanitize from
     INSIDE the MCP container using that container's own SANITIZER_URL, so it crosses
     exactly the hops the write path crosses (mcp → proxy → sanitizer); probing the
     upstream host directly would stay green while the first hop is broken. CRITICAL
     on a non-2xx/timeout.
  9. throughput — the newest Episodic node across all namespaces. The graphs only show
     what LANDED, and a broken write path looks exactly like a quiet period from there,
     so the finding does not claim a cause: it prints queue depth, dead-letter depth and
     the sanitizer outcome on the same line, which together separate the two.

Artifact-level reconciliation (ledger vs landed chunks) lives in verify_index.py —
run that alongside this when artifact completeness matters.
For scheduling, reconcile-cron.sh wraps this with logging + a DSM notification.

Exit codes: 0 = clean · 1 = findings (fixable/informational) · 2 = critical.

Config (env, or memctl.conf next to the repo root via mapping_config.apply_conf):
  MEMORY_HOST  SSH target "user@host"; empty = local docker.
  MEMORY_DIR   Dir holding .env on the target (default: /opt/ai-memory).
  DOCKER       Docker binary on the target (default: docker).
  FALKOR_SVC   FalkorDB container name (default: ai-memory-falkordb-1).
  MCP_SVC      graphiti-mcp container name (default: ai-memory-graphiti-mcp-1).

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
from datetime import datetime, timezone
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
BACKLOG_WARN = int(os.environ.get("QUEUE_BACKLOG_WARN", "50"))
STALL_WARN = int(os.environ.get("CONSUMER_STALL_WARN", "600"))  # s; > worst-case episode
TS_SENTINEL = "AIMEMTS|"
# Days without a single new episode in ANY namespace before that is reported. NOT a guessed
# number: measured over the created_at spread of the 887 episodes actually in the graphs
# (2026-07-07 .. 2026-08-02, all 7 namespaces) — median gap 0.08h, p90 0.53h, p95 1.1h, and
# the longest LEGITIMATE quiet stretch 5.1d (2026-07-15 .. 07-20, a holiday-shaped gap; 4
# calendar days with no episode at all). 7d clears that stretch with margin while still
# catching a stopped write path within a week — the 2026-08-02 sanitizer outage ran 16.6d
# unnoticed because nothing here looked at throughput at all.
STALE_WARN_D = float(os.environ.get("THROUGHPUT_STALE_WARN_DAYS", "7"))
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


def main(argv) -> int:
    ap = argparse.ArgumentParser(description="Self-heal checks for the memory graphs.")
    ap.add_argument("--fix", action="store_true", help="sweep orphaned entities")
    a = ap.parse_args(argv)

    groups = load_mapping().groups
    findings = 0
    critical = 0

    if "PONG" not in _redis("PING"):
        print("✗ CRITICAL: FalkorDB unreachable (no PONG) — nothing can be verified")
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
        if orphans:
            findings += 1
            if fix:
                _redis(f'GRAPH.QUERY {g} "MATCH (n:Entity) WHERE NOT (n)<-[:MENTIONS]-() DETACH DELETE n"')
                line += f"   → swept {orphans} orphans"
        if pending:
            findings += 1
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
    elif san_state == "unknown":
        print(f"  ✗ SANITIZER UNOBSERVED: {san_detail} — the gate's state is unknown, which "
              f"must not read as green (see check 8)")
        findings += 1
    else:
        print(f"  ✗ SANITIZER {'BROKEN' if san_state == 'bad' else 'UNREACHABLE'}: "
              f"{san_url}/api/sanitize — {san_detail} — the write path is fail-closed, so "
              f"every add_memory exhausts its retries and parks in {DEAD_STREAM}")
        critical += 1

    # throughput — nothing landing is the failure mode the other invariants cannot see: they
    # all hold perfectly on a graph that simply stopped growing.
    newest, newest_group = _newest_episode(groups)
    if newest is None:
        print("  ✗ THROUGHPUT UNKNOWN: no Episodic node with a parseable created_at in any "
              "namespace — cannot tell whether anything is landing")
        findings += 1
    else:
        age_d = (datetime.now(timezone.utc) - newest).total_seconds() / 86400
        stamp = newest.strftime("%Y-%m-%dT%H:%MZ")
        if age_d > STALE_WARN_D:
            print(f"  ✗ NO THROUGHPUT: no episode landed in any namespace for {age_d:.1f}d "
                  f"(> {STALE_WARN_D:g}d) — newest={stamp} ({newest_group}); "
                  f"queue={queued if queued is not None else '?'} "
                  f"dead-letter={dead if dead is not None else '?'} "
                  f"sanitizer={san_state} — a broken write path and a quiet period look "
                  f"identical from the graph; these three tell them apart")
            findings += 1
        else:
            print(f"  ✓ throughput: newest episode {age_d:.1f}d ago ({stamp}, {newest_group})")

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
    if aof_status and aof_status != "ok":
        print(f"  ✗ PERSISTENCE: AOF last-write status '{aof_status}' (not ok) — durability at risk")
        critical += 1

    if dead:
        print(f"  ✗ DEAD-LETTER: {dead} episode(s) parked in {DEAD_STREAM} — not lost, but "
              f"inert until replayed (inspect: XRANGE {DEAD_STREAM} - +)")
        findings += 1
    if queued is not None and queued > BACKLOG_WARN:
        print(f"  ✗ BACKLOG: {queued} queued episodes (> {BACKLOG_WARN}) — consumer stalled "
              f"or provider degraded; check the graphiti-mcp logs")
        findings += 1

    marker = _redis(f"GET {SPACE_KEY}").strip()
    live = _live_embedder()
    if not marker:
        print("  · embedding-space marker not set — run memctl switch/reindex once to record it")
        findings += 1
    elif marker != live:
        print(f"  ✗ EMBEDDING-SPACE DRIFT: graphs='{marker}' vs live='{live}' — stored vectors invalid")
        critical += 1
    else:
        print(f"  ✓ embedding space consistent ({marker})")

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
