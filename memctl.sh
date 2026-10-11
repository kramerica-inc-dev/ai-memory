#!/usr/bin/env bash
# memctl.sh — control plane for the self-hosted, provider-agnostic AI-memory stack.
#
# Cheap LLM-provider swaps, a guarded (safe) embedder reindex, and health checks — without ever
# hand-editing the mounted config.yaml. Content-free by design: every deployment specific comes
# from configuration, never from this script.
#
# Configuration — env vars, or a local ./memctl.conf sourced first if present (keep it gitignored):
#   MEMORY_HOST    SSH target "user@host" for a remote deploy; empty/unset = operate on local docker.
#   MEMORY_DIR     Dir holding docker-compose.yml + .env on the target (default: this script's dir).
#   MEMORY_GROUPS  Space-separated namespaces (group_ids) to operate on (needed for status/reindex).
#   COMPOSE        Compose command on the target (default: "docker compose").
#   FALKOR_SVC     FalkorDB container name (default: ai-memory-falkordb-1).
#   MCP_SVC        graphiti-mcp container name (default: ai-memory-graphiti-mcp-1).
#   MCP_COMPOSE_SVC  graphiti-mcp compose service name (default: graphiti-mcp).
#   MCP_URL, SANITIZER_URL  passed through to the migrate/ scripts during reindex.
#   MEMCTL_TARGET  picks memctl.d/<target>.conf on top of memctl.conf (see memctl-conf.sh), so
#                  one checkout can drive two hosts during a migration: MEMCTL_TARGET=new ./memctl.sh …
#   ENV_MODE       how the target gets its env:
#                    legacy   (default) .env.active = cat .env profiles/<p>.env; compose --env-file.
#                    rendered  .env is rendered by render_env.py from ONE profile plus the secrets
#                              file on the target (SECRETS_FILE, fed on stdin); no .env.active.
#                              Code arrives by `git push` into the target checkout, never by copy:
#                              memctl refuses to act when the target's HEAD differs from the local one.
#   RENDER_COMPOSE compose file the render validates against (rendered mode; default docker-compose.yml)
#   SECRETS_FILE   secrets fragment on the target (rendered mode; default /etc/ai-memory/secrets.env)
#   IMAGES_LOCK    image pin file checked by verify_images.py before every up (rendered mode;
#                  default images.lock; empty = no check)
#   MCP_ROUTES     client routes for `route`, as "name=url" pairs separated by spaces, e.g.
#                  "tailnet=http://host.ts.net:8000/mcp lan=http://10.0.0.5:8000/mcp". The first is the default.
#   CLIENT_MCP_NAME  MCP server name in the client configs (default: memory).
#   CLIENT_CONFIGS   client config files `route` rewrites, separated by ':' (default: ~/.claude.json and
#                    the Claude Desktop config). Only the URL of CLIENT_MCP_NAME changes; a backup is kept.
#
# Usage:
#   ./memctl.sh doctor
#   ./memctl.sh status
#   ./memctl.sh switch <profile>
#   ./memctl.sh reindex --to <profile> [--groups a,b,c] [--dry-run] [--yes]
#   ./memctl.sh ingest <chunks.jsonl> [--groups a,b] [--batch N]
#   ./memctl.sh enqueue <chunks.jsonl> [--groups a,b]
#   ./memctl.sh dead-letter --list | --replay [--reason R] [--group G] | --purge --yes
#   ./memctl.sh dedup --groups a,b [--apply] [--keep oldest|newest]
#   ./memctl.sh split-processed --groups a,b [--dump f.jsonl] [--from-graph] [--apply] [--retire]
#   ./memctl.sh wipe [--groups a,b] [--yes]
#   ./memctl.sh render [<profile>]   (rendered mode) re-render .env; default = the profile in use
#   ./memctl.sh up                   (rendered mode) verify images, then compose up -d
#   ./memctl.sh drift                (rendered mode) env + image drift check on the target
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
. "$SCRIPT_DIR/memctl-conf.sh"
load_memctl_conf "$SCRIPT_DIR"

MEMORY_HOST="${MEMORY_HOST:-}"
MEMORY_DIR="${MEMORY_DIR:-$SCRIPT_DIR}"
DOCKER="${DOCKER:-docker}"
COMPOSE="${COMPOSE:-docker compose}"
FALKOR_SVC="${FALKOR_SVC:-ai-memory-falkordb-1}"
MCP_SVC="${MCP_SVC:-ai-memory-graphiti-mcp-1}"
MCP_COMPOSE_SVC="${MCP_COMPOSE_SVC:-graphiti-mcp}"
MEMORY_GROUPS="${MEMORY_GROUPS:-}"
PROFILES_DIR="$SCRIPT_DIR/profiles"
ENV_MODE="${ENV_MODE:-legacy}"
RENDER_COMPOSE="${RENDER_COMPOSE:-docker-compose.yml}"
SECRETS_FILE="${SECRETS_FILE:-/etc/ai-memory/secrets.env}"
IMAGES_LOCK="${IMAGES_LOCK-images.lock}"
case "$ENV_MODE" in legacy|rendered) ;; *) echo "✗ ENV_MODE must be legacy or rendered (got '$ENV_MODE')"; exit 1;; esac

# ── execution: run a shell snippet on the target (remote over SSH, or locally) ───────────────
# MEMORY_SSH_OPTS: extra ssh/scp options (e.g. a specific -i key, or bypassing an ssh agent).
onhost() {
  if [ -n "$MEMORY_HOST" ]; then
    # shellcheck disable=SC2086 — MEMORY_SSH_OPTS is intentionally word-split into flags
    ssh ${MEMORY_SSH_OPTS:-} -o ConnectTimeout=15 -o LogLevel=ERROR "$MEMORY_HOST" "$1"
  else
    bash -c "$1"
  fi
}

# GRAPH.QUERY on FalkorDB. The password is sourced from the TARGET's .env at call time and never
# leaves the target (never printed, never stored locally). Keep queries free of double quotes.
redis_query() {
  local g="$1" q="$2"
  onhost "set -a; . '$MEMORY_DIR/.env'; set +a; $DOCKER exec $FALKOR_SVC redis-cli -a \"\$FALKORDB_PASSWORD\" --no-auth-warning GRAPH.QUERY $g '$q' 2>/dev/null"
}

# Arbitrary redis command on the FalkorDB container (same auth path as redis_query).
redis_cmd() {
  onhost "set -a; . '$MEMORY_DIR/.env'; set +a; $DOCKER exec $FALKOR_SVC redis-cli -a \"\$FALKORDB_PASSWORD\" --no-auth-warning $1 2>/dev/null"
}

# ── embedding-space marker: records which vector space the stored graphs were built in ──────
# Written on every switch/reindex; doctor (and migrate/reconcile.py) alarm on drift between
# this marker and the live embedder env. Catches the "bare docker compose up -d regressed the
# embedder → vector dimension mismatch" class of incident before it corrupts search.
SPACE_KEY="aimem:embedding_space"
set_space_marker() { redis_cmd "SET $SPACE_KEY $1" >/dev/null; }
get_space_marker() { redis_cmd "GET $SPACE_KEY" | tr -d '\r'; }

# Ship a migrate/ tool into the MCP container as /tmp/<name> (remote or local target).
ship_tool() {
  local name="$1"
  if [ -n "$MEMORY_HOST" ]; then
    # shellcheck disable=SC2086 — MEMORY_SSH_OPTS is intentionally word-split into flags
    scp -O ${MEMORY_SSH_OPTS:-} -o ConnectTimeout=15 -o LogLevel=ERROR "$SCRIPT_DIR/migrate/$name" "$MEMORY_HOST:$MEMORY_DIR/$name"
  else
    cp "$SCRIPT_DIR/migrate/$name" "$MEMORY_DIR/$name"
  fi
  onhost "$DOCKER cp '$MEMORY_DIR/$name' $MCP_SVC:/tmp/$name"
}

mcp_env() { onhost "$DOCKER exec $MCP_SVC printenv" 2>/dev/null; }
active_profile() {
  if [ "$ENV_MODE" = rendered ]; then
    onhost "cd '$MEMORY_DIR' && python3 -c 'import json,pathlib; print(pathlib.Path(json.load(open(\".env.stamp\"))[\"profile\"]).stem)' 2>/dev/null" || true
  else
    onhost "cat '$MEMORY_DIR/.active-profile' 2>/dev/null" || true
  fi
}
profile_val() { grep -E "^$2=" "$1" 2>/dev/null | tail -1 | cut -d= -f2- || true; }
envval() { grep -E "^$1=" <<<"$2" | head -1 | cut -d= -f2- || true; }
list_profiles() { echo "  available profiles:"; for f in "$PROFILES_DIR"/*.env; do echo "    - $(basename "$f" .env)"; done; }
groups_or_die() { [ -n "$MEMORY_GROUPS" ] || { echo "✗ MEMORY_GROUPS is unset — set it in memctl.conf (space-separated namespaces)."; exit 1; }; }

# ── doctor: read the live container env, assert dimension consistency + required keys ────────
cmd_doctor() {
  echo "▸ doctor — live env from $MCP_SVC${MEMORY_HOST:+ @ $MEMORY_HOST}"
  local env bad=""; env="$(mcp_env)" || { echo "  ✗ cannot reach $MCP_SVC"; return 1; }
  local llm emb model emodel edim edim2 obase
  llm=$(envval LLM_PROVIDER "$env");            emb=$(envval EMBEDDER_PROVIDER "$env")
  model=$(envval MODEL_NAME "$env");            emodel=$(envval EMBEDDER_MODEL "$env")
  edim=$(envval EMBEDDER_DIMENSIONS "$env");    edim2=$(envval EMBEDDING_DIM "$env")
  obase=$(envval OPENAI_BASE_URL "$env")
  local ap; ap="$(active_profile)"; echo "  active profile : ${ap:-(none marked)}"
  echo "  LLM            : provider=${llm:-'(config default)'}  model=${model:-?}  base=${obase:-?}"
  echo "  embedder       : provider=${emb:-'(config default)'}  model=${emodel:-?}  dims=${edim:-?}"
  if [ -n "$edim" ] && [ -n "$edim2" ] && [ "$edim" != "$edim2" ]; then
    echo "  ✗ DIM MISMATCH: EMBEDDER_DIMENSIONS=$edim vs EMBEDDING_DIM=$edim2 → vector-search breaks after restart"; bad=1
  else
    echo "  ✓ dims consistent (EMBEDDER_DIMENSIONS == EMBEDDING_DIM == ${edim:-?})"
  fi
  local marker want; marker="$(get_space_marker)"; want="$emodel/$edim"
  if [ -z "$marker" ]; then
    echo "  · embedding-space marker not set — run switch (or reindex) once to record it"
  elif [ "$marker" != "$want" ]; then
    echo "  ✗ EMBEDDING-SPACE DRIFT: graphs were built in '$marker' but live embedder is '$want'"
    echo "    → stored vectors are invalid for this embedder. Fix the env/profile (switch) or reindex."; bad=1
  else
    echo "  ✓ embedding space matches stored graphs ($marker)"
  fi
  key_present() { grep -qE "^$1=.+" <<<"$env"; }
  local rurl; rurl=$(envval RERANKER_URL "$env")
  [ -n "$rurl" ] && echo "  ✓ reranker: local via $rurl ($(envval RERANKER_MODEL "$env"))"
  case "$obase" in
    *api.openai.com*|"")
      if key_present OPENAI_API_KEY; then echo "  ✓ OPENAI_API_KEY present"
      elif [ "$llm" = openai ]; then echo "  ✗ OPENAI_API_KEY missing — openai extraction needs it"; bad=1
      elif [ -z "$rurl" ]; then echo "  ✗ OPENAI_API_KEY missing — the default (OpenAI) reranker needs it"; bad=1
      else echo "  · OPENAI_API_KEY absent (ok: local reranker + non-openai LLM)"; fi ;;
    *) echo "  · OPENAI_BASE_URL is non-default ($obase) — openai-routed calls go there" ;;
  esac
  [ "$emb" = gemini ]    && { key_present GOOGLE_API_KEY    && echo "  ✓ GOOGLE_API_KEY present (gemini embedder)"  || { echo "  ✗ GOOGLE_API_KEY missing";    bad=1; }; }
  [ "$llm" = anthropic ] && { key_present ANTHROPIC_API_KEY && echo "  ✓ ANTHROPIC_API_KEY present"                || { echo "  ✗ ANTHROPIC_API_KEY missing"; bad=1; }; }
  [ "$llm" = gemini ]    && { key_present GOOGLE_API_KEY    && echo "  ✓ GOOGLE_API_KEY present (gemini llm)"      || { echo "  ✗ GOOGLE_API_KEY missing";    bad=1; }; }
  if [ "$ENV_MODE" = rendered ]; then cmd_drift | sed 's/^/  /' || bad=1; fi
  [ -n "$bad" ] && { echo "  → doctor found problems"; return 1; }
  echo "  ✓ doctor OK"
}

# ── status: active profile + per-namespace episode counts ───────────────────────────────────
cmd_status() {
  groups_or_die
  echo "▸ status — active profile: $(active_profile)"
  for g in $MEMORY_GROUPS; do
    local out tot
    out=$(redis_query "$g" "MATCH (e:Episodic) RETURN count(e)" || true)
    tot=$(grep -Eo '[0-9]+' <<<"$out" | head -1)
    printf '  %-14s episodes=%s\n' "$g" "${tot:-0}"
  done
}

# ── rendered mode: the target is a git checkout; code never travels by copy ──────────────────
require_same_head() {
  local here there
  here="$(git -C "$SCRIPT_DIR" rev-parse HEAD 2>/dev/null)" || { echo "✗ $SCRIPT_DIR is not a git checkout"; return 1; }
  there="$(onhost "git -C '$MEMORY_DIR' rev-parse HEAD" 2>/dev/null)" || { echo "✗ $MEMORY_DIR on the target is not a git checkout"; return 1; }
  if [ "$here" != "$there" ]; then
    echo "✗ target runs commit ${there:0:12}, this checkout is at ${here:0:12} — push first (git push <target-remote> HEAD:main)"
    return 1
  fi
}

# Render .env on the target from ONE profile + the secrets file (stdin), then validate.
render_on_target() {
  local profile="$1"
  onhost "cd '$MEMORY_DIR' && python3 render_env.py render --profile 'profiles/$profile.env' --compose '$RENDER_COMPOSE' --out .env < '$SECRETS_FILE' && $COMPOSE config --quiet"
}

up_on_target() {
  local svc="${1:-}"
  if [ -n "$IMAGES_LOCK" ]; then
    onhost "cd '$MEMORY_DIR' && python3 verify_images.py --lock '$IMAGES_LOCK' --docker '$DOCKER'" \
      || { echo "✗ images do not match $IMAGES_LOCK — not starting anything"; return 1; }
  fi
  # No --env-file: compose reads the one rendered .env (and COMPOSE_FILE from it) by itself.
  onhost "cd '$MEMORY_DIR' && $COMPOSE up -d $svc"
}

cmd_render() {
  [ "$ENV_MODE" = rendered ] || { echo "✗ render needs ENV_MODE=rendered"; return 1; }
  local profile="${1:-}"; [ -n "$profile" ] || profile="$(active_profile)"
  [ -n "$profile" ] || { echo "✗ no profile given and none in use"; return 1; }
  require_same_head
  render_on_target "$profile"
}

cmd_up() {
  [ "$ENV_MODE" = rendered ] || { echo "✗ up needs ENV_MODE=rendered (legacy: use switch)"; return 1; }
  require_same_head
  up_on_target
}

cmd_drift() {
  [ "$ENV_MODE" = rendered ] || { echo "✗ drift needs ENV_MODE=rendered"; return 1; }
  local rc=0 rc2=0
  onhost "cd '$MEMORY_DIR' && python3 render_env.py check --dir '$MEMORY_DIR' --docker '$DOCKER'" || rc=$?
  if [ -n "$IMAGES_LOCK" ]; then
    onhost "cd '$MEMORY_DIR' && python3 verify_images.py --lock '$IMAGES_LOCK' --docker '$DOCKER' --running \"\$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' .env)\"" || rc2=$?
  fi
  [ "$rc2" -gt "$rc" ] && rc=$rc2
  return "$rc"
}

# ── deploy the profile to the target and (re)create the graphiti-mcp container ───────────────
deploy_and_up() {
  local profile="$1"
  if [ "$ENV_MODE" = rendered ]; then
    # Rendered mode: same commit on both sides, render, verify images, up. `up -d` without a
    # service: compose recreates exactly the services whose resolved config changed (a
    # profile can touch infinity's models or caddy's upstream too, not only graphiti-mcp).
    require_same_head && render_on_target "$profile" && up_on_target
    return
  fi
  if [ -n "$MEMORY_HOST" ]; then
    # config.yaml (env-driven provider:) + docker-compose.yml (the LLM_PROVIDER/EMBEDDER_PROVIDER
    # environment lines) + profiles/ must all be present on the target for the switch to land.
    # tar-over-ssh (not rsync) so it reuses the exact ssh path that already authenticates.
    # shellcheck disable=SC2086 — MEMORY_SSH_OPTS is intentionally word-split into flags
    tar -C "$SCRIPT_DIR" -czf - config.yaml docker-compose.yml profiles \
      | ssh ${MEMORY_SSH_OPTS:-} -o ConnectTimeout=15 -o LogLevel=ERROR "$MEMORY_HOST" "tar -xzf - -C '$MEMORY_DIR'"
  fi
  onhost "cd '$MEMORY_DIR' && cat .env 'profiles/$profile.env' > .env.active && echo '$profile' > .active-profile && $COMPOSE --env-file .env.active up -d $MCP_COMPOSE_SVC"
}

# ── switch: cheap LLM-provider swap; refuses embedder changes (those need reindex) ───────────
cmd_switch() {
  local profile="" force=""
  while [ $# -gt 0 ]; do case "$1" in --force) force=1; shift;; *) profile="$1"; shift;; esac; done
  [ -n "$profile" ] || { echo "✗ usage: memctl switch [--force] <profile>"; list_profiles; return 1; }
  local pf="$PROFILES_DIR/$profile.env"
  [ -f "$pf" ] || { echo "✗ unknown profile '$profile'"; list_profiles; return 1; }
  local env; env="$(mcp_env)" || true
  # Vector compatibility is determined by embedder MODEL + DIMENSIONS. A change there invalidates
  # every stored vector → must go through reindex, not a hot switch. (Provider alone isn't compared:
  # legacy containers may not expose EMBEDDER_PROVIDER, and same-model is the same vector space.)
  local lem led; lem=$(envval EMBEDDER_MODEL "$env"); led=$(envval EMBEDDER_DIMENSIONS "$env")
  local tem ted; tem=$(profile_val "$pf" EMBEDDER_MODEL); ted=$(profile_val "$pf" EMBEDDER_DIMENSIONS)
  if [ -z "$force" ] && [ -n "$lem$led" ] && { [ "${tem:-$lem}" != "$lem" ] || [ "${ted:-$led}" != "$led" ]; }; then
    echo "✗ profile '$profile' changes the EMBEDDER model/dims:"
    echo "    $lem / ${led}d   →   $tem / ${ted}d"
    echo "  This invalidates stored vectors → use:  ./memctl.sh reindex --to $profile"
    echo "  (or --force if the target embedder's existing vectors are already valid, e.g. restoring)"
    return 1
  fi
  echo "▸ switch → $profile (LLM-only; embedder unchanged, vectors stay valid)"
  deploy_and_up "$profile"
  set_space_marker "${tem:-$lem}/${ted:-$led}"
  echo "✓ switched to '$profile'. Verify with:  ./memctl.sh doctor"
}

# ── reindex: the safe embedder swap — orchestrates existing scripts, destructive (guarded) ───
cmd_reindex() {
  local profile="" only_groups="" dry="" yes=""
  while [ $# -gt 0 ]; do case "$1" in
    --to) profile="$2"; shift 2;;
    --groups) only_groups="${2//,/ }"; shift 2;;
    --dry-run) dry=1; shift;;
    --yes) yes=1; shift;;
    *) echo "✗ unknown arg: $1"; return 1;;
  esac; done
  [ -n "$profile" ] || { echo "✗ usage: memctl reindex --to <profile> [--groups a,b] [--dry-run] [--yes]"; return 1; }
  local pf="$PROFILES_DIR/$profile.env"; [ -f "$pf" ] || { echo "✗ unknown profile '$profile'"; list_profiles; return 1; }
  groups_or_die
  local groups="${only_groups:-$MEMORY_GROUPS}"
  echo "▸ reindex → $profile"
  echo "  target embedder : $(profile_val "$pf" EMBEDDER_PROVIDER) / $(profile_val "$pf" EMBEDDER_MODEL) / $(profile_val "$pf" EMBEDDER_DIMENSIONS)d"
  echo "  namespaces      : $groups"
  echo "  steps: backup → wipe graphs → switch env+restart → reset ledgers → backfill+index → verify"
  if [ -n "$dry" ]; then echo "  (dry-run) no changes made."; return 0; fi
  if [ -z "$yes" ]; then
    printf "  This WIPES and re-embeds the namespaces above. Type the word 'reindex' to proceed: "
    local ans; read -r ans; [ "$ans" = reindex ] || { echo "  aborted."; return 1; }
  fi
  echo "  [1/6] backup"; "$SCRIPT_DIR/backup.sh"
  echo "  [2/6] wipe graphs"; for g in $groups; do redis_query "$g" "MATCH (n) DETACH DELETE n" >/dev/null; echo "    wiped $g"; done
  # Wiped content must be re-ingestable: clear those groups' idempotency sets too, or
  # every re-ingested episode would be skipped as "already processed". Sets are per
  # group, so a partial reindex leaves the other namespaces' processed-keys intact.
  for g in $groups; do redis_cmd "DEL aimem:processed:$g" >/dev/null; done
  redis_cmd "DEL aimem:processed" >/dev/null   # legacy pre-split global set, if any
  echo "    cleared idempotency set(s): $groups"
  echo "  [3/6] switch env + restart ($profile)"; deploy_and_up "$profile"
  set_space_marker "$(profile_val "$pf" EMBEDDER_MODEL)/$(profile_val "$pf" EMBEDDER_DIMENSIONS)"
  echo "  [4/6] reset ledgers"; rm -f "$SCRIPT_DIR/migrate/.indexed.json" "$SCRIPT_DIR/migrate/.backfilled.txt" "$SCRIPT_DIR/migrate/.indexed.lock"
  echo "  [5/6] backfill + index (this is the slow part)"
  ( cd "$SCRIPT_DIR" && python3 migrate/backfill.py --source all && python3 migrate/index_files.py --all --docs-only )
  echo "  [6/6] verify"; ( cd "$SCRIPT_DIR" && python3 migrate/verify_index.py ) || true
  echo "✓ reindex complete. Run ./memctl.sh doctor && ./memctl.sh status."
}

# ── ingest: supervised mass-ingest launcher (attached; bulk_ingest holds the writer lock) ────
# The ONLY sanctioned way to run bulk_ingest. Runs ATTACHED (never `docker exec -d`): a detached
# exec gets reaped and a stall is indistinguishable from progress — exactly what caused the
# duplicate-writer incident. bulk_ingest.py enforces single-writer (Redis aimem:writer-lock),
# idempotency (aimem:processed) and dead-letter (aimem:dead) itself; this just ships the files
# in and streams the run.
cmd_ingest() {
  local jsonl="" groups="" batch="25"
  while [ $# -gt 0 ]; do case "$1" in
    --groups) groups="$2"; shift 2;;
    --batch)  batch="$2"; shift 2;;
    *)        jsonl="$1"; shift;;
  esac; done
  [ -n "$jsonl" ] && [ -f "$jsonl" ] || { echo "✗ usage: memctl ingest <chunks.jsonl> [--groups a,b] [--batch N]"; return 1; }
  local base; base="$(basename "$jsonl")"
  echo "▸ ingest — $jsonl  (groups=${groups:-all}, batch=$batch, attached/single-writer)"
  if [ -n "$MEMORY_HOST" ]; then
    # shellcheck disable=SC2086
    scp -O ${MEMORY_SSH_OPTS:-} -o ConnectTimeout=15 -o LogLevel=ERROR "$jsonl" "$MEMORY_HOST:$MEMORY_DIR/$base"
    # shellcheck disable=SC2086
    scp -O ${MEMORY_SSH_OPTS:-} -o ConnectTimeout=15 -o LogLevel=ERROR "$SCRIPT_DIR/migrate/bulk_ingest.py" "$MEMORY_HOST:$MEMORY_DIR/bulk_ingest.py"
  else
    cp "$jsonl" "$MEMORY_DIR/$base"; cp "$SCRIPT_DIR/migrate/bulk_ingest.py" "$MEMORY_DIR/bulk_ingest.py"
  fi
  onhost "$DOCKER cp '$MEMORY_DIR/$base' $MCP_SVC:/tmp/$base && $DOCKER cp '$MEMORY_DIR/bulk_ingest.py' $MCP_SVC:/tmp/bulk_ingest.py"
  local args="/tmp/$base --batch $batch"
  [ -n "$groups" ] && args="$args --groups $groups"
  onhost "$DOCKER exec $MCP_SVC /app/mcp/.venv/bin/python -u /tmp/bulk_ingest.py $args"
}

# ── enqueue: serial mass-ingest — feed a JSONL to the durable queue, consumer drains it ──────
# The SERIAL counterpart of `ingest`: per-episode via the daily-use path (sanitizer, full
# dedup, dead-letter). Slower but batch-failure-proof; the proven route for dense content.
cmd_enqueue() {
  local jsonl="" groups=""
  while [ $# -gt 0 ]; do case "$1" in
    --groups) groups="$2"; shift 2;;
    *)        jsonl="$1"; shift;;
  esac; done
  [ -n "$jsonl" ] && [ -f "$jsonl" ] || { echo "✗ usage: memctl enqueue <chunks.jsonl> [--groups a,b]"; return 1; }
  local base; base="$(basename "$jsonl")"
  echo "▸ enqueue — $jsonl  (groups=${groups:-all}, serial via durable queue)"
  if [ -n "$MEMORY_HOST" ]; then
    # shellcheck disable=SC2086
    scp -O ${MEMORY_SSH_OPTS:-} -o ConnectTimeout=15 -o LogLevel=ERROR "$jsonl" "$MEMORY_HOST:$MEMORY_DIR/$base"
    # shellcheck disable=SC2086
    scp -O ${MEMORY_SSH_OPTS:-} -o ConnectTimeout=15 -o LogLevel=ERROR "$SCRIPT_DIR/migrate/enqueue.py" "$MEMORY_HOST:$MEMORY_DIR/enqueue.py"
  else
    cp "$jsonl" "$MEMORY_DIR/$base"; cp "$SCRIPT_DIR/migrate/enqueue.py" "$MEMORY_DIR/enqueue.py"
  fi
  onhost "$DOCKER cp '$MEMORY_DIR/$base' $MCP_SVC:/tmp/$base && $DOCKER cp '$MEMORY_DIR/enqueue.py' $MCP_SVC:/tmp/enqueue.py"
  local args="/tmp/$base"
  [ -n "$groups" ] && args="$args --groups $groups"
  onhost "$DOCKER exec $MCP_SVC /app/mcp/.venv/bin/python -u /tmp/enqueue.py $args"
}

# ── dead-letter: inspect / replay the quarantine stream (ships the tool into the container) ──
cmd_deadletter() {
  ship_tool dead_letter.py
  onhost "$DOCKER exec $MCP_SVC /app/mcp/.venv/bin/python -u /tmp/dead_letter.py $*"
}

# ── dedup: in-place removal of duplicate episodes (ships the tool into the container) ────────
# The incremental-regime correction path: fixes a duplicated graph WITHOUT a rebuild.
# Dry-run by default; --apply mutates (the tool itself takes the single-writer lock).
cmd_dedup() {
  ship_tool dedup_episodes.py
  onhost "$DOCKER exec $MCP_SVC /app/mcp/.venv/bin/python -u /tmp/dedup_episodes.py $*"
}

# ── split-processed: one-time migration of the legacy global idempotency set ─────────────────
# Populates the per-group sets (aimem:processed:<g>) from dump files and/or the graphs.
# Idempotent; dry-run by default. See migrate/split_processed.py for the full contract.
cmd_splitprocessed() {
  ship_tool split_processed.py
  onhost "$DOCKER exec $MCP_SVC /app/mcp/.venv/bin/python -u /tmp/split_processed.py $*"
}

# ── wipe: reset namespaces to empty AND clear their durable-queue state, together ────────────
# The trap this closes: wiping a graph but NOT its processed-keys makes re-ingest a no-op
# (every record is "already processed") -> the graph silently stays empty. Idempotency sets
# are per group (aimem:processed:<g>) so a scoped wipe clears exactly its own keys; the shared
# queue/dead streams are purged per group (queue_purge.py), never DELed whole — a whole-stream
# DEL would drop OTHER groups' pending episodes (same collateral class as a global set).
cmd_wipe() {
  local groups="" yes=""
  while [ $# -gt 0 ]; do case "$1" in
    --groups) groups="${2//,/ }"; shift 2;;
    --yes)    yes=1; shift;;
    *) echo "✗ unknown arg: $1"; return 1;;
  esac; done
  groups_or_die
  local targets="${groups:-$MEMORY_GROUPS}"
  echo "▸ wipe — namespaces: $targets"
  if [ -z "$groups" ]; then
    echo "  FULL wipe: graphs + processed-sets + whole queue/dead streams + writer-lock"
  else
    echo "  scoped wipe: those graphs + their processed-sets + their queue/dead entries"
    echo "  (other groups' processed-keys and pending/dead entries stay untouched)"
  fi
  if [ -z "$yes" ]; then
    printf "  This WIPES the graphs above + their durable-queue state. Type 'wipe' to proceed: "
    local ans; read -r ans; [ "$ans" = wipe ] || { echo "  aborted."; return 1; }
  fi
  echo "  [1/3] backup"; "$SCRIPT_DIR/backup.sh" >/dev/null && echo "    backup ok"
  echo "  [2/3] wipe graphs"; for g in $targets; do redis_query "$g" "MATCH (n) DETACH DELETE n" >/dev/null; echo "    wiped $g"; done
  echo "  [3/3] clear durable-queue state"
  for g in $targets; do redis_cmd "DEL aimem:processed:$g" >/dev/null; done
  redis_cmd "DEL aimem:processed" >/dev/null   # legacy pre-split global set, if any
  if [ -z "$groups" ]; then
    redis_cmd "DEL aimem:queue" >/dev/null; redis_cmd "DEL aimem:dead" >/dev/null
    # DEL aimem:queue drops the consumer group -> the live consumer would loop on NOGROUP until
    # it self-heals. Recreate the empty stream+group here so it never even notices (BUSYGROUP = fine).
    redis_cmd "XGROUP CREATE aimem:queue workers 0 MKSTREAM" >/dev/null 2>&1 || true
    redis_cmd "DEL aimem:writer-lock" >/dev/null
    echo "    cleared all processed-sets + queue/dead; recreated queue group; freed writer-lock"
  else
    local csv="${targets// /,}"
    ship_tool queue_purge.py
    onhost "$DOCKER exec $MCP_SVC /app/mcp/.venv/bin/python -u /tmp/queue_purge.py --stream queue --groups $csv --yes"
    onhost "$DOCKER exec $MCP_SVC /app/mcp/.venv/bin/python -u /tmp/queue_purge.py --stream dead --groups $csv --yes"
    echo "    cleared processed-sets + queue/dead entries of: $targets (other groups untouched)"
  fi
  echo "✓ wipe complete. Verify with migrate/reconcile.py (wiped groups empty, backlog/dead consistent)."
}

# ── route: point the MCP clients on this machine at another route to the same server ─────────────
# Same server, same tool names; only the URL of CLIENT_MCP_NAME in the client configs changes.
cmd_route() {
  local want="${1:-status}"
  [ -n "${MCP_ROUTES:-}" ] || { echo "✗ MCP_ROUTES not set (\"name=url name=url\")"; return 1; }
  local cfgs="${CLIENT_CONFIGS:-$HOME/.claude.json:$HOME/Library/Application Support/Claude/claude_desktop_config.json}"
  MCP_ROUTES="$MCP_ROUTES" CLIENT_MCP_NAME="${CLIENT_MCP_NAME:-memory}" CLIENT_CONFIGS="$cfgs" \
  python3 - "$want" <<'PY'
import json, os, sys, shutil, time, urllib.request, urllib.error
want = sys.argv[1]
routes = dict(r.split("=", 1) for r in os.environ["MCP_ROUTES"].split())
name = os.environ["CLIENT_MCP_NAME"]
files = [f for f in os.environ["CLIENT_CONFIGS"].split(":") if f]
known = set(routes.values())
label = {u: n for n, u in routes.items()}

def probe(url):
    try:
        urllib.request.urlopen(urllib.request.Request(url, method="GET"), timeout=4)
        return "bereikbaar"
    except urllib.error.HTTPError as e:
        return "bereikbaar (%d)" % e.code if e.code in (401, 405, 406) else "HTTP %d" % e.code
    except Exception as e:
        return "onbereikbaar (%s)" % type(e).__name__

def servers(d):
    out = []
    if isinstance(d.get("mcpServers"), dict) and name in d["mcpServers"]:
        out.append(d["mcpServers"][name])
    for proj in (d.get("projects") or {}).values():
        if isinstance(proj, dict) and isinstance(proj.get("mcpServers"), dict) and name in proj["mcpServers"]:
            out.append(proj["mcpServers"][name])
    return out

def urls_in(srv):
    found = []
    if srv.get("url") in known: found.append(srv["url"])
    found += [a for a in srv.get("args", []) if a in known]
    return found

def retarget(srv, url):
    n = 0
    if srv.get("url") in known and srv["url"] != url: srv["url"] = url; n += 1
    if isinstance(srv.get("args"), list):
        for i, a in enumerate(srv["args"]):
            if a in known and a != url: srv["args"][i] = url; n += 1
    return n

if want == "status":
    for n_, u in routes.items(): print(f"  route {n_:8} {u}  — {probe(u)}")
    for f in files:
        if not os.path.exists(f): print(f"  · {f}: ontbreekt"); continue
        cur = sorted({u for s in servers(json.load(open(f))) for u in urls_in(s)})
        print(f"  · {f}: " + (", ".join(label[u] for u in cur) if cur else f"geen bekende route voor '{name}'"))
    sys.exit(0)

if want not in routes:
    print(f"✗ onbekende route '{want}' (bekend: {', '.join(routes)})"); sys.exit(1)
url = routes[want]
state = probe(url)
if not state.startswith("bereikbaar"):
    print(f"✗ route {want} is {state} — niets gewijzigd"); sys.exit(1)
stamp = time.strftime("%Y%m%d-%H%M%S")
for f in files:
    if not os.path.exists(f): print(f"  · {f}: ontbreekt, overgeslagen"); continue
    d = json.load(open(f)); n = sum(retarget(s, url) for s in servers(d))
    if not n: print(f"  · {f}: staat al op {want}"); continue
    shutil.copy2(f, f"{f}.bak-route-{stamp}")
    tmp = f + ".tmp-route"; json.dump(d, open(tmp, "w"), indent=2); os.replace(tmp, f)
    print(f"  ✓ {f}: {n} verwijzing(en) → {want}")
print(f"✓ route {want} ({url}, {state}). Claude Code: /mcp reconnect of een nieuwe sessie; Claude Desktop: herstarten.")
PY
}

case "${1:-}" in
  doctor)      cmd_doctor ;;
  status)      cmd_status ;;
  switch)      shift; cmd_switch "$@" ;;
  reindex)     shift; cmd_reindex "$@" ;;
  ingest)      shift; cmd_ingest "$@" ;;
  enqueue)     shift; cmd_enqueue "$@" ;;
  dead-letter) shift; cmd_deadletter "$@" ;;
  dedup)       shift; cmd_dedup "$@" ;;
  split-processed) shift; cmd_splitprocessed "$@" ;;
  wipe)        shift; cmd_wipe "$@" ;;
  render)      shift; cmd_render "$@" ;;
  up)          cmd_up ;;
  drift)       cmd_drift ;;
  route)       shift; cmd_route "$@" ;;
  *) echo "memctl.sh — render [<profile>] | up | drift (rendered mode) | route [status|<name>] | doctor | status | switch <profile> | reindex --to <profile> [...] | ingest <chunks.jsonl> [...] | dead-letter --list|--replay|--purge [...] | dedup --groups a,b [--apply] | split-processed --groups a,b [...] | wipe [--groups a,b] [--yes]"; list_profiles ;;
esac
