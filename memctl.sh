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
#   PRODUCTION     1 = this target is production. switch, reindex and wipe are then refused, and so
#                  are a render of another profile than the one running and an `up` that would
#                  recreate a container (profile, env or images differ from what runs) — unless
#                  --productie is given. Read-only commands (status, doctor, drift, route) stay free.
#   PROEF_TARGET   the trial target (memctl.d/<name>.conf) named in that refusal; proef-clone and
#                  proef-opruimen move to it when they are started on a PRODUCTION target.
#
#   Trial clone (proef-clone / proef-opruimen): a copy of a production Proxmox LXC on its own CT,
#   driven from this machine over ssh. Set these in the trial target's conf:
#   PROXMOX_HOST   ssh target of the Proxmox node ("root@10.0.0.2"); PROXMOX_SSH_OPTS (default MEMORY_SSH_OPTS)
#   PROD_VMID      the production CT;  PROEF_VMID  the clone
#   PROEF_IP       the clone's address in CIDR ("10.0.0.91/24"); PROEF_GW (default: the production gateway)
#   PROEF_HOSTNAME hostname of the clone;  PROEF_TAGS  Proxmox tags (default "proef"; the IP is added)
#   PROEF_SNAPSHOT temporary snapshot name on PROD_VMID (default memctl-proef);  PROEF_STORAGE (default: same)
#   PROEF_WIPE_DIRS      dirs emptied in the clone before its first start (e.g. /var/lib/tailscale)
#   PROEF_EMPTY_FILES    files truncated there; globs allowed (e.g. /etc/app/kuma/*.url)
#   PROEF_DISABLE_UNITS  systemd units disabled and stopped there, masked where possible; globs allowed
#   PROEF_BACKUP_EXCLUDE 1 (default): add PROEF_VMID to `exclude` of every vzdump job with all=1, and
#                        take it out again in proef-opruimen
#   PROEF_HOOK     optional script (relative to this dir), called as `<hook> check|added|removed <vmid>`
#                  with PROXMOX_HOST/PROXMOX_SSH_OPTS in its env (e.g. a monitoring exclude list)
#   PROEF_GIT_REMOTE  optional: git remote added for the clone's checkout (rendered mode pushes code)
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
#   ./memctl.sh proef-clone          clone PROD_VMID to PROEF_VMID: isolated, own address, stack healthy
#   ./memctl.sh proef-opruimen       stop and destroy the clone, drop the snapshot and the backup exclude
#   --productie (anywhere on the line): allow a stack-changing command on a PRODUCTION=1 target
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

# --productie (alias --production) may stand anywhere on the line; strip it before dispatch.
FORCE_PRODUCTION=""
_args=()
for _a in "$@"; do case "$_a" in --productie|--production) FORCE_PRODUCTION=1 ;; *) _args+=("$_a") ;; esac; done
set -- ${_args[@]+"${_args[@]}"}
unset _a _args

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
  if is_production && [ "$profile" != "$(active_profile)" ]; then
    refuse_on_production render "it renders another profile than the one running; the next up would switch production"
  fi
  require_same_head
  render_on_target "$profile"
}

cmd_up() {
  [ "$ENV_MODE" = rendered ] || { echo "✗ up needs ENV_MODE=rendered (legacy: use switch)"; return 1; }
  require_same_head
  if is_production && ! stack_unchanged "$(active_profile)"; then
    refuse_on_production up "compose would recreate containers: the render, env or images differ from what runs (see ./memctl.sh drift)"
  fi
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

# ── production guard: trials belong on a clone (proef-clone), not on the live stack ──────────
# A target with PRODUCTION=1 refuses every command that changes the running stack or wipes its
# data, unless --productie is given. Read-only commands never come here.
is_production() { [ "${PRODUCTION:-0}" = 1 ]; }
refuse_on_production() {  # refuse_on_production <command> <reason>
  is_production || return 0
  if [ -n "$FORCE_PRODUCTION" ]; then
    echo "! target '${MEMCTL_TARGET:-}' is PRODUCTION — '$1' goes ahead because of --productie"
    return 0
  fi
  echo "✗ refused: '$1' on target '${MEMCTL_TARGET:-}', marked PRODUCTION=1 — $2."
  echo "  Trials run on a clone of production:"
  echo "    ./memctl.sh proef-clone                                      (isolated copy, own address)"
  echo "    MEMCTL_TARGET=${PROEF_TARGET:-<trial-target>} ./memctl.sh $1 …"
  echo "    ./memctl.sh proef-opruimen                                   (when done)"
  echo "  A deliberate change to production: repeat with --productie."
  exit 3
}
# 0 when `compose up -d` would recreate nothing: <profile> is the one in use and env, render and
# images match what runs (cmd_drift clean). Anything else — also "cannot check" — is a change.
stack_unchanged() {
  local ap; ap="$(active_profile)"
  [ -n "$ap" ] && [ "$ap" = "$1" ] || return 1
  [ "$ENV_MODE" = rendered ] || return 0
  cmd_drift >/dev/null 2>&1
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
  refuse_on_production switch "a switch recreates graphiti-mcp (open MCP sessions drop) and moves the extraction of every session to profile '$profile'"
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
  refuse_on_production reindex "it wipes and re-embeds production namespaces"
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
  refuse_on_production wipe "it deletes graphs and queue state of namespaces: $targets"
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

# ── trial clone: an isolated copy of production on its own Proxmox CT ────────────────────────
# proef-clone: temporary snapshot of PROD_VMID → full clone to PROEF_VMID (a running CT can only be
# cloned from a snapshot, and only a template gives a linked clone; a full clone also leaves no
# dependency on the snapshot, so it is removed right away) → own address, new MAC, link down,
# onboot 0 → offline: wipe/empty/disable what would reach the outside (tailnet state, monitoring
# pushes, timers) → start with the link down → drop the inherited durable queue (production's pending
# work must not be extracted a second time) → link up → wait until every service is healthy.
# The production CT itself is only snapshotted; nothing in it changes.
PROEF_MARK="memctl proef-clone"
pve() {
  # shellcheck disable=SC2086 — the ssh options are intentionally word-split into flags
  ssh ${PROXMOX_SSH_OPTS:-${MEMORY_SSH_OPTS:-}} -o ConnectTimeout=15 -o LogLevel=ERROR -o BatchMode=yes "$PROXMOX_HOST" "$@"
}
proef_conf() {
  local k miss=""
  for k in PROXMOX_HOST PROD_VMID PROEF_VMID PROEF_IP PROEF_HOSTNAME; do [ -n "${!k:-}" ] || miss="$miss $k"; done
  [ -z "$miss" ] || { echo "✗ not set for target '${MEMCTL_TARGET:-}':$miss (memctl.d/<target>.conf)"; return 1; }
  if is_production; then echo "✗ target '${MEMCTL_TARGET:-}' is PRODUCTION=1; proef-* run on the trial target"; return 1; fi
  case "$PROD_VMID$PROEF_VMID" in *[!0-9]*) echo "✗ PROD_VMID and PROEF_VMID must be numeric"; return 1 ;; esac
  [ "$PROD_VMID" != "$PROEF_VMID" ] || { echo "✗ PROEF_VMID equals PROD_VMID"; return 1; }
  case "$PROEF_IP" in */*) ;; *) echo "✗ PROEF_IP needs a prefix length (CIDR), e.g. 10.0.0.91/24"; return 1 ;; esac
  PROEF_SNAPSHOT="${PROEF_SNAPSHOT:-memctl-proef}"; PROEF_TAGS="${PROEF_TAGS:-proef}"
}
# net0 of production → net0 of the clone: own ip (+gw), no hwaddr (Proxmox draws a new MAC), no link_down.
proef_net0() {
  local out="" part gw="${PROEF_GW:-}" IFS=,
  for part in $1; do
    case "$part" in
      hwaddr=*|ip=*|link_down=*) ;;
      gw=*) [ -n "$gw" ] || gw="${part#gw=}" ;;
      *) out="$out${out:+,}$part" ;;
    esac
  done
  echo "$out,ip=$PROEF_IP${gw:+,gw=$gw}"
}
proef_hwaddr() { pve "pct config $1" | sed -n 's/^net0: .*hwaddr=\([^,]*\).*/\1/p'; }
proef_has_snapshot() { pve "pct listsnapshot $PROD_VMID" | awk -v s="$PROEF_SNAPSHOT" '$2 == s {f = 1} END {exit !f}'; }
# check | add | remove PROEF_VMID in `exclude` of every vzdump job that backs up all guests.
proef_backup_exclude() {
  [ "${PROEF_BACKUP_EXCLUDE:-1}" = 1 ] || return 0
  pve "python3 - $1 $PROEF_VMID" <<'PY'
import json, subprocess, sys
op, vmid = sys.argv[1], sys.argv[2]
jobs = json.loads(subprocess.check_output(["pvesh", "get", "/cluster/backup", "--output-format", "json"]))
rc = 0
for j in jobs:
    if j.get("type", "vzdump") != "vzdump" or not j.get("all"):
        continue
    ex = [x for x in str(j.get("exclude") or "").split(",") if x]
    if op == "check":
        if vmid in ex:
            print(f"✗ {vmid} is already in exclude of backup job {j['id'][:8]} ({','.join(ex)}); run proef-opruimen first")
            rc = 1
        continue
    new = ex + [vmid] if op == "add" and vmid not in ex else [x for x in ex if x != vmid]
    if new == ex:
        continue
    cmd = ["pvesh", "set", f"/cluster/backup/{j['id']}"]
    cmd += ["--exclude", ",".join(new)] if new else ["--delete", "exclude"]
    subprocess.check_call(cmd, stdout=subprocess.DEVNULL)
    print(f"    backup job {j['id'][:8]}: exclude {','.join(ex) or '-'} → {','.join(new) or '-'}")
sys.exit(rc)
PY
}
proef_hook() {
  [ -n "${PROEF_HOOK:-}" ] || return 0
  PROXMOX_HOST="$PROXMOX_HOST" PROXMOX_SSH_OPTS="${PROXMOX_SSH_OPTS:-${MEMORY_SSH_OPTS:-}}" \
    "$SCRIPT_DIR/$PROEF_HOOK" "$1" "$PROEF_VMID"
}

cmd_proef_clone() {
  proef_conf || return 1
  local t0 v="$PROEF_VMID" p="$PROD_VMID" s="$PROEF_SNAPSHOT" ip="${PROEF_IP%/*}" src_net0 net0 mac_p mac_v
  t0=$(date +%s)
  echo "▸ proef-clone — CT $p → CT $v ($PROEF_HOSTNAME, $PROEF_IP) on $PROXMOX_HOST"
  if pve "pct status $v" >/dev/null 2>&1; then echo "✗ CT $v already exists — first: ./memctl.sh proef-opruimen"; return 1; fi
  if pve "ping -c1 -W1 $ip" >/dev/null 2>&1; then echo "✗ $ip answers ping — the address is in use"; return 1; fi
  proef_backup_exclude check || return 1
  proef_hook check || return 1
  src_net0="$(pve "pct config $p" | sed -n 's/^net0: //p')"
  [ -n "$src_net0" ] || { echo "✗ cannot read net0 of CT $p"; return 1; }
  net0="$(proef_net0 "$src_net0")"

  echo "  [1/7] snapshot $p@$s, full clone → $v, snapshot removed"
  if proef_has_snapshot; then pve "pct delsnapshot $p $s" || return 1; fi
  pve "pct snapshot $p $s --description 'temporary, for $PROEF_MARK'" || return 1
  # no ':' in the text: Proxmox stores the description percent-encoded
  local desc="TRIAL clone of CT $p, made by $PROEF_MARK on $(date '+%F %Hh%M'). Not production - tailnet state wiped, timers off, monitoring pushes emptied, excluded from backup. Remove with memctl proef-opruimen"
  if ! pve "pct clone $p $v --snapname $s --full 1 --hostname $PROEF_HOSTNAME ${PROEF_STORAGE:+--storage $PROEF_STORAGE} --description '$desc'" >/dev/null; then
    pve "pct delsnapshot $p $s" || true
    echo "✗ pct clone failed"; return 1
  fi
  pve "pct delsnapshot $p $s" || echo "  ! snapshot $p@$s not removed — proef-opruimen retries"
  echo "    clone done after $(( $(date +%s) - t0 )) s"

  echo "  [2/7] config: own address, new MAC, link down, onboot 0, tags"
  pve "pct set $v --net0 '$net0,link_down=1' --onboot 0 --tags '$PROEF_TAGS;$ip'" || return 1
  mac_p="$(proef_hwaddr "$p")"; mac_v="$(proef_hwaddr "$v")"
  if [ -z "$mac_v" ] || [ "$mac_v" = "$mac_p" ]; then echo "✗ MAC of CT $v ('$mac_v') is not new — stopping, CT $v stays down"; return 1; fi
  net0="$net0,hwaddr=$mac_v"   # keep this MAC when the link comes up
  echo "    net0: $net0 (production MAC $mac_p)"

  echo "  [3/7] backup: keep CT $v out of it"
  proef_backup_exclude add || return 1
  proef_hook added || return 1

  echo "  [4/7] offline (pct mount): wipe, empty, disable"
  local q; q="$(printf '%q ' "$v" "${PROEF_WIPE_DIRS:-}" "${PROEF_EMPTY_FILES:-}" "${PROEF_DISABLE_UNITS:-}")"
  pve "bash -s -- $q" <<'SH' || return 1
set -eu
v=$1
# split the lists WITHOUT globbing here (a pattern must only expand inside the clone's rootfs)
read -ra wipe <<<"$2"; read -ra empty <<<"$3"; read -ra units <<<"$4"
pct mount "$v" >/dev/null
trap 'pct unmount "$v" >/dev/null 2>&1 || true' EXIT
R=/var/lib/lxc/$v/rootfs
[ -d "$R/etc" ] || { echo "✗ rootfs of $v is not mounted at $R"; exit 1; }
inside() { case "$(realpath -m "$1")" in "$R"/*) return 0 ;; *) echo "    ! skipped ${1#"$R"}: resolves outside the clone"; return 1 ;; esac; }
shopt -s nullglob
for d in ${wipe[@]+"${wipe[@]}"}; do
  [ -d "$R$d" ] && inside "$R$d" || continue
  find "$R$d" -mindepth 1 -delete; echo "    emptied $d"
done
for g in ${empty[@]+"${empty[@]}"}; do
  for f in $R$g; do
    [ -f "$f" ] && [ ! -L "$f" ] && inside "$f" || continue
    : > "$f"; echo "    emptied ${f#"$R"}"
  done
done
for g in ${units[@]+"${units[@]}"}; do
  for l in "$R"/etc/systemd/system/*.wants/$g; do
    [ -L "$l" ] && inside "$(dirname "$l")" || continue
    rm -f "$l"; echo "    disabled ${l#"$R"/etc/systemd/system/}"
  done
done
SH

  echo "  [5/7] start with the link down; units off, check"
  pve "pct start $v" || return 1
  pve "timeout 180 pct exec $v -- systemctl is-system-running --wait" >/dev/null 2>&1 || true
  pve "pct exec $v -- bash -s -- $(printf '%q' "${PROEF_DISABLE_UNITS:-}")" <<'SH' || return 1
set -u
read -ra units <<<"$1"
for g in ${units[@]+"${units[@]}"}; do
  for u in $(systemctl list-unit-files --no-legend "$g" | awk '{print $1}'); do
    systemctl disable --now "$u" >/dev/null 2>&1 || true
    systemctl mask "$u" >/dev/null 2>&1 || true   # refused for unit files in /etc: disabled is enough
    echo "    $u: $(systemctl is-enabled "$u" 2>/dev/null), $(systemctl is-active "$u" 2>/dev/null)"
  done
done
SH

  echo "  [6/7] drop the durable queue inherited from production"
  pve "pct exec $v -- bash -s -- $(printf '%q ' "$MEMORY_DIR" "$COMPOSE" "$DOCKER" "$FALKOR_SVC" "$MCP_COMPOSE_SVC")" <<'SH' || return 1
set -eu
dir=$1; compose=$2; docker=$3; falkor=$4; mcp=$5
cd "$dir"
for _ in $(seq 1 60); do
  [ "$($docker inspect -f '{{.State.Health.Status}}' "$falkor" 2>/dev/null)" = healthy ] && break; sleep 3
done
$compose stop "$mcp" >/dev/null 2>&1
set -a; . ./.env; set +a
r() { $docker exec "$falkor" redis-cli -a "$FALKORDB_PASSWORD" --no-auth-warning "$@"; }
echo "    queue held $(r XLEN aimem:queue) entries; emptied (consumer group recreated, writer-lock freed)"
r DEL aimem:queue aimem:writer-lock >/dev/null
r XGROUP CREATE aimem:queue workers 0 MKSTREAM >/dev/null
$compose start "$mcp" >/dev/null 2>&1
SH

  echo "  [7/7] link up, wait until every service is healthy"
  pve "pct set $v --net0 '$net0'" || return 1
  local i=0 ps n_svc n_ok
  until onhost true 2>/dev/null; do
    i=$((i + 5)); [ "$i" -le 60 ] || { echo "✗ ${MEMORY_HOST:-the clone} not reachable over ssh"; return 1; }; sleep 5
  done
  i=0
  while :; do
    n_svc="$(onhost "cd '$MEMORY_DIR' && $COMPOSE config --services | wc -l" | tr -d ' ')"
    ps="$(onhost "cd '$MEMORY_DIR' && $COMPOSE ps --format '{{.Service}} {{.Health}}'")"
    n_ok="$(grep -c ' healthy$' <<<"$ps" || true)"
    [ "$n_ok" = "$n_svc" ] && break
    i=$((i + 10)); [ "$i" -le 420 ] || { echo "✗ not all healthy after ${i}s:"; echo "$ps" | sed 's/^/    /'; return 1; }
    sleep 10
  done
  echo "$ps" | sed 's/^/    /'
  if [ -n "${PROEF_GIT_REMOTE:-}" ] && [ -n "$MEMORY_HOST" ]; then
    git -C "$SCRIPT_DIR" remote get-url "$PROEF_GIT_REMOTE" >/dev/null 2>&1 \
      || { git -C "$SCRIPT_DIR" remote add "$PROEF_GIT_REMOTE" "$MEMORY_HOST:$MEMORY_DIR" && echo "    git remote '$PROEF_GIT_REMOTE' → $MEMORY_HOST:$MEMORY_DIR"; }
  fi
  echo "✓ CT $v ready in $(( $(date +%s) - t0 )) s. Next: MEMCTL_TARGET=${MEMCTL_TARGET:-<trial>} ./memctl.sh doctor | switch <profile>"
}

cmd_proef_opruimen() {
  proef_conf || return 1
  local t0 v="$PROEF_VMID" p="$PROD_VMID" s="$PROEF_SNAPSHOT"
  t0=$(date +%s)
  echo "▸ proef-opruimen — CT $v on $PROXMOX_HOST"
  if pve "pct status $v" >/dev/null 2>&1; then
    local conf; conf="$(pve "pct config $v")"
    if ! grep -q "$PROEF_MARK" <<<"$conf"; then
      echo "✗ CT $v was not made by proef-clone (no '$PROEF_MARK' in its description) — not touching it"; return 1
    fi
    pve "pct status $v | grep -q running && pct stop $v; pct destroy $v" >/dev/null || return 1
    echo "  ✓ CT $v stopped and destroyed"
  else
    echo "  · CT $v does not exist"
  fi
  if proef_has_snapshot; then pve "pct delsnapshot $p $s" && echo "  ✓ snapshot $p@$s removed"; else echo "  · no snapshot $p@$s"; fi
  proef_backup_exclude remove || return 1
  proef_hook removed || return 1
  echo "✓ cleaned up in $(( $(date +%s) - t0 )) s"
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
  proef-clone|proef-opruimen)
    # A target that names a PROEF_TARGET (production) hands over: the clone settings live there.
    if [ -n "${PROEF_TARGET:-}" ] && [ "$PROEF_TARGET" != "${MEMCTL_TARGET:-}" ]; then
      MEMCTL_TARGET="$PROEF_TARGET" exec bash "$SCRIPT_DIR/memctl.sh" "$1"
    fi
    if [ "$1" = proef-clone ]; then cmd_proef_clone; else cmd_proef_opruimen; fi ;;
  *) echo "memctl.sh — render [<profile>] | up | drift (rendered mode) | route [status|<name>] | doctor | status | switch <profile> | reindex --to <profile> [...] | ingest <chunks.jsonl> [...] | dead-letter --list|--replay|--purge [...] | dedup --groups a,b [--apply] | split-processed --groups a,b [...] | wipe [--groups a,b] [--yes] | proef-clone | proef-opruimen   (--productie: allow a stack change on a PRODUCTION target)"; list_profiles ;;
esac
