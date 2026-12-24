# Architecture

The tool is a thin, provider-agnostic control layer around Graphiti + FalkorDB, exposed over MCP.
This document describes the layers and the one-line rationale behind each design choice.

## Upstream & attribution

This project stands on:

- **Graphiti** — [github.com/getzep/graphiti](https://github.com/getzep/graphiti) — the temporal
  knowledge-graph engine and MCP server. It does the heavy lifting (episodes, entities, temporal
  facts, dedup, search); this repo is deployment glue + a provider control plane around it.
- **`zepai/knowledge-graph-mcp`** — the standalone Graphiti MCP server container image, pinned
  here to the `graphiti-0.28.2` build (see `Dockerfile`).
- **FalkorDB**, **Caddy**, and (optionally) **infinity** (bge-m3 embeddings) as the surrounding
  services.

The `Dockerfile` adds native provider SDKs and three small **version-specific compatibility
patches** (see below and `patch-anthropic-client.py`). Nothing there is secret — it is purely glue
to make graphiti-core 0.28.2 behave against current provider APIs; revisit it when you bump the
base image.

## Layers

```
MCP clients ─HTTP/MCP─► Caddy :8000 ─► graphiti-mcp ─► FalkorDB
                          (Host rewrite)   (MCP server)    (graph + vector index)
                                              │
                     ┌────────────────────────┼────────────────────────┐
                     ▼                         ▼                        ▼
              extraction LLM             embedder                 reranker
        (OpenAI/Anthropic/Gemini/    (Gemini or OpenAI-compat:   (OpenAI-compatible
         Ollama via gateway)          infinity/bge-m3, Ollama)    logprobs endpoint)
```

- **Caddy** is the only published port. It rewrites the `Host` header to `localhost` and strips
  `Origin` so MCP clients on a tailnet do not trip FastMCP's DNS-rebinding protection.
- **graphiti-mcp** is a locally built image: a standalone knowledge-graph-mcp base + native
  provider SDKs (`google-genai`, `anthropic`) + a couple of build-time patches (see below).
- **FalkorDB** holds one graph per `group_id`, including the vector index for semantic search.

## Design choices (one-line rationale)

- **FalkorDB as the graph DB** — a single Redis-module process gives graph + vector search with a
  trivial deploy (one container, RDB snapshot persistence); no separate vector store to run.
- **Graphiti for temporal memory** — facts carry validity time and are *superseded* rather than
  overwritten, so "what changed / what was true then" is answerable; new info invalidates old.
- **Provider-agnostic via env, not code** — `config.yaml` expands `${VAR:default}` on the
  `provider:` string itself, so `profiles/*.env` + a restart swaps providers with no config edit.
- **Three independent provider layers** — extraction LLM, embedder, and reranker are chosen
  separately, so you can (e.g.) run local embeddings while keeping a cloud extraction LLM.
- **`memctl switch` vs `memctl reindex`** — an LLM swap is cheap and hot (vectors stay valid); an
  embedder model/dimension change invalidates every stored vector, so it is a separate, guarded,
  destructive reindex. `switch` refuses embedder changes to prevent silent 0-result search.
- **Dimension consistency guard** — `EMBEDDER_DIMENSIONS` must equal `EMBEDDING_DIM`; otherwise
  vector search breaks after a FalkorDB restart. `memctl doctor` asserts this on the live env.
- **Three ingest routes** — bulk (`add_episode_bulk`) dedups across a whole batch in one pass for
  cheap onboarding; serial (`memctl enqueue` → durable queue) trades speed for per-episode
  isolation, the route for rebuilds and dense content; per-episode (`add_memory`) does full dedup
  for accurate daily writes. Bulk deliberately has NO in-batch retry: a batch can partially land
  before an exception, so re-submitting would duplicate episodes — failures dead-letter instead,
  and `memctl dedup` corrects duplicate episodes in place (via `remove_episode`, shared facts
  survive) so a corrupted graph never needs a from-scratch rebuild. Accepted direction: the bulk
  route's LLM calls move to the Message Batches API (50% cheaper, latency-irrelevant for
  onboarding) — see `docs/DESIGN-batch-bulk-ingest.md`.
- **Sanitizer hygiene gate** — all ingest paths scrub text through a secret-sanitizer *before* it
  reaches the LLM or the graph, fail-closed (no sanitizer reachable = no ingest), so credentials
  and PII never leak into memory. Detected secrets belong in your own secret manager, not the graph.
- **Idempotent ingest with ledgers** — `backfill.py` (a line ledger) and `index_files.py` (a
  `path -> sha256` ledger) make re-runs cheap and duplicate-free; `verify_index.py` reconciles the
  ledger against what actually landed in FalkorDB (the queue is in-memory and can drop on restart).
- **Content lives in config, not code** — namespaces and directory/project routing come from
  `config/mapping.yaml`; the scripts fail closed if it is missing rather than assuming a taxonomy.

## Build-time patches (Dockerfile)

These adapt a pinned Graphiti version to current provider behavior. They are optional depending on
your provider; keep, adjust, or drop them:

- **Drop `temperature` for Anthropic** — some newer Claude models reject the parameter (400).
- **Structured output via `messages.parse()`** — plain forced tool-use intermittently emitted a
  malformed `tool_use.input` on some Claude models, dropping episodes; `parse()` is schema-
  constrained. Falls back to the original path on error. See `patch-anthropic-client.py`.
- **`reasoning='low'` for gpt-5-family** — some variants reject `'minimal'` (400).
- **FalkorDB fulltext hardening** — group_id escaping (backport of upstream PR #1549), an
  empty/stopword-only query guard (upstream #1337/#1440) and a backtick separator (#1440), in
  BOTH duplicated fulltext builders; malformed RediSearch queries were dead-lettering episodes.
  See `patch-falkor-fulltext-escape.py` (+ `-driver` sibling).
- **Empty graph name guard** — an empty group_id built a driver whose first query crashed
  falkordb-py's `select_graph('')` with a misleading TypeError (getzep/graphiti#1650 and
  FalkorDB/falkordb-py#244, both reported by us). `clone()`/`_get_graph()` now fall back to the
  driver's default database. See `patch-falkor-empty-graphname.py`. The ops-side feeder is also
  fixed: `migrate/dead_letter.py --replay` skips entries without a usable group_id and
  `migrate/bulk_ingest.py` dead-letters in the canonical field shape.
- **Edge fulltext perf** — `edge_fulltext_search` re-MATCHed every fulltext hit by uuid (a
  per-hit label scan over all Entity nodes, O(hits × nodes)), blowing past even multi-minute
  query timeouts on dense graphs; hits are now consumed directly via `startNode()`/`endNode()`
  (upstream #1272). See `patch-falkor-edge-fulltext-scan.py` (+ `-searchutils` sibling — the
  path actually live in 0.28.2).
- **Group-graph-aware MCP episode tools (FalkorDB)** — `get_episodes`/`delete_episode`
  queried the shared driver's current graph (default_db or the last-written group) instead of
  the requested group's graph, reporting existing episodes as missing (reported upstream as
  getzep/graphiti#1651). The handlers now clone the driver per group; `delete_episode` gains
  an optional `group_id` and otherwise scans graphs for the uuid. See
  `patch-mcp-episode-tools.py`.
- **Optional group_id (no default namespace)** — every read tool falls back to
  `config.graphiti.group_id` when the caller passes no `group_ids`, so a configured default
  makes the group-graph fan-out unreachable and an unfiltered read returns whatever lives in
  that one graph. Emptying the env var was not possible: the config loader turns a blank
  value into `None` while the field was declared `str`, so the server refused to start. The
  field is now `str | None = None` (blank normalised to `None`), and `clear_graph`,
  `add_memory`, `get_episodes` and the startup log lines handle the absent default —
  `clear_graph` in particular had an operator-precedence bug that dropped an *explicit*
  `group_ids` argument once no default existed. Deployments that want a default namespace
  keep setting it in `config.yaml` or the env var. See `patch-mcp-optional-group-id.py`.
- **valid_at on add_memory** — upstream `add_memory` has no way to say when the content held,
  and the queue passed `reference_time=now` at processing time, so a retried, reclaimed or
  replayed episode was dated by the day it finally landed (one parked for 22 days included).
  That date anchors relative dates, the facts' `valid_at` and graphiti's invalidation direction,
  so a late old note could invalidate a newer fact. The queue now records `submitted_at` and uses
  it, or the caller's validated `valid_at`, as `reference_time`. See `patch-mcp-valid-at.py`,
  `queue_service_durable.py` and `docs/dating.md`.
- **Cross-graph merge for the read tools** — with one graph per group, a group-graph-aware read
  produces one result list per graph. Appending those and cutting back to the requested maximum
  gave the first graph in `list_graphs()` order the entire budget: measured 2026-08-21, an
  unfiltered fact search returned eight rows from one namespace for a question whose answer sat
  in another, which reads as an answer where the pre-fan-out behaviour at least read as "I do not
  know". Per-graph RRF ranks cannot fix it — they are rank-derived, so every graph's best hit
  scores the same regardless of relevance. The lists are now interleaved round-robin and ordered
  on cosine similarity against the embeddings already stored in the graph, which do share one
  vector space across graphs; an optional cross-encoder pass is env-gated
  (`MCP_SEARCH_RERANK_CANDIDATES`, default off — it is ~0.6 s per candidate on a small host).
  `get_episodes` carries no query and gets the interleave alone. See `mcp_search_merge.py`.

## Durability notes

- Data survives a reboot (FalkorDB RDB snapshot). But FalkorDB does not persist the vector index in
  RDB, and Graphiti rebuilds only the default group's index at startup — so right after a reboot,
  semantic search on a given group can return 0 results until the first write to that group rebuilds
  its index (self-heal). A warm-up `add_memory` per active group avoids the gap.
- The FalkorDB image's default `TIMEOUT 1000` is a hard 1s read-query limit that Graphiti's dedup
  fulltext queries outgrow as the graph grows; the compose file replaces it with
  `TIMEOUT_DEFAULT`/`TIMEOUT_MAX`. See `docs/DEPLOY.md`.
