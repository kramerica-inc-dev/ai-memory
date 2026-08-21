#!/usr/bin/env python3
"""
Build-time patch: allow an empty or absent GRAPHITI_GROUP_ID (no default namespace).

Every read tool in the MCP server falls back to the configured default group when the
caller passes no group_ids:

    effective_group_ids = (
        group_ids
        if group_ids is not None
        else [config.graphiti.group_id]
        if config.graphiti.group_id
        else []
    )

(search_nodes, search_memory_facts, get_episodes; clear_graph has its own variant.)
The `else []` branch is what patch-mcp-search-tools.py fans out over: an empty list
means "search every graph". As long as a default group is configured that branch is
unreachable, so a search without group_ids reads exactly one graph — here the near
empty `main` — and returns nothing while the data sits in the six other graphs. The
failure is silent: no error, just an empty result set.

Emptying the env var is the obvious fix and does not work on the stock image. The
config loader (config/schema.py, YamlSettingsSource._expand_env_vars) resolves
`group_id: ${GRAPHITI_GROUP_ID:main}` and deliberately converts a resolved empty
string to None for optional fields — but the field is declared

    group_id: str = Field(default='main', description='Group ID')

so None fails validation and the container never starts:

    ValidationError: 1 validation error for GraphitiConfig
    graphiti.group_id
      Input should be a valid string [type=string_type, input_value=None, ...]

Observed live on 2026-08-20 (restart loop, rolled back the same evening).

Chosen form: `str | None = Field(default=None)` plus normalisation in the class's
existing model_post_init, which strips the value and maps a blank one to None. Two
reasons for that combination over a bare `str | None`:

  * Every consumer already tests `if config.graphiti.group_id`, so the meaningful
    states are "a name" and "nothing". Leaving both '' and None in circulation gives
    two spellings of "nothing"; normalising to None gives one.
  * The loader's blank-to-None conversion only fires on a value that is entirely one
    `${VAR}` expression. A literal `group_id: "  "` in config.yaml, or a padded real
    value (`group_id: " tooling "`), passes through untouched and stays truthy — the
    first would send every default-routed read to a graph named '  ', the second
    would open a second graph next to 'tooling'. Normalising in model_post_init makes
    the invariant hold for every source, not just the env-var one.

The default moves from 'main' to None on purpose: an implicit namespace is what made
the misroutes of 2026-07-25 (writes) and this read defect possible. Deployments that
want one still get it from config.yaml or the env var. Note that a default in
config.yaml (`${GRAPHITI_GROUP_ID:main}`) outranks the field default, so the env var
must actually be set to empty for reads to fan out.

Four further sites read config.graphiti.group_id and are patched here as well:

  1. clear_graph — upstream writes
         group_ids or [config.graphiti.group_id] if config.graphiti.group_id else []
     which Python parses as `(group_ids or [default]) if default else []`. Without a
     default that collapses to [] even for an EXPLICIT group_ids argument, and the
     tool refuses every call. Fixed by grouping the fallback instead of the whole
     expression; explicit group_ids now win, an absent default means refuse. Clearing
     a graph is destructive and must never be aimed by a fallback.
  2. add_memory — `effective_group_id = group_id or config.graphiti.group_id` yields
     None once the default is gone. patch-mcp-strict-group-id.py already refuses
     before this point, but its escape hatch (MCP_STRICT_GROUP_ID=false) reopens the
     path, and the durable queue would then XADD a None field and fail with a redis
     type error. Refuse with a readable reason instead.
  3. get_episodes — its empty-group_ids branch is an upstream stub ("For now, return
     empty list"), unreachable as long as a default group exists. Without one it turns
     every unfiltered call into a confident "No episodes found" over a populated
     graph: the same silent-empty failure patch-mcp-search-tools.py removed from
     search. It now fans out over all graphs the same way, and since 2026-08-21
     interleaves the per-graph lists (merge_episodes, added by
     patch-mcp-episode-tools.py, which runs earlier in the Dockerfile) instead of
     appending them — appending and then cutting to max_episodes gave the first graph
     the whole budget.
  4. The two startup log lines, which would otherwise print 'group_id: None' — the
     one place an operator looks to see whether the fan-out is actually armed.

Idempotent; fails the build loudly if the upstream code no longer matches.
"""

import sys

SCHEMA_PATH = '/app/mcp/src/config/schema.py'
SERVER_PATH = '/app/mcp/src/graphiti_mcp_server.py'

MARKER = 'PATCH (ai-memory): optional group_id'

SCHEMA_OLD_FIELD = "    group_id: str = Field(default='main', description='Group ID')\n"
SCHEMA_NEW_FIELD = (
    "    # PATCH (ai-memory): optional group_id - no implicit default namespace. An\n"
    "    # empty GRAPHITI_GROUP_ID reaches this field as None (the YAML source converts\n"
    "    # a resolved empty string to None), which a plain `str` rejects at startup.\n"
    "    # Falsy here means 'no default group', which is what makes reads without\n"
    "    # group_ids fan out over every graph instead of hitting one default graph.\n"
    "    group_id: str | None = Field(default=None, description='Group ID')\n"
)

SCHEMA_OLD_POST_INIT = (
    "    def model_post_init(self, __context) -> None:\n"
    '        """Convert None to empty string for episode_id_prefix."""\n'
    "        if self.episode_id_prefix is None:\n"
    "            self.episode_id_prefix = ''\n"
)
SCHEMA_NEW_POST_INIT = (
    "    def model_post_init(self, __context) -> None:\n"
    '        """Convert None to empty string for episode_id_prefix."""\n'
    "        if self.episode_id_prefix is None:\n"
    "            self.episode_id_prefix = ''\n"
    "        # PATCH (ai-memory): optional group_id - one spelling of 'no default'.\n"
    "        # A blank or whitespace-only value becomes None so that every\n"
    "        # `if config.graphiti.group_id` test is a reliable question; a real value\n"
    "        # is stripped so ' tooling ' cannot become a second graph next to\n"
    "        # 'tooling'.\n"
    "        if self.group_id is not None:\n"
    "            self.group_id = self.group_id.strip() or None\n"
)

SERVER_OLD_CLEAR = (
    "        # Use the provided group_ids or fall back to the default from config if none provided\n"
    "        effective_group_ids = (\n"
    "            group_ids or [config.graphiti.group_id] if config.graphiti.group_id else []\n"
    "        )\n"
)
SERVER_NEW_CLEAR = (
    "        # PATCH (ai-memory): optional group_id - the upstream expression parses as\n"
    "        # `(group_ids or [default]) if default else []`, so without a configured\n"
    "        # default even an EXPLICIT group_ids argument collapses to [] and this tool\n"
    "        # refuses every call. Group the fallback instead of the whole expression:\n"
    "        # explicit group_ids win, and no default means refuse rather than aim a\n"
    "        # destructive operation with a fallback.\n"
    "        effective_group_ids = group_ids or (\n"
    "            [config.graphiti.group_id] if config.graphiti.group_id else []\n"
    "        )\n"
)

SERVER_OLD_ADD = (
    "        # Use the provided group_id or fall back to the default from config\n"
    "        effective_group_id = group_id or config.graphiti.group_id\n"
)
SERVER_NEW_ADD = (
    "        # Use the provided group_id or fall back to the default from config\n"
    "        effective_group_id = group_id or config.graphiti.group_id\n"
    "        # PATCH (ai-memory): optional group_id - with no default configured this\n"
    "        # fallback yields None. Only reachable with MCP_STRICT_GROUP_ID=false (the\n"
    "        # strict guard above refuses first); the durable queue would then XADD a\n"
    "        # None field and fail with a redis type error instead of a usable message.\n"
    "        if not (effective_group_id or '').strip():\n"
    "            return ErrorResponse(\n"
    "                error=(\n"
    "                    'add_memory refused: no group_id on the call and no default '\n"
    "                    'group configured (GRAPHITI_GROUP_ID is empty). Pass group_id '\n"
    "                    'explicitly.'\n"
    "                )\n"
    "            )\n"
)

SERVER_OLD_EPISODES = (
    '        else:\n'
    '            # If no group IDs, we need to use a different approach\n'
    '            # For now, return empty list when no group IDs specified\n'
    '            episodes = []\n'
)
SERVER_NEW_EPISODES = (
    '        else:\n'
    '            # PATCH (ai-memory): optional group_id - upstream returns an empty\n'
    '            # list here, a branch that was unreachable while a default group was\n'
    '            # always configured. Without one, an unfiltered get_episodes() would\n'
    '            # report "No episodes found" over a populated graph. Fan out over\n'
    '            # every graph instead, as patch-mcp-search-tools.py does; per-graph\n'
    '            # failures degrade to partial results. The lists are interleaved by\n'
    '            # merge_episodes (imported in the branch above), so max_episodes is\n'
    '            # spread over the graphs instead of being filled by whichever graph\n'
    '            # list_graphs() happens to name first.\n'
    '            per_graph_episodes = []\n'
    '            for graph_name in await client.driver.client.list_graphs():\n'
    '                group_driver = client.driver.clone(database=graph_name)\n'
    '                try:\n'
    '                    per_graph_episodes.append(\n'
    '                        await EpisodicNode.get_by_group_ids(\n'
    '                            group_driver, [graph_name], limit=max_episodes\n'
    '                        )\n'
    '                    )\n'
    '                except Exception as group_error:  # noqa: BLE001 - partial results\n'
    "                    logger.warning(f'get_episodes failed for graph {graph_name}: {group_error}')\n"
    '            episodes = merge_episodes(per_graph_episodes, limit=max_episodes)\n'
)

SERVER_OLD_LOG_INIT = (
    "            logger.info(f'Using group_id: {self.config.graphiti.group_id}')\n"
)
SERVER_NEW_LOG_INIT = (
    "            # PATCH (ai-memory): optional group_id - say what an absent default\n"
    "            # means instead of logging the word None.\n"
    "            logger.info(\n"
    "                f'Using group_id: {self.config.graphiti.group_id}'\n"
    "                if self.config.graphiti.group_id\n"
    "                else 'Using group_id: (none) - reads without group_ids fan out over all graphs'\n"
    "            )\n"
)

SERVER_OLD_LOG_STARTUP = "    logger.info(f'  - Group ID: {config.graphiti.group_id}')\n"
SERVER_NEW_LOG_STARTUP = (
    "    # PATCH (ai-memory): optional group_id - see the note at 'Using group_id'.\n"
    "    logger.info(f'  - Group ID: {config.graphiti.group_id or \"(none) - fan out over all graphs\"}')\n"
)

FILES = (
    (
        SCHEMA_PATH,
        'schema.py',
        (
            (SCHEMA_OLD_FIELD, SCHEMA_NEW_FIELD, 'group_id-field-declaration'),
            (SCHEMA_OLD_POST_INIT, SCHEMA_NEW_POST_INIT, 'group_id-normalisation'),
        ),
    ),
    (
        SERVER_PATH,
        'graphiti_mcp_server.py',
        (
            (SERVER_OLD_CLEAR, SERVER_NEW_CLEAR, 'clear_graph-precedence'),
            (SERVER_OLD_ADD, SERVER_NEW_ADD, 'add_memory-no-default-guard'),
            (SERVER_OLD_EPISODES, SERVER_NEW_EPISODES, 'get_episodes-fan-out'),
            (SERVER_OLD_LOG_INIT, SERVER_NEW_LOG_INIT, 'init-log-line'),
            (SERVER_OLD_LOG_STARTUP, SERVER_NEW_LOG_STARTUP, 'startup-log-line'),
        ),
    ),
)


def main() -> int:
    # Two passes over both files: verify every fragment first, write only when all of
    # them match. A single half-patched file would otherwise survive a failed build in
    # the layer cache and make the next run's error message point at the wrong place.
    pending = []
    for path, label, fragments in FILES:
        src = open(path, encoding='utf-8').read()
        if MARKER in src:
            print(f'{label}: optional group_id already patched')
            continue
        for old, _, name in fragments:
            n = src.count(old)
            if n != 1:
                print(
                    f'{label}: expected 1 match for {name}, found {n} - aborting',
                    file=sys.stderr,
                )
                return 1
        pending.append((path, label, fragments, src))
    for path, label, fragments, src in pending:
        for old, new, _ in fragments:
            src = src.replace(old, new)
        open(path, 'w', encoding='utf-8').write(src)
        print(f'{label}: optional group_id applied ({len(fragments)} fragments)')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
