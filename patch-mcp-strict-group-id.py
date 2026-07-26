#!/usr/bin/env python3
"""
Build-time patch: make add_memory fail closed on a missing or mangled group_id.

Upstream add_memory falls back to the config default when the caller omits group_id:

    effective_group_id = group_id or config.graphiti.group_id

With GRAPHITI_GROUP_ID=main (docker-compose.yml) that turns any client-side loss of
the argument into a SILENT misroute: the write succeeds, the caller sees "queued for
processing", and the facts end up in a namespace nobody queries.

Observed 2026-07-25. An MCP client serialises tool calls as XML-ish tags and its
parser trips over angle brackets in the payload: an episode_body containing
placeholders like <gebied> or <VMID> ended the body element early, after which every
following argument — group_id included — was swallowed into the text. Two episodes
meant for group 'tooling' landed in 'main' that day, each carrying the literal
framing tail in its content, and nothing anywhere reported a problem.

Two guards, both fail-closed, because a wrong namespace is worse than a refusal:

1. group_id must be present and non-empty. No fallback to the config default.
2. name / episode_body / source_description must not contain tool-call framing
   markers. Their presence proves the payload was truncated client-side, so the
   text is incomplete even when group_id happens to survive.

Escape hatch: MCP_STRICT_GROUP_ID=false restores upstream behaviour without a
rebuild (read per call, so a container restart suffices).

Idempotent; fails the build loudly if the upstream code no longer matches.
"""
import sys

PATH = "/app/mcp/src/graphiti_mcp_server.py"

MARKER = "PATCH (ai-memory): strict group_id"

OLD = (
    "    try:\n"
    "        # Use the provided group_id or fall back to the default from config\n"
    "        effective_group_id = group_id or config.graphiti.group_id\n"
)

NEW = (
    "    try:\n"
    "        # PATCH (ai-memory): strict group_id - fail closed rather than silently\n"
    "        # writing into the config-default group. A client that loses the argument\n"
    "        # (observed 2026-07-25: an XML tool-call parser broke on angle brackets in\n"
    "        # episode_body and swallowed every argument after it) would otherwise get a\n"
    "        # success response while the episode lands in the default namespace.\n"
    "        # Escape hatch: MCP_STRICT_GROUP_ID=false restores the upstream fallback.\n"
    "        if os.environ.get('MCP_STRICT_GROUP_ID', 'true').strip().lower() not in (\n"
    "            '0',\n"
    "            'false',\n"
    "            'no',\n"
    "            'off',\n"
    "        ):\n"
    "            if not (group_id or '').strip():\n"
    "                return ErrorResponse(\n"
    "                    error=(\n"
    "                        'add_memory refused: no explicit group_id. This deployment '\n"
    "                        'requires one on every call. If you did pass group_id, the '\n"
    "                        'client dropped it while parsing the tool call - resend '\n"
    "                        'without angle-bracket placeholders in the text.'\n"
    "                    )\n"
    "                )\n"
    "            # Markers are assembled from fragments on purpose: written out in full\n"
    "            # they would corrupt this very file when an agent reads or rewrites it.\n"
    "            framing_markers = (\n"
    "                '</' + 'episode_body>',\n"
    "                '<' + 'parameter name=',\n"
    "                '</' + 'parameter>',\n"
    "                '</' + 'invoke>',\n"
    "            )\n"
    "            for field_name, field_value in (\n"
    "                ('name', name),\n"
    "                ('episode_body', episode_body),\n"
    "                ('source_description', source_description),\n"
    "            ):\n"
    "                for marker in framing_markers:\n"
    "                    if marker in (field_value or ''):\n"
    "                        return ErrorResponse(\n"
    "                            error=(\n"
    "                                f'add_memory refused: {field_name} contains the '\n"
    "                                f'tool-call framing marker {marker!r}, so the '\n"
    "                                'payload was truncated by the client before it '\n"
    "                                'reached the server. Resend without angle-bracket '\n"
    "                                'placeholders in the text.'\n"
    "                            )\n"
    "                        )\n"
    "        # Use the provided group_id or fall back to the default from config\n"
    "        effective_group_id = group_id or config.graphiti.group_id\n"
)


def main() -> int:
    src = open(PATH, encoding="utf-8").read()
    if MARKER in src:
        print("graphiti_mcp_server.py: strict group_id guard already patched")
        return 0
    n = src.count(OLD)
    if n != 1:
        print(
            f"graphiti_mcp_server.py: expected 1 match for the add_memory group_id "
            f"fallback, found {n} - aborting",
            file=sys.stderr,
        )
        return 1
    src = src.replace(OLD, NEW)
    open(PATH, "w", encoding="utf-8").write(src)
    print("graphiti_mcp_server.py: strict group_id guard inserted")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
