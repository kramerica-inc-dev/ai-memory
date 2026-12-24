#!/usr/bin/env python3
"""
Build-time patch: optional `valid_at` on the MCP tool add_memory.

Graphiti dates an episode by its reference_time: it becomes the episode's valid_at, anchors
relative dates in the extraction ("last week", "since Tuesday") and the valid_at of the facts
extracted from it, and selects the earlier episodes shown as context. Upstream add_memory has
no way to say when the content held, so a note written down weeks after the fact ("status as
of 2 December") is dated on the day it is stored. With the durable queue the default is now
the submission time (queue_service_durable.py, `submitted_at`); this patch lets the caller
give the moment the content held:

    add_memory(name=..., episode_body=..., group_id=..., valid_at="2026-12-02")

`valid_at` is an ISO 8601 date (read as 00:00 UTC) or date-time (offset optional, without one
it counts as UTC). It is validated by normalize_valid_at in the durable queue module, which is
also what the queue stores; anything unparseable, before 1900 or more than a day in the future
is refused, fail-closed, with an error naming the problem. An omitted or blank valid_at leaves
the call exactly as before. The episode then records the submission time in its
source_description (`[submitted: <ISO>]`), so submission, validity and processing (graphiti's
created_at) stay apart. See docs/dating.md (docs/datering.md in a Dutch deployment).

Requires queue_service_durable.py installed as services/queue_service.py: the import of
normalize_valid_at fails the server start on the stock queue service instead of silently
dropping the argument. Apply after patch-mcp-strict-group-id.py (the anchors below do not
depend on it, but its guards should refuse a mangled call before valid_at is looked at).

Idempotent; fails the build loudly if the upstream code no longer matches. All fragments are
checked before anything is written.
"""
import sys

PATH = "/app/mcp/src/graphiti_mcp_server.py"

MARKER = "PATCH (ai-memory): valid_at"

FRAGMENTS = (
    (
        "import",
        "from services.queue_service import QueueService\n",
        "from services.queue_service import QueueService\n"
        "from services.queue_service import normalize_valid_at  # PATCH (ai-memory): valid_at\n",
    ),
    (
        "signature",
        "    uuid: str | None = None,\n"
        ") -> SuccessResponse | ErrorResponse:\n"
        '    """Add an episode to memory.',
        "    uuid: str | None = None,\n"
        "    valid_at: str | None = None,\n"
        ") -> SuccessResponse | ErrorResponse:\n"
        '    """Add an episode to memory.',
    ),
    (
        "docstring",
        "        uuid (str, optional): Optional UUID for the episode\n",
        "        uuid (str, optional): Optional UUID for the episode\n"
        "        valid_at (str, optional): When the content held, as an ISO 8601 date or date-time\n"
        "                                  (e.g. '2026-12-02' or '2026-12-02T14:30:00+01:00'; no\n"
        "                                  offset = UTC). Give it when recording something after the\n"
        "                                  fact (a status as of an earlier date, notes from an older\n"
        "                                  session); it dates the episode and anchors relative dates\n"
        "                                  in the text. Omit it for things that hold now: the episode\n"
        "                                  is then dated by the moment of this call. Refused when not\n"
        "                                  parseable or more than one day in the future.\n",
    ),
    (
        "validation",
        "        # Submit to queue service for async processing\n",
        "        # PATCH (ai-memory): valid_at - validate before queueing, fail closed. A wrong\n"
        "        # date is worse than a refusal: it would anchor relative dates and the facts'\n"
        "        # valid_at on a moment the content never held.\n"
        "        try:\n"
        "            valid_at_iso = normalize_valid_at(valid_at)\n"
        "        except ValueError as e:\n"
        "            return ErrorResponse(error=f'add_memory refused: {e}')\n"
        "\n"
        "        # Submit to queue service for async processing\n",
    ),
    (
        "queue-call",
        "            uuid=uuid or None,  # Ensure None is passed if uuid is None\n"
        "        )\n",
        "            uuid=uuid or None,  # Ensure None is passed if uuid is None\n"
        "            valid_at=valid_at_iso,\n"
        "        )\n",
    ),
    (
        "response",
        "            message=f\"Episode '{name}' queued for processing in group '{effective_group_id}'\"\n",
        "            message=f\"Episode '{name}' queued for processing in group '{effective_group_id}'\"\n"
        "            + (f' (valid_at {valid_at_iso})' if valid_at_iso else '')\n",
    ),
)


def main() -> int:
    src = open(PATH, encoding="utf-8").read()
    if MARKER in src:
        print("graphiti_mcp_server.py: add_memory valid_at already patched")
        return 0
    for name, old, _ in FRAGMENTS:
        n = src.count(old)
        if n != 1:
            print(
                f"graphiti_mcp_server.py: expected 1 match for {name}, found {n} - aborting",
                file=sys.stderr,
            )
            return 1
    for _, old, new in FRAGMENTS:
        src = src.replace(old, new)
    compile(src, PATH, "exec")
    open(PATH, "w", encoding="utf-8").write(src)
    print(f"graphiti_mcp_server.py: add_memory valid_at applied ({len(FRAGMENTS)} fragments)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
