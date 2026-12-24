# Dating: submission, validity, processing

Every episode carries three moments, so a timeline can be rebuilt afterwards, facts can be
checked against the moment they were known, and an old note that is stored late does not
overrule newer knowledge.

| moment | meaning | where it lives |
|---|---|---|
| submission | when add_memory (or enqueue/bulk) handed the episode over | queue entry `submitted_at`; in the graph: the episode's `valid_at`, or the `[submitted: <ISO>]` marker |
| validity | when the content held ("status as of ...") | optional `valid_at` on add_memory; in the graph: the episode's `valid_at` |
| processing | when graphiti extracted it | episode and edge `created_at` (graphiti sets these itself) |

## How an episode is dated

`queue_service_durable.py` stamps `submitted_at` (ISO 8601 UTC) on every queue entry. Each later
copy of the entry keeps it unchanged: a requeue after a failure, a reclaim of a stalled delivery,
the dead-letter entry, and `migrate/dead_letter.py --replay`. At processing time:

    reference_time = valid_at   if given
                   = submitted_at otherwise

Graphiti stores reference_time as the episode's `valid_at`, resolves relative dates in the text
against it ("last week", "since Tuesday"), gives present-tense facts it as their `valid_at`, and
selects the ten episodes before it as extraction context.

`valid_at` comes from the MCP tool (`patch-mcp-valid-at.py`):

    add_memory(name=..., episode_body=..., group_id=..., valid_at="2026-12-02")

It takes an ISO 8601 date (read as 00:00 UTC) or date-time (offset optional; without one it
counts as UTC). It is refused, and nothing is queued, when it does not parse, lies before 1900,
or lies more than one day in the future. Leave it out for things that hold now.

## The marker in source_description

Without `valid_at` the episode's `valid_at` *is* the submission time, and `created_at - valid_at`
is the time it spent in the queue; nothing needs to be added. With `valid_at` the submission
time would be lost, so the episode gets `[submitted: <ISO>]` in its source_description. An entry
from before `submitted_at` existed, whose submission time could not be recovered, gets
`[submitted: unknown]` and is dated by its processing time. The markers appear only in these
cases, not on every episode.

Legacy entries (no `submitted_at`) are dated by the first available of: the time in the entry's
own stream id while it is still the original submission (attempt 0, not a replay); otherwise
now, marked unknown. The stream id of a requeue, the dead-letter's stream id and `failed_at` are
never used: they are failure moments. The consumer logs which source it used.

## Building a timeline

- Episodes (`get_episodes`, or `MATCH (e:Episodic)`): order by `e.valid_at` for "when it held",
  by `e.created_at` for "when the graph learned it". Note that `get_episodes` itself orders by
  uuid, which is neither. A `[submitted: ...]` marker gives the submission moment where it
  differs from `valid_at`.
- Facts (edges, `search_memory_facts`): `valid_at` / `invalid_at` are the period the fact held
  (extracted, relative to the episode's reference_time; may be empty when the text gives no
  time); `created_at` is when it was extracted; `expired_at` is when the graph marked it as
  superseded. The `episodes` list on an edge points back to the episodes, and so to their dates.
- Verifying a fact: compare its `valid_at` with the `valid_at` of its source episodes and with
  `created_at`. A fact whose `created_at` lies far after its `valid_at` was recorded late.

## Late, old information does not overrule newer facts

graphiti-core 0.28.2 decides the direction of an invalidation by `valid_at` alone
(`utils/maintenance/edge_operations.py`): an existing edge is invalidated only when its
`valid_at` is earlier than the new edge's (`resolve_edge_contradictions`), and a new edge whose
`valid_at` is earlier than a contradicting existing edge's is expired itself, with
`invalid_at = existing.valid_at` (the "expire new" branch of `resolve_extracted_edge`). So once
an old, late episode carries its own date, its facts close themselves off against newer ones.

Dated by processing time, as before, the same late episode would have given its facts
`valid_at = now` and invalidated the newer fact. Context retrieval follows the same date: an
episode dated in the past sees the episodes before that date, not the ones stored since.

Remaining limits: a fact without `valid_at` (the text gives no time and is not present tense)
takes part in no time rule; two facts with the same date-only `valid_at` (both 00:00) do not
invalidate each other; and facts extracted before this change carry their processing time as
`valid_at`.
