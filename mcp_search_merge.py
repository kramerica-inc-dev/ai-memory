"""
Relevance-driven merge of per-graph search results (FalkorDB: one graph per group).

DEFECT (measured 2026-08-21, live, after GRAPHITI_GROUP_ID was emptied)
    patch-mcp-search-tools.py fans a read without group_ids out over every graph, but
    merged the per-graph results with `extend()` and then cut the list back to the
    requested maximum. The first graph returned by `list_graphs()` therefore filled the
    entire budget and the other graphs never contributed a single row. On this
    deployment that first graph is `trading`:

        search_memory_facts('welke embedder gebruikt ai-memory', max_facts=8)
        -> 8/8 hits from `trading`, none about embedders
           ("The HL_PRIVATE_KEY is read once by hl_xs_runner.py", ...)

    while the answer sits in `tooling`. That is worse than the pre-fan-out behaviour:
    an empty answer says "I do not know", a full one of another namespace's rows reads
    as an answer.

CAUSE
    Relevance played no part in the merge. Each per-graph search does rank its own hits
    (RRF over bm25 + cosine), but those ranks are not comparable between graphs: RRF
    scores are `sum over methods of 1/(rank + 1)`, so the best hit of ANY graph scores
    1.0-2.0 regardless of how relevant it actually is. A graph whose only hits come from
    the bm25 branch - which has no score floor, unlike the cosine branch's 0.6 - hands
    its noise the same 1.0 as another graph's exact match. Sorting the merged list on
    the RRF score would therefore not have fixed anything; the score has to come from
    outside the per-graph ranking.

APPROACH
    Two layers, both cheap:

    1. Interleave the per-graph result lists round-robin by within-graph rank. Every
       graph is represented and the outcome no longer depends on `list_graphs()` order.
       This alone removes the failure above and costs nothing.
    2. Order that merged list by cosine similarity between the query embedding and the
       embedding graphiti already stores per row (`fact_embedding` for edges,
       `name_embedding` for entities). Those live in one shared vector space - the same
       embedder writes every graph - so unlike an RRF rank they ARE comparable across
       graphs. The sort is stable, so rows without a stored embedding, and ties, keep
       their fair interleaved position.

    Measured on the failing query (10 graphs, 56 candidates, max_facts=8):

        current  8/8 `trading`, zero relevant
        layer 1  1 `tooling` row, at position 6
        layer 2  6/8 `tooling`, the exact answer ("Embeddings van ai-memory draaien
                 lokaal met BAAI/bge-m3 via de infinity-container ...") at position 2

    Cost of layer 2: one query embedding (~0.6-0.8 s) plus one indexed lookup per graph
    to load the candidates' stored vectors (~110 ms per graph, ~0.8 s for seven
    populated graphs). Roughly +1.5 s on a fan-out that already spends ~8 s.

WHY NOT THE CROSS-ENCODER BY DEFAULT
    BAAI/bge-reranker-v2-m3 on the local infinity service ranks this same candidate set
    slightly better still - it puts the exact answer first instead of second - but it is
    a 560M-parameter model on a two-core NAS: measured 32 s for 56 facts and 19 s for 56
    entity names, about 0.57 s per fact. That is not acceptable as the default cost of
    an unfiltered search. It is available as an opt-in instead: set
    MCP_SEARCH_RERANK_CANDIDATES to the number of interleaved candidates to rerank
    (0 = off, the default). Candidates beyond that number keep their interleaved order,
    which bounds the cost at roughly 0.6 s per candidate reranked.

DEGRADATION
    Every step falls back to the layer beneath it and says so in the log: no query
    embedding, or no stored vectors for a graph, means that graph's rows keep their
    interleaved position rather than disappearing. A failing reranker returns neutral
    scores (see infinity_reranker_client.py), which a stable sort leaves interleaved.
    The merge never returns fewer rows because a ranking signal was unavailable.

Installed to /app/mcp/src/ by the Dockerfile; used from patch-mcp-search-tools.py,
patch-mcp-episode-tools.py and patch-mcp-optional-group-id.py.
"""

from __future__ import annotations

import copy
import logging
import math
import os
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from graphiti_core.embedder.client import EmbedderClient
from graphiti_core.search.search_utils import (
    get_embeddings_for_edges,
    get_embeddings_for_nodes,
)

logger = logging.getLogger(__name__)

RERANK_CANDIDATES_ENV = 'MCP_SEARCH_RERANK_CANDIDATES'

# (driver, rows) per graph, rows in that graph's own rank order.
PerGraph = Sequence[tuple[Any, Sequence[Any]]]
EmbeddingLoader = Callable[[Any, list[Any]], Awaitable[dict[str, list[float]]]]


def rerank_candidate_budget() -> int:
    """How many interleaved candidates to send to the cross-encoder (0 = off)."""
    raw = os.environ.get(RERANK_CANDIDATES_ENV, '0').strip()
    if not raw:
        return 0
    try:
        return max(int(raw), 0)
    except ValueError:
        logger.warning(f'{RERANK_CANDIDATES_ENV}={raw!r} is not an integer - reranking stays off')
        return 0


def interleave(per_graph_rows: Sequence[Sequence[Any]]) -> list[Any]:
    """Round-robin over the per-graph lists: every graph's rank-1 row, then rank-2, ...

    Preserves each graph's own ordering while making the merged order independent of
    the order the graphs were queried in. Rows are de-duplicated on uuid, so a graph
    listed twice (an explicit group_ids that repeats a name, say) cannot occupy two
    slots with the same row.
    """
    merged: list[Any] = []
    seen: set[str] = set()
    depth = max((len(rows) for rows in per_graph_rows), default=0)
    for rank in range(depth):
        for rows in per_graph_rows:
            if rank >= len(rows):
                continue
            row = rows[rank]
            uuid = getattr(row, 'uuid', None)
            if uuid is not None:
                if uuid in seen:
                    continue
                seen.add(uuid)
            merged.append(row)
    return merged


def _cosine(a: Sequence[float], b: Sequence[float]) -> float | None:
    """Cosine similarity, or None when either vector is empty or degenerate."""
    if not a or not b:
        return None
    dot = 0.0
    norm_a = 0.0
    norm_b = 0.0
    for x, y in zip(a, b):
        dot += x * y
        norm_a += x * x
        norm_b += y * y
    if norm_a <= 0.0 or norm_b <= 0.0:
        return None
    return dot / math.sqrt(norm_a * norm_b)


class QueryOnceEmbedder(EmbedderClient):
    """Embeds each distinct input once and reuses the vector.

    A read without group_ids runs one search per graph, and graphiti embeds the query again
    in every one of them. On a CPU embedder those identical calls are most of the latency.
    Failures are not remembered, so a later graph still gets its own attempt.
    """

    def __init__(self, embedder: Any):
        self._embedder = embedder
        self._vectors: dict[tuple[str, ...], list[float]] = {}

    async def create(self, input_data: Any) -> list[float]:
        if isinstance(input_data, str):
            key: tuple[str, ...] = (input_data,)
        elif isinstance(input_data, list) and all(isinstance(x, str) for x in input_data):
            key = tuple(input_data)
        else:
            return await self._embedder.create(input_data=input_data)
        if key not in self._vectors:
            self._vectors[key] = await self._embedder.create(input_data=input_data)
        return list(self._vectors[key])

    async def create_batch(self, input_data_list: list[str]) -> list[list[float]]:
        return await self._embedder.create_batch(input_data_list)


def with_query_once(client: Any) -> Any:
    """A per-request view of the Graphiti client that embeds the query only once.

    Shallow copies: the shared client, which concurrent requests and the write queue use,
    keeps its own embedder, and the remembered vectors go away with the request.
    """
    view = copy.copy(client)
    view.embedder = QueryOnceEmbedder(client.embedder)
    view.clients = client.clients.model_copy(update={'embedder': view.embedder})
    return view


async def query_vector_for(embedder: Any, query: str) -> list[float] | None:
    """Embed the query once for the cross-graph ordering.

    Mirrors what graphiti's own search does with the query (newlines to spaces) so the
    vector lands in the same space as the stored ones. Returns None - never raises - so
    an unreachable embedder costs ordering quality, not results.
    """
    text = (query or '').replace('\n', ' ').strip()
    if not text:
        return None
    try:
        return await embedder.create(input_data=[text])
    except Exception as exc:  # noqa: BLE001 - degrade to interleaved order
        logger.warning(f'cross-graph merge: query embedding failed ({exc}) - keeping interleaved order')
        return None


async def _stored_vector_scores(
    per_graph: PerGraph,
    query_vector: Sequence[float],
    load_embeddings: EmbeddingLoader,
) -> dict[str, float]:
    """Cosine of the query against each candidate's stored embedding, keyed by uuid.

    One indexed lookup per graph. A graph whose lookup fails contributes nothing and is
    logged; its rows then keep their interleaved position instead of vanishing.
    """
    scores: dict[str, float] = {}
    for driver, rows in per_graph:
        candidates = list(rows)
        if not candidates:
            continue
        try:
            vectors = await load_embeddings(driver, candidates)
        except Exception as exc:  # noqa: BLE001 - partial ordering beats no results
            logger.warning(f'cross-graph merge: embedding load failed for one graph ({exc})')
            continue
        for row in candidates:
            vector = vectors.get(getattr(row, 'uuid', None))
            if not vector:
                continue
            score = _cosine(query_vector, vector)
            if score is not None:
                scores[row.uuid] = score
    return scores


async def _cross_encoder_head(
    cross_encoder: Any,
    query: str,
    head: list[Any],
    passage_of: Callable[[Any], str],
) -> list[Any]:
    """Reorder the first slice of the merged list with the local cross-encoder.

    Scores come back keyed by passage text (graphiti's CrossEncoderClient contract), so
    rows sharing identical text share a score; the sort is stable, so they keep their
    interleaved order relative to each other.
    """
    passages = [passage_of(row) or '' for row in head]
    try:
        ranked = await cross_encoder.rank(query, passages)
    except Exception as exc:  # noqa: BLE001 - degrade to interleaved order
        logger.warning(f'cross-graph merge: cross-encoder failed ({exc}) - keeping interleaved order')
        return head
    by_passage: dict[str, float] = {}
    for passage, score in ranked:
        by_passage.setdefault(passage, score)
    head.sort(key=lambda row: by_passage.get(passage_of(row) or '', float('-inf')), reverse=True)
    return head


async def _merge(
    per_graph: PerGraph,
    *,
    limit: int,
    query: str,
    query_vector: Sequence[float] | None,
    load_embeddings: EmbeddingLoader,
    passage_of: Callable[[Any], str],
    cross_encoder: Any | None,
    kind: str,
) -> list[Any]:
    merged = interleave([rows for _, rows in per_graph])
    if not merged:
        return []

    budget = rerank_candidate_budget()
    if budget and cross_encoder is not None:
        head = await _cross_encoder_head(cross_encoder, query, merged[:budget], passage_of)
        return (head + merged[budget:])[:limit]

    if query_vector:
        scores = await _stored_vector_scores(per_graph, query_vector, load_embeddings)
        if scores:
            # Stable sort: unscored rows and ties keep their interleaved position.
            merged.sort(key=lambda row: scores.get(getattr(row, 'uuid', None), float('-inf')),
                        reverse=True)
        else:
            logger.warning(
                f'cross-graph merge ({kind}): no stored embeddings for any candidate - '
                'returning interleaved order'
            )
    return merged[:limit]


async def merge_nodes(
    per_graph: PerGraph,
    *,
    limit: int,
    query: str,
    query_vector: Sequence[float] | None,
    cross_encoder: Any | None = None,
) -> list[Any]:
    """Merge per-graph entity-node results into one relevance-ordered list."""
    return await _merge(
        per_graph,
        limit=limit,
        query=query,
        query_vector=query_vector,
        load_embeddings=get_embeddings_for_nodes,
        passage_of=lambda node: getattr(node, 'name', '') or '',
        cross_encoder=cross_encoder,
        kind='nodes',
    )


async def merge_facts(
    per_graph: PerGraph,
    *,
    limit: int,
    query: str,
    query_vector: Sequence[float] | None,
    cross_encoder: Any | None = None,
) -> list[Any]:
    """Merge per-graph entity-edge (fact) results into one relevance-ordered list."""
    return await _merge(
        per_graph,
        limit=limit,
        query=query,
        query_vector=query_vector,
        load_embeddings=get_embeddings_for_edges,
        passage_of=lambda edge: getattr(edge, 'fact', '') or '',
        cross_encoder=cross_encoder,
        kind='facts',
    )


def merge_episodes(per_graph_rows: Sequence[Sequence[Any]], *, limit: int) -> list[Any]:
    """Merge per-graph episode lists.

    get_episodes carries no query, so there is nothing to rank on and the interleave is
    the whole answer: without it the first graph fills `limit` and the rest are invisible,
    exactly as in the search tools. Note that graphiti orders episodes by `uuid DESC`
    within a graph (uuid4, so effectively arbitrary), not by time - sorting the merged
    list by created_at would suggest a recency this data does not have.
    """
    return interleave(per_graph_rows)[:limit]
