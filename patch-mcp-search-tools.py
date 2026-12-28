#!/usr/bin/env python3
"""
Build-time patch: make the MCP search tools group-graph-aware on FalkorDB.

On FalkorDB every group_id is its own graph, but the MCP server's search_nodes and
search_memory_facts run on the shared driver as-is — bound to default_db at startup,
or to the last-written group after any add_episode (which rebinds the driver). Both
tools therefore search the wrong graph and return empty results for every query while
the data is demonstrably present in the per-group graphs (observed 2026-07-22: all
searches empty, default_db=0 nodes, per-group graphs fully populated). The failure is
silent: the query embedding succeeds, the graph yields zero candidates, no error is
logged.

This is the read-routing half of the multi-graph quirk we reported upstream as
getzep/graphiti#1651 for the episode tools; for search the same defect is described
by the open upstream PR getzep/graphiti#1572 (single-group reads route to default_db).
graphiti-core 0.28.2 already accepts an explicit `driver` override on search()/search_()
(threaded through to every sub-search), so this patch is a thin routing shim:

1. search_nodes / search_memory_facts: clone the driver per requested group and search
   that group's graph; merge the per-graph results on relevance (see below).
2. Without group_ids: fan out over all graphs (list_graphs), so a missing filter means
   "search everything" instead of silently searching the empty default_db. Graphs whose
   name starts with "_" (the write canary `_canary`, test graphs such as `_canary_log`)
   are left out of that fan-out (added 2026-10-11): they hold synthetic episodes, not
   knowledge. An explicit group_ids=["_canary"] still searches them.
3. Per-group failures degrade to partial results with a logged warning; only when
   every group fails does the tool return an error — never a silent empty response.

A driver clone per call is used instead of rebinding client.driver because 0.28.2
mutates the shared driver on writes (see patch-queue-lock.py); rebinding on reads
would race the queue consumer.

MERGE (added 2026-08-21) — the fan-out of point 2 was live from 2026-08-21, when
GRAPHITI_GROUP_ID was emptied (patch-mcp-optional-group-id.py), and the merge turned
out to discard everything but the first graph: the per-graph results were appended to
one list and that list was cut back to the requested maximum, so the first graph
returned by list_graphs() — `trading` on this deployment — filled the whole budget.
Measured that day: search_memory_facts('welke embedder gebruikt ai-memory',
max_facts=8) returned 8 `trading` facts and nothing about embedders, while the answer
sits in `tooling`. That is worse than the pre-fan-out state, where the same call
returned nothing at all: an empty answer reads as "I do not know", a full one of
another namespace's rows reads as an answer.

Sorting the merged list on the per-graph score would not have fixed it. search_() does
return `node_reranker_scores` (client.search() drops the edge equivalent entirely), but
those are RRF scores — `sum over methods of 1/(rank + 1)` — so the best hit of ANY
graph scores 1.0-2.0 no matter how relevant it is, and a graph whose only hits come
from the bm25 branch (no score floor, unlike the cosine branch's 0.6) hands its noise
the same 1.0 as another graph's exact match. The ordering signal has to come from
outside the per-graph ranking; mcp_search_merge.py interleaves the graphs round-robin
and then orders on cosine similarity against the embeddings graphiti already stores,
which do share one vector space across graphs. Its docstring carries the measurements
and the cross-encoder alternative.

FalkorDB-specific by design — this deployment runs FalkorDB only.

Idempotent; fails the build loudly if the upstream code no longer matches.
"""
import sys

PATH = "/app/mcp/src/graphiti_mcp_server.py"

MARKER = "getzep/graphiti#1572"

OLD_NODES = (
    "        # Use the search_ method with node search config\n"
    "        from graphiti_core.search.search_config_recipes import NODE_HYBRID_SEARCH_RRF\n"
    "\n"
    "        results = await client.search_(\n"
    "            query=query,\n"
    "            config=NODE_HYBRID_SEARCH_RRF,\n"
    "            group_ids=effective_group_ids,\n"
    "            search_filter=search_filters,\n"
    "        )\n"
    "\n"
    "        # Extract nodes from results\n"
    "        nodes = results.nodes[:max_nodes] if results.nodes else []\n"
)
NEW_NODES = (
    "        # Use the search_ method with node search config\n"
    "        from graphiti_core.search.search_config_recipes import NODE_HYBRID_SEARCH_RRF\n"
    "\n"
    "        from mcp_search_merge import merge_nodes, query_vector_for, with_query_once\n"
    "\n"
    "        client = with_query_once(client)  # one query embedding for all graphs\n"
    "\n"
    "        # PATCH (ai-memory): on FalkorDB every group_id is its own graph, but the\n"
    "        # shared driver stays bound to default_db (or the last-written group), so\n"
    "        # searches find nothing. Clone the driver per group and search that group's\n"
    "        # graph; without group_ids, fan out over all graphs. Per-group failures\n"
    "        # degrade to partial results — only all-groups-failed returns an error.\n"
    "        # The per-graph lists are merged on relevance (mcp_search_merge.py): they\n"
    "        # used to be appended and cut to max_nodes, which let the first graph in\n"
    "        # list_graphs() order fill the entire budget. Upstream: getzep/graphiti#1572.\n"
    "        if effective_group_ids:\n"
    "            search_targets = [(gid, [gid]) for gid in effective_group_ids]\n"
    "        else:\n"
    "            search_targets = [\n"
    "                (graph_name, None)\n"
    "                for graph_name in await client.driver.client.list_graphs()\n"
    "                # Graphs named _* (write canary, test graphs) are infrastructure,\n"
    "                # not knowledge: left out of the fan-out, reachable by explicit\n"
    "                # group_ids only.\n"
    "                if not graph_name.startswith('_')\n"
    "            ]\n"
    "        per_graph_nodes = []\n"
    "        search_errors = []\n"
    "        for graph_name, target_group_ids in search_targets:\n"
    "            group_driver = client.driver.clone(database=graph_name)\n"
    "            try:\n"
    "                results = await client.search_(\n"
    "                    query=query,\n"
    "                    config=NODE_HYBRID_SEARCH_RRF,\n"
    "                    group_ids=target_group_ids,\n"
    "                    search_filter=search_filters,\n"
    "                    driver=group_driver,\n"
    "                )\n"
    "            except Exception as group_error:  # noqa: BLE001 — degrade to partial results\n"
    "                logger.warning(f'search_nodes failed for graph {graph_name}: {group_error}')\n"
    "                search_errors.append(f'{graph_name}: {group_error}')\n"
    "                continue\n"
    "            if results.nodes:\n"
    "                per_graph_nodes.append((group_driver, results.nodes))\n"
    "        if search_errors and len(search_errors) == len(search_targets):\n"
    "            return ErrorResponse(error=f'Error searching nodes: {\"; \".join(search_errors)}')\n"
    "        nodes = []\n"
    "        if per_graph_nodes:\n"
    "            # Cross-graph ordering only has work to do when more than one graph\n"
    "            # contributed; a single-graph search keeps its own ranking and pays\n"
    "            # neither the query embedding nor the reranker.\n"
    "            cross_graph = len(per_graph_nodes) > 1\n"
    "            nodes = await merge_nodes(\n"
    "                per_graph_nodes,\n"
    "                limit=max_nodes,\n"
    "                query=query,\n"
    "                query_vector=(\n"
    "                    await query_vector_for(client.embedder, query) if cross_graph else None\n"
    "                ),\n"
    "                cross_encoder=client.cross_encoder if cross_graph else None,\n"
    "            )\n"
)

OLD_FACTS = (
    "        relevant_edges = await client.search(\n"
    "            group_ids=effective_group_ids,\n"
    "            query=query,\n"
    "            num_results=max_facts,\n"
    "            center_node_uuid=center_node_uuid,\n"
    "        )\n"
)
NEW_FACTS = (
    "        from mcp_search_merge import merge_facts, query_vector_for, with_query_once\n"
    "\n"
    "        client = with_query_once(client)  # one query embedding for all graphs\n"
    "\n"
    "        # PATCH (ai-memory): same wrong-graph routing as search_nodes — clone the\n"
    "        # driver per group and search that group's graph; without group_ids, fan\n"
    "        # out over all graphs. Same relevance merge as well: appending the\n"
    "        # per-graph lists and cutting to max_facts gave the first graph in\n"
    "        # list_graphs() order the whole budget. Upstream: getzep/graphiti#1572.\n"
    "        if effective_group_ids:\n"
    "            search_targets = [(gid, [gid]) for gid in effective_group_ids]\n"
    "        else:\n"
    "            search_targets = [\n"
    "                (graph_name, None)\n"
    "                for graph_name in await client.driver.client.list_graphs()\n"
    "                # Graphs named _* (write canary, test graphs) are infrastructure,\n"
    "                # not knowledge: left out of the fan-out, reachable by explicit\n"
    "                # group_ids only.\n"
    "                if not graph_name.startswith('_')\n"
    "            ]\n"
    "        per_graph_edges = []\n"
    "        search_errors = []\n"
    "        for graph_name, target_group_ids in search_targets:\n"
    "            group_driver = client.driver.clone(database=graph_name)\n"
    "            try:\n"
    "                group_edges = await client.search(\n"
    "                    group_ids=target_group_ids,\n"
    "                    query=query,\n"
    "                    num_results=max_facts,\n"
    "                    center_node_uuid=center_node_uuid,\n"
    "                    driver=group_driver,\n"
    "                )\n"
    "            except Exception as group_error:  # noqa: BLE001 — degrade to partial results\n"
    "                logger.warning(f'search_memory_facts failed for graph {graph_name}: {group_error}')\n"
    "                search_errors.append(f'{graph_name}: {group_error}')\n"
    "                continue\n"
    "            if group_edges:\n"
    "                per_graph_edges.append((group_driver, group_edges))\n"
    "        if search_errors and len(search_errors) == len(search_targets):\n"
    "            return ErrorResponse(error=f'Error searching facts: {\"; \".join(search_errors)}')\n"
    "        relevant_edges = []\n"
    "        if per_graph_edges:\n"
    "            # See search_nodes: single-graph searches skip the ordering signals.\n"
    "            cross_graph = len(per_graph_edges) > 1\n"
    "            relevant_edges = await merge_facts(\n"
    "                per_graph_edges,\n"
    "                limit=max_facts,\n"
    "                query=query,\n"
    "                query_vector=(\n"
    "                    await query_vector_for(client.embedder, query) if cross_graph else None\n"
    "                ),\n"
    "                cross_encoder=client.cross_encoder if cross_graph else None,\n"
    "            )\n"
)


def main() -> int:
    src = open(PATH, encoding="utf-8").read()
    if MARKER in src:
        print("graphiti_mcp_server.py: search tools already patched")
        return 0
    fragments = (
        (OLD_NODES, NEW_NODES, "search-nodes-group-loop"),
        (OLD_FACTS, NEW_FACTS, "search-facts-group-loop"),
    )
    for old, _, label in fragments:
        n = src.count(old)
        if n != 1:
            print(f"graphiti_mcp_server.py: expected 1 match for {label}, found {n} — aborting",
                  file=sys.stderr)
            return 1
    for old, new, _ in fragments:
        src = src.replace(old, new)
    open(PATH, "w", encoding="utf-8").write(src)
    print("graphiti_mcp_server.py: group-graph-aware search tools inserted")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
