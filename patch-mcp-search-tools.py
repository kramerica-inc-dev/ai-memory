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
   that group's graph; merge results, capped at the requested maximum.
2. Without group_ids: fan out over all graphs (list_graphs), so a missing filter means
   "search everything" instead of silently searching the empty default_db.
3. Per-group failures degrade to partial results with a logged warning; only when
   every group fails does the tool return an error — never a silent empty response.

A driver clone per call is used instead of rebinding client.driver because 0.28.2
mutates the shared driver on writes (see patch-queue-lock.py); rebinding on reads
would race the queue consumer.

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
    "        # PATCH (ai-memory): on FalkorDB every group_id is its own graph, but the\n"
    "        # shared driver stays bound to default_db (or the last-written group), so\n"
    "        # searches find nothing. Clone the driver per group and search that group's\n"
    "        # graph; without group_ids, fan out over all graphs. Per-group failures\n"
    "        # degrade to partial results — only all-groups-failed returns an error.\n"
    "        # Upstream: getzep/graphiti#1572.\n"
    "        if effective_group_ids:\n"
    "            search_targets = [(gid, [gid]) for gid in effective_group_ids]\n"
    "        else:\n"
    "            search_targets = [\n"
    "                (graph_name, None)\n"
    "                for graph_name in await client.driver.client.list_graphs()\n"
    "            ]\n"
    "        nodes = []\n"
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
    "                nodes.extend(results.nodes)\n"
    "        if search_errors and len(search_errors) == len(search_targets):\n"
    "            return ErrorResponse(error=f'Error searching nodes: {\"; \".join(search_errors)}')\n"
    "        nodes = nodes[:max_nodes]\n"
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
    "        # PATCH (ai-memory): same wrong-graph routing as search_nodes — clone the\n"
    "        # driver per group and search that group's graph; without group_ids, fan\n"
    "        # out over all graphs. Upstream: getzep/graphiti#1572.\n"
    "        if effective_group_ids:\n"
    "            search_targets = [(gid, [gid]) for gid in effective_group_ids]\n"
    "        else:\n"
    "            search_targets = [\n"
    "                (graph_name, None)\n"
    "                for graph_name in await client.driver.client.list_graphs()\n"
    "            ]\n"
    "        relevant_edges = []\n"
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
    "            relevant_edges.extend(group_edges)\n"
    "        if search_errors and len(search_errors) == len(search_targets):\n"
    "            return ErrorResponse(error=f'Error searching facts: {\"; \".join(search_errors)}')\n"
    "        relevant_edges = relevant_edges[:max_facts]\n"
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
