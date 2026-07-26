#!/usr/bin/env python3
"""
Functional test for the strict group_id guard (patch-mcp-strict-group-id.py).

Run this INSIDE the graphiti-mcp container so the call hits the MCP server directly on
localhost:8000, without Caddy's bearer auth and without any client-side tool-call
serialiser in between - the point is to test the server, not the client:

    docker exec ai-memory-graphiti-mcp-1 \
        /app/mcp/.venv/bin/python /tmp/test_strict_group_id.py

Three cases, none of which writes anything to the graph:

  1. add_memory without group_id            -> must be refused
  2. add_memory with a framing marker       -> must be refused
  3. add_memory with an empty group_id      -> must be refused

Exit code 0 only when all three are refused.
"""
from __future__ import annotations

import json
import sys
import urllib.request

BASE = "http://localhost:8000/mcp"


class MCPClient:
    def __init__(self, base: str):
        self.base = base
        self.sid = None

    def _post(self, payload: dict) -> tuple[dict, dict]:
        data = json.dumps(payload).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self.sid:
            headers["mcp-session-id"] = self.sid
        req = urllib.request.Request(self.base, data=data, headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=60) as resp:
            body = resp.read().decode("utf-8")
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        parsed = {}
        for line in body.splitlines():
            if line.startswith("data:"):
                parsed = json.loads(line[5:].strip())
                break
        else:
            if body.strip():
                parsed = json.loads(body)
        return parsed, resp_headers

    def initialize(self) -> None:
        _, headers = self._post(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "strict-group-id-test", "version": "1"},
                },
            }
        )
        self.sid = headers.get("mcp-session-id")
        if not self.sid:
            raise RuntimeError("no mcp-session-id received")
        self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def add_memory(self, arguments: dict) -> dict:
        result, _ = self._post(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "add_memory", "arguments": arguments},
            }
        )
        return result


def refused(result: dict) -> tuple[bool, str]:
    """A refusal is an ErrorResponse carrying our guard's wording."""
    blob = json.dumps(result)
    return ("add_memory refused" in blob, blob[:220])


def main() -> int:
    # Assembled from fragments so this file cannot corrupt an agent that reads it.
    marker = "</" + "episode_body>"
    cases = [
        (
            "1. zonder group_id",
            {
                "name": "GUARDTEST zonder group_id",
                "episode_body": "Testregel; mag de graaf nooit bereiken.",
                "source": "text",
                "source_description": "guard-test",
            },
        ),
        (
            "2. met framing-marker in de body",
            {
                "name": "GUARDTEST framing marker",
                "episode_body": f"Testregel met een afgekapte payload.{marker}tooling",
                "group_id": "tooling",
                "source": "text",
                "source_description": "guard-test",
            },
        ),
        (
            "3. met lege group_id",
            {
                "name": "GUARDTEST lege group_id",
                "episode_body": "Testregel; mag de graaf nooit bereiken.",
                "group_id": "   ",
                "source": "text",
                "source_description": "guard-test",
            },
        ),
    ]

    client = MCPClient(BASE)
    client.initialize()

    all_ok = True
    for label, arguments in cases:
        ok, blob = refused(client.add_memory(arguments))
        all_ok &= ok
        print(f"{'GEWEIGERD' if ok else 'DOORGELATEN'}  {label}")
        print(f"            {blob}")
    print()
    print("RESULTAAT:", "alle drie geweigerd" if all_ok else "MINSTENS EEN DOORGELATEN")
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
