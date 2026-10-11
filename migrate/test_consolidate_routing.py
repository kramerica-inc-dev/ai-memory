#!/usr/bin/env python3
"""
Routing test for consolidate.py's LLM call — no network, no graph, no API key.

consolidate.py must pick the LLM endpoint the way the MCP server does: from
`llm.provider` in config.yaml, expanded against the container environment, with the
Anthropic SDK's ANTHROPIC_BASE_URL fallback for a gateway. It used to route on the
model-name prefix, which sent a gateway alias (MODEL_NAME=extractie) to
api.openai.com. Each case below is one profile shape; urlopen is replaced by a fake
that records the request and returns a canned answer, so the assertion is on the URL,
headers and body that WOULD have gone out.

Runs with the stdlib only (python 3.8+, so also on the NAS):

    python3 migrate/test_consolidate_routing.py        # or: pytest migrate/
"""
from __future__ import annotations

import io
import json
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import consolidate  # noqa: E402

REPO_CONFIG = Path(__file__).resolve().parent.parent / "config.yaml"
CONFIG_TEXT = REPO_CONFIG.read_text(encoding="utf-8")

GATEWAY = "http://litellm.example.lan:4000"

# Profile shapes as they appear in the container env (compose adds OPENAI_API_KEY and
# OPENAI_BASE_URL to every profile, so a stray OpenAI key is the normal case).
PROFILES = {
    "gateway": {  # Anthropic via a LiteLLM gateway, model = gateway alias
        "LLM_PROVIDER": "anthropic", "MODEL_NAME": "extractie",
        "ANTHROPIC_BASE_URL": GATEWAY, "ANTHROPIC_API_KEY": "sk-gw-test",
        "OPENAI_API_KEY": "sk-oa-test", "OPENAI_BASE_URL": "https://api.openai.com/v1",
    },
    "claude": {  # Anthropic direct
        "LLM_PROVIDER": "anthropic", "MODEL_NAME": "claude-sonnet-5",
        "ANTHROPIC_API_KEY": "sk-ant-test",
        "OPENAI_API_KEY": "sk-oa-test", "OPENAI_BASE_URL": "https://api.openai.com/v1",
    },
    "openai-cloud": {
        "LLM_PROVIDER": "openai", "MODEL_NAME": "gpt-5.4-mini",
        "OPENAI_API_KEY": "sk-oa-test", "OPENAI_BASE_URL": "https://api.openai.com/v1",
        "ANTHROPIC_API_KEY": "sk-ant-test",
    },
    "local-ollama": {  # OpenAI-compatible, only OPENAI_API_URL (the .env-file fallback shape)
        "LLM_PROVIDER": "openai", "MODEL_NAME": "qwen2.5:14b",
        "OPENAI_API_KEY": "local", "OPENAI_API_URL": "http://ollama.example.lan:11434/v1",
    },
    "gemini": {
        "LLM_PROVIDER": "gemini", "MODEL_NAME": "gemini-2.5-flash",
        "GOOGLE_API_KEY": "g-test", "OPENAI_API_KEY": "sk-oa-test",
    },
}

ANTHROPIC_ANSWER = {"content": [{"type": "tool_use", "name": "lever_consolidatie", "input": {
    "insights": [{"titel": "t", "tekst": "x"}], "tegenstrijdigheden": [],
    "promotie_kandidaten": []}}]}
OPENAI_ANSWER = {"choices": [{"message": {"content": json.dumps(
    {"insights": [{"titel": "t", "tekst": "x"}], "tegenstrijdigheden": [],
     "promotie_kandidaten": []})}}]}


class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _run_llm(env: dict, answer: dict):
    """consolidate._llm with env/config injected and urlopen faked; returns
    (result, [requests])."""
    sent = []

    def fake_urlopen(req, timeout=None):
        sent.append(req)
        return _Resp(json.dumps(answer).encode("utf-8"))

    with mock.patch.object(consolidate, "_llm_env", return_value=dict(env)), \
            mock.patch.object(consolidate, "_llm_config_text", return_value=CONFIG_TEXT), \
            mock.patch.object(consolidate.urllib.request, "urlopen", side_effect=fake_urlopen), \
            mock.patch("builtins.print"):
        result = consolidate._llm("prompt")
    return result, sent


def _headers(req) -> dict:
    return {k.lower(): v for k, v in req.header_items()}


class RoutingPerProfile(unittest.TestCase):
    def test_gateway_alias_goes_to_gateway_messages_api(self):
        out, sent = _run_llm(PROFILES["gateway"], ANTHROPIC_ANSWER)
        self.assertEqual(len(sent), 1)
        req = sent[0]
        self.assertEqual(req.full_url, f"{GATEWAY}/v1/messages")
        self.assertEqual(_headers(req)["x-api-key"], "sk-gw-test")
        self.assertNotIn("authorization", _headers(req))
        body = json.loads(req.data)
        self.assertEqual(body["model"], "extractie")
        self.assertEqual(body["tool_choice"]["name"], "lever_consolidatie")
        self.assertEqual(out["insights"], [{"titel": "t", "tekst": "x"}])

    def test_claude_direct_goes_to_anthropic(self):
        _out, sent = _run_llm(PROFILES["claude"], ANTHROPIC_ANSWER)
        self.assertEqual(sent[0].full_url, "https://api.anthropic.com/v1/messages")
        self.assertEqual(json.loads(sent[0].data)["model"], "claude-sonnet-5")

    def test_openai_cloud_goes_to_openai(self):
        _out, sent = _run_llm(PROFILES["openai-cloud"], OPENAI_ANSWER)
        self.assertEqual(sent[0].full_url, "https://api.openai.com/v1/chat/completions")
        self.assertEqual(_headers(sent[0])["authorization"], "Bearer sk-oa-test")
        self.assertEqual(json.loads(sent[0].data)["model"], "gpt-5.4-mini")

    def test_openai_compatible_from_env_file_shape(self):
        _out, sent = _run_llm(PROFILES["local-ollama"], OPENAI_ANSWER)
        self.assertEqual(sent[0].full_url, "http://ollama.example.lan:11434/v1/chat/completions")

    def test_unsupported_provider_refused_without_any_call(self):
        with self.assertRaises(RuntimeError) as ctx:
            _run_llm(PROFILES["gemini"], OPENAI_ANSWER)
        self.assertIn("gemini", str(ctx.exception))

    def test_no_openai_call_for_any_anthropic_profile(self):
        for name in ("gateway", "claude"):
            _out, sent = _run_llm(PROFILES[name], ANTHROPIC_ANSWER)
            self.assertNotIn("openai.com", sent[0].full_url, name)


class ConfigSemantics(unittest.TestCase):
    def test_repo_config_has_env_driven_provider_and_model(self):
        f = consolidate._llm_yaml_fields(CONFIG_TEXT)
        self.assertIn("LLM_PROVIDER", f["provider"])
        self.assertIn("MODEL_NAME", f["model"])

    def test_unset_provider_uses_config_default(self):
        r = consolidate._resolve_llm({"OPENAI_API_KEY": "k", "MODEL_NAME": "m"}, CONFIG_TEXT)
        self.assertEqual(r["provider"], "openai")

    def test_empty_provider_falls_back_to_schema_default(self):
        # Server semantics: a SET but empty variable expands to '' → None → schema default.
        r = consolidate._resolve_llm({"LLM_PROVIDER": "", "OPENAI_API_KEY": "k"}, CONFIG_TEXT)
        self.assertEqual(r["provider"], "openai")

    def test_provider_is_case_insensitive(self):
        env = dict(PROFILES["gateway"], LLM_PROVIDER="Anthropic")
        self.assertEqual(consolidate._resolve_llm(env, CONFIG_TEXT)["provider"], "anthropic")

    def test_literal_provider_in_config_wins_over_model_prefix(self):
        cfg = "llm:\n  provider: openai  # literal\n  model: claude-sonnet-5\n"
        r = consolidate._resolve_llm({"OPENAI_API_KEY": "k", "ANTHROPIC_API_KEY": "a"}, cfg)
        self.assertEqual((r["provider"], r["model"]), ("openai", "claude-sonnet-5"))

    def test_nested_provider_keys_are_ignored(self):
        cfg = ("llm:\n  providers:\n    anthropic:\n      provider: x\n"
               "  provider: \"${LLM_PROVIDER:anthropic}\"\n  model: m\nembedder:\n  provider: y\n")
        self.assertEqual(consolidate._llm_yaml_fields(cfg),
                         {"provider": "${LLM_PROVIDER:anthropic}", "model": "m"})

    def test_missing_key_is_an_error(self):
        env = dict(PROFILES["gateway"], ANTHROPIC_API_KEY="")
        with self.assertRaises(RuntimeError):
            consolidate._resolve_llm(env, CONFIG_TEXT)


if __name__ == "__main__":
    unittest.main(verbosity=2)
