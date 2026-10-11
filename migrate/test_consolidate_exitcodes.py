#!/usr/bin/env python3
"""
Exit-code test for consolidate.py — no network, no graph, no API key.

The contract (since 2026-10-11): 0 = the run worked, with or without output to review;
2 = failure. Review output prints one `REVIEW consolidate: …` line and does not change the
exit code. Before, review output exited 1, and a scheduler that alarms on any nonzero exit
alarmed every week the run produced insights.

Each case replaces the graph/LLM helpers with fakes and runs main() with real argument
parsing. Stdlib only (python 3.8+):

    python3 migrate/test_consolidate_exitcodes.py        # or: pytest migrate/
"""
from __future__ import annotations

import contextlib
import io
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import consolidate  # noqa: E402

EPISODE = {"created": "2026-10-10T08:00:00", "name": "ep", "src": "test", "content": "x"}
FACT = {"uuid": "0123456789abcdef", "name": "REL", "fact": "a relates to b"}
EMPTY = {"insights": [], "tegenstrijdigheden": [], "promotie_kandidaten": []}
WITH_OUTPUT = {"insights": [{"titel": "t", "tekst": "x"}], "tegenstrijdigheden": [],
               "promotie_kandidaten": []}
CANDIDATES_ONLY = {"insights": [], "tegenstrijdigheden": [{"beschrijving": "d",
                                                           "betrokken_feiten": []}],
                   "promotie_kandidaten": []}


class _Mapping:
    groups = ["tooling", "home"]


def run(*, ping=True, week_done=False, episodes=([EPISODE], 0), facts=(FACT,),
        llm=EMPTY, llm_error=None, enqueue_ok=True, args=()):
    patches = [
        mock.patch.object(consolidate, "MEMORY_HOST", ""),
        mock.patch.object(consolidate, "load_mapping", lambda: _Mapping()),
        mock.patch.object(consolidate, "_redis",
                          lambda q, timeout=60: (ping, "PONG" if ping else "")),
        mock.patch.object(consolidate, "_week_done", lambda g, w: week_done),
        mock.patch.object(consolidate, "_episodes", lambda g, c: episodes),
        mock.patch.object(consolidate, "_valid_facts",
                          lambda g: None if facts is None else list(facts)),
        mock.patch.object(consolidate, "_enqueue_insights", lambda g, w, i: enqueue_ok),
    ]
    if llm_error:
        patches.append(mock.patch.object(consolidate, "_llm", side_effect=llm_error))
    else:
        patches.append(mock.patch.object(consolidate, "_llm", lambda p: llm))
    out = io.StringIO()
    with contextlib.ExitStack() as st:
        for p in patches:
            st.enter_context(p)
        st.enter_context(mock.patch.object(sys, "argv", ["consolidate.py", *args]))
        st.enter_context(contextlib.redirect_stdout(out))
        rc = consolidate.main()
    return rc, out.getvalue()


class ExitCodes(unittest.TestCase):
    def test_nothing_to_report_is_0(self):
        rc, out = run(llm=EMPTY)
        self.assertEqual(rc, 0)
        self.assertNotIn("REVIEW consolidate", out)

    def test_insights_are_review_not_alarm(self):
        rc, out = run(llm=WITH_OUTPUT)
        self.assertEqual(rc, 0)
        self.assertIn("REVIEW consolidate: 1 group(s)", out)

    def test_candidates_only_are_review(self):
        rc, out = run(llm=CANDIDATES_ONLY)
        self.assertEqual(rc, 0)
        self.assertIn("REVIEW consolidate", out)

    def test_review_in_two_groups(self):
        rc, out = run(llm=WITH_OUTPUT, args=("--groups", "tooling,home"))
        self.assertEqual(rc, 0)
        self.assertIn("REVIEW consolidate: 2 group(s)", out)

    def test_dry_run_with_output_is_0(self):
        rc, _ = run(llm=WITH_OUTPUT, args=("--dry-run",))
        self.assertEqual(rc, 0)

    def test_empty_week_is_0(self):
        rc, _ = run(episodes=([], 0))
        self.assertEqual(rc, 0)

    def test_week_already_done_is_0(self):
        rc, _ = run(week_done=True)
        self.assertEqual(rc, 0)

    def test_unreachable_db_is_2(self):
        rc, _ = run(ping=False)
        self.assertEqual(rc, 2)

    def test_week_guard_query_failure_is_2(self):
        rc, _ = run(week_done=None)
        self.assertEqual(rc, 2)

    def test_graph_query_failure_is_2(self):
        rc, _ = run(facts=None)
        self.assertEqual(rc, 2)

    def test_llm_error_is_2(self):
        rc, _ = run(llm_error=RuntimeError("404 model_not_found"))
        self.assertEqual(rc, 2)

    def test_enqueue_failure_is_2_even_with_review(self):
        rc, out = run(llm=WITH_OUTPUT, enqueue_ok=False)
        self.assertEqual(rc, 2)
        self.assertNotIn("REVIEW consolidate", out)

    def test_unknown_group_is_2(self):
        rc, _ = run(args=("--groups", "nope"))
        self.assertEqual(rc, 2)

    def test_never_exits_1(self):
        for kw in ({"llm": EMPTY}, {"llm": WITH_OUTPUT}, {"ping": False},
                   {"llm_error": ValueError("x")}, {"week_done": True}):
            rc, _ = run(**kw)
            self.assertIn(rc, (0, 2), kw)


if __name__ == "__main__":
    unittest.main(verbosity=2)
