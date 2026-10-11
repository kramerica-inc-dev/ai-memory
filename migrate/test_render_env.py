#!/usr/bin/env python3
"""
Tests for render_env.py — fake profile, fake secrets, temp dirs; no docker needed.

    python3 migrate/test_render_env.py        # or: pytest migrate/
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

TOOL = Path(__file__).resolve().parent.parent / "render_env.py"

COMPOSE = """\
services:
  db:
    image: example/db:1
    environment:
      - REDIS_ARGS=--requirepass ${DB_PASSWORD:?} --save 900 1
      - DB_ARGS=${DB_ARGS?}
      - LITERAL=$$notavar   # comment ${NOT_A_VAR_IN_COMMENT}
  app:
    image: example/app:1
    environment:
      - DB_PASSWORD=${DB_PASSWORD:?}
      - MODEL=${MODEL:?}
      - API_KEY=${API_KEY?}
      - OPTIONAL=${OPTIONAL?}
      - HASH=${HASH:?}
"""

PROFILE = """\
# test profile
COMPOSE_PROJECT_NAME=demo
MODEL=extractie
DB_ARGS=MAX_QUEUED_QUERIES 500 TIMEOUT 9
API_KEY=secret:GATEWAY_KEY
OPTIONAL=
"""

SECRETS = """\
DB_PASSWORD=s3cr3t
GATEWAY_KEY=sk-gw-123
DIRECT_KEY=sk-direct-456
HASH=$2a$14$abcdefghijklmnopqrstuv
"""


def render(d: Path, profile=PROFILE, compose=COMPOSE, secrets=SECRETS, out=None, extra=()):
    (d / "profiles").mkdir(exist_ok=True)
    (d / "profiles" / "p.env").write_text(profile)
    (d / "compose.yml").write_text(compose)
    out = out or str(d / ".env")
    return subprocess.run([sys.executable, str(TOOL), "render", "--profile",
                           str(d / "profiles" / "p.env"), "--compose", str(d / "compose.yml"),
                           "--out", out, *extra], input=secrets, capture_output=True, text=True)


def parse(text: str) -> dict:
    out = {}
    for line in text.splitlines():
        if line and not line.startswith("#"):
            k, _, v = line.partition("=")
            out[k] = v
    return out


class Render(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_renders_one_file_with_secret_reference(self):
        r = render(self.d)
        self.assertEqual(r.returncode, 0, r.stderr)
        env = (self.d / ".env").read_text()
        vals = parse(env)
        self.assertEqual(vals["API_KEY"], "sk-gw-123")            # via secret:GATEWAY_KEY
        self.assertEqual(vals["DB_PASSWORD"], "s3cr3t")
        self.assertEqual(vals["DB_ARGS"], "'MAX_QUEUED_QUERIES 500 TIMEOUT 9'")
        self.assertEqual(vals["HASH"], "'$2a$14$abcdefghijklmnopqrstuv'")  # literal, quoted
        self.assertEqual(vals["OPTIONAL"], "")
        self.assertNotIn("DIRECT_KEY", vals)                     # unused secret not written
        self.assertNotIn("GATEWAY_KEY", vals)
        self.assertIn("unused secrets", r.stdout)
        self.assertNotIn("sk-", r.stdout + r.stderr)             # no values in output
        self.assertEqual(os.stat(self.d / ".env").st_mode & 0o777, 0o600)
        stamp = json.loads((self.d / ".env.stamp").read_text())
        self.assertEqual(sorted(stamp["secret_keys"]), ["API_KEY", "DB_PASSWORD", "HASH"])
        self.assertNotIn("s3cr3t", (self.d / ".env.stamp").read_text())
        self.assertEqual([p.name for p in self.d.iterdir() if ".tmp-" in p.name], [])

    def test_deterministic(self):
        render(self.d)
        a = (self.d / ".env").read_bytes()
        render(self.d)
        self.assertEqual(a, (self.d / ".env").read_bytes())

    def test_compose_default_refused(self):
        r = render(self.d, compose=COMPOSE + "      - X=${X:-prod}\n")
        self.assertEqual(r.returncode, 2)
        self.assertIn("compose carries defaults", r.stderr)
        self.assertFalse((self.d / ".env").exists())

    def test_profile_key_not_consumed_refused(self):
        r = render(self.d, profile=PROFILE + "SEMAPHORE_LIMIT=4\n")
        self.assertEqual(r.returncode, 2)
        self.assertIn("not consumed", r.stderr)

    def test_missing_value_refused(self):
        r = render(self.d, profile=PROFILE.replace("MODEL=extractie\n", ""))
        self.assertEqual(r.returncode, 2)
        self.assertIn("MODEL", r.stderr)

    def test_duplicate_key_refused(self):
        r = render(self.d, profile=PROFILE + "MODEL=other\n")
        self.assertEqual(r.returncode, 2)
        self.assertIn("duplicate key MODEL", r.stderr)

    def test_duplicate_secret_refused(self):
        r = render(self.d, secrets=SECRETS + "DB_PASSWORD=again\n")
        self.assertEqual(r.returncode, 2)

    def test_profile_and_secret_clash_refused(self):
        r = render(self.d, profile=PROFILE + "DB_PASSWORD=inprofile\n")
        self.assertEqual(r.returncode, 2)
        self.assertIn("both the profile and the secrets", r.stderr)

    def test_dangling_secret_reference_refused(self):
        r = render(self.d, secrets=SECRETS.replace("GATEWAY_KEY=sk-gw-123\n", ""))
        self.assertEqual(r.returncode, 2)
        self.assertIn("GATEWAY_KEY", r.stderr)

    def test_empty_secret_refused(self):
        r = render(self.d, secrets=SECRETS.replace("s3cr3t", ""))
        self.assertEqual(r.returncode, 2)

    def test_single_quote_value_refused(self):
        r = render(self.d, profile=PROFILE.replace("extractie", "it's"))
        self.assertEqual(r.returncode, 2)

    def test_symlink_output_refused(self):
        (self.d / "real.env").write_text("X=1\n")
        os.symlink(self.d / "real.env", self.d / ".env")
        r = render(self.d)
        self.assertEqual(r.returncode, 2)
        self.assertIn("symlink", r.stderr)
        self.assertEqual((self.d / "real.env").read_text(), "X=1\n")

    def test_output_equal_to_profile_refused(self):
        r = render(self.d, out=str(self.d / "profiles" / "p.env"))
        self.assertEqual(r.returncode, 2)
        self.assertIn("same file", r.stderr)
        self.assertEqual((self.d / "profiles" / "p.env").read_text(), PROFILE)

    def test_stdin_is_output_refused(self):
        render(self.d)
        before = (self.d / ".env").read_bytes()
        with open(self.d / ".env") as f:
            r = subprocess.run([sys.executable, str(TOOL), "render", "--profile",
                                str(self.d / "profiles" / "p.env"), "--compose",
                                str(self.d / "compose.yml"), "--out", str(self.d / ".env")],
                               stdin=f, capture_output=True, text=True)
        self.assertEqual(r.returncode, 2)
        self.assertEqual((self.d / ".env").read_bytes(), before)

    def test_failed_render_keeps_previous_file(self):
        render(self.d)
        before = (self.d / ".env").read_bytes()
        r = render(self.d, profile=PROFILE + "BOGUS=1\n")
        self.assertEqual(r.returncode, 2)
        self.assertEqual((self.d / ".env").read_bytes(), before)

    def test_dry_run_writes_nothing(self):
        r = render(self.d, extra=("--dry-run",))
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertFalse((self.d / ".env").exists())

    def test_check_detects_hand_edit(self):
        render(self.d)
        chk = [sys.executable, str(TOOL), "check", "--dir", str(self.d), "--no-containers"]
        self.assertEqual(subprocess.run(chk, capture_output=True).returncode, 0)
        with open(self.d / ".env", "a") as f:
            f.write("MODEL=hand-edit\n")
        r = subprocess.run(chk, capture_output=True, text=True)
        self.assertEqual(r.returncode, 1)
        self.assertIn("differs from what render_env.py wrote", r.stdout)

    def test_check_detects_profile_change(self):
        render(self.d)
        (self.d / "profiles" / "p.env").write_text(PROFILE.replace("extractie", "other"))
        r = subprocess.run([sys.executable, str(TOOL), "check", "--dir", str(self.d),
                            "--no-containers"], capture_output=True, text=True)
        self.assertEqual(r.returncode, 1)
        self.assertIn("profile p.env changed since the render", r.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
