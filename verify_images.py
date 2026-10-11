#!/usr/bin/env python3
"""
verify_images.py — prove that the images the stack runs are byte-identical to a pinned set.

Pinning by tag is not pinning: `:latest` moves, and a local `build:` re-tags whatever it just
built. Pinning by registry digest (`image@sha256:…`) only works for pulled images — an image
that arrived through `docker save | docker load` has no repo digest at all. What survives
every route (pull, save/load, either Docker image store) is the image CONFIG digest: the
sha256 of the image's config JSON, which names every layer by its content hash. On the classic
Docker store that digest is the image ID; on the containerd image store (the default since
Docker 29) the image ID is the manifest/index digest instead, and the config digest has to be
read from the manifest via `ctr`.

Lock file format (one image per line, '#' comments):
    <image-ref> <config-digest>
e.g.
    falkordb/falkordb:latest  sha256:620a4bff89fe…

Modes:
  verify_images.py --lock images.lock              every ref in the lock is present locally
                                                   with exactly that config digest
  verify_images.py --lock images.lock --running P  additionally: every running container of
                                                   compose project P runs a locked ref with
                                                   the locked digest
  verify_images.py --show <ref>…                   print the config digest of local images

Exit codes: 0 all match · 1 mismatch or missing · 2 cannot check (docker/ctr unavailable).
Needs `docker`; on the containerd store also `ctr` (containerd namespace `moby`), so run as
root there. Stdlib only, python 3.8+.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys

INDEX_TYPES = {"application/vnd.oci.image.index.v1+json",
               "application/vnd.docker.distribution.manifest.list.v2+json"}
MANIFEST_TYPES = {"application/vnd.oci.image.manifest.v1+json",
                  "application/vnd.docker.distribution.manifest.v2+json"}


class CheckError(Exception):
    pass


def _run(cmd: list, timeout: int = 60) -> str:
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError) as e:
        raise CheckError(f"{cmd[0]}: {e}") from None
    if p.returncode != 0:
        raise LookupError(p.stderr.strip() or f"{cmd[0]} exit {p.returncode}")
    return p.stdout


def _arch() -> str:
    m = platform.machine().lower()
    return {"x86_64": "amd64", "aarch64": "arm64"}.get(m, m)


def _ctr_blob(ctr: str, digest: str) -> dict:
    try:
        return json.loads(_run([ctr, "-n", "moby", "content", "get", digest]))
    except LookupError as e:
        raise LookupError(f"ctr cannot read {digest[:19]}…: {e}") from None


def config_digest(ref: str, docker: str, ctr: str) -> str:
    """Config digest of a local image (ref or image id). LookupError if absent."""
    info = json.loads(_run([docker, "image", "inspect", ref]))[0]
    desc = info.get("Descriptor")
    if not desc:  # classic store: the image ID is the config digest
        return info["Id"]
    blob = _ctr_blob(ctr, desc["digest"])
    mt = blob.get("mediaType") or desc.get("mediaType")
    if mt in INDEX_TYPES or "manifests" in blob:
        want = _arch()
        cands = [m for m in blob.get("manifests", [])
                 if (m.get("platform") or {}).get("os") == "linux"
                 and (m.get("platform") or {}).get("architecture") == want]
        if not cands:
            raise LookupError(f"{ref}: no linux/{want} manifest in the index")
        blob = _ctr_blob(ctr, cands[0]["digest"])
    elif mt not in MANIFEST_TYPES and "config" not in blob:
        raise LookupError(f"{ref}: unexpected media type {mt}")
    return blob["config"]["digest"]


def read_lock(path: str) -> dict:
    lock = {}
    with open(path, encoding="utf-8") as f:
        for n, raw in enumerate(f, 1):
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            parts = line.split()
            if len(parts) != 2 or not parts[1].startswith("sha256:") or len(parts[1]) != 71:
                raise CheckError(f"{path}:{n}: expected '<ref> sha256:<64 hex>'")
            if parts[0] in lock:
                raise CheckError(f"{path}:{n}: duplicate ref {parts[0]}")
            lock[parts[0]] = parts[1]
    return lock


def _running(docker: str, project: str) -> list:
    ids = _run([docker, "ps", "-q", "--filter", f"label=com.docker.compose.project={project}"]).split()
    if not ids:
        return []
    out = []
    for c in json.loads(_run([docker, "inspect", *ids])):
        svc = (c["Config"].get("Labels") or {}).get("com.docker.compose.service", c["Name"])
        out.append((svc, c["Config"]["Image"], c["Image"]))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--lock")
    ap.add_argument("--running", metavar="PROJECT")
    ap.add_argument("--show", nargs="+", metavar="REF")
    ap.add_argument("--docker", default=os.environ.get("DOCKER", "docker"))
    ap.add_argument("--ctr", default=os.environ.get("CTR", "ctr"))
    a = ap.parse_args(argv)
    try:
        if a.show:
            for ref in a.show:
                try:
                    print(f"{ref} {config_digest(ref, a.docker, a.ctr)}")
                except LookupError as e:
                    print(f"{ref} ✗ {e}")
            return 0
        if not a.lock:
            ap.error("--lock is required unless --show is used")
        lock = read_lock(a.lock)
        bad = 0
        print(f"▸ images — {len(lock)} pinned in {os.path.basename(a.lock)}")
        for ref, want in lock.items():
            try:
                got = config_digest(ref, a.docker, a.ctr)
            except LookupError as e:
                print(f"  ✗ {ref}: not present locally ({e})")
                bad += 1
                continue
            if got != want:
                print(f"  ✗ {ref}: config {got[:19]}… ≠ pinned {want[:19]}…")
                bad += 1
            else:
                print(f"  ✓ {ref}: {want[:19]}…")
        if a.running:
            run = _running(a.docker, a.running)
            if not run:
                print(f"  ✗ no running containers for project {a.running!r}")
                bad += 1
            for svc, ref, image_id in run:
                if ref not in lock:
                    print(f"  ✗ {svc}: runs {ref}, which is not in the lock")
                    bad += 1
                    continue
                got = config_digest(image_id, a.docker, a.ctr)
                if got != lock[ref]:
                    print(f"  ✗ {svc}: container runs config {got[:19]}…, lock says {lock[ref][:19]}… "
                          f"(image changed under the tag — recreate or re-load)")
                    bad += 1
                else:
                    print(f"  ✓ {svc}: running image matches the lock")
        print("  → image mismatch" if bad else "  ✓ all images match the lock")
        return 1 if bad else 0
    except CheckError as e:
        print(f"  ✗ cannot check images: {e}")
        return 2
    except LookupError as e:
        print(f"  ✗ {e}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
