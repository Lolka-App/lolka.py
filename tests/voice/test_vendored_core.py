"""Вложенный слой и бинари ядра (lolka/_lolka_voice) совпадают с MANIFEST.json.

С LOLKA_VENDORED_ROOT проверяется распакованное колесо или sdist вместо исходного дерева.

С LOLKA_RELEASE_CHECK=1 (release.yml) дополнительно требуется полный набор: 7 платформ и три тега на каждой.
"""

from __future__ import annotations

import hashlib
import json
import os

import pytest

# LOLKA_VENDORED_ROOT - распакованный каталог lolka/_lolka_voice из колеса или sdist (release.yml проверяет dist/)
ROOT = os.environ.get("LOLKA_VENDORED_ROOT") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "lolka", "_lolka_voice")
PLATFORMS = {"linux-x86_64", "linux-aarch64", "linux-x86_64-musl", "linux-aarch64-musl", "macos-arm64", "macos-x86_64", "windows-x86_64"}
TAGS = ("cp310", "cp311", "abi3")


@pytest.fixture(scope="module")
def manifest():
    with open(os.path.join(ROOT, "MANIFEST.json")) as f:
        return json.load(f)


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def present_files():
    found = set()
    for base, dirs, names in os.walk(ROOT):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        for name in names:
            if name.endswith((".pyc", ".pyo")) or name == "MANIFEST.json":
                continue
            found.add(os.path.relpath(os.path.join(base, name), ROOT).replace(os.sep, "/"))
    return found


def test_every_file_of_the_manifest_exists_with_the_recorded_hash(manifest):
    assert manifest["files"]
    for rel, digest in manifest["files"].items():
        path = os.path.join(ROOT, rel)
        assert os.path.isfile(path), f"{rel} is in the manifest but missing"
        assert sha256(path) == digest, f"{rel} differs from the manifest"


def test_there_are_no_files_outside_the_manifest(manifest):
    assert present_files() - set(manifest["files"]) == set()


def test_every_platform_of_the_manifest_has_its_binaries(manifest):
    assert manifest["platforms"] and manifest["source_commit"] and manifest["version"]
    for key in manifest["platforms"]:
        directory = os.path.join(ROOT, "_native", key)
        assert os.path.isdir(directory), f"{key} is in the manifest but has no binaries"
        assert any(name.startswith("_core.") for name in os.listdir(directory))
    native = {rel.split("/")[1] for rel in manifest["files"] if rel.startswith("_native/")}
    assert native == set(manifest["platforms"])


@pytest.mark.skipif(not os.environ.get("LOLKA_RELEASE_CHECK"), reason="the full set of binaries is required for a release only")
def test_release_has_all_platforms_and_tags(manifest):
    assert set(manifest["platforms"]) == PLATFORMS
    for key in PLATFORMS:
        ext = "pyd" if key.startswith("windows") else "so"
        for tag in TAGS:
            assert f"_native/{key}/_core.{tag}.{ext}" in manifest["files"], f"{key}/_core.{tag}.{ext} is missing"
