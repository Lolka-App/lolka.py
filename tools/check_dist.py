#!/usr/bin/env python3
"""Проверить собранные `dist/*`: вложенный слой и бинари в колесе и в sdist совпадают с MANIFEST.json.

    tools/check_dist.py [dist] [--release]

Каждый архив распаковывается, на его `lolka/_lolka_voice` запускается tests/voice/test_vendored_core.py
(LOLKA_VENDORED_ROOT); с --release требуется полный набор бинарей (LOLKA_RELEASE_CHECK=1). Колесо собирается из sdist,
поэтому файл, потерянный в sdist (например, из-за MANIFEST.in), пропадает и из колеса: проверяются оба.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tarfile
import tempfile
import zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def unpack(path: str, target: str) -> None:
    if path.endswith(".whl"):
        with zipfile.ZipFile(path) as z:
            z.extractall(target)
    else:
        with tarfile.open(path) as t:
            t.extractall(target, filter="data") if hasattr(tarfile, "data_filter") else t.extractall(target)


def find_layer(unpacked: str) -> str:
    for base, dirs, _ in os.walk(unpacked):
        if os.path.basename(base) == "lolka" and "_lolka_voice" in dirs:
            return os.path.join(base, "_lolka_voice")
    raise SystemExit(f"no lolka/_lolka_voice in {unpacked}")


def main(argv: list[str]) -> int:
    release = "--release" in argv
    args = [a for a in argv[1:] if a != "--release"]
    dist = args[0] if args else os.path.join(ROOT, "dist")
    archives = sorted(os.path.join(dist, n) for n in os.listdir(dist) if n.endswith((".whl", ".tar.gz")))
    if not archives:
        raise SystemExit(f"nothing to check in {dist}")
    failed = False
    for archive in archives:
        with tempfile.TemporaryDirectory() as tmp:
            unpack(archive, tmp)
            env = {**os.environ, "LOLKA_VENDORED_ROOT": find_layer(tmp)}
            if release:
                env["LOLKA_RELEASE_CHECK"] = "1"
            print(f"== {os.path.basename(archive)}", flush=True)
            test = os.path.join(ROOT, "tests", "voice", "test_vendored_core.py")
            result = subprocess.run([sys.executable, "-m", "pytest", "-q", "--noconftest", "-p", "no:cacheprovider", test], env=env, cwd=ROOT)
            failed = failed or result.returncode != 0
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
