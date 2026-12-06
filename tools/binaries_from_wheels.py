#!/usr/bin/env python3
"""Разложить нативное ядро из колёс lolka-voice в раскладку, которую ждёт vendor_into.py.

    binaries_from_wheels.py <каталог с колёсами> <куда разложить>

Результат: `<куда>/<os>-<arch>[-musl]/_core.<cp310|cp311|abi3>.<so|pyd>`. Так же выглядят артефакты CI lolka-voice,
поэтому для локальной отладки и для релизной вкладки используется одна и та же команда (`tools/vendor-voice.sh`).
"""

from __future__ import annotations

import os
import re
import shutil
import sys
import zipfile

_BINARY = re.compile(r"(?:^|/)_core\.(?:cpython-(\d+)-[^/]*|abi3)\.(so|pyd)$")


def platform_key(wheel: str) -> str:
    tag = os.path.basename(wheel)[: -len(".whl")].split("-")[-1]
    musl = "musllinux" in tag
    if tag.startswith("macosx"):
        arch = tag.split("_")[-1]
        return f"macos-{'arm64' if arch == 'arm64' else 'x86_64'}"
    if "aarch64" in tag:
        return f"linux-aarch64{'-musl' if musl else ''}"
    if "x86_64" in tag:
        return f"linux-x86_64{'-musl' if musl else ''}"
    if tag.startswith("win_amd64"):
        return "windows-x86_64"
    raise SystemExit(f"unknown platform tag in {wheel}")


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    wheels, out = argv[1], argv[2]
    count = 0
    for name in sorted(os.listdir(wheels)):
        if not name.endswith(".whl"):
            continue
        key = platform_key(name)
        with zipfile.ZipFile(os.path.join(wheels, name)) as z:
            for member in z.namelist():
                m = _BINARY.search(member)
                if not m:
                    continue
                tag = f"cp{m.group(1)}" if m.group(1) else "abi3"
                dest = os.path.join(out, key, f"_core.{tag}.{m.group(2)}")
                os.makedirs(os.path.dirname(dest), exist_ok=True)
                with z.open(member) as src, open(dest, "wb") as dst:
                    shutil.copyfileobj(src, dst)
                print(dest)
                count += 1
    if not count:
        raise SystemExit(f"no native core found in the wheels of {wheels}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
