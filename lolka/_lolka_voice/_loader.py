"""Загрузка нативного ядра `_core`.

Два режима:
 - ядро лежит рядом (обычная сборка пакета): `<pkg>/_core.*.so|pyd`;
 - ядро вложено в библиотеку: `<pkg>/_native/<os>-<arch>[-musl]/_core.<tag>.so|pyd`,
   где tag = `cp310`, `cp311` или `abi3` (Python 3.12+); выбор по ОС, архитектуре, libc и версии Python.

Пакет не знает собственного имени: всё через `__package__` и относительные импорты.
"""

from __future__ import annotations

import glob
import importlib
import importlib.util
import os
import platform
import sys
import sysconfig

NATIVE_DIR = "_native"

_ARCH = {"x86_64": "x86_64", "amd64": "x86_64", "arm64": "arm64", "aarch64": "aarch64"}


def _is_musl() -> bool:
    """musl, если libc не glibc. Признак glibc надёжнее наличия файла загрузчика musl (он бывает и на glibc-системах)."""
    try:
        if (os.confstr("CS_GNU_LIBC_VERSION") or "").startswith("glibc"):
            return False
    except (ValueError, OSError, AttributeError):
        pass
    if platform.libc_ver()[0] == "glibc":
        return False
    return bool(glob.glob("/lib/ld-musl-*") or glob.glob("/usr/lib/ld-musl-*"))


def platform_key() -> str:
    """Имя каталога с ядром для этой машины: `linux-x86_64`, `linux-aarch64-musl`, `macos-arm64`, `windows-x86_64`."""
    machine = platform.machine().lower()
    arch = _ARCH.get(machine, machine)
    if sys.platform.startswith("linux"):
        # на Linux arm64 называется aarch64
        if arch == "arm64":
            arch = "aarch64"
        return f"linux-{arch}{'-musl' if _is_musl() else ''}"
    if sys.platform == "darwin":
        return f"macos-{arch}"
    if sys.platform in ("win32", "cygwin"):
        return f"windows-{arch}"
    return f"{sys.platform}-{arch}"


def python_tags(version=None) -> list:
    """Теги файла ядра по убыванию точности: точный cpXY, затем abi3 (собран под 3.12+)."""
    major, minor = (version or sys.version_info[:2])[:2]
    tags = []
    if (major, minor) < (3, 12):
        tags.append(f"cp{major}{minor}")
    else:
        tags.append("abi3")
    return tags


def native_path(base: str, key: str | None = None, version=None) -> str:
    """Путь к ядру во вложенном каталоге; `ImportError` с понятным текстом, если такой платформы нет."""
    key = key or platform_key()
    directory = os.path.join(base, NATIVE_DIR, key)
    ext = "pyd" if key.startswith("windows") else "so"
    tried = []
    for tag in python_tags(version):
        path = os.path.join(directory, f"_core.{tag}.{ext}")
        tried.append(path)
        if os.path.isfile(path):
            return path
    available = sorted(os.listdir(os.path.join(base, NATIVE_DIR))) if os.path.isdir(os.path.join(base, NATIVE_DIR)) else []
    raise ImportError(
        f"no native voice core for {key} on Python {sys.version_info[0]}.{sys.version_info[1]} "
        f"(looked for {', '.join(os.path.basename(t) for t in tried)}); available platforms: {', '.join(available) or 'none'}"
    )


def load_core(package: str, base: str):
    """Загрузить `_core` пакета `package`, лежащего в каталоге `base`."""
    name = f"{package}._core"
    if sysconfig.get_config_var("Py_GIL_DISABLED"):
        raise ImportError("the native voice core is not built for free-threaded Python (3.13t/3.14t)")
    if os.path.isdir(os.path.join(base, NATIVE_DIR)):
        path = native_path(base)
        spec = importlib.util.spec_from_file_location(name, path)
        if spec is None or spec.loader is None:
            raise ImportError(f"cannot load the native voice core {path}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        try:
            spec.loader.exec_module(module)
        except BaseException:
            sys.modules.pop(name, None)
            raise
        return module
    return importlib.import_module(name)
