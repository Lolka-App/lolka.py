#!/bin/sh
# Вложить голосовой слой и нативное ядро lolka-voice в lolka/_lolka_voice одной командой.
#
#   tools/vendor-voice.sh <checkout lolka-voice> <каталог с бинарями> [--allow-missing] [--no-verify]
#
# Каталог бинарей - раскладка артефактов CI lolka-voice: <os>-<arch>[-musl]/_core.<cp310|cp311|abi3>.<so|pyd>.
# Для локальной отладки из колёс: tools/binaries_from_wheels.py <колёса> <каталог>.
# Без --allow-missing скрипт требует бинари всех платформ и проверяет их (check_binary: экспорты, пути сборки).
set -eu
VOICE="${1:?usage: vendor-voice.sh <lolka-voice checkout> <binaries dir> [vendor_into.py options]}"
BINARIES="${2:?usage: vendor-voice.sh <lolka-voice checkout> <binaries dir> [vendor_into.py options]}"
shift 2
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
exec "${PYTHON:-python3}" "$VOICE/scripts/vendor_into.py" "$ROOT" lolka --binaries "$BINARIES" "$@"
