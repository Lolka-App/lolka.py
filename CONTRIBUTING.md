# Разработка lolka.py

## Нативное ядро голоса

Голос работает на нативном ядре `lolka-voice` (закрытый репозиторий). В lolka.py оно не отдельный пакет, а вложено в `lolka/_lolka_voice/`: Python-слой исходниками и бинари под каждую платформу в `_native/<os>-<arch>[-musl]/_core.<cp310|cp311|abi3>.<so|pyd>`. Колесо получается `py3-none-any` с бинарями внутри. В git лежит всё, что вложено (каталог `lolka/_lolka_voice`), кроме кэша Python.

### Перевложить слой и бинари (одна команда)

    tools/vendor-voice.sh <checkout lolka-voice> <каталог с бинарями>

Каталог с бинарями - раскладка артефактов CI lolka-voice (этап N2): `<os>-<arch>[-musl]/_core.<tag>.<so|pyd>`. Команда:

- копирует Python-слой из `<checkout>/python/lolka_voice` в `lolka/_lolka_voice/` (прежнее содержимое каталога удаляется);
- кладёт бинари всех платформ в `lolka/_lolka_voice/_native/`;
- проверяет каждый бинарь (`check_binary`: экспорты, пути сборочной машины, OPENSSLDIR) и требует бинари всех платформ;
- пишет `MANIFEST.json` с версией, `source_commit` (HEAD checkout lolka-voice; при неотправленных правках отказ, `--allow-dirty` только для отладки) и sha256 каждого файла.

После неё: `python -m pytest tests/voice`, затем коммит всего каталога `lolka/_lolka_voice`.

### Отладка без CI: бинари только своей платформы

Собери колёса в `lolka-voice` (`uv build --wheel --python 3.12 .` на macOS, `scripts/docker-linux.sh wheel` для Linux в контейнере `lv-linux`), разложи их и вложи с ослабленными проверками:

    tools/binaries_from_wheels.py <каталог с колёсами> /tmp/lv-bin
    tools/vendor-voice.sh <checkout lolka-voice> /tmp/lv-bin --allow-missing --no-verify

Так вложенный набор неполный: коммитить его нельзя, итоговый набор приходит из CI `lolka-voice`.

Набор бинарей в ветке сейчас временный (macos-arm64 и linux-aarch64, собраны локально). `linux-aarch64/_core.abi3.so` собран на Debian trixie и требует GLIBC_2.38: на старых дистрибутивах он не загрузится. Его и остальные платформы заменит сборка из CI N2 (manylinux_2_28 и musllinux).

### Проверки

- `python -m pytest tests/voice` - тесты голоса (в том числе `test_vendored_core.py`: файлы совпадают с манифестом; с `LOLKA_RELEASE_CHECK=1`, как в release.yml, требуется полный набор из 7 платформ и трёх тегов) на настоящем ядре (фейковые сессия и шлюз); нужны `aiohttp`, `av`, `pytest`, `pytest-asyncio`.
- `tools/e2e-docker.sh node|rust` - e2e против изолированного SFU в контейнере (`PYTHON` - интерпретатор с установленной lolka.py и `numpy`); `LOLKA_E2E_IDLE_SECONDS=300` для полной проверки простоя.
- `tools/bench-docker.sh node|rust -n 100` - замер 100 комнат в одном процессе при `--cpus 2` (нужно колесо lolka.py и образ `lv-linux`).
- Колесо и sdist: `python -m build`, затем `python tools/check_dist.py dist` (как в release.yml, с `--release` для полного набора): колесо собирается из sdist, и файл, потерянный в sdist (например, `.pyd` из-за `MANIFEST.in`), пропадает из обоих; `uv build --wheel .` собирает колесо напрямую из дерева и этого не ловит. Установка в чистый venv и `python -I -c "import lolka; from lolka import _lolka_voice"` вне каталога репозитория.
