# Разработка lolka.py

## Голосовое ядро

Голос работает на готовом ядре, которое поставляется собранным: Python-слой и бинари под каждую платформу лежат в `lolka/_lolka_voice/` (бинари – в `_native/<os>-<arch>[-musl]/`). Колесо получается `py3-none-any` с бинарями внутри. Содержимое `lolka/_lolka_voice/` обновляют мейнтейнеры, руками его не правят.

### Проверки

- `python -m pytest tests/voice` – тесты голоса (в том числе `test_vendored_core.py`: файлы совпадают с манифестом; с `LOLKA_RELEASE_CHECK=1`, как в release.yml, требуется полный набор платформ); нужны `aiohttp`, `av`, `pytest`, `pytest-asyncio`.
- Колесо и sdist: `python -m build`, затем `python tools/check_dist.py dist` (как в release.yml, с `--release` для полного набора): колесо собирается из sdist, и файл, потерянный в sdist (например, `.pyd` из-за `MANIFEST.in`), пропадает из обоих; `uv build --wheel .` собирает колесо напрямую из дерева и этого не ловит. Установка в чистый venv и `python -I -c "import lolka; from lolka import _lolka_voice"` вне каталога репозитория.
