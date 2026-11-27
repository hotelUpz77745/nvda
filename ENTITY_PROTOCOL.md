# ==============================================================================
# FILE: ENTITY_PROTOCOL.md
# ROLE: Единый канонический протокол доменов, конфигов, единиц измерения и контрактов
# ==============================================================================

# Единый Протокол Сущностей (`NewsBot` + `NewsPaper` + `NewsAnalytics`)

Документ фиксирует строгие архитектурные инварианты и правила конфигурации в соответствии с `tech_debt.md`.

---

## 1. Протокол настроек (Settings Protocol)

1. **Strict Dict Access:** все модули читают конфигурации строго через `cfg["key"]`. Использование `.get("key", default)` в боевой и бумажной логике запрещено — пропуск обязательного поля обязан падать с `KeyError` на этапе инициализации.
2. **Политика дефолтов (`None` vs `0`):**
   - Маркер отключённой опции или отсутствующей позиции — `null` в JSON (`None` в Python).
   - Неявный `0` или `0.0` в качестве дефолта запрещён. Любое нулевое значение в конфиге обязано быть прописано явно с пояснением `_desc_<name>`.
3. **Single Source of Truth (SSOT):**
   - `NewsBot/CFG/app.json` и `NewsPaper/CFG/app.json` — инфраструктура, ключи (имена переменных `.env`), источники новостей, IPC-хаб, Operational Armor, Telegram, ZMQ и слоты `active_strategies` (капитал, сайзинг `reinvest` / `fixed`, список торгуемых тикеров).
   - `NewsBot/CFG/strategies/<passport>.json` — исключительно доменная логика новостного пайплайна: словарь сущностей (`watchlist_entities`), `prefilter`, `classifier`, `microstructure_gate`, `entry_execution`, `exit_management`.
   - Поля `symbols`, `enabled`, `capital`, `sizing`, `max_open_positions` **запрещены** в паспорте стратегии (принадлежат строго `app.json["active_strategies"][slot]`).
4. **Семантика единиц измерения:**
   - `_ratio` / `_rate`: строго **доля от единицы** (`0.0050` = `0.5%`, `0.0150` = `1.5%`, `1.0` = `100%`). Вся внутренняя математика Hot Path работает строго в долях.
   - `_pct`: строго **проценты от 100** (`0.50` = `0.5%`, `50.0` = `50%`). Применяется исключительно в выходных отчётах аналитики и Telegram.
   - Время: `_ms` для epoch timestamps и задержек Hot Path в миллисекундах; `_sec` для интервалов, таймаутов, окон и кулдаунов в секундах.
   - Запрещена любая эвристическая «автонормализация» значений.
5. **Документирование конфигов (`_desc_*`):** каждый числовой и логический параметр сопровождается соседним полем `_desc_<name>` с единицей измерения и числовым примером.
6. **Стандарты кода:**
   - Вверху каждого файла шапка `# Path: ...` и `# Role: ...`.
   - Все `import` строго вверху файла.
   - Целевой размер файла: `150–450` строк, абсолютный предел `600` строк.

---

## 2. Контракт Hot Path / Cold Path

1. **Hot Path** (`INGESTION -> PREFILTER -> CLASSIFIER -> MICROSTRUCTURE -> PRECOMPUTE -> EXECUTION`) не содержит блокирующего дискового/сетевого I/O и не зависит от доступности Telegram или `NewsAnalytics`.
2. **Cold Path** (`TELEMETRY -> NewsAnalytics`): Hot Path сбрасывает события и вектор задержек через неблокирующий `ZeroMQ PUB (NOBLOCK)`. Падение или отсутствие `NewsAnalytics` никак не влияет на торговлю.
3. **Паритет PROD и PAPER:** `NewsBot` и `NewsPaper` исполняют один и тот же `NewsTradingOrchestrator`, одни и те же домены `INGESTION / PREFILTER / CLASSIFIER / MICROSTRUCTURE / IMPULSE_EXIT` и общий Master/Slave `CrossProcessMarketHub`, отличаясь лишь реализацией `ExecutionBroker` (`BinanceFuturesProdBroker` vs `PaperExecutionBroker`).
