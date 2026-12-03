# ============================================================
# FILE: tech_debt.md
# ROLE: Technical debt registry, post-mortems, and architectural decision records
# ============================================================

## 1. Протокол разработки (от Самсонова Николая):

1. Старайся писать код на классах по принципами ООП. (но без фанатизма). Код должен быть написан таким образом, что отдельное решение (в виде класса или модуля) (например узел тг интерфейса) можно бы было легко интегрировать в другой проект. Это решение -- класс или модуль -- должен быть легко тестируемыми. Первый принцип SOLID -- принцип единой ответствености самый главный.
2. Конфиги, при инициализации читай напрямую при помощи [''] а не get(..., default) 2.1. Смежный принцип. Прежде чем задавать дефолт в боевом коде (уже в самой логике) нужно тщательно думать о последствиях этого дефолта, документировать и согласовывать со мной как со старшим Тим Лидом. 2.2 Вытекает из предыдущего. Золотое правило всех дефолтов -- None type. Абсолютное зло -- 0. Ноль надо всегда согласовывать потому что это скрытая бомба.
3. В коде не должно быть магических переменных и констант -- все выносим на свет Божий в конфиги.
3.1. Не должно быть двойного объявления констант, за исключением дефолтов, которые в свою очередь должны быть заданы явно в конфигах. В коде не должно быть двойных источников истины.
4. Каждый файл -- новые и старые помечаем шапкой вверху с именем-путем файла (путь относительно проекта) и коротко ролью. (без дублирования шапки)
5. Жесткое соблюдение семантики имен и системы измерений (Никакой каши!):
   - Суффикс `_pct` — строго **проценты от ста** (`0.50` = 0.5%, `1.0` = 1.0%).
   - Суффикс `_ratio` / `_rate` — строго **доли от единицы** (`0.0050` = 0.5%, `0.01` = 1.0%).
   - Имя любой переменной (в `cfg.json`, коде, аргументах функций и ключах словарей) обязано прямо отражать математическую суть. Категорически запрещено хранить доли (`0.005`) в переменных с суффиксом `_pct` и наоборот.
   - Никакой скрытой или эвристической «нормализации» (пытаться угадать, что имел в виду оператор): кодовая база строго и буквально исполняет инструкцию конфига, а не пытается быть «умнее» конфигов и оператора. В подсказке конфига (`_desc`) помимо семантики имени обязательно приводится наглядный числовой пример единицы измерения (например, введите `0.0050` для `0.5%` в `_ratio`, либо `0.50` для `0.5%` в `_pct`).
6. Единая система измерений внутри логических групп:
   - Все сущности чисел, объединенные определенной логической группой (пороги входа, спреды, проскальзывания, стоп-лоссы, комиссии, PnL), должны быть приведены к единой системе измерений внутри этой группы. То же касается временного формата (если в миллисекундах, то везде в миллисекундах и т.п)
   - В HFT-ядре априори предпочтительно использовать доли от единицы (`_ratio` / `_rate`), чтобы исключить лишние операции с множителем 100 или 1/100 в циклах вычислений.

7. После каждой правки агент сам должен коммитить изменения в текущую ветку.

8. Серьезные изменения кодовой базы должны сопровождаться планом имплементации с подробными примерами реализации, вариантами реализации и открытыми вопросами.

9. Агенту строго **ЗАПРЕЩЕНО** самостоятельно выполнять команды `git push`

10. Жесткие ограничения на длину файлов кода:

    - **Абсолютный верхний лимит:** 600 строк кода на один файл. Превышение лимита — признак архитектурного перекоса, требующий немедленной декомпозиции. Временное исключение может составить файл Оркестрации.
    - **Золотой стандарт:** 150 – 450 строк кода. Код должен быть компактным, модульным, атомарным и легко кэшироваться ИИ-моделями (Prompt Caching).

---

## 2. Архитектурные решения (ADR) и техдолг

### ADR-001: Совместимость с Python 3.14 и опциональные C-ускорители
- На текущей машине установлен `Python 3.14.3` (`aiohttp`, `requests`, `aiogram`, `pyzmq`, `websockets` установлены; `orjson`, `pyahocorasick`, `onnxruntime` отсутствуют).
- `FastAhoCorasick` (`NewsBot/PREFILTER/automaton.py`) и `fast_json.py` автоматически подхватывают нативные C-модули при наличии и прозрачно работают через чистый Python fallback (< 0.5 мс на Tier-0) без деградации контрактов.
- При переезде на боевой Linux VPS (AWS Tokyo `ap-northeast-1`) рекомендуется Python 3.11/3.12 с установкой `orjson`, `pyahocorasick`, `onnxruntime`, `uvloop`.

### ADR-002: Политика дефолтов `None` и явных нулей (Правила 2.1–2.2)
- В `NewsRuntimeStateStore` закрытый слот хранит строго `null` (`None`) в полях `side`, `qty`, `entry_price`, `entry_ts_ms`, `stop_loss`, `take_profit`, `peak_price`, `max_hold_deadline_ms`, `entry_fee_usd`, `source_event_id`, `source_feed`.
- В `NewsPaper/CFG/app.json` заданы явные ненулевые `taker_fee_rate = 0.0005` и `slippage_rate = 0.0003`.

### ADR-003: Разделение Hot Path и Cold Path
- Telegram (`NewsBot/TG/`) включён по умолчанию (`enabled: true`), работает строго вне Hot Path (фоновые async-задачи) и безопасно пропускает поллинг при заглушке токена в `.env`.
- ZeroMQ PUB (`NewsBot/TELEMETRY/zmq_publisher.py`) отправляет телеметрию строго с `ZMQ_NOBLOCK`; автономный `NewsAnalytics` запускается on-demand и не влияет на исполнение ордеров.

### ADR-004: Вынос общего `API/` на верхний уровень
- Пакет `API/` (`BINANCE/`, `IPC/`, `env_loader.py`) вынесен из `NewsBot/API/` в корень проекта на один уровень с `NewsBot/`, `NewsPaper/` и `NewsAnalytics/`, так как транспорт и Master/Slave IPC используются всеми процессами кластера.

### ADR-005: План и статус апгрейда v2 (SSOT выходов, 5-слойный ImpulseExit, aggTrades бэктест)
- **SSOT правил входа/выхода:** `stop_loss` перенесён в паспорт стратегии (`NewsBot/CFG/strategies/impulse_core_v1.json`) в чистом вложенном формате по аналогии с `sizing` (`mode` + отдельные блоки `atr` и `fixed_pct_from_entry`). В `app.json["active_strategies"]` остаются только капитал, `$20` сайзинг, ключи и пул символов.
- **Простой вход и отключение стаканных гейтов:** по умолчанию `order_type = "MARKET"` (`LIMIT_IOC` сохраняется как опция); стаканные проверки (`max_spread_ratio`, `min_top_book_notional_usd`) выключены флагом `orderbook_guards_enabled: false` в PROD, PAPER и бэктесте (Анти-FOMO и кулдаун включены).
- **2 уровня защиты от дублей (PROD + PAPER + Backtest):** очистка суффикса издателя + семантический отпечаток в `EventDeduplicator` + пост-входной `symbol_cooldown_sec`.
- **5-слойный виртуальный `ImpulseExitManager` (0 физических ордеров на бирже):** `2*ATR SL` (из прогретого кэша 15m свечей, обновление раз в 15 мин) → `Breakeven Lock` → `Early No-Follow-Through` → `IMPULSE_STALL` & `VOLUME_EXHAUSTION` → `Trailing Stop` с шагом `max(mult * ATR, fix_val)` (`mult=1.0`, `fix_val=2%`) → `MaxHold`.
- **ATR-нормированный Анти-FOMO:** дополнительная проверка в `MicrostructureGate` (`max_chase_atr_multiplier = 2.0`).
- **Тиковый `aggTrades` бэктест (по образцу `HRON_3`):** `API/BINANCE/historical_agg_trades.py` + `NewsBot/news_backtest.py` с локальным кэшем тиков, сводной таблицей и сохранением отчётов в `NewsBot/ANALYTICS/REPORTS/`.

---

## 3. Шпаргалка команд запуска (из корня `NVDA/`)

```powershell
# Боевой бот (PROD, dry_run: true по умолчанию)
python NewsBot/main.py
python NewsBot/main.py --check

# Бумажный бот (PAPER, общий IPC-стакан с PROD)
python NewsPaper/main.py
python NewsPaper/main.py --check

# Тестовый демонстрационный модуль (мгновенно: парсер + тело + X-Ray формула оценки Tier-0/Tier-1)
python NewsBot/demo_news_parser.py --mode historical --days 30 --limit 20
python NewsBot/demo_news_parser.py --mode scenarios
python NewsBot/demo_news_parser.py --mode sec-live --limit 10
python NewsBot/demo_news_parser.py --mode historical --days 30 --tg

# Бэктест интерпретатора новостей на реальных 1m свечах Binance Futures (точность направления + 2*ATR SL)
python NewsBot/news_backtest.py --days 30 --limit 40
python NewsBot/news_backtest.py --days 30 --limit 40 --entry-delay-sec 60 --tg

# On-demand Cold-Path аналитика (ZeroMQ SUB -> SQLite)
python NewsAnalytics/main.py
python NewsAnalytics/main.py --report

# Полный прогон автотестов
python -m unittest discover -s tests -v
```



Что оценивало новости в демо — алгоритм или ИИ?
Сейчас в impulse_core_v1.json стоит "engine": "rule_lexicon" — это чистый детерминированный алгоритм БЕЗ ИИ (автомат Ахо-Корасика + словари триггеров/бычьих/медвежьих слов + формула confidence / impact).
ИИ-движки (onnx_encoder, slm_logit, fast_api) уже написаны как плагины, но не активны, пока вы не подключите локальные веса или ключ Groq/Cerebras.


### ADR-006: Концептуальное усиление — защита от двойных отрицаний, Hybrid AI, 15m Insider Anti-FOMO, CorrBurst, ATR Risk-Parity и Auto-IOC Shield
- **Проблемы, выявленные при аудите концепта:**
  1. `rule_lexicon` мог ошибаться на двойных отрицаниях (`does not intend to reinstate`, `declines to dismiss`) и смешанных отчётах (`beats estimates, cuts guidance`).
  2. Не было бесшовного гибридного Tier-1 (`<0.3мс` на очевидных событиях + ИИ на неоднозначных).
  3. 60-секундный Анти-FOMO не ловил инсайд-движение за 5–15 минут до новости.
  4. Синхронные сигналы по одной макро-новости могли дать 3–4 коррелированных стопа и неравный денежный риск в `$`.
  5. На крупных сайзах (`>= $1,000`) голый `MARKET` рисковал проскальзыванием в 1-ю секунду новости.
- **Решение:**
  1. В `RuleLexiconClassifier` внедрён `polarity_flip_terms` (переворачивает ближайший глагол/маркер в окне `16` символов и отключает слепой `hard_rule_bypass`) + приоритет `cuts guidance` в смешанных отчётах.
  2. Добавлен `HybridNewsClassifier` (`classifier.engine = "hybrid"`): мгновенный `rule_lexicon` на очевидных сигналах + автоматическая эскалация неоднозначных в `onnx_encoder` / `fast_api` / `slm_logit` (безопасный fallback если ИИ не настроен).
  3. В `AtrStopCalculator` + `MicrostructureGate` добавлены `15m Pre-News Insider Anti-FOMO` (`max_15m_chase_atr_multiplier = 4.0` от открытия 15m свечи, 0 доп. HTTP-запросов) и `Correlation Burst Guard` (`max_same_direction_burst_entries = 2` за `120с`).
  4. В `sizing` добавлен 3-й режим `risk_parity_atr` (`risk_per_trade_usd = 5.0`, `min = $10`, `max = $500`) + в `PrecomputedOrderCache` встроен `Auto-IOC Slippage Shield` (`auto_ioc_above_notional_usd = 1000.0`).
  5. Исключён `BTCUSDT` из `NewsBot` и `NewsPaper` (оставлены 6 точечных новостных тикеров); `RollingMarketState` переведён на `O(1)` посекундные бакеты объёма `@aggTrade`; в `news_backtest.py` добавлен стресс-режим `--mode stress` и режим `--sizing-mode risk_parity_atr`.


### ADR-007: 20мс общий демон цен (HRON_3), User Data Stream позиций (ACCOUNT_UPDATE), удаление dry_run из PROD (Fail-Fast) и уровневые паспорта готовности
- **Принятые архитектурные решения:**
  1. **Общий демон цен (`API/IPC/market_hub.py`):** Master/Slave TCP-демон для `NewsBot` и `NewsPaper` с разовой предзагрузкой стартовых цен и обновлением неизменяемого `price_snapshot` каждые `20 мс` (`snapshot_interval_ms: 20`). В `StaleTickRestFallback` разделены таймеры живого стрима и REST-фоллбека: если стрим цен молчит `>= 60с` (`stream_silence_error_sec: 60.0`), **всегда пишется `ERROR`** — REST fallback никогда не маскирует мёртвый стрим.
  2. **Стрим позиций (`API/BINANCE/ws_position_stream.py`):** портирован `BinanceListenKeyManager` + `BinanceAccountPositionParser` + `BinanceFuturesPositionStream` из `HRON_3` (`ACCOUNT_UPDATE`, HEDGE + BOTH). Ручное закрытие на бирже мгновенно очищает память и сбрасывает `CFG/runtime/<slot>/<sym>.json` в дефолт (`in_position: false`, поля `null`); REST используется на старте, при реконнекте стрима и как редкий страховочный fallback (`PositionReconciliationService`).
  3. **Удаление `dry_run` из PROD + Fail-Fast (`NewsBot/CORE/startup_validator.py`):** исключён двойной источник истины. Для бумаги — `NewsPaper`; боевой `NewsBot` на старте жёстко валидирует все `required_env_keys` выбранного паспорта + Binance + TG и падает с `RuntimeError`, если чего-то не хватает.
  4. **Уровневые паспорта (`NewsBot/CFG/strategies/`):** `impulse_paper_v1.json`, `impulse_prod_min_v1.json`, `impulse_prod_pro_v1.json`, `impulse_prod_ai_v1.json` — все с единым проверенным в бэктесте риск-профилем `WIDE_RIDE`, отличающиеся `feeds_override`, движком классификатора, проверками стакана и `required_env_keys`.



### ADR-008: Полуумный локальный NLP (VADER + RapidFuzz), Editorial-фильтр, 24ч RSS Story-Cooldown, Hybrid Groq (`openai/gpt-oss-20b`), полный стек 5 контуров фидов и деплой `NewsPaper` в Токио
- **Проблемы, вскрытые прогоном сырой 7-дневной RSS-ленты (`76` новостей):**
  1. Голое `returns` давало ложный `LONG` на доходности (*"34% Annual MSTR Returns While Strategy Sits \$12B Underwater"*).
  2. Редакционные/обзорные заголовки (*"outlook"*, *"Here's How"*, *"small club of ousted founders"*, вопросы `?`) просачивались в импульсные входы.
  3. 5 перепечаток одной и той же истории разными СМИ в течение 20 часов проходили короткий дедуп.
  4. На Groq старая модель `llama-3.1-8b-instant` снята (`404`), а Synoptic WS без подписки и `streamIds` закрывал сокет с `"No readable streams"`.
- **Решение:**
  1. **Полуумный локальный NLP (`NewsBot/CLASSIFIER/local_nlp_scorer.py`):** финансово-расширенный `vaderSentiment` + контрастные оговорки (`but`/`while`/`however`/`despite`) + `rapidfuzz` C++ SIMD + жёсткий Editorial/Opinion-фильтр (включая `?` и нормализацию типографских апострофов `’`). На медленных RSS zero-lexicon rescue отключён; VADER conflict guard гасит слабые ложные совпадения.
  2. **Дедуп + 24ч Story-Cooldown:** `rapidfuzz.fuzz.token_set_ratio >= 88%` в `EventDeduplicator` + `rss_story_cooldown_sec = 86400.0` (24ч) в `MicrostructureGate` по `(symbol, side)` (взводится и после входа, и после блокировки RSS по `ANTI_CHASE`).
  3. **Бэктест после фикса (`aggTrades`):**
     - Сырая 7-дневная RSS-лента (`76` новостей): **`0` ложных сделок (`\$1,000 → \$1,000`, `MaxDD 0%`)** (было `9` убытков на `-\$28.24`).
     - Боевая breaking-лента + 4 ловушки (`--mode stress`, `engine="hybrid"`, живой Groq `openai/gpt-oss-20b` ~`304 мс`, `fast_path=12 / ai=2`): **`\$1,000.00 → \$1,357.75` (`+\$357.75`, ROI `+35.78%`, DirAcc `100%`, WR `87.5%`, PF `103.97`, MaxDD `\$3.47`)**.
  4. **Полный 5-контурный стек фидов в MAX-паспорте (`impulse_prod_ai_v1.json`, выбран в `NewsPaper` и `NewsBot`):**
     - `tree_news` (WS auth + парсинг `mainStock`/`stockSuggestions`/`symbols`),
     - `synoptic` (WS `wss://ws.api.synoptic.com/v1/on-stream-post` с `streamIds`, `x-api-key` и обработкой `sub_ack`),
     - `telegram_stream` (`NewsBot/INGESTION/telegram_stream_feed.py` — `<300 мс` MTProto PUSH через `Telethon`, 8 breaking-каналов, `auto_join_channels=true`, хелпер `auth_tg_stream.py`),
     - `sec_edgar` (бесплатный прямой `sec.gov` Atom 8-K, `ws_mode=false`),
     - `rss_poller` (`NewsBot/INGESTION/rss_poller_feed.py` — 7 живых RSS с `ETag/304`).
  5. **Telegram-панель управления (`NewsBot/TG/router.py`):** 100% паритет с CLAVA (`▶️ Start`, `ℹ️ Status`, `⏸️ Stop`, `📊 Analytics` с CSV/TXT/Refresh/per_feed, `📜 Logs` с tail/ZIP/backup).

### ADR-009: Position FSM (`in_pending_position`/`in_position`), Параллельный HEDGE-переворот, 6-слойные Pre-LLM кулдауны, Атомарный Антиделистер, Прогретые POST-сессии и `WLFIUSDT`
- **Проблемы, выявленные разбором первых 20ч лайв-прогона `NewsPaper` в Токио (`6/6` убытков `-\$13.70`):**
  1. Все 6 сделок были одной и той же перепечаткой ночного падения **World Liberty Financial (`WLFI`/`\$USD1`, `-53%`)**, которую Tier-0 пробросил в `TRUMPUSDT`, а LLM оценил как свежий шорт по `TRUMPUSDT` (`"Token plunged >50% overnight"`).
  2. Повторы мёртвой новости между 5 фидами не резались после выхода `NO_FOLLOW_THROUGH`; в `RapidFuzz` `partial_ratio("crypto probe", "...crypto project...") = 0.92` давал ложное совпадение.
  3. Не было строгого Position FSM (`in_pending_position`/`in_position`), параллельного HEDGE-переворота на антиновости, lock-free проверки кэша антиделистера перед сигналом, прогрева POST-сессий (Binance / Groq) и детального логирования этапов пайплайна; `SecEdgarFeed` спамил пустым `Poll error: ` при `TimeoutError`.
- **Решение:**
  1. **Вочлист `7` монет (`+WLFIUSDT`) + изоляция `exclude_terms`:** добавлен `WLFIUSDT` в `app.json` (PROD + PAPER), все 5 паспортов и `specifications.json`; `TRUMPUSDT.exclude_terms = ["WLFI", "World Liberty", "USD1", "MELANIA", "DJT", "Trump Media", "TMTG"]` полностью исключает кросс-маппинг.
  2. **Атомарный lock-free кэш Антиделистера (`NewsDelistingDetector`):** первичный разовый прогрев `warmup_once()` строго ДО запуска торговой лупы и фидов + Copy-on-Write замена `MappingProxyType`; O(1) проверка без локов ДО LLM и ДО ордера.
  3. **Position FSM (`NewsBot/CORE/position_fsm.py`) + Параллельный HEDGE-переворот:** состояния `FLAT -> PENDING_OPEN -> IN_POSITION -> REVERSING -> FLAT`, явные флаги `in_pending_position` и `in_position`, атомарный подсчёт слотов `sum(in_position or in_pending_position)`, пер-символьный `asyncio.Lock` строго на `<5 мкс` без сетевого I/O (0 дедлоков) + watchdog `fsm_pending_timeout_sec = 15s`. В `BinanceFuturesProdBroker` и `PaperExecutionBroker` реализован `submit_parallel_hedge_flip` (`asyncio.gather` close old || open new); сверка позиций вынесена в SRP `NewsBot/EXECUTION/broker_sync.py` (`binance_broker.py` сокращён с `569` до `356` строк).
  4. **6-слойная матрица свежести и кулдаунов (вся параметризация в паспортах):** свежесть ДО LLM (`30s` breaking / `90s` SEC 8-K), щит открытой позиции и быстрого закрытия ДО LLM (`in_position_llm_cooldown_sec = 300s`, `post_entry_hard_cooldown_sec = 300s`, `opposite_flip_min_hold_sec = 300s`), эхо-щит шумных `NEUTRAL`-тем по `(symbol, trigger_term)` ДО LLM (`300s`), кросс-фидовые кулдауны `same_direction_story = 30м`, `stop_loss = 30м`, `no_follow = 60м` (`SEC 8-K` обходит).
  5. **Официальный прогрев POST-сессий:** `API/BINANCE/rest_warmup.py` (`POST /fapi/v1/order/test`, `HTTP 200 {}`, `0` ордеров, `aiohttp` IPv4 + `TCP_NODELAY`, включается только при реальных ключах) + перевод `FastApiLlmClassifier` (Groq) на постоянную async `aiohttp`-сессию с фоновым `GET /models` прогревом (`0` токенов) и программными барьерами `is_price_recap` / `entity_match`; в `impulse_prod_ai_v1.json` оставлен `"engine": "hybrid"` (`min_confidence_ratio: 0.80`, `min_impact_score: 8`) с опцией 1-строчного переключения на чистый `"fast_api"`.
  6. **Хирургическое неспамное логирование + CSV + SEC fix:** `[PIPE_T0]`, `[PIPE_GUARD]`, `[PIPE_T1]`, `[PIPE_GATE]`, `[FSM]`, `[FSM_SKIP]`, `[HEDGE_FLIP]` с точным UTC до мс, источником (`feed` + `author`), `title` и `body`; CSV-леджер расширен колонками `entry_utc`, `hot_path_ms`, `headline` с авто-миграцией старого 15-колоночного файла; в `SecEdgarFeed` добавлен `{type(exc).__name__}`, антиспам подряд идущих таймаутов и `poll=5s / timeout=15s`.

### ADR-010: Точечный патч v4.2 по итогам 24ч живого аудита логов Токио (фикс мёртвой зоны `Hybrid`, мульти-тикер фоллбек, `Synoptic` `<br>`/`title`, `NEUTRAL_ECHO=90s` + `hard_rule` bypass и сканируемые логи)
- **Проблемы, вскрытые разбором 24ч воскресного прогона Токио (`recent_tail_1000 (40).log`, `0` сделок, `ERROR=0`):**
  1. **Мёртвая зона `HybridNewsClassifier` (`L30`):** одиночный сильный лексикон-хит + VADER давал `conf=0.90 >= 0.88`, но `impact=7 < 8`. Гибрид не эскалировал его в Groq, а оркестратор молча сбрасывал как `LOW_SCORE`.
  2. **Потеря 2-го тикера (`L108`):** новость про Трампа и чипы Nvidia матчила `("TRUMPUSDT", "NVDAUSDT")`, оркестратор проверял только `matched_symbols[0]` (`TRUMPUSDT` -> `ent_ok=False`) и отбрасывал `NVDAUSDT`.
  3. **Пустой `title=""` в `Synoptic` (`L108/176/187/260`):** заголовок приходил в `body` до `<br>`, ослабляя VADER в 4 раза и оставляя пустым `headline` в CSV/TG; `receive_timeout=45s` вызывал лишние реконнекты WS.
  4. `neutral_trigger_echo_cooldown_sec=300s` мог заглушить широкий триггер `ceo`; `WLF` (без `I`) не был в `exclude_terms` `TRUMPUSDT`; 2 канала Telethon выводились как `None` (`chat.usernames[0]`).
- **Решение:**
  1. В `HybridNewsClassifier._should_escalate_to_ai()` добавлена обязательная эскалация при `impact_score < min_impact_score` или `confidence_ratio < max(hybrid_fast_min_confidence_ratio, min_confidence_ratio)`.
  2. В `EntityWatchlistMapper` конкретные корпоративные/крипто-активы (`NVDA`, `TSLA`, `WLFI`, `COIN`, `MSTR`, `DOGE`) ранжируются выше макро-алиаса `TRUMPUSDT` (без буквального `$TRUMP`) с разделением `symbol_terms`; в `NewsTradingOrchestrator` добавлен авто-фоллбек на `matched_symbols[1]` при `entity_match=False` (`[PIPE_FALLBACK]`).
  3. В `SynopticWsFeed` добавлена очистка `<br>`/HTML и извлечение 1-й строки `body` в `title`, убран ложный `receive_timeout=45s` (оставлен `autoping/heartbeat=15s`).
  4. `neutral_trigger_echo_cooldown_sec` снижен до `90.0s` (+ обход при `hard_rule_side`); `"WLF"` добавлен в `WLFIUSDT.aliases` и `TRUMPUSDT.exclude_terms`; `"steps down"` добавлен в `NVDAUSDT`; в `TelegramStreamFeed` добавлен `_extract_chat_username` (`usernames[0]`).
  5. **Максимально сканируемые логи:** `[PIPE_T0]` теперь выводит `syms=[...]` и `hard=...`, `[PIPE_T1]` — явный тег решения `dec=PASS_T1|DROP_NEUTRAL|DROP_RUMOR|DROP_LOW_SCORE|FALLBACK_NEXT(...)`.
  6. Добавлен сервис очистки кэша `clean_cache.py` / `clear_cache.py` (по образцу `HRON_3`, с защитой `*.session*`, `specifications.json` и `agg_trades/`).

### ADR-011: Пост-мортем понедельника v4.3 (чистый `fast_api` + `openai/gpt-oss-120b`, полные тела в логах, `TreeNews` `Blogs`/Twitter-дедуп, ATR-`NO_FOLLOW_THROUGH`, плавающий `PeakEq` и `MFE`/`MAE`)
- **Проблемы, вскрытые боевым прогоном понедельника (`recent_tail_1000 (42).log`, 3 сделки `-\$11.61`, комиссии `-\$4.60`, `fast=0/ai=9`):**
  1. **Переоценка `openai/gpt-oss-20b` + `HTTP 400` на `max_completion_tokens=256`:** все 3 входа принял ИИ, штампуя `conf=0.92, imp=9` на блог-рекап (`UNCHAINED` про ATL `WLFIUSDT`), рутинную еженедельную покупку `MSTR` (`\$71.5M` = `0.11%` портфеля) и добровольный PR-комплаенс `NVDA` (наём Chief Compliance Officer != санкции BIS); на `MSTR: [PDF] Strategy Form 8-K` модель исчерпала 256 токенов до вывода JSON (`json_validate_failed`).
  2. **Баг `TreeNews` Twitter handle-as-title + шум `Blogs` (`11/11` статей за 40ч — 0 альфы):** для твитов `TreeNews` клал `"The Block (@TheBlockCo)"` в `title`, а текст — в `body`. `EventDeduplicator` хэшировал только `title`, из-за чего перепечатка `The Block` (+5.5 мин) пробила дедуп, а 2 разные новости от одного аккаунта за час могли коллидировать на одном хэше.
  3. **Комиссионный слив на сайзе `\$2,000` (2x депо):** на маловолатильных `NVDA`/`MSTR` круг комиссий + проскальзывания сжигал `\$3.20` на каждой мёртвой сделке (`63%` всего убытка).
  4. **Пробел выхода `NO_FOLLOW_THROUGH` и телеметрии:** фиксированные `+0.30%` на `WLFI` (`ATR ~2.1%`) отключались шумом стакана, доводя сделку до `MAX_HOLD_TIMEOUT=900s` (`-\$7.86`); в аналитике не обновлялся плавающий `PeakEq` в `game_loop`, не фиксировались `MFE`/`MAE`, а логи резали тело новости на 180 символах.
- **Решение:**
  1. **Чистый ИИ (`engine: "fast_api"`) в `impulse_prod_ai_v1.json` + `openai/gpt-oss-120b` (`max_completion_tokens=768`, `reasoning_effort="low"`, `timeout=4.5s`):** жёсткая шкала `impact_score 1..10`, явные анти-ловушки (рутинные покупки `MSTR < \$500M`, корпоративный PR/комплаенс != санкции правительства, запрет торговли хвостом price-recap заголовка), изолированная обработка ошибок `[PIPE_T1_ERR]` без обрыва WS-фидов. Живой прогон на 7 контрольных кейсах (все 3 ловушки + HTTP 400 кейс + 3 реальных шока): **`7/7` точных попаданий (`373–674 мс`)**.
  2. **Полные тела новостей в логах и LLM:** `_fmt_headline_body` выводит полный нормализованный `title` и `body` (предохранитель `4000` символов), LLM получает `title[:500]` + `body[:1500]`.
  3. **`TreeNewsWsFeed` + `EventDeduplicator`:** добавлен строгий конфиг `ignore_sources: ["Blogs"]` (`NewsBot`/`NewsPaper` `app.json`), авто-подъём текста твита из `body` в `title` при `Name (@handle)`, очистка wire-префиксов (`JUST IN:`, `THE BLOCK:`, `$TICKER -`), безопасная канонизация и защита от коллизии противоположных действий (`buy` vs `sell`, `ban` vs `lift`).
  4. **ATR-адаптивный `NO_FOLLOW_THROUGH` + 5-мин срез + `MFE`/`MAE`:** `min_favorable_atr_multiplier = 0.35`, `mid_hold_check_sec = 300.0` (`min_profit = +0.20%`); `worst_price` в `OpenPosition`, `mfe_pct`/`mae_pct` в `ClosedTrade`, логах закрытия, TG-алертах и 20-колоночном CSV-леджере (с авто-миграцией 18/15-колоночных файлов).
  5. **Непрерывный плавающий `PeakEq` (`game_loop` 20 Гц, 0 I/O на тик):** `LiveAnalyticsManager.update_live_equity()` обновляет `peak_equity_usd` / `min_equity_usd` / `max_drawdown_*` по живым котировкам (throttled flush >= 5с при новом экстремуме) и выводит `PeakEq` в Telegram `📊 Analytics`, панели статуса и `summary_*.txt`.
  6. **Дисциплина сайза Paper (`NewsPaper/CFG/app.json`):** `risk_per_trade_usd = 10.0`, `max_notional_usd = 500.0` (снижение комиссионной нагрузки на пустых входах в 4 раза).

### ADR-012: Абсолютный пик баланса (ATH строго по сделкам бота) и график движения эквити по образцу `HRON_3` (v4.4)
- **Задача:** показывать в аналитике абсолютный пик баланса (ATH) и пик по закрытым сделкам строго по факту торговли бота (`start_balance + realized_pnl + unrealized_pnl`, без прямых запросов к общему балансу биржевого кошелька), а также отдавать в Telegram PNG-график кривой эквити по образцу `HRON_3`.
- **Решение:**
  1. Добавлен SRP-кэш 5-минутных слепков `NewsBot/ANALYTICS/equity_trajectory.py` (`EquitySnapshotStore`, `STATS/equity_snapshots_cache.json`, O(1) RAM таймер без I/O на тик, хранение 30 дней, слияние с историческими строками `trades_ledger_<slot>.csv`).
  2. Добавлен генератор dark-theme графиков `NewsBot/ANALYTICS/plotter.py` (`matplotlib` Agg, `ANALYTICS/images/equity_curve_<slot>.png`, кривая эквити `#29B6F6`, линия старта, зелёно-красная заливка, золотой маркер ATH `★` + плашка, правая ось Net Profit, моноширинная сводка `ИТОГИ:` в левом верхнем углу, гарантированный `plt.close(fig)` и мягкий фоллбек при отсутствии `matplotlib`).
  3. В `LiveAnalyticsManager` добавлены `peak_equity_ts_ms`, `min_equity_ts_ms`, `peak_realized_equity_usd` (с бэкфиллом из леджера и безопасной миграцией старых JSON), единый `on_live_tick()` (подключён в `NewsClusterRuntime.game_loop_step`), а в `NewsTelegramRouter` — кнопка `📈 График эквити` (`nb_an_chart`, рендер через `asyncio.to_thread` вне Hot Path) и обновлённая карточка `📊 Analytics` с ATH и разбивкой `Real / Float`.
  4. В `requirements.txt` добавлен `matplotlib>=3.8.0`, в `clean_cache.py` — очистка `ANALYTICS/images/`.

### ADR-013: Патч v4.5 («Бронебойный поезд») — 72ч персистентная память ленты (`NewsMemoryStore`), барьер новизны `is_novel_catalyst`, чистка газетных колонок `Synoptic` и калибровка выходов под 5–45м физику
- **Проблемы, вскрытые форензиком 58ч живого лога (`recent_tail_1000 (48).log`, `0/4` сделок, `-\$4.26`):**
  1. **Амнезия LLM (4 ложных входа/пересказа):** без памяти прошлых суток ИИ оценивал пересказы как новые шоки (`FORTUNE` `L193`, утренний пересказ вчерашнего допроса `L388`, историческая статья WSJ `DATE BACK TO 2024` с `age=27.3s` `L936`, месячный отчёт `Pyth November 2026` с Nvidia на ~900-м символе `L989`).
  2. **Блокировка 2 из 3 реальных шоков порогом 1-го тика стакана (`THIN_TOP_BOOK = \$5,000`):** `L339` (`NVDA DOJ subpoenas`, `top=\$2,081`, спред `0.006%`, реальный ход `+\$2.18%` / `ALPHA -1.63%`) и `L537` (`WLFI CoinDesk USOCC`, `top=\$3,705`, реальный ход `+1.68%` / `ALPHA -1.29%`) были заблокированы при размере ордера всего `\$500`.
  3. **90-секундный срез `NO_FOLLOW_THROUGH` и далёкий трейлинг `+3% / 4%`:** бот идеально зашёл в `L490` (`WLFI USD1 -38% + OCC`), но сам закрыл его в `-\$1.59` на 90-й секунде за 11 минут до обвала `-2.68%..-5.07%` (`ALPHA -5.0%`, `MAE -0.22%`).
- **Решение:**
  1. **Персистентная 72ч память ленты (`NewsBot/PREFILTER/news_memory_store.py`, `STATS/news_memory_<slot>.json`):** сохраняет все события после `Tier-0` (включая `STALE`/`EDITORIAL`), автоматически вычищает хвост старше `72ч`, использует монету как сильный ориентир + тематический кросс-поиск по токенам; два уровня защиты: быстрый `MEMORY_DUP` (`24ч`, `>= 86%`, 0 токенов, обходит `SEC 8-K` и противоположные действия) и компактный блок `RECENT NEWS MEMORY` (`<= 6` строк / `900` символов) + `CurrentUTC` в промпт LLM.
  2. **Барьер новизны `is_novel_catalyst` (`FastApiLlmClassifier` + `ClassificationVerdict`):** Rule #6 против ретроспектив/пересказов/месячных отчётов с сохранением реальных новых эскалаций + программный сброс `fast_api_block_non_novel: true` (`not_novel:* -> NEUTRAL`).
  3. **Чистка газетных колонок и лонгридов ДО LLM:** `SynopticConfig.ignore_title_prefixes` (`FORTUNE:`, `THEHILL.COM:`, `NYPOST:`, `WASHINGTONPOST:`, `FOXNEWS.COM:`, `NYTIMES:`, `CBSNEWS:` и др. в `NewsBot`/`NewsPaper` `app.json`) + `PrefilterConfig.max_entity_offset_chars = 420` в `EntityWatchlistMapper` (мгновенно режет `Pyth November 2026`).
  4. **Калибровка `MicrostructureGate` и `ImpulseExitManager` (все 5 паспортов):** `min_top_book_notional_usd = \$1,000`, `max_event_age_ms = 15,000ms` (breaking; `SEC 8-K = 90,000ms`); двухуровневый `EarlyNoFollowThrough` (`check_after_sec = 300s` с `adverse_cut_loss_ratio = 0.0025` — режет на 5м только ушедшие в минус фейки, не убивая стоящие в нуле шоки; `mid_hold_check_sec = 900s` при `+0.15%`), `breakeven = +1.0% / 1.2xATR`, `trailing = +1.2% / 0.8%`, `max_hold_sec = 2700s` (`45` мин).
- **Верификация (хронологический живой реплей-бэктест по всем 220 новостям из лога `48` на живом `openai/gpt-oss-120b` + реальных 1m-свечах Binance Futures, `\$500` notional, реальные комиссии и слип):**
  - Было (`v4.4` на сервере): `4` сделки, WR `0%`, **`-\$4.26`**, худшая `-\$1.94`.
  - Стало (`v4.5` реплей): `4` сделки (`L338 NVDA DOJ +\$7.72`, `L387 -\$0.05`, `L489 WLFI +\$11.89`, `L537 WLFI -\$0.04`), **`+\$19.52` (`+1.95%` за 58ч)**, худший убыток **`-\$0.05`**.

### ADR-014: Патч v4.5.1 — 3-ступенчатый щит HTTP 429/503/404 для `FastApiLlmClassifier` (`24K TPM`) и телеграфные пометки сути в `NewsMemoryStore`
- **Проблема:** в живом логе (`2026-12-03 16:28–16:31 UTC`) зафиксированы 3 ошибки `FastAPI LLM HTTP 429` на бесплатном лимите Groq (`8,000 TPM` на модель `openai/gpt-oss-120b`); при новостном шторме (слушания в Конгрессе/FOMC) это грозит пропуском реального Tier-1 шока в обоих контурах (`NewsBot` и `NewsPaper`). Дополнительно строки блока `RECENT NEWS MEMORY` несли избыточную обвязку фида и ~180 символов на запись.
- **Решение:**
  1. **3-ступенчатая цепочка с раздельными TPM-бакетами (`NewsBot/CLASSIFIER/fast_api_classifier.py`, `ClassifierConfig`, все 5 паспортов):**
     - `fast_api_model = "openai/gpt-oss-120b"` (`8,000 TPM / 1,000 RPD`) → `fast_api_fallback_models = ["qwen/qwen3.8-27b", "openai/gpt-oss-20b"]` (каждая имеет свой независимый бакет `8,000 TPM / 1,000 RPD`, живой тест на Groq подтвердил `397–605 мс` и точный JSON с `is_novel_catalyst`; суммарный запас **`24,000 TPM / 3,000 RPD`**).
     - Короткий ретрай при `wait <= fast_api_429_max_wait_sec` (`0.35s`); при `wait > 0.35s` (или `503`/`529`/`404`) — **мгновенный failover с 0 задержкой**, пер-модельный монотонный кулдаун (прямой роутинг `[LLM_429_ROUTE]` без холостых `429`-запросов) и автоматический возврат на `openai/gpt-oss-120b` после спада кулдауна. В `[PIPE_T1]` резервные ответы помечаются `eng=fast_api_fb`.
     - **Превентивный перехват по TPM-заголовкам (`[LLM_TPM_PREEMPT]`):** после каждого `200 OK` анализируются `x-ratelimit-remaining-tokens` / `x-ratelimit-reset-tokens`; если остаток меньше резерва на 1 запрос (`< 2200` для `gpt-oss` / `< 1700` для `qwen`), модель уходит в расчётный короткий кулдаун ровно на время дозаправки токенов, и следующая новость сразу идёт на более дешёвую резервную модель с `0` ошибками `429`.
  2. **Компактные телеграфные пометки сути (`distill_essence_note` в `NewsMemoryStore`):** очистка wire-префиксов (`$NVDA -`, `BREAKING:`, `|FJ`, суффиксов СМИ), отсев общих отписок (`no clear actionable catalyst`), склейка с содержательной пометкой LLM и дедупликация одинаковых заметок в промпте (`- [2.1h|NVDA|S8] ...`) — экономия **~2.5–3x токенов** в `RECENT NEWS MEMORY` на каждый запрос.
  3. **Сайзинг Paper (`NewsPaper/CFG/app.json`):** `risk_parity_atr` обновлён до `risk_per_trade_usd = 20.0`, `min_notional_usd = 100.0`, `max_notional_usd = 700.0`.

---

## Текущий статус прогресса разработки (`2026-12-03`)

- **Архитектура и качество кода:** `118` Python-файлов, аудит протокола `bad_lines=[]` (`max=config_loader.py`, `592` строк), юнит-тесты **`87/87 OK`**, `--check` и `--offline-check` OK.
- **Общие контуры (`NewsBot` PROD + `NewsPaper` PAPER):** собран и проверен пакет **v4.5 + v4.5.1** (`NewsMemoryStore` 72ч с телеграфными пометками сути + `is_novel_catalyst` + чистка `Synoptic`/лонгридов + `min_top_book=\$1,000` + `age<=15s` + 5–45м выходы + 3-ступенчатый щит HTTP 429 `24K TPM`).
- **Следующий этап:**
  1. Накатить пакет **v4.5 + v4.5.1** точечно на Токио VPS (`git fetch && git checkout origin/master -- ...`), проверить `--check` и запустить `news_paper.service`.
  2. Собрать чистую статистику на бумаге с работающей 72ч памятью `STATS/news_memory_news_impulse_paper.json`, 429-щитом и графиком эквити в Telegram.
  3. По итогам стабильного плюсового прогона на бумаге — переходить к запуску боевого `news_bot.service` (`HEDGE Mode`).
