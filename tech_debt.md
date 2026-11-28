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

---

## Текущий статус прогресса разработки (`2026-11-28`)

- **Архитектура и качество кода:** `101` Python-файл, аудит протокола `bad=[]` (`max=binance_broker.py`, `569` строк), юнит-тесты **`50/50 OK`**.
- **Бумажный контур (`NewsPaper`):** **ЗАДЕПЛОЕН И РАБОТАЕТ В ТОКИО** (`103.27.132.132`, `/opt/nvda`, `news_paper.service`, паспорт `impulse_prod_ai_v1.json`, `risk_parity_atr` = `\$25` риск/сделка, сайз `\$20–\$2,000`, `auto_start=true`). Все **5/5 фидов онлайн**:
  - `tree_news` (authenticated),
  - `synoptic` (7/7 стримов: Truth Social, White House, Tariffs, Crypto, CPI/PPI/NFP, New Listings, PACER),
  - `telegram_stream` (8/8 breaking-каналов по MTProto PUSH),
  - `sec_edgar` (40 свежих 8-K),
  - `rss_poller` (7/7 лент, 105 seeded),
  - IPC `MASTER` `20ms` (`6/6` тикеров, ATR прогрет), TG-бот `@nvda_forecast_bot` онлайн.
- **Следующий этап (после 3–7 дней живого прогона `NewsPaper`):**
  1. Разобрать живые логи, `trades_ledger_news_impulse_paper.csv` и статистику срабатываний `Hybrid AI` (`fast` vs `ai`) и `per_feed`.
  2. При чистых результатах — добавить в `.env` боевые `BINANCE_API_KEY` / `BINANCE_API_SECRET` (включить Hedge Mode + плечо `5x–10x` на Binance Futures) и отдельный `TG_TOKEN_PROD`, прогнать `python NewsBot/main.py --check` и поднять `news_bot.service` на малом стартовом сайзе (`fixed \$20`), затем перевести на `risk_parity_atr`.
  3. *(При одновременном запуске `NewsBot` + `NewsPaper` на одном сервере — отключить `telegram_stream` в одном из них или завести 2-ю Telethon `.session`, чтобы избежать SQLite-блокировки.)*
