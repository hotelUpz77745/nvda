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
