# ==============================================================================
# FILE: BOT_ARCHITECTURE_GUIDE.md
# ROLE: Техническая инструкция по архитектуре, пайплайну, доменам и возможностям бота
# ==============================================================================

# Техническая инструкция: `NewsBot` + `NewsPaper` + `API` + `NewsAnalytics`

Документ описывает устройство боевого новостного импульсного бота **NewsBot** (и разделяемого ядра для бумажного **NewsPaper**), полный пайплайн принятия решений, ответственность каждого домена и честный уровень текущих возможностей системы.

---

## 1. Верхнеуровневая структура проекта

Проект разделён на **4 автономных верхнеуровневых пакета** + тестовый контур:

```text
NVDA/
├── API/                  # Общий сетевой и IPC-слой для PROD и PAPER (Binance WS/REST/CMS + Master/Slave IPC)
├── NewsBot/              # Боевой бот (PROD) + все доменные модули принятия решений
├── NewsPaper/            # Бумажный бот (PAPER) на том же ядре, отличающийся только брокером исполнения
├── NewsAnalytics/        # Автономный Cold-Path сервис (ZMQ SUB -> SQLite), запускается по требованию
└── tests/                # Автономные юнит- и сквозные E2E-тесты каждого домена
```

### Ключевой принцип разделения
- **`API/`** — единый транспортный слой (`API/BINANCE/ws_market_stream.py`, `ws_order_client.py`, `rest_client.py`, `cms_client.py`, `API/IPC/market_hub.py`, `API/env_loader.py`). При одновременном запуске `NewsBot` и `NewsPaper` они делят **одно** WebSocket-соединение к Binance через `CrossProcessMarketHub` (кто первый запустился — `MASTER`, второй — `SLAVE` с автоматическим failover).
- **Single Source of Truth (SSOT):**
  - `NewsBot/CFG/app.json` (и `NewsPaper/CFG/app.json`) — инфраструктура, порты, фиды, броня, Telegram, капитал, режим сайзинга (`fixed` / `reinvest`) и список торгуемых тикеров.
  - `NewsBot/CFG/strategies/impulse_core_v1.json` — исключительно торговая логика: словарь сущностей (`watchlist_entities`), пороги префильтра, настройки классификатора, параметры Анти-FOMO гейта, тип ордера (`LIMIT_IOC`/`MARKET`) и правила выхода (`SL`/`TP`/`Trailing`/`MaxHold`).
  - Все секреты — строго в `.env`.

---

## 2. Пайплайн принятия решений (Hot Path vs Cold Path)

```mermaid
flowchart TD
    A["1. INGESTION: TreeNews / Synoptic / SEC 8-K / TruthSocial"] --> B["2. EventDeduplicator (RingBuffer: ID + URL + Text Hash)"]
    B -->|"Уникальное событие (< 0.05 ms)"| C["3. Tier-0 PREFILTER: EntityWatchlistMapper (Aho-Corasick)"]
    C -->|"99% шума / слухи отсеяны"| X1["DROP (лог + ZMQ)"]
    C -->|"Совпал тикер + триггер (< 0.5 ms)"| D["4. Tier-1 CLASSIFIER: Rule / ONNX / SLM / FastAPI"]
    D -->|"NEUTRAL / is_rumor / low conf"| X2["SKIP (лог + ZMQ)"]
    D -->|"LONG или SHORT (conf >= min, impact >= min)"| E["5. MicrostructureGate (Анти-FOMO, спред, ликвидность, свежесть, кулдаун)"]
    E -->|"Перегрето / широкий спред / старая новость"| X3["BLOCKED_GATE"]
    E -->|"PASS (< 0.2 ms)"| F["6. PrecomputedOrderCache (готовый qty_str + LIMIT_IOC price_cap)"]
    F -->|"O(1) < 0.1 ms"| G["7. ExecutionBroker (PROD: WS-FAPI order.place -> REST fallback | PAPER: BookTicker Fill)"]
    G --> H["8. Fast Exit Loop (0.05s): ImpulseExitManager (Virtual SL -> Trailing -> TP -> MaxHold)"]

    M["API/BINANCE: @bookTicker + @aggTrade -> CrossProcessMarketHub (IPC)"] --> E
    M --> F
    M --> H

    G -.->|"ZMQ_NOBLOCK (не тормозит Hot Path)"| Z["Cold Path: NewsAnalytics (SQLite + замер скорости фидов)"]
    G -.->|"Async очередь (не тормозит Hot Path)"| TG["Telegram Control Panel (алерты, Status, Analytics, Logs)"]
```

---

## 3. Ключевые домены и модули принятия решений

| Домен | Ключевые файлы и классы | Роль в принятии решения |
|---|---|---|
| **1. `API/`** | `BinanceMarketStream`, `CrossProcessMarketHub`, `BinanceFuturesWsOrderClient`, `BinanceFuturesRestClient` | Поставляет живой стакан `@bookTicker` и сделки `@aggTrade` в кластер, отправляет ордера `order.place` по постоянному WebSocket API (`wss://ws-fapi.binance.com/ws-fapi/v1`) с авто-фоллбеком на прогретый REST. |
| **2. `NewsBot/INGESTION/`** | `MultiFeedIngestionHub`, `EventDeduplicator`, `SecEdgarFeed`, `TreeNewsWsFeed`, `SynopticWsFeed`, `TruthSocialPollerFeed` | Параллельно слушает 1..N источников. Кольцевой буфер дедупликации по `(source+id, URL, hash текста)` пропускает строго **первый** пакет, отбрасывая дубли более медленных фидов за микросекунды. |
| **3. `NewsBot/PREFILTER/` (Tier-0)** | `FastAhoCorasick`, `EntityWatchlistMapper` | Детерминированный фильтр `< 0.5 мс`. Ищет сущности из белого списка (`NVDAUSDT`, `TSLAUSDT`, `TRUMPUSDT`, `BTCUSDT`, `DOGEUSDT`, `MSTRUSDT`, `COINUSDT`), проверяет **близость (proximity)** до `200` символов между сущностью и триггером, **окно отрицаний** `60` символов (`rumor`, `fake`, `parody`, `denies`), коды SEC Form 8-K (`5.02`, `1.01`, `2.02`) и жёсткие фразы для мгновенного bypass. |
| **4. `NewsBot/CLASSIFIER/` (Tier-1)** | `ClassifierFactory`, `RuleLexiconClassifier`, `OnnxEncoderClassifier`, `LocalSlmLogitClassifier`, `FastApiLlmClassifier` | Определяет направление (`LONG` / `SHORT` / `NEUTRAL`), уверенность `confidence_ratio` (`0..1`), силу события `impact_score` (`1..10`) и флаг `is_rumor`. Переключается одной строкой в `impulse_core_v1.json`. |
| **5. `NewsBot/MICROSTRUCTURE/`** | `RollingMarketState`, `MicrostructureGate`, `PrecomputedOrderCache` | **Мозг защиты от плохих входов:** проверяет возраст новости (`<= 5000 мс`), возраст котировки (`<= 3000 мс`), спред (`<= 0.4%`), ликвидность на лучшем уровне стакана (`>= $5,000`), кулдаун по символу (`120с`) и **Анти-чейз** (если цена уже улетела `> 1.8%` за 3с или `> 5%` за 60с — вход блокируется). Параллельно на каждый тик держит в памяти готовый `PreparedOrderTemplate` (`qty_str`, `LIMIT_IOC` `limit_price_str`, `SL`). |
| **6. `NewsBot/CORE/`** | `NewsTradingOrchestrator`, `StrictConfigLoader`, `SpecManager` | Склеивает весь Hot Path в единый детерминированный пайплайн, проверяет лимит открытых позиций (`max_open_positions`), закрывает встречную позицию по противоположной новости (`OPPOSITE_NEWS`), записывает вектор задержек `LatencyVector`. |
| **7. `NewsBot/EXECUTION/` & `NewsPaper/CORE/`** | `BinanceFuturesProdBroker`, `PaperExecutionBroker`, `ImpulseExitManager`, `AtrStopCalculator`, `NewsRuntimeStateStore`, `NewsClusterRuntime` | Исполняет вход (`LIMIT_IOC` с `price_cap` либо `MARKET` в `HEDGE Mode`, без вызовов `set_leverage`/`marginType`). Снапшот свечей `ATR(14, 15m)` прогревается **до старта торгового цикла** и обновляется в фоне раз в `15 мин` (`atr_refresh_sec: 900.0`). Физический стоп-лосс на биржу **не ставится** — каждые `0.05с` (20 раз/сек) `ImpulseExitManager` проверяет виртуальный триггер в порядке: **1) Virtual `2*ATR` SL → 2) Activation Trailing Stop (активация `+2.0%`, откат `0.8%`) → 3) Virtual TP → 4) MaxHold (`900с`)** и отдаёт команду закрытия `MARKET`. |
| **8. `NewsBot/SERVICES/` (Броня)** | `NewsOperationalArmor`, `NewsWatchdogService`, `NewsDelistingDetector`, `EmergencyEquityCutoffGuard`, `StaleTickRestFallback` | Эксплуатационная защита 24/7: 2-контурный авто-делистинг (`exchangeInfo` + Binance CMS), Watchdog зависания лупы / тишины стакана / тишины новостных фидов / смены роли IPC, аварийный стоп-кран по просадке от HWM и страховочная подтяжка цен по REST. |
| **9. `NewsBot/TG/`, `TELEMETRY/` & Инструменты** | `NewsTelegramReceiver`, `ZmqTelemetryPublisher`, `demo_news_parser.py`, `news_backtest.py` | Telegram и `ZMQ_NOBLOCK` работают строго **вне Hot Path**. Дополнительно в `NewsBot/` доступны оффлайн/исторические утилиты: `demo_news_parser.py` (пошаговый X-Ray разбор формулы оценки) и `news_backtest.py` (бэктест точности интерпретатора и `2*ATR` SL на реальных 1m свечах Binance Futures). |

---

## 4. Уровень возможностей бота (честная оценка)

### Что бот УМЕЕТ на боевом уровне уже сейчас (из коробки)
1. **Сверхбыстрый Hot Path внутри процесса (`< 1–2 мс` на `rule_lexicon`):** предрасчёт ордеров в памяти на каждый тик стакана, `Aho-Corasick` с проверкой границ слов, `ZeroMQ NOBLOCK`, постоянный WS-FAPI сокет к Binance.
2. **Реалистичный Paper Trading (`NewsPaper`):** торгует на тех же живых потоках новостей и реальном стакане `@bookTicker` через IPC, честно симулирует спред `bid/ask`, дополнительное проскальзывание `slippage_rate`, комиссию `taker_fee_rate` и **реальное отклонение `LIMIT_IOC`**, если цена пробила защитный `price_cap`.
3. **Защита капитала от типовых ловушек новостного скальпинга:**
   - не залетает в уже отработанный хай (`Anti-Chase` по окнам 3с и 60с);
   - не режется об пустой стакан (`max_spread_ratio`, `min_top_book_notional_usd`, `LIMIT_IOC price_cap`);
   - умеет ловить длинные импульсы вроде +23% по NVDA и не отдавать прибыль обратно (`Activation Trailing Stop` + `MaxHold` тайм-аут);
   - отсекает слухи, пародии и фейки на уровне Tier-0 и Tier-1;
   - защищён от делистингов, зависаний и падения WS (Operational Armor).
4. **Масштабируемость без переписывания ядра:** любой новый источник новостей, новый тикер или новая нейросеть Tier-1 подключаются добавлением одного класса и правкой JSON-конфига.

### Текущие ограничения старта (и путь апгрейда)
1. **Точность понимания сложной иронии и политического контекста:**
   - Стартовый движок `rule_lexicon` работает за `< 0.3 мс`, отлично ловит прямые корпоративные/регуляторные события (смена CEO, SEC 8-K, экспортные баны, снятие исков, пауза тарифов), но **слаб на тонком сарказме Маска или многослойных постах Трампа**.
   - **Апгрейд:** переключение `classifier.engine` на `onnx_encoder` (локальный INT8 DeBERTa/FinBERT на CPU, 3–15 мс), `slm_logit` (локальный Qwen-1.5B/3B на GPU, 5–15 мс) или `fast_api` (Groq/Cerebras, 100–200 мс) — все три класса уже реализованы в `NewsBot/CLASSIFIER/`.
2. **Скорость доставки новостей на бесплатном старте:**
   - Бесплатный SEC EDGAR Atom опрашивается раз в `3с` — этого хватает для отладки и редких корпоративных релизов, но для HFT-гонки на Binance Futures потребуется платный WS (`Tree News` / `Synoptic` / `SEC-API WS`) и перенос сервера в **AWS Tokyo (`ap-northeast-1`)**.
3. **Символы акционных перпов на Binance Futures:**
   - Бот поддерживает любой USDT-M перп, указанный в `app.json`, однако доступность конкретных акционных контрактов (`NVDAUSDT`, `TSLAUSDT`, `MSTRUSDT`, `COINUSDT`) зависит от листинга на бирже Binance Futures в момент запуска (проверяется через `/fapi/v1/exchangeInfo`).
