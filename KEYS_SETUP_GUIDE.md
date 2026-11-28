# ==============================================================================
# FILE: KEYS_SETUP_GUIDE.md
# ROLE: Шпаргалка по уровневым паспортам стратегий (Tiered Passports), бесплатному стеку фидов и запуску NewsPaper/NewsBot
# ==============================================================================

# Паспорта готовности, бесплатный стек фидов и настройка `.env`

Вам **не нужно держать в голове** список флагов и ключей. Весь уровень готовности бота (фиды новостей, ИИ-классификатор, проверки стакана и обязательные ключи) задаётся **выбором одного файла `passport`** в `NewsBot/CFG/app.json` (или `NewsPaper/CFG/app.json`).

> **Важно (Fail-Fast без `dry_run`):**
> - Для бумаги существует отдельный бот **`NewsPaper/main.py`**.
> - Боевой бот **`NewsBot/main.py`** — **СТРОГО LIVE PROD** (флаг `dry_run` полностью удалён).
> - На старте `NewsBot` жёстко проверяет все `required_env_keys` выбранного паспорта: если хоть один ключ пуст или содержит заглушку — бот **сразу падает с точным списком недостающих ключей**.

---

## 1. Таблица паспортов готовности (`NewsBot/CFG/strategies/`)

Все 4 паспорта используют **единый проверенный в бэктесте профиль `WIDE_RIDE` + полуумный локальный NLP (`vaderSentiment` + `rapidfuzz` + Editorial Filter + 24ч RSS Story-Cooldown)**.

| Уровень | Файл паспорта (`passport`) | Фиды (`feeds_override`) | Tier-1 Движок | Стакан | Обязательные ключи в `.env` |
|---|---|---|---|---|---|
| **0. PAPER** | `impulse_paper_v1.json` | `sec_edgar` + `tree_news` + `telegram_stream` + `rss_poller` | **`hybrid`** (`rule`+NLP + Groq `openai/gpt-oss-20b`) | `false` | `TG_TOKEN_PAPER`, `SEC_EDGAR_USER_AGENT` |
| **1. PROD MIN** | `impulse_prod_min_v1.json` | `sec_edgar` | **`hybrid`** (`rule`+NLP + Groq `openai/gpt-oss-20b`) | `false` | `BINANCE_API_KEY`, `BINANCE_API_SECRET`, `TG_TOKEN_PROD`, `SEC_EDGAR_USER_AGENT` |
| **2. PROD PRO** | `impulse_prod_pro_v1.json` | `sec_edgar` + **`tree_news`** | **`hybrid`** (`rule`+NLP + Groq `openai/gpt-oss-20b`) | **`true`** | Всё из `PROD MIN` + **`TREE_NEWS_API_KEY`** |
| **3. PROD AI (MAX)** | `impulse_prod_ai_v1.json` *(выбран в `NewsBot` и `NewsPaper`!)* | **`tree_news` + `synoptic` (10 стримов) + `telegram_stream` (8 каналов) + `sec_edgar` + `rss_poller` (7 лент)** | **`hybrid`** (`rule`+NLP + Groq `openai/gpt-oss-20b`) | **`true`** | Всё из `PROD PRO` + **`SYNOPTIC_API_KEY`**, **`TG_API_ID`**, **`TG_API_HASH`**, **`FAST_LLM_API_KEY`** |

---

## 2. Максимальный БЕСПЛАТНЫЙ стек новостных фидов (уже вбит в `NewsPaper`!)

Для бумажника `NewsPaper` (запуск в Токио за **$0/мес**) уже настроены и проверены на живой доступности (`HTTP 200` / `WS OK`) **9 бесплатных источников в 3 параллельных контурах**:

1. **`Tree News Free Public WebSocket`** (`wss://news.treeofalpha.com/ws`, `allow_anonymous_free: true`):
   - Работает **сразу из коробки вообще без ключа** (публичный WS-поток: Reuters, Bloomberg, WSJ, X/Twitter, Truth Social Трампа, Binance, SEC).
   - **Бесплатный апгрейд за 2 минуты (ускоряет поток):** зайдите через Discord на `https://news.treeofalpha.com/account` (или напишите боту `Managey Boi` команду `api`), получите **бесплатный** ключ и впишите в `.env`:
     ```env
     TREE_NEWS_API_KEY=ваш_бесплатный_ключ_из_discord
     ```
     Бот сам увидит реальный ключ и автоматически переключится с анонимного режима на `login <key>`.
2. **`SEC EDGAR Atom Form 8-K`** (`sec_edgar`, опрос каждые `3.0с`):
   - Прямой официальный первоисточник корпоративных 8-K (Item `5.02` смена CEO, `1.01` сделки, `2.02` отчёты) по `NVDA`, `TSLA`, `MSTR`, `COIN`.
   - Требует **только email в User-Agent** (регистрация не нужна):
     ```env
     SEC_EDGAR_USER_AGENT=MyNewsImpulseBot/1.0 your_real_email@gmail.com
     ```
3. **`FreeRssMultiPollerFeed`** (`rss_poller`, параллельный опрос каждые `20.0с` с `ETag/304` и прогревом):
   - **PR Newswire** (официальные пресс-релизы компаний — покупки BTC MicroStrategy, релизы Nvidia/Tesla/Coinbase);
   - **CNBC Top News** + **CNBC Technology**;
   - **CoinDesk**, **Cointelegraph**, **Decrypt**;
   - **Google News Breaking Watchlist (`when:1h`)** по всем 6 тикерам.
   - Все RSS-ленты автоматически защищены **Editorial-фильтром + RapidFuzz-дедупом + 24ч RSS Story-Cooldown + Anti-FOMO**.

### Два реальных ускорителя (уже подключены в коде!)
- **Бесплатный Groq LLM (`FAST_LLM_API_KEY`, модель `openai/gpt-oss-20b`, `reasoning_effort="low"`):** уже включён в режиме **`engine: "hybrid"`** и в бумажнике, и в боевом боте. Чистые молнии летят за `<0.5 мс` мимо ИИ, а спорные/неоднозначные заголовки автоматически уходят в Groq!
- **Реальный MTProto PUSH-стрим Telegram-каналов (`TG_API_ID` + `TG_API_HASH`, `<300 мс`, 0 поллинга!):**
  Подписан на `@TreeNewsFeed`, `@tier10k`, `@WatcherGuru`, `@BWEnews`, `@binance_announcements` через `Telethon`.
  Чтобы активировать, выполните **1 раз** интерактивную авторизацию (введёте номер телефона и код из Telegram):
  ```bash
  python auth_tg_stream.py
  ```
  Скрипт создаст `NewsBot/CACHE/tg_news_stream.session` и сразу покажет последний живой пост из каждого из 5 breaking-каналов. Скопируйте этот `.session` файл вместе с проектом в Токио, и бот будет получать новости в реальном времени без единого опроса.

> **Почему отключён прямой `truth_social` поллер?** Cloudflare отдаёт `HTTP 403` на прямые серверные запросы. Посты Трампа из Truth Social приходят чисто и быстрее через **`Tree News WS`** (который уже включён в `NewsPaper`).

---

## 3. Где взять остальные ключи (для максимума и `NewsBot` PROD)

1. **Binance Futures (`BINANCE_API_KEY` + `BINANCE_API_SECRET`)**:
   - Права ключа: **Enable Futures** + IP-whitelist сервера.
   - **Обязательно один раз вручную на Binance Futures:** включить **Hedge Mode (Dual-Side Position)** и выставить плечо (`5x–10x`) на 6 тикерах (`NVDAUSDT`, `TSLAUSDT`, `TRUMPUSDT`, `DOGEUSDT`, `MSTRUSDT`, `COINUSDT`).
2. **Telegram Bot API (`TG_TOKEN_PAPER` и `TG_TOKEN_PROD`)**:
   - Два отдельных бота у `@BotFather`. Ваш `user_id` (`610822492`) уже прописан в `allowed_users`.
3. **Telegram Client API (`TG_API_ID` + `TG_API_HASH`)** — *бесплатно, настоящий `<300 мс` MTProto PUSH-стрим*:
   - Создаётся на https://my.telegram.org → *API development tools*.
   - Один раз прогнать `python NewsBot/INGESTION/telegram_stream_feed.py --auth` → сохранится `NewsBot/CACHE/tg_news_stream.session`.
4. **Groq Fast LLM (`FAST_LLM_API_KEY`)** — *бесплатный Free Tier, уже включён в `engine: "hybrid"`*:
   - Ключ на https://console.groq.com → *API Keys* (`gsk_...`).
   - Актуальная активная модель на Groq: **`openai/gpt-oss-20b`** (`reasoning_effort: "low"`, уже прописана во всех паспортах).
5. **Synoptic Real-Time News WS (`SYNOPTIC_API_KEY`)** — *реальный стрим Reuters / PR Newswire / GlobeNewswire / X / крипто-лент*:
   - Регистрация и выдача developer-ключа на https://synoptic.com (есть стартовый developer/free доступ; коммерческие ultra-low-latency тарифы — по подписке).
   - Эндпоинт: `wss://ws.api.synoptic.com/v1/on-stream-post` (аутентификация через `x-api-key` и `?apiKey=...`).
   - Включение: добавить `"synoptic": true` в `feeds_override` нужного паспорта (и `"SYNOPTIC_API_KEY"` в `required_env_keys` для PROD).
6. **SEC-API.io Real-Time 8-K WebSocket (`SEC_API_KEY`)** — *субсекундный WS вместо 3-секундного Atom-поллинга SEC EDGAR*:
   - Регистрация на https://sec-api.io (есть бесплатный триал на 100 вызовов без карты; для постоянного real-time `wss://stream.sec-api.io` нужен тариф *Personal & Startups* ~\$49–55/мес).
   - Включение: поставить `"ws_mode": true` в `app.json` → `news_feeds.sec_edgar` (при `"ws_mode": false` бот продолжает бесплатно опрашивать прямой `sec.gov` по `SEC_EDGAR_USER_AGENT`).

---

## 4. Чеклист запуска бумажника `NewsPaper` на сервере в Токио

1. Установить зависимости (включая `vaderSentiment` и `rapidfuzz`):
   ```bash
   pip install -r requirements.txt
   ```
2. Заполнить минимум в `.env` (всего 2 строки, без ключей Binance!):
   ```env
   TG_TOKEN_PAPER=ваш_токен_от_BotFather_для_бумажника
   SEC_EDGAR_USER_AGENT=MyNewsImpulseBot/1.0 your_real_email@gmail.com
   # Опционально (бесплатно через Discord на news.treeofalpha.com/account):
   # TREE_NEWS_API_KEY=...
   ```
3. Проверить сборку и конфиги перед стартом:
   ```bash
   python NewsPaper/main.py --check
   ```
   Ожидаемая строка: `feeds=['tree_news', 'sec_edgar', 'rss_poller'] | cluster_symbols=6`.
4. Запустить в Токио (в `tmux` / `screen` / `systemd`):
   ```bash
   python NewsPaper/main.py
   ```
5. Для боевого `NewsBot` (когда бумажник отработает 3–7 дней без замечаний):
   ```bash
   python NewsBot/main.py --check
   python NewsBot/main.py
   ```














<!-- 3. Максимальный БЕСПЛАТНЫЙ стек новостных фидов (уже вбит в NewsPaper!)

Я пропинговал живые источники и собрал в rss_poller_feed.py, tree_news_feed.py, NewsPaper/CFG/app.json и impulse_paper_v1.json 3 параллельных бесплатных контура (9 источников за $0/мес):

Tree News Free Public WS (wss://news.treeofalpha.com/ws, allow_anonymous_free: true):
Живой тест: CONNECTED_OK вообще без ключа (Reuters, Bloomberg, WSJ, X, Truth Social Трампа, Binance, SEC).
Бесплатный апгрейд за 2 мин: залогиниться через Discord на https://news.treeofalpha.com/account (или бот Managey Boi → api), вставить ключ в TREE_NEWS_API_KEY в .env — бот сам переключится на авторизованный вход.
SEC EDGAR Atom Form 8-K (sec_edgar, каждые 3с):
Живой тест: HTTP 200 (29 KB). Прямые официальные 8-K по NVDA, TSLA, MSTR, COIN. Нужен только реальный email в SEC_EDGAR_USER_AGENT.
FreeRssMultiPollerFeed (rss_poller, каждые 20с, параллельно с ETag/304 и прогревом без старых новостей):
Все 7 лент проверены живым HTTP 200: PR Newswire, CNBC Top, CNBC Tech, CoinDesk, Cointelegraph, Decrypt, Google News Watchlist (when:1h).
В impulse_paper_v1.json выставлен max_event_age_ms: 90000 (90с, чтобы не отбрасывать бесплатные поллеры, пока Anti-FOMO всё равно режет уже ушедшую цену).

(Прямой truth_social поллер оставлен выключенным — Cloudflare отдаёт HTTP 403, но посты Трампа приходят чисто через Tree News WS. Подробный гайд + бесплатные апгрейды Groq FAST_LLM_API_KEY и Telethon-каналы записаны в KEYS_SETUP_GUIDE.md.) -->