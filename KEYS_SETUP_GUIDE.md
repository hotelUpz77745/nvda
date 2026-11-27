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
| **0. PAPER (Токио Free)** | `impulse_paper_v1.json` *(по умолчанию в `NewsPaper`)* | `sec_edgar` + **`tree_news` (Free WS)** + **`rss_poller` (7 лент)** | `rule_lexicon` + Local NLP | `false` | `TG_TOKEN_PAPER`, `SEC_EDGAR_USER_AGENT` |
| **1. PROD MIN** | `impulse_prod_min_v1.json` *(по умолчанию в `NewsBot`)* | `sec_edgar` | `rule_lexicon` + Local NLP | `false` | `BINANCE_API_KEY`, `BINANCE_API_SECRET`, `TG_TOKEN_PROD`, `SEC_EDGAR_USER_AGENT` |
| **2. PROD PRO** | `impulse_prod_pro_v1.json` *(скоростные WS-молнии)* | `sec_edgar` + **`tree_news` (Auth WS)** | `rule_lexicon` + Local NLP | **`true`** | Всё из `PROD MIN` + **`TREE_NEWS_API_KEY`** |
| **3. PROD AI** | `impulse_prod_ai_v1.json` *(максимум: WS + гибридный ИИ)* | `sec_edgar` + **`tree_news` (Auth WS)** | **`hybrid`** (`rule`+NLP + Groq `llama-3.1-8b-instant`) | **`true`** | Всё из `PROD PRO` + **`FAST_LLM_API_KEY`** |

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

### Два опциональных БЕСПЛАТНЫХ апгрейда (если захотите ещё шире)
- **Бесплатный Groq LLM для гибридного ИИ (`FAST_LLM_API_KEY`):** на `https://console.groq.com` есть щедрый Free Tier на модель `llama-3.1-8b-instant` (~150–250 мс, вызывается **только** на сомнительных заголовках, чистые молнии идут за `<0.5 мс`). Чтобы включить в бумажнике — поставьте `"engine": "hybrid"` и `"fast_api_url": "https://api.groq.com/openai/v1/chat/completions"`, `"fast_api_model": "llama-3.1-8b-instant"` в `impulse_paper_v1.json`.
- **Telegram-каналы молний через `Telethon`** (`@TreeNewsFeed`, `@Tier10k`, `@WatcherGuru`, `@dbnews`): пакет `Telethon` уже установлен; требует только бесплатные `TG_API_ID` + `TG_API_HASH` с `https://my.telegram.org` (можно добавить отдельным `BaseNewsFeed`, если бесплатного Tree WS + SEC + 7 RSS окажется мало).

> **Почему отключён прямой `truth_social` поллер?** Cloudflare отдаёт `HTTP 403` на прямые серверные запросы. Посты Трампа из Truth Social приходят чисто и быстрее через **`Tree News WS`** (который уже включён в `NewsPaper`).

---

## 3. Где взять остальные ключи (для `NewsBot` PROD)

1. **Binance Futures (`BINANCE_API_KEY` + `BINANCE_API_SECRET`)**:
   - Права ключа: **Enable Futures** + IP-whitelist сервера.
   - **Обязательно один раз вручную на Binance Futures:** включить **Hedge Mode (Dual-Side Position)** и выставить плечо (`5x–10x`) на 6 тикерах (`NVDAUSDT`, `TSLAUSDT`, `TRUMPUSDT`, `DOGEUSDT`, `MSTRUSDT`, `COINUSDT`).
2. **Telegram (`TG_TOKEN_PAPER` и `TG_TOKEN_PROD`)**:
   - Два отдельных бота у `@BotFather`. Ваш `user_id` (`610822492`) уже прописан в `allowed_users`.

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
