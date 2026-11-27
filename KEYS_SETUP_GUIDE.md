# ==============================================================================
# FILE: KEYS_SETUP_GUIDE.md
# ROLE: Шпаргалка по уровневым паспортам стратегий (Tiered Passports) и ключам .env
# ==============================================================================

# Паспорта готовности и настройка `.env`

Вам **не нужно держать в голове** список флагов и ключей. Весь уровень боевой готовности бота (фиды новостей, ИИ-классификатор, проверки стакана и обязательные ключи) задаётся **выбором одного файла `passport`** в `NewsBot/CFG/app.json` (или `NewsPaper/CFG/app.json`).

> **Важно (Fail-Fast без `dry_run`):**
> - Для бумаги существует отдельный бот **`NewsPaper/main.py`**.
> - Боевой бот **`NewsBot/main.py`** — **СТРОГО LIVE PROD** (флаг `dry_run` полностью удалён, чтобы исключить двойной источник истины).
> - На старте `NewsBot` жёстко проверяет все `required_env_keys` выбранного паспорта: если хоть один ключ пуст или содержит заглушку — бот **сразу падает с точным списком недостающих ключей**.

---

## 1. Таблица паспортов готовности (`NewsBot/CFG/strategies/`)

Все 4 паспорта используют **единый проверенный в бэктесте риск-профиль `WIDE_RIDE`** (`2*ATR SL`, `BE max(2*ATR, 3%) -> +0.25%`, `NO_FOLLOW_THROUGH 90s`, `Trailing max(2*ATR, 3%) / cb max(2.5*ATR, 4%)`, `15m Insider Anti-FOMO 4*ATR`, `CorrBurst 2/120s`, `Auto-IOC >= $1,000`, `Polarity Inversion`).

| Уровень | Файл паспорта (`passport`) | Фиды (`feeds_override`) | Tier-1 Движок | Стакан | Обязательные ключи в `.env` (`required_env_keys`) |
|---|---|---|---|---|---|
| **0. PAPER** | `impulse_paper_v1.json` *(по умолчанию в `NewsPaper`)* | `sec_edgar` | `rule_lexicon` | `false` | `TG_TOKEN_PAPER`, `SEC_EDGAR_USER_AGENT` |
| **1. PROD MIN** | `impulse_prod_min_v1.json` *(по умолчанию в `NewsBot`)* | `sec_edgar` | `rule_lexicon` | `false` | `BINANCE_API_KEY`, `BINANCE_API_SECRET`, `TG_TOKEN_PROD`, `SEC_EDGAR_USER_AGENT` |
| **2. PROD PRO** | `impulse_prod_pro_v1.json` *(скоростные WS-молнии)* | `sec_edgar` + **`tree_news`** | `rule_lexicon` | **`true`** | Всё из `PROD MIN` + **`TREE_NEWS_API_KEY`** |
| **3. PROD AI** | `impulse_prod_ai_v1.json` *(максимум: WS + гибридный ИИ)* | `sec_edgar` + **`tree_news`** | **`hybrid`** (`rule` + Groq `llama-3.1-8b-instant`) | **`true`** | Всё из `PROD PRO` + **`FAST_LLM_API_KEY`** |

*(Для подключения `Synoptic` вместо/вместе с `Tree News` достаточно добавить `"synoptic": true` в `feeds_override` и `"SYNOPTIC_API_KEY"` в `required_env_keys`.)*

---

## 2. Где взять каждый ключ и что включить на Binance

1. **Binance Futures (`BINANCE_API_KEY` + `BINANCE_API_SECRET`)** — обычные HMAC-SHA256 ключи:
   - Права ключа: **Enable Futures** + IP-whitelist вашего сервера.
   - **Обязательно один раз вручную на аккаунте Binance Futures:** включить **Hedge Mode (Dual-Side Position)** и выставить нужное плечо (`5x–10x`) на тикерах (`NVDAUSDT`, `TSLAUSDT`, `TRUMPUSDT`, `DOGEUSDT`, `MSTRUSDT`, `COINUSDT`). Бот плечи/маржу по API не трогает.
2. **Telegram (`TG_TOKEN_PROD` и `TG_TOKEN_PAPER`):**
   - Два разных бота у `@BotFather` (чтобы `NewsBot` и `NewsPaper` не перехватывали polling друг у друга). Ваш `user_id` (`610822492`) уже прописан в `allowed_users`.
3. **SEC EDGAR (`SEC_EDGAR_USER_AGENT`):**
   - Бесплатно, регистрация не нужна. Укажите реальный email по требованию SEC:
     `SEC_EDGAR_USER_AGENT=MyNewsImpulseBot/1.0 your_real_email@gmail.com`
4. **Tree News WS (`TREE_NEWS_API_KEY`)** — для `impulse_prod_pro_v1.json` и `impulse_prod_ai_v1.json`:
   - Подписка на `news.treeofalpha.com` (даёт `<200ms` WS на Reuters, Bloomberg, WSJ, X, Truth Social).
5. **Groq / Cerebras Fast LLM (`FAST_LLM_API_KEY`)** — для `impulse_prod_ai_v1.json`:
   - API-ключ на `console.groq.com` (уже прописан URL `https://api.groq.com/openai/v1/chat/completions` и модель `llama-3.1-8b-instant`).

---

## 3. Быстрое переключение уровня и проверка перед стартом

1. Выберите нужный паспорт в `NewsBot/CFG/app.json` → `active_strategies.news_impulse_main.passport`.
2. Заполните требуемые ключи в `.env`.
3. Выполните жёсткую проверку готовности перед боевым стартом:
```powershell
python NewsBot/main.py --check
```
Если чего-то не хватает — бот сразу назовёт конкретный ключ. Если `PROD keys & config validated OK` — можно запускать `python NewsBot/main.py`.
