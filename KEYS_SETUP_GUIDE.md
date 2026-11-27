# ============================================================
# FILE: KEYS_SETUP_GUIDE.md
# ROLE: Пошаговый гайд: где и как получить все API-ключи и токены для .env
# ============================================================

# Гайд по созданию ключей и запуску (`NewsBot` + `NewsPaper` + `NewsAnalytics`)

Все секреты хранятся **строго** в корневом файле `.env` (он уже добавлен в `.gitignore` и не попадёт в Git). Шаблон лежит в `.env.example`.

---

## 1. Binance USD-M Futures (`BINANCE_API_KEY`, `BINANCE_API_SECRET`)

### Где создать
1. Зайдите на [binance.com](https://www.binance.com) → Профиль → **API Management** (`Управление API`).
2. Нажмите **Create API** → выберите тип ключа:
   - **System generated (HMAC-SHA256)** — стандартный и самый простой старт.
   - **Self-generated (Ed25519)** — рекомендуемый Binance для WebSocket API `order.place` (самая быстрая подпись).
3. В настройках ключа обязательно:
   - Включите галочки **Enable Reading** и **Enable Futures**.
   - **НЕ включайте** Withdrawals (Вывод средств).
   - Ограничьте доступ по IP-адресу вашего сервера (**Restrict access to trusted IPs only** — Binance требует это для активации Futures-торговли).
4. **Обязательно переключите фьючерсный аккаунт в HEDGE Mode:**
   - Откройте Binance USD-M Futures → Настройки (шестерёнка) → **Position Mode** → **Hedge Mode** (Режим хеджирования).
   - Установите желаемое плечо и тип маржи вручную в интерфейсе Binance (бот намеренно не трогает настройки плеча).

### Куда вписать в `.env`
```env
BINANCE_API_KEY=ваш_ключ_binance
BINANCE_API_SECRET=ваш_секрет_binance
# Опционально, если используете Ed25519:
BINANCE_ED25519_PRIVATE_KEY_PATH=C:/path/to/ed25519_private_key.pem
```

> **Важно:** в `NewsBot/CFG/app.json` по умолчанию стоит `"dry_run": true`. Бот не будет отправлять реальные ордера, пока вы осознанно не переключите `"dry_run": false`.

---

## 2. Telegram Боты (`TG_TOKEN` и `TG_TOKEN_PAPER`)

Для одновременного запуска `NewsBot` (PROD) и `NewsPaper` (PAPER) создайте **двух разных ботов** (иначе Telegram вернёт ошибку `409 Conflict`).

### Где создать
1. В Telegram откройте официального бота **[@BotFather](https://t.me/BotFather)**.
2. Отправьте `/newbot`, задайте имя (например, `NVDA News PROD`) и username (например, `nvda_news_prod_bot`). Скопируйте выданный токен → это `TG_TOKEN`.
3. Повторите `/newbot` для бумажного бота (например, `nvda_news_paper_bot`) → это `TG_TOKEN_PAPER`.
4. Узнайте свой числовой `user_id` через бота **[@userinfobot](https://t.me/userinfobot)** или **[@getmyid_bot](https://t.me/getmyid_bot)**.
5. Впишите свой `user_id` в `allowed_users` в `NewsBot/CFG/app.json` и `NewsPaper/CFG/app.json`:
   ```json
   "telegram": {
     "enabled": true,
     "allowed_users": [123456789]
   }
   ```
   *(Если оставить `[]`, ботом сможет управлять любой, кто найдёт его username — перед запуском на сервере обязательно укажите свой ID.)*
6. Отправьте `/start` каждому из созданных ботов, чтобы Telegram разрешил им присылать вам алерты и Heartbeat.

---

## 3. Бесплатный первоисточник SEC EDGAR Form 8-K (`SEC_EDGAR_USER_AGENT`)

Работает **бесплатно и без API-ключа** (уже включён по умолчанию в `app.json` → `news_feeds.sec_edgar.enabled = true`, `ws_mode = false`).

### Что нужно настроить
Политика SEC (`sec.gov/os/accessing-edgar-data`) требует передавать заголовок `User-Agent` в формате `НазваниеПриложения email@domain.com` (иначе SEC отдаст HTTP 403):
```env
SEC_EDGAR_USER_AGENT=MyNewsImpulseBot/1.0 your_real_email@gmail.com
```
Частота опроса в `app.json` стоит `poll_interval_sec: 3.0` (строго в рамках лимита SEC `<= 10 req/sec`).

### Апгрейд до миллисекундного SEC-API WebSocket (`SEC_API_KEY`)
Если нужен субсекундный WebSocket `wss://stream.sec-api.io`:
1. Зарегистрируйтесь на [sec-api.io](https://sec-api.io/).
2. Скопируйте API Key из Dashboard в `SEC_API_KEY` в `.env`.
3. В `app.json` переключите `news_feeds.sec_edgar.ws_mode` на `true`.

---

## 4. Synoptic WebSocket (`SYNOPTIC_API_KEY`) — превью и боевой стрим

Агрегатор event-стримов (X / Twitter, Truth Social, PR Newswire, GlobeNewswire, правительственные релизы) по единому WebSocket.

### Где создать
1. Зарегистрируйтесь на [synoptic.com](https://synoptic.com/) (есть бесплатный превью-тир с задержкой для обкатки и платные real-time тиры).
2. В личном кабинете создайте API Key и настройте нужные потоки (streams).
3. Впишите ключ в `.env` → `SYNOPTIC_API_KEY=...`.
4. В `app.json` переключите `news_feeds.synoptic.enabled` на `true`.

---

## 5. Tree News / Tree of Alpha (`TREE_NEWS_API_KEY`) — боевой HFT стандарт

Самый быстрый агрегатор под Binance Futures (Bloomberg, Reuters, Truth Social, ключевые аккаунты X, листинги), серверы в Токио рядом с Binance.

### Где создать
1. Откройте [news.treeofalpha.com](https://news.treeofalpha.com/).
2. Авторизуйтесь и перейдите в настройки аккаунта / API Keys (доступ к real-time WS требует подписки или стейкинга токена `TREE`).
3. Скопируйте ключ в `.env` → `TREE_NEWS_API_KEY=...`.
4. В `app.json` переключите `news_feeds.tree_news.enabled` на `true`.

---

## 6. Truth Social DIY-поллер (`truth_social`)

Не требует API-ключа (использует публичный Mastodon JSON эндпоинт `/api/v1/accounts/{id}/statuses`).
- По умолчанию `enabled: false`, т.к. Truth Social может ограничивать запросы с датацентровых IP Cloudflare.
- Для включения переключите `news_feeds.truth_social.enabled` на `true` в `app.json`.

---

## 7. Постепенное расширение Tier-1 Классификатора

Сейчас в `NewsBot/CFG/strategies/impulse_core_v1.json` активен сверхбыстрый движок `"engine": "rule_lexicon"` (`< 0.5 мс`, 0 зависимостей). Когда будете готовы к апгрейду:

1. **CPU VPS — Локальный ONNX INT8 энкодер (`onnx_encoder`):**
   - Установите `pip install onnxruntime` (рекомендуется Python 3.11/3.12 на Linux VPS).
   - Укажите в `impulse_core_v1.json`: `"engine": "onnx_encoder"`, `"onnx_model_path": "models/deberta_int8.onnx"`.
2. **GPU-сервер — Локальный SLM Single-Token Prefill (`slm_logit`):**
   - Поднимите локальный `vLLM` или `llama.cpp` сервер с `Qwen2.5-1.5B/3B` или `Gemma-2-2B`.
   - Укажите `"engine": "slm_logit"`, `"slm_endpoint_url": "http://127.0.0.1:8000/v1/completions"`, `"slm_model_name": "Qwen/Qwen2.5-1.5B-Instruct"`.
3. **Внешний быстрый API для обкатки (`fast_api`):**
   - Получите ключ на [console.groq.com](https://console.groq.com/) или [cloud.cerebras.ai](https://cloud.cerebras.ai/), впишите в `FAST_LLM_API_KEY` в `.env`, укажите `"engine": "fast_api"` и `fast_api_url`.

---

## 8. Команды запуска

```powershell
# Проверка инициализации без сетевого старта:
python NewsBot/main.py --check
python NewsPaper/main.py --check
python NewsAnalytics/main.py --check

# Запуск бумажного бота (живой стакан Binance + живые фиды):
python NewsPaper/main.py

# Запуск боевого бота (dry_run: true по умолчанию; автоматически делит 1 Binance WS через IPC):
python NewsBot/main.py

# On-demand запуск Cold-Path сборщика телеметрии и датасета (ZeroMQ SUB -> SQLite):
python NewsAnalytics/main.py
python NewsAnalytics/main.py --report
```
