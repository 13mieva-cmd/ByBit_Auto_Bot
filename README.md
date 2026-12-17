# inflow_scanner_v4_full

Асинхронный бот для Bybit USDT-перпетуалов: поиск импульсных аномалий, анализ контекста,
Vision AI (Gemini) и управление сделками кнопками в Telegram.

## Локальный запуск
    python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
    pip install -r requirements.txt
    cp .env.example .env    # заполнить ключи
    python inflow_scanner_v4_full.py

## Railway
Переменные окружения (Variables) — те же, что в `.env.example`, плюс:
    STATE_FILE=/data/state.json     # если подключён Volume с mount path /data
Сервис работает как worker (порт не нужен). Регион выбрать не США (Bybit блокирует US-IP).
Запускать только ОДИН экземпляр: два бота с одним Telegram-токеном конфликтуют.

### Меню в Telegram (кнопки внизу чата)
Статус · Статистика · Мои сделки · Бэктест · Подключить/Отключить авто-торговлю ·
Включить/Выключить live trading · Я вышел · Сброс. Дублируются командами:
/status /stats /trades /backtest /auto_on /auto_off /live_on /live_off /exited /reset /unlock.

### Ключи Bybit
У Demo и Mainnet разные ключи. `BYBIT_API_KEY/SECRET` — ключи стартового режима (`USE_DEMO`).
Чтобы переключаться кнопкой, добавьте ключи второго режима: `BYBIT_LIVE_API_KEY/SECRET`
(или `BYBIT_DEMO_API_KEY/SECRET`). Режим LIVE после рестарта не сохраняется.

### Оценка сигнала
`AI_MODE=score` (по умолчанию) — детерминированный скоринг 0–10 из метрик (запас до 4H уровня, откат,
дельта, сила vs BTC, стакан, фандинг), см. `scoring.py`. Пороги: `SCORE_APPROVE_MIN`, `SCORE_CAUTION_MIN`.
`AI_MODE=gemini` — Vision AI, `AI_MODE=off` — без оценки. Эффективность проверяйте кнопкой «Бэктест».

### Модели AI (только при AI_MODE=gemini)
По умолчанию `GEMINI_MODEL=gemini-3.8-flash`, `GEMINI_FALLBACK_MODEL=gemini-4-hydrogen`.
Если эти переменные заданы в Railway Variables — они перекрывают значения из config.py.

### Данные
`DATA_FILE` (по умолчанию data.json рядом со STATE_FILE): история сделок, журнал сигналов для
бэктеста, флаги авто-торговли. На Railway держите его на Volume (например `DATA_FILE=/data/data.json`).
