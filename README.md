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

Команды в Telegram: /status, /unlock
