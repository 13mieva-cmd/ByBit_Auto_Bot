"""Конфигурация: секреты из .env / переменных окружения + все настройки стратегии."""
import os

from dotenv import load_dotenv

load_dotenv()


def _b(name, default):
    v = os.getenv(name)
    if v is None or v.strip() == "":
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def _f(name, default):
    try:
        return float(os.getenv(name, default))
    except (TypeError, ValueError):
        return float(default)


def _i(name, default):
    return int(_f(name, default))


# ---------- Режим и секреты ----------
USE_DEMO = _b("USE_DEMO", True)
TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

ENDPOINTS = {
    "DEMO": {
        "rest": "https://api-demo.bybit.com",
        "private_ws": "wss://stream-demo.bybit.com/v5/private",
        "public_ws": "wss://stream.bybit.com/v5/public/linear",  # у Demo публичный стрим общий с mainnet
    },
    "MAINNET": {
        "rest": "https://api.bybit.com",
        "private_ws": "wss://stream.bybit.com/v5/private",
        "public_ws": "wss://stream.bybit.com/v5/public/linear",
    },
}


def creds_for(mode):
    """Ключи для режима DEMO / MAINNET."""
    base_key = os.getenv("BYBIT_API_KEY", "").strip()
    base_sec = os.getenv("BYBIT_API_SECRET", "").strip()
    if mode == "DEMO":
        k = os.getenv("BYBIT_DEMO_API_KEY", "").strip() or (base_key if USE_DEMO else "")
        s = os.getenv("BYBIT_DEMO_API_SECRET", "").strip() or (base_sec if USE_DEMO else "")
    else:
        k = os.getenv("BYBIT_LIVE_API_KEY", "").strip() or (base_key if not USE_DEMO else "")
        s = os.getenv("BYBIT_LIVE_API_SECRET", "").strip() or (base_sec if not USE_DEMO else "")
    return k, s


STATE_FILE = os.getenv("STATE_FILE") or ("/data/state.json" if os.path.isdir("/data") else "state.json")

# ---------- Отбор монет ----------
# Фильтр суточного оборота: остаются самые ликвидные монеты (обычно ~25-45 штук — точное число бот пишет при запуске)
MIN_24H_TURNOVER_USDT = _f("MIN_24H_TURNOVER_USDT", 60_000_000)
MIN_TURNOVER = MIN_24H_TURNOVER_USDT   # алиас для старого имени
TICKER_REFRESH_SEC = 300
WS_SHARD_SIZE = _i("WS_SHARD_SIZE", 20)   # монет на одно WS-соединение (теперь ещё и стакан orderbook.50)
FUNDING_QUIET_SEC = 120  # окно тишины ±2 минуты вокруг 00:00 / 08:00 / 16:00 UTC

# ---------- Уровень 1: детектор ----------
WINDOW_SEC = 4
BASE_WINDOW_SEC = 300
VOL_SPIKE_X = _f("VOL_SPIKE_X", 8.0)
MIN_VOL_USD = _f("MIN_VOL_USD", 60_000)
DELTA_MIN = _f("DELTA_MIN", 0.75)
MOVE_MIN = _f("MOVE_MIN_PCT", 0.45)
MOVE_MAX = _f("MOVE_MAX_PCT", 1.80)
BTC_GUARD_PCT = 0.25          # за 2 минуты
BTC_GUARD_WINDOW = 120
BTC_ALPHA_MIN = 0.35
MAX_24H_PUMP_FOR_SHORT = 8.0
MAX_24H_DUMP_FOR_LONG = -8.0
FUNDING_MAX = 0.0008          # 0.08%
COOLDOWN_SEC = 240            # пауза после кандидата, если он отсеян на уровне 2
CANCEL_COOLDOWN_SEC = _i("CANCEL_COOLDOWN_SEC", 300)   # лимитка отменена / нажат «Пропуск» / сигнал устарел
TRADE_COOLDOWN_SEC = _i("TRADE_COOLDOWN_SEC", 600)     # сделка открыта и закрыта (SL / TP / вручную)
WARMUP_SEC = _i("WARMUP_SEC", 300)  # пока буфер 5 минут не накоплен, сигналов нет

# ---------- Уровень 2: контекст ----------
KLINES_LIMIT = 240
MAX_15M_MOVE = 3.5
MAX_RETRACE_FROM_PEAK = 0.25
WALL_X = 8.0
WALL_PATH_PCT = 0.4
MIN_AUTO_SCORE = _i("MIN_AUTO_SCORE", 75)

# ---------- Уровень 3: вход и SL/TP ----------
PULLBACK_RETRACE_PCT = 0.40        # обычный вход: лимитка на откате 40% от амплитуды импульса
FAST_PULLBACK_RETRACE_PCT = 0.15   # сверхсильные сетапы: откат всего 15% (ближе к пику, чтобы не упускать безоткатные движения)
FAST_PULLBACK_SCORE = _i("FAST_PULLBACK_SCORE", 95)   # скоринг, с которого включается быстрый вход
ATR_PERIOD = 14
ATR_MULT = 3.0
STRUCT_BUFFER_PCT = 0.25
MIN_SL_PCT = 1.10
MAX_SL_PCT = 1.80
TP_RATIO = 2.2
ORDER_TTL = 45
LEVERAGE = _i("LEVERAGE", 5)
MARGIN_USDT = _f("MARGIN_USDT", 10.0)
MAX_OPEN_TRADES = _i("MAX_OPEN_TRADES", 3)
SIGNAL_MAX_AGE_SEC = 120      # ручной вход по кнопке разрешён в течение 2 минут

# ---------- Стакан orderbook.50 и «разъедание» плотностей ----------
OB_DEPTH = 50                  # храним только топ-50 уровней
OB_SCAN_SEC = 0.5              # анализ стакана не чаще 2 раз в секунду на монету (не на каждую дельту)
WALL_ORDER_X = 10.0            # плотность: объём >= 10x среднего топ-20 уровней стороны
WALL_RANGE_PCT = 0.30          # ... в пределах 0.30% от цены
WALL_TRACK_SEC = 5             # история объёма плотности
WALL_DROP_PCT = 60             # сокращение > 60% за окно — повод проверить ленту
EROSION_TRADE_RATIO = 0.5      # реально исполнено >= 50% исчезнувшего объёма -> WALL_EROSION, иначе SPOOFING
EROSION_EVENT_TTL = 20         # сколько секунд событие разъедания считается свежим для сигнала
EROSION_BONUS = 20             # бонус к скорингу за WALL_EROSION
MAX_SPREAD_PCT = 0.08          # макс. спред (ask-bid)/bid, %
LIQ_MULT = 5.0                 # ликвидность первых 5 уровней >= 5x размера позиции

# ---------- Ускорение ленты (TPS) ----------
TPS_WINDOW = 3                 # сек: окно «сейчас»; база — 5 минут (BASE_WINDOW_SEC)
TPS_AVG_FLOOR = 0.3            # пол для среднего TPS (защита от деления на ~0 на тихих монетах)
TPS_X_MIN, TPS_X_FULL = 2.0, 7.0   # x2 -> 0 баллов, x7 и выше -> максимум
TPS_X_EXPLOSION = 15.0         # взрывная лента: во флэте разрешает авто-вход без разъедания плотности...
TPS_EXPLOSION_MIN_SCORE = 85   # ...если скоринг не ниже этого
TPS_X_STRONG = 5.0             # «мощное ускорение» (x5+) — условие авто-входа во флэте
TPS_MAX_PTS = 15

# ---------- Фаза рынка (ADX) ----------
ADX_PERIOD = 14
ADX_TREND = 25.0
RANGE_MIN_AUTO_SCORE = _i("RANGE_MIN_AUTO_SCORE", 85)   # во флэте порог авто-входа выше
TP_RATIO_RANGE = 1.4           # во флэте TP = 1.4 * SL (в тренде TP_RATIO = 2.2)
BE_TRIGGER_RANGE = 0.7         # во флэте безубыток при профите 0.7 * SL (в тренде BE_TRIGGER_X = 1.0)

# ---------- Сопровождение и риск ----------
BE_TRIGGER_X = 1.0            # безубыток при профите = 1.0 * SL%
BE_OFFSET_PCT = 0.20
DAILY_LOSS_LIMIT = _f("DAILY_LOSS_LIMIT_USDT", 15.0)
MAX_CONSECUTIVE_STOPS = _i("MAX_CONSECUTIVE_STOPS", 3)
AUTO_TRADE_DEFAULT = _b("AUTO_TRADE", False)

# ---------- Карточка в Telegram ----------
CHART_CANDLES = 50            # сколько минутных свечей на графике
LOCAL_TZ_HOURS = 3            # Минск (UTC+3)

# ---------- Бэктест ----------
BACKTEST_SYMBOLS = _i("BACKTEST_SYMBOLS", 25)
BACKTEST_PAGES = _i("BACKTEST_PAGES", 3)     # по 1000 минутных свечей
FEE_MAKER_PCT = 0.02
FEE_TAKER_PCT = 0.055
