"""inflow_scanner_v4_full — конфигурация.

Ключи берутся из .env, все параметры стратегии/рисков собраны здесь.
"""
import os

from dotenv import load_dotenv

load_dotenv()


def _bool(name: str, default: bool) -> bool:
    v = os.getenv(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "y", "on")


def _float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, default))
    except (TypeError, ValueError):
        return default


def _int(name: str, default: int) -> int:
    try:
        return int(float(os.getenv(name, default)))
    except (TypeError, ValueError):
        return default


# ───────────────────────── Ключи ─────────────────────────
BYBIT_API_KEY = os.getenv("BYBIT_API_KEY", "").strip()
BYBIT_API_SECRET = os.getenv("BYBIT_API_SECRET", "").strip()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# ───────────────────────── Режим / эндпоинты ─────────────────────────
# Стартовый режим. True -> Bybit Demo Trading, False -> Mainnet (реальные деньги!).
# Дальше режим переключается кнопками «Включить / Выключить live trading» в Telegram.
USE_DEMO = _bool("USE_DEMO", True)

DEMO_REST_URL = "https://api-demo.bybit.com"
DEMO_WS_PRIVATE_URL = "wss://stream-demo.bybit.com/v5/private"
LIVE_REST_URL = "https://api.bybit.com"
LIVE_WS_PRIVATE_URL = "wss://stream.bybit.com/v5/private"

# У Demo и Mainnet РАЗНЫЕ API-ключи. Совместимость: BYBIT_API_KEY относится к стартовому режиму,
# ключи второго режима задаются BYBIT_DEMO_API_KEY/SECRET или BYBIT_LIVE_API_KEY/SECRET.
DEMO_API_KEY = os.getenv("BYBIT_DEMO_API_KEY", "").strip() or (BYBIT_API_KEY if USE_DEMO else "")
DEMO_API_SECRET = os.getenv("BYBIT_DEMO_API_SECRET", "").strip() or (BYBIT_API_SECRET if USE_DEMO else "")
LIVE_API_KEY = os.getenv("BYBIT_LIVE_API_KEY", "").strip() or (BYBIT_API_KEY if not USE_DEMO else "")
LIVE_API_SECRET = os.getenv("BYBIT_LIVE_API_SECRET", "").strip() or (BYBIT_API_SECRET if not USE_DEMO else "")

REST_URL = DEMO_REST_URL if USE_DEMO else LIVE_REST_URL
WS_PRIVATE_URL = DEMO_WS_PRIVATE_URL if USE_DEMO else LIVE_WS_PRIVATE_URL

# Публичный поток котировок у Demo и Mainnet общий (у Demo отдельного публичного WS нет)
WS_PUBLIC_URL = "wss://stream.bybit.com/v5/public/linear"

CATEGORY = "linear"
BTC_SYMBOL = "BTCUSDT"

# ───────────────────────── Отбор пар ─────────────────────────
MIN_TURNOVER_24H = 40_000_000          # USDT
STABLE_BASES = {
    "USDC", "USDE", "FDUSD", "TUSD", "DAI", "USDD", "USDP", "PYUSD",
    "BUSD", "USTC", "EURI", "USD1", "RLUSD", "FRAX", "LUSD", "GUSD",
}
REFRESH_TICKERS_SEC = 300              # обновление turnover24h / fundingRate

# ───────────────────────── Триггеры импульса ─────────────────────────
IMPULSE_WINDOW_SEC = 4
BASE_WINDOW_SEC = 300
MIN_WARMUP_SEC = 120                   # минимум истории по монете перед сигналами
MIN_TRADES_IN_WINDOW = 5

VOL_SPIKE_MULT = 8.0                   # объём 4с >= 8x от среднего окна 4с за 5 мин
MIN_VOLUME_USD = 60_000.0              # и не менее $60k за 4с
MIN_DELTA_SHARE = 0.75                 # >= 75% объёма в одну сторону
MIN_PRICE_MOVE_PCT = 0.45              # импульс цены за 4с, %
MAX_PRICE_MOVE_PCT = 1.80

BTC_GUARD_WINDOW_SEC = 120
BTC_GUARD_PCT = 0.25                   # запрет LONG при BTC <= -0.25%, SHORT при >= +0.25% за 2 мин
REL_STRENGTH_PCT = 0.35                # альт обгоняет BTC минимум на 0.35% за 4с
MAX_FUNDING_ABS = 0.0008               # 0.08% (в долях)
SIGNAL_COOLDOWN_SEC = 4 * 60

# ───────────────────────── Контекст (Уровень 2) ─────────────────────────
ANTI_WICK_MAX_PULLBACK = 0.25          # откат от пика импульса <= 25% амплитуды
LEVELS_LOOKBACK_MIN = 240              # 4H на 1m свечах
ORDERBOOK_LIMIT = 25
WALL_RANGE_PCT = 0.40                  # ищем плиту в пределах 0.4% на пути цены
WALL_MULT = 8.0                        # плита >= 8x среднего уровня
LEVEL_MIN_ROOM_PCT = 0.90              # запас хода до 4H уровня (предупреждение)

BLOCK_ON_WICK = True                   # отсекать сигналы с откатом (сквиз)
BLOCK_ON_WALL = True                   # отсекать сигналы со встречной плитой
BLOCK_ON_LEVEL_ROOM = True             # отсекать, если до 4H уровня меньше нужного запаса
LEVEL_ROOM_TP_MULT = 0.5               # нужный запас = max(LEVEL_MIN_ROOM_PCT, TP_PCT * это) = 1.0% при TP 2.0%

# ───────────────────────── Фильтр старшего тренда (1m свечи, без доп. запросов) ─────────────────────────
# LONG: цена > EMA50 > EMA200, EMA50 растёт; SHORT: цена < EMA50 < EMA200, EMA50 падает.
EMA_FAST_PERIOD = 50
EMA_SLOW_PERIOD = 200
EMA_SLOPE_LOOKBACK = 10                # EMA50 сравнивается со своим значением N свечей назад
MAX_RUN_15M_PCT = 3.5                  # LONG: рост за 15 мин не выше; SHORT: падение не глубже -3.5%

# ───────────────────────── Скоринг 0–100 ─────────────────────────
MIN_AUTO_SCORE = 75                    # авто-вход только при скоринге >= 75
SCORE_FLOOR = 0.40                     # доля баллов компонента на нижней границе фильтра (x8, 75%, +0.35%)

# ───────────────────────── Торговля / риск ─────────────────────────
LEVERAGE = max(1, _int("LEVERAGE", 5))
MARGIN_USDT = max(1.0, _float("MARGIN_USDT", 20.0))   # номинал = MARGIN_USDT * LEVERAGE (20*5 = $100)
SLIPPAGE_PCT = _float("SLIPPAGE_PCT", 0.15)           # допуск IOC-лимитки (используется только place_entry)
TP_PCT = _float("TP_PCT", 2.0)
# Стоп — за основание импульса, но не уже SL_MIN_PCT и не шире SL_MAX_PCT (% от цены входа)
SL_MAX_PCT = _float("SL_MAX_PCT", 0.85)
SL_MIN_PCT = _float("SL_MIN_PCT", 0.35)
SL_BASE_BUFFER_PCT = 0.05              # запас за основание импульса
MAX_POSITIONS = max(1, _int("MAX_POSITIONS", 2))

# Вход лимитным ордером на откате (GTC); не исполнился за TTL — отмена через /v5/order/cancel
PULLBACK_RETRACE_PCT = _float("PULLBACK_RETRACE_PCT", 0.40)   # доля амплитуды импульса (0.40 = 40%)
LIMIT_ORDER_TTL_SEC = _int("LIMIT_ORDER_TTL_SEC", 45)
SIGNAL_TTL_SEC = 90                    # сколько живёт кнопка «ВОЙТИ»

BE_TRIGGER_PCT = 0.50                  # при +0.50% переносим SL
BE_LOCK_PCT = 0.15                     # на +0.15% от входа (покрытие комиссий)

KILL_DAILY_LOSS_USDT = _float("KILL_DAILY_LOSS_USDT", 15.0)
KILL_CONSEC_STOPS = max(1, _int("KILL_CONSEC_STOPS", 3))

STATE_FILE = os.getenv("STATE_FILE", "state.json")   # на Railway -> /data/state.json (Volume)
LOG_FILE = os.getenv("LOG_FILE", "bot.log")
DATA_FILE = os.getenv("DATA_FILE") or os.path.join(os.path.dirname(STATE_FILE), "data.json")  # история сделок/сигналов, настройки

# ───────────────────────── Бэктест (кнопка «Бэктест») ─────────────────────────
BACKTEST_MAX_SIGNALS = 60              # сколько последних записанных сигналов прогонять
BACKTEST_HORIZON_MIN = 60              # сколько минут ждём TP/SL, потом считаем по рынку
BACKTEST_FEE_PCT = 0.11                # комиссии round-trip (2 x taker 0.055%), % от номинала
