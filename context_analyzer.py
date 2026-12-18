"""Уровень 2: тренд EMA, Anti-Wick, стакан, динамический SL/TP и скоринг 0-100."""
import config


def fp(p: float) -> str:
    """Красивый вывод цены без экспоненты."""
    if p >= 1:
        s = f"{p:.4f}"
    else:
        s = f"{p:.8f}"
    return s.rstrip("0").rstrip(".")


def ema(values, period):
    n = len(values)
    out = [None] * n
    if n < period:
        return out
    k = 2.0 / (period + 1)
    e = sum(values[:period]) / period
    out[period - 1] = e
    for i in range(period, n):
        e = values[i] * k + e * (1 - k)
        out[i] = e
    return out


def atr_pct(candles, n=None):
    """ATR по закрытым свечам (последнюю формирующуюся не берём), в % от цены."""
    n = n or config.ATR_PERIOD
    cs = candles[:-1]
    if len(cs) < n + 1:
        return 0.0
    trs = []
    for i in range(len(cs) - n, len(cs)):
        c, pc = cs[i], cs[i - 1]["c"]
        trs.append(max(c["h"] - c["l"], abs(c["h"] - pc), abs(c["l"] - pc)))
    return sum(trs) / n / cs[-1]["c"] * 100


def calc_levels(side, start, peak, atr):
    """Лимитка на откате 40%, SL = max(ATR*3, структура+0.25%) в коридоре 1.10-1.80%, TP = SL*2.2."""
    limit = peak - (peak - start) * config.PULLBACK_RETRACE_PCT
    vol_sl = atr * config.ATR_MULT
    struct_sl = abs(limit - start) / limit * 100 + config.STRUCT_BUFFER_PCT
    sl = min(max(max(vol_sl, struct_sl), config.MIN_SL_PCT), config.MAX_SL_PCT)
    tp = sl * config.TP_RATIO
    if side == "LONG":
        sl_price, tp_price = limit * (1 - sl / 100), limit * (1 + tp / 100)
    else:
        sl_price, tp_price = limit * (1 + sl / 100), limit * (1 - tp / 100)
    return {"limit": limit, "sl_pct": sl, "tp_pct": tp, "sl_price": sl_price, "tp_price": tp_price,
            "vol_sl": vol_sl, "struct_sl": struct_sl}


def _pts(val, lo, hi, mx, floor=0.4):
    t = max(0.0, min(1.0, (val - lo) / (hi - lo)))
    return int(round(mx * (floor + (1 - floor) * t)))


def analyze(sig, candles, book, tick=None):
    """Возвращает (result | None, причина_отказа)."""
    side = sig["side"]
    long_ = side == "LONG"
    if len(candles) < 200:
        return None, f"мало истории ({len(candles)} свечей < 200) — новый листинг"

    closes = [c["c"] for c in candles]
    e50s, e200s = ema(closes, 50), ema(closes, 200)
    e50, e200, e50_prev = e50s[-1], e200s[-1], e50s[-11]
    if e50 is None or e200 is None or e50_prev is None:
        return None, "EMA недоступна"
    price = sig.get("cur_price") or closes[-1]
    ch15 = (price / closes[-16] - 1) * 100

    if long_:
        trend_ok = price > e50 > e200 and e50 > e50_prev and ch15 <= config.MAX_15M_MOVE
    else:
        trend_ok = price < e50 < e200 and e50 < e50_prev and ch15 >= -config.MAX_15M_MOVE
    if not trend_ok:
        return None, f"тренд не подтверждён (EMA50 {fp(e50)}, EMA200 {fp(e200)}, 15м {ch15:+.1f}%)"

    amp = abs(sig["peak"] - sig["start"])
    if amp <= 0:
        return None, "нулевая амплитуда импульса"
    retr = (sig["peak"] - price) / amp if long_ else (price - sig["peak"]) / amp
    retr = max(0.0, retr)
    if retr > config.MAX_RETRACE_FROM_PEAK:
        return None, f"Anti-Wick: откат от пика {retr*100:.0f}% > 25%"

    levels = book["a"] if long_ else book["b"]
    sizes = [s for _, s in levels]
    avg = sum(sizes) / len(sizes) if sizes else 0.0
    edge = price * (1 + config.WALL_PATH_PCT / 100) if long_ else price * (1 - config.WALL_PATH_PCT / 100)
    path = [s for p, s in levels if (p <= edge if long_ else p >= edge)]
    wall = (max(path) / avg) if path and avg > 0 else 0.0
    if wall >= config.WALL_X:
        return None, f"встречная плита в стакане x{wall:.1f}"

    closed = candles[:-1]
    if long_:
        lvl = max(c["h"] for c in closed)
        dist = (lvl / price - 1) * 100
        broken = price > lvl
    else:
        lvl = min(c["l"] for c in closed)
        dist = (price / lvl - 1) * 100
        broken = price < lvl

    parts = {
        "vol": _pts(sig["ratio"], 8, 20, 25),
        "delta": _pts(sig["delta"] * 100, 75, 95, 25),
        "alpha": _pts(sig["alpha"], 0.35, 0.80, 20),
        "reserve": 15 if (broken or dist >= 1.5) else int(round(15 * (0.2 + 0.8 * max(dist, 0) / 1.5))),
    }
    wick_pts = 7.5 * (1 - retr / config.MAX_RETRACE_FROM_PEAK)
    book_pts = 7.5 * (1 - max(0.0, min(1.0, (wall - 3) / 5)))
    parts["clean"] = int(round(min(15.0, wick_pts + book_pts)))
    score = sum(parts.values())

    atr = atr_pct(candles)
    lv = calc_levels(side, sig["start"], sig["peak"], atr)

    res = dict(sig)
    res.update({
        "score": score, "parts": parts, "ema50": e50, "ema200": e200, "ch15": ch15,
        "retrace_pct": retr * 100, "wall_ratio": wall, "reserve_dist": dist, "reserve_broken": broken,
        "reserve_level": lvl, "atr_pct": atr, "price_now": price,
        "h4_high": max(c["h"] for c in closed), "h4_low": min(c["l"] for c in closed),
        "btc2": sig.get("btc2", 0.0),
    })
    res.update(lv)
    return res, ""
