"""Уровень 2: тренд EMA, Anti-Wick, стакан, динамический SL/TP и скоринг 0-100."""
import config
from orderbook_tracker import exec_check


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


def adx(candles, n=None):
    """ADX(14) по Уайлдеру на закрытых 1-минутных свечах (формирующуюся не берём). None — мало данных."""
    n = n or config.ADX_PERIOD
    cs = candles[:-1]
    if len(cs) < 2 * n + 2:
        return None
    tr, pdm, mdm = [], [], []
    for i in range(1, len(cs)):
        h, l, pc = cs[i]["h"], cs[i]["l"], cs[i - 1]["c"]
        up, dn = h - cs[i - 1]["h"], cs[i - 1]["l"] - l
        pdm.append(up if up > dn and up > 0 else 0.0)
        mdm.append(dn if dn > up and dn > 0 else 0.0)
        tr.append(max(h - l, abs(h - pc), abs(l - pc)))

    def dx(t, p, m):
        if t <= 0:
            return 0.0
        pi, mi = 100 * p / t, 100 * m / t
        return 100 * abs(pi - mi) / (pi + mi) if pi + mi else 0.0

    t, p, m = sum(tr[:n]), sum(pdm[:n]), sum(mdm[:n])
    dxs = [dx(t, p, m)]
    for i in range(n, len(tr)):
        t, p, m = t - t / n + tr[i], p - p / n + pdm[i], m - m / n + mdm[i]
        dxs.append(dx(t, p, m))
    if len(dxs) < n:
        return None
    a = sum(dxs[:n]) / n
    for d in dxs[n:]:
        a = (a * (n - 1) + d) / n
    return a


def calc_levels(side, start, peak, atr, tp_ratio=None, score=None):
    """Лимитка на откате 40% (15% при score >= FAST_PULLBACK_SCORE), SL = max(ATR*3, структура+0.25%) в коридоре 1.10-1.80%, TP = SL * tp_ratio
    (2.2 в тренде, 1.4 во флэте; по умолчанию config.TP_RATIO)."""
    fast = score is not None and score >= config.FAST_PULLBACK_SCORE
    pullback = config.FAST_PULLBACK_RETRACE_PCT if fast else config.PULLBACK_RETRACE_PCT
    limit = peak - (peak - start) * pullback
    vol_sl = atr * config.ATR_MULT
    struct_sl = abs(limit - start) / limit * 100 + config.STRUCT_BUFFER_PCT
    sl = min(max(max(vol_sl, struct_sl), config.MIN_SL_PCT), config.MAX_SL_PCT)
    tp = sl * (tp_ratio or config.TP_RATIO)
    if side == "LONG":
        sl_price, tp_price = limit * (1 - sl / 100), limit * (1 + tp / 100)
    else:
        sl_price, tp_price = limit * (1 + sl / 100), limit * (1 - tp / 100)
    return {"limit": limit, "sl_pct": sl, "tp_pct": tp, "sl_price": sl_price, "tp_price": tp_price,
            "vol_sl": vol_sl, "struct_sl": struct_sl, "pullback": pullback, "fast": fast}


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

    ok, why, spread_pct, liq5 = exec_check(book, config.MARGIN_USDT * config.LEVERAGE)
    if not ok:
        return None, f"исполнение: {why}"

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
    # лента (TPS) и разъедание плотности (бонус); итог ограничен 100
    erosion = sig.get("erosion")
    tps_x = sig.get("tps_x", 0.0)
    span = config.TPS_X_FULL - config.TPS_X_MIN
    parts["tps"] = int(round(config.TPS_MAX_PTS * max(0.0, min(1.0, (tps_x - config.TPS_X_MIN) / span))))
    parts["erosion"] = config.EROSION_BONUS if erosion else 0
    raw = sum(parts.values())
    score = min(100, raw)

    # фаза рынка: ADX > 25 (EMA 50/200 уже подтверждены выше) -> TREND, иначе RANGE
    a14 = adx(candles)
    trend_phase = a14 is not None and a14 > config.ADX_TREND
    phase = "TREND" if trend_phase else "RANGE"
    min_score = config.MIN_AUTO_SCORE if trend_phase else config.RANGE_MIN_AUTO_SCORE
    tp_ratio = config.TP_RATIO if trend_phase else config.TP_RATIO_RANGE
    be_x = config.BE_TRIGGER_X if trend_phase else config.BE_TRIGGER_RANGE
    # во флэте авто-вход: (разъедание плотности И лента x5+) ИЛИ (взрывная лента x15+ И скоринг >= 85)
    via_erosion = bool(erosion) and tps_x >= config.TPS_X_STRONG
    via_tape = tps_x >= config.TPS_X_EXPLOSION and score >= config.TPS_EXPLOSION_MIN_SCORE
    gate_ok = trend_phase or via_erosion or via_tape
    gate_via = "TREND" if trend_phase else "EROSION_TPS" if via_erosion else "TPS_EXPLOSION" if via_tape else ""

    atr = atr_pct(candles)
    lv = calc_levels(side, sig["start"], sig["peak"], atr, tp_ratio, score)

    res = dict(sig)
    res.update({
        "score": score, "parts": parts, "ema50": e50, "ema200": e200, "ch15": ch15,
        "retrace_pct": retr * 100, "wall_ratio": wall, "reserve_dist": dist, "reserve_broken": broken,
        "reserve_level": lvl, "atr_pct": atr, "price_now": price,
        "h4_high": max(c["h"] for c in closed), "h4_low": min(c["l"] for c in closed),
        "btc2": sig.get("btc2", 0.0),
        "raw_score": raw, "phase": phase, "adx": a14 or 0.0, "min_score": min_score, "gate_ok": gate_ok, "gate_via": gate_via,
        "be_x": be_x, "tp_ratio": tp_ratio, "spread_pct": spread_pct, "liq5": liq5,
        "erosion": erosion, "spoof": sig.get("spoof"), "tps": sig.get("tps", 0.0), "tps_x": tps_x,
    })
    res.update(lv)
    return res, ""
