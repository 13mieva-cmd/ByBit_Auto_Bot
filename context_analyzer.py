"""Алгоритмический анализ контекста: Anti-Wick, уровни 4H, стена в стакане."""
from typing import Any, Dict, List, Sequence

import config

# Сделка: (time, price, notional_usd, is_buy)
Trade = Sequence


def anti_wick(trades: List[Trade], side: str, max_pullback: float = config.ANTI_WICK_MAX_PULLBACK) -> Dict[str, Any]:
    """Откат цены от локального пика (дна) импульса за окно сделок.

    ok=False, если откат > max_pullback от амплитуды движения
    (длинная тень против нас / сквиз) либо движения в сторону сделки нет.
    """
    if len(trades) < 2:
        return {"ok": False, "pullback_ratio": 1.0, "peak": 0.0, "amp_pct": 0.0}

    prices = [t[1] for t in trades]
    start, last = prices[0], prices[-1]
    if side == "Buy":
        peak = max(prices)
        amp = peak - start
        pullback = peak - last
    else:
        peak = min(prices)
        amp = start - peak
        pullback = last - peak

    if amp <= 0 or start <= 0:
        return {"ok": False, "pullback_ratio": 1.0, "peak": peak, "amp_pct": 0.0}

    ratio = pullback / amp
    return {
        "ok": ratio <= max_pullback,
        "pullback_ratio": ratio,
        "peak": peak,
        "amp_pct": amp / start * 100,
    }


def liquidity_levels(candles: List[Dict[str, float]], price: float, side: str) -> Dict[str, Any]:
    """4H High/Low по 1m свечам и запас хода до ближайшего уровня на пути сделки."""
    window = candles[-config.LEVELS_LOOKBACK_MIN:] if candles else []
    if not window or price <= 0:
        return {
            "high": None, "low": None, "dist_high_pct": None, "dist_low_pct": None,
            "target_name": None, "target_dist_pct": None, "broke_out": False,
            "room_ok": True, "minutes": 0,
        }

    high = max(c["h"] for c in window)
    low = min(c["l"] for c in window)
    dist_high = (high - price) / price * 100   # >0: уровень выше цены
    dist_low = (price - low) / price * 100     # >0: уровень ниже цены

    if side == "Buy":
        name, dist = "4H High", dist_high
    else:
        name, dist = "4H Low", dist_low

    broke_out = dist <= 0  # цена уже за уровнем (пробой)
    need = max(config.LEVEL_MIN_ROOM_PCT, config.TP_PCT * config.LEVEL_ROOM_TP_MULT)
    room_ok = broke_out or dist >= need
    return {
        "high": high,
        "low": low,
        "dist_high_pct": dist_high,
        "dist_low_pct": dist_low,
        "target_name": name,
        "target_dist_pct": max(dist, 0.0),
        "broke_out": broke_out,
        "room_ok": room_ok,
        "room_need": need,
        "minutes": len(window),
    }


def orderbook_wall(
    ob: Dict[str, List[List[float]]],
    price: float,
    side: str,
    range_pct: float = config.WALL_RANGE_PCT,
    mult: float = config.WALL_MULT,
) -> Dict[str, Any]:
    """Ищет встречную лимитную «плиту» в пределах range_pct на пути цены.

    LONG -> смотрим asks выше цены, SHORT -> bids ниже цены.
    Плита: объём уровня (в USD) >= mult * среднего объёма уровней стакана.
    """
    levels = ob.get("a", []) if side == "Buy" else ob.get("b", [])
    result = {"has_wall": False, "ratio": 0.0, "price": None, "dist_pct": None, "notional": 0.0, "levels": len(levels)}
    if not levels or price <= 0:
        return result

    notionals = [p * s for p, s in levels]
    avg = sum(notionals) / len(notionals)
    if avg <= 0:
        return result

    if side == "Buy":
        limit = price * (1 + range_pct / 100)
        in_range = [(p, p * s) for p, s in levels if price <= p <= limit]
    else:
        limit = price * (1 - range_pct / 100)
        in_range = [(p, p * s) for p, s in levels if limit <= p <= price]

    if not in_range:
        return result

    wall_price, wall_notional = max(in_range, key=lambda x: x[1])
    ratio = wall_notional / avg
    result.update(
        {
            "has_wall": ratio >= mult,
            "ratio": ratio,
            "price": wall_price,
            "dist_pct": abs(wall_price - price) / price * 100,
            "notional": wall_notional,
        }
    )
    return result


def _ema_series(vals: List[float], period: int) -> List[float]:
    """EMA, засеянная SMA первых `period` значений. Возвращает ряд для индексов period-1..end."""
    if len(vals) < period:
        return []
    k = 2 / (period + 1)
    e = sum(vals[:period]) / period
    out = [e]
    for v in vals[period:]:
        e = v * k + e * (1 - k)
        out.append(e)
    return out


def trend_filter(candles: List[Dict[str, float]], price: float, side: str) -> Dict[str, Any]:
    """Фильтр старшего тренда по EMA50/EMA200 на 1m свечах (4 часа истории).

    LONG: цена > EMA50 > EMA200, EMA50 выше своего значения N свечей назад, рост за 15 мин <= MAX_RUN_15M_PCT.
    SHORT: зеркально. confirmed=False -> сигнал отсеивается, reason говорит почему.
    """
    buy = side == "Buy"
    sign = 1 if buy else -1
    out: Dict[str, Any] = {
        "confirmed": False, "reason": "", "direction": "FLAT", "ema50": 0.0, "ema200": 0.0,
        "slope_pct": 0.0, "run15": 0.0, "gap_pct": 0.0,
    }
    closes = [c["c"] for c in candles]
    need = config.EMA_SLOW_PERIOD + 1
    if len(closes) < need or price <= 0:
        out["reason"] = f"мало истории ({len(closes)} свечей из {need})"
        return out

    closes[-1] = price  # последняя свеча формируется — берём актуальную цену
    fast = _ema_series(closes, config.EMA_FAST_PERIOD)
    slow = _ema_series(closes, config.EMA_SLOW_PERIOD)
    if len(fast) <= config.EMA_SLOPE_LOOKBACK or not slow:
        out["reason"] = "мало данных для EMA"
        return out

    ema50, ema200 = fast[-1], slow[-1]
    ema50_prev = fast[-1 - config.EMA_SLOPE_LOOKBACK]
    run15 = (price - closes[-16]) / closes[-16] * 100 if closes[-16] > 0 else 0.0
    out.update({
        "ema50": ema50, "ema200": ema200,
        "slope_pct": (ema50 - ema50_prev) / ema50_prev * 100 if ema50_prev > 0 else 0.0,
        "run15": run15,
        "gap_pct": (ema50 - ema200) / ema200 * 100 * sign if ema200 > 0 else 0.0,
    })
    if price > ema50 > ema200:
        out["direction"] = "UP"
    elif price < ema50 < ema200:
        out["direction"] = "DOWN"

    if buy:
        if not price > ema50:
            out["reason"] = f"цена {price:g} не выше EMA50 {ema50:g}"
        elif not ema50 > ema200:
            out["reason"] = "EMA50 не выше EMA200"
        elif not ema50 > ema50_prev:
            out["reason"] = "EMA50 не растёт"
        elif run15 > config.MAX_RUN_15M_PCT:
            out["reason"] = f"уже вырос на {run15:.2f}% за 15м (> {config.MAX_RUN_15M_PCT}%)"
    else:
        if not price < ema50:
            out["reason"] = f"цена {price:g} не ниже EMA50 {ema50:g}"
        elif not ema50 < ema200:
            out["reason"] = "EMA50 не ниже EMA200"
        elif not ema50 < ema50_prev:
            out["reason"] = "EMA50 не падает"
        elif run15 < -config.MAX_RUN_15M_PCT:
            out["reason"] = f"уже упал на {run15:.2f}% за 15м (< -{config.MAX_RUN_15M_PCT}%)"
    out["confirmed"] = not out["reason"]
    return out


def stop_pct(side: str, entry: float, impulse_start: float) -> float:
    """Стоп за основание импульса (+буфер), ограниченный [SL_MIN_PCT; SL_MAX_PCT], в % от цены входа."""
    if entry <= 0:
        return config.SL_MAX_PCT
    dist = (entry - impulse_start) / entry * 100 if side == "Buy" else (impulse_start - entry) / entry * 100
    return max(config.SL_MIN_PCT, min(config.SL_MAX_PCT, dist + config.SL_BASE_BUFFER_PCT))


def _lin(value: float, lo: float, hi: float, max_pts: float) -> float:
    """Линейно от SCORE_FLOOR*max_pts на нижней границе до max_pts на верхней; ниже границы — 0."""
    if value < lo:
        return 0.0
    frac = 1.0 if hi <= lo else min(1.0, (value - lo) / (hi - lo))
    return max_pts * (config.SCORE_FLOOR + (1 - config.SCORE_FLOOR) * frac)


def score_signal(sig: Dict[str, Any], levels: Dict[str, Any], wall: Dict[str, Any], trend: Dict[str, Any]) -> Dict[str, Any]:
    """Скоринг 0–100 по метрикам (чистая арифметика, < 1 мс).

    объём до 25 (x8 → x20+) · дельта до 25 (75% → 95%+) · альфа к BTC до 20 (+0.35% → +0.80%+) ·
    запас до 4H уровня 10 + соответствие тренду 5 · чистота стакана до 15.
    """
    buy = sig["side"] == "Buy"
    vol = _lin(sig["ratio"], config.VOL_SPIKE_MULT, 20.0, 25)
    delta = _lin(sig["dir_share"] * 100, config.MIN_DELTA_SHARE * 100, 95.0, 25)
    rel = (sig["chg"] - sig["btc_4s"]) if buy else (sig["btc_4s"] - sig["chg"])
    alpha = _lin(rel, config.REL_STRENGTH_PCT, 0.80, 20)

    if levels.get("high") is None:
        room = 5.0
    elif levels.get("broke_out"):
        room = 10.0
    else:
        need = levels.get("room_need", config.LEVEL_MIN_ROOM_PCT)
        room = _lin(levels["target_dist_pct"], need, need * 2, 10)
    trend_pts = _lin(trend.get("gap_pct", 0.0), 0.0, 0.5, 5) if trend.get("confirmed") else 0.0

    if wall["has_wall"]:
        book = 0.0
    else:
        book = 15 * (1 - 0.5 * min(wall["ratio"] / config.WALL_MULT, 1.0))

    parts = {
        "объём": (vol, 25), "дельта": (delta, 25), "альфа": (alpha, 20),
        "запас+тренд": (room + trend_pts, 15), "стакан": (book, 15),
    }
    total = int(round(sum(p for p, _ in parts.values())))
    total = max(0, min(100, total))
    weak = [name for name, (p, m) in parts.items() if p < 0.6 * m]
    return {
        "score": total,
        "breakdown": " · ".join(f"{n} {p:.0f}/{m}" for n, (p, m) in parts.items()),
        "verdict": ("слабо: " + ", ".join(weak)) if weak else "все компоненты в норме",
        "rel": rel,
    }
