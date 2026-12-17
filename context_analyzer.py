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
    room_ok = broke_out or dist >= config.LEVEL_MIN_ROOM_PCT
    return {
        "high": high,
        "low": low,
        "dist_high_pct": dist_high,
        "dist_low_pct": dist_low,
        "target_name": name,
        "target_dist_pct": max(dist, 0.0),
        "broke_out": broke_out,
        "room_ok": room_ok,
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
