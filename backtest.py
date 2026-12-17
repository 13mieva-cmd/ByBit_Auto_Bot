"""Бэктест по записанным сигналам бота.

Каждый отправленный сигнал (карточка) сохраняется в data.json. Кнопка «Бэктест» берёт последние
сигналы, подтягивает 1m-свечи Bybit ПОСЛЕ сигнала и симулирует, что сработало бы первым: TP или SL.
Симулируются два варианта на одних и тех же сигналах:
  • вход по рынку по цене сигнала;
  • вход лимиткой на откате (боевая стратегия): откат на ratio амплитуды импульса, ждём TTL.
Стоп — за основание импульса (функция stop_fn), TP — фиксированный %.
Если TP и SL попали в одну свечу — консервативно считаем SL. Безубыток не моделируется.
"""
from typing import Any, Callable, Dict, List, Optional


def simulate(
    side: str,
    entry: float,
    candles: List[Dict[str, float]],
    tp_pct: float,
    sl_pct: float,
    horizon_min: int,
    complete: bool,
) -> Dict[str, Any]:
    """candles — 1m свечи по возрастанию времени, начиная со следующей минуты после входа.

    complete=False — горизонт ещё не прошёл: если ни TP, ни SL не достигнуты, исход OPEN (в статистику не идёт).
    """
    buy = side == "Buy"
    tp = entry * (1 + tp_pct / 100) if buy else entry * (1 - tp_pct / 100)
    sl = entry * (1 - sl_pct / 100) if buy else entry * (1 + sl_pct / 100)
    used = candles[:horizon_min]
    for c in used:
        hit_sl = c["l"] <= sl if buy else c["h"] >= sl
        hit_tp = c["h"] >= tp if buy else c["l"] <= tp
        if hit_sl:  # при одновременном касании — худший случай
            return {"outcome": "SL", "pnl_pct": -sl_pct}
        if hit_tp:
            return {"outcome": "TP", "pnl_pct": tp_pct}
    if not complete:
        return {"outcome": "OPEN", "pnl_pct": 0.0}
    if not used:
        return {"outcome": "TIMEOUT", "pnl_pct": 0.0}
    last = used[-1]["c"]
    pnl = (last - entry) / entry * 100 * (1 if buy else -1)
    return {"outcome": "TIMEOUT", "pnl_pct": pnl}


def pullback_limit(side: str, start: float, peak: float, ratio: float) -> float:
    """Цена лимитки: откат на ratio амплитуды импульса от его экстремума."""
    amp = abs(peak - start)
    return peak - ratio * amp if side == "Buy" else peak + ratio * amp


def simulate_pullback(
    side: str, start: float, peak: float, candles: List[Dict[str, float]], ratio: float,
    wait_candles: int, tp_pct: float, stop_fn: Callable[[float], float], horizon_min: int, now_ms: int,
) -> Dict[str, Any]:
    """Вход лимиткой на откате. Исходы: MISS (откат не случился), OPEN (ещё идёт), TP/SL/TIMEOUT.

    В свече, где исполнилась лимитка, учитывается только SL (консервативно), TP — со следующей свечи.
    """
    buy = side == "Buy"
    if abs(peak - start) <= 0 or not candles:
        return {"outcome": "OPEN" if not candles else "MISS", "pnl_pct": 0.0}
    limit = pullback_limit(side, start, peak, ratio)
    sl_pct = stop_fn(limit)
    fill_i: Optional[int] = None
    for i, c in enumerate(candles[:wait_candles]):
        if (c["l"] <= limit) if buy else (c["h"] >= limit):
            fill_i = i
            break
    if fill_i is None:
        waited = len(candles) >= wait_candles or candles[0]["t"] + 60_000 * wait_candles <= now_ms
        return {"outcome": "MISS" if waited else "OPEN", "pnl_pct": 0.0, "entry": limit, "sl_pct": sl_pct}

    sl = limit * (1 - sl_pct / 100) if buy else limit * (1 + sl_pct / 100)
    fc = candles[fill_i]
    if (fc["l"] <= sl) if buy else (fc["h"] >= sl):
        return {"outcome": "SL", "pnl_pct": -sl_pct, "entry": limit, "sl_pct": sl_pct}
    complete = fc["t"] + 60_000 * (1 + horizon_min) <= now_ms
    res = simulate(side, limit, candles[fill_i + 1:], tp_pct, sl_pct, horizon_min, complete)
    res.update({"entry": limit, "sl_pct": sl_pct})
    return res


def _line(rows: List[Dict[str, Any]], fee_pct: float, notional: float) -> str:
    n = len(rows)
    if n == 0:
        return "нет данных"
    nets = [r["pnl_pct"] - fee_pct for r in rows]
    wins = sum(x for x in nets if x > 0)
    loss = -sum(x for x in nets if x <= 0)
    tp = sum(1 for r in rows if r["outcome"] == "TP")
    sl = sum(1 for r in rows if r["outcome"] == "SL")
    to = n - tp - sl
    wr = sum(1 for x in nets if x > 0) / n * 100
    total_usdt = sum(nets) / 100 * notional
    pf = f"{wins / loss:.2f}" if loss > 0 else "∞"
    return (
        f"{n} шт | TP {tp} / SL {sl} / тайм-аут {to} | WR {wr:.0f}% | "
        f"ср. {sum(nets) / n:+.2f}% | итого {total_usdt:+.2f} USDT | PF {pf}"
    )


def _bucket(score: Optional[int], auto_min: int) -> str:
    if score is None:
        return "без оценки"
    if score >= auto_min:
        return f"≥{auto_min} (авто-вход)"
    if score >= auto_min - 15:
        return f"{auto_min - 15}–{auto_min - 1}"
    return f"<{auto_min - 15}"


def format_report(
    results: List[Dict[str, Any]],
    tp_pct: float,
    sl_text: str,
    horizon_min: int,
    fee_pct: float,
    notional: float,
    pb_cfg: Optional[Dict[str, Any]] = None,
    auto_min: int = 75,
) -> str:
    done = [r for r in results if r["outcome"] in ("TP", "SL", "TIMEOUT")]
    pending = len(results) - len(done)
    head = (
        f"🧪 <b>Бэктест сигналов</b>\n"
        f"TP +{tp_pct:g}% / SL {sl_text} | горизонт {horizon_min} мин | комиссии {fee_pct:g}% | "
        f"номинал ${notional:,.0f}\n"
    )
    if not done:
        return head + f"Пока нечего считать: {pending} сигн. ещё в пределах горизонта."

    lines = [head, f"<b>Вход по рынку (для сравнения):</b> {_line(done, fee_pct, notional)}"]

    pb_done = [r for r in results if r.get("pb") and r["pb"]["outcome"] in ("TP", "SL", "TIMEOUT", "MISS")]
    if pb_cfg and pb_done:
        filled = [r["pb"] for r in pb_done if r["pb"]["outcome"] != "MISS"]
        missed = [r for r in pb_done if r["pb"]["outcome"] == "MISS"]
        m_tp = sum(1 for r in missed if r["outcome"] == "TP")
        m_sl = sum(1 for r in missed if r["outcome"] == "SL")
        lines.append(
            f"\n<b>Вход на откате {pb_cfg['ratio'] * 100:.0f}% (ждём {pb_cfg['wait']} с) — боевая стратегия:</b> "
            f"исполнено {len(filled)} из {len(pb_done)}\n{_line(filled, fee_pct, notional)}"
        )
        lines.append(
            f"Не дождались отката: {len(missed)} (по рынку из них TP {m_tp} / SL {m_sl}) — "
            f"это упущенная прибыль и избежанные стопы."
        )
        mk = sum((r["pnl_pct"] - fee_pct) for r in done) / 100 * notional
        pbv = sum((x["pnl_pct"] - fee_pct) for x in filled) / 100 * notional
        lines.append(f"Итого на тех же сигналах: по рынку {mk:+.2f} USDT | на откате {pbv:+.2f} USDT")
        # по корзинам скоринга — по исполненным лимиткам
        groups: Dict[str, List[Dict[str, Any]]] = {}
        for r in pb_done:
            if r["pb"]["outcome"] != "MISS":
                groups.setdefault(_bucket(r.get("score"), auto_min), []).append(r["pb"])
        if len(groups) > 1 or (groups and "без оценки" not in groups):
            lines.append("\n<b>На откате — по скорингу:</b>")
            for key in sorted(groups, reverse=True):
                lines.append(f"• {key}: {_line(groups[key], fee_pct, notional)}")
    else:
        lines.append("\n<i>Сравнение с входом на откате появится, когда накопятся сигналы с данными об импульсе.</i>")

    if pending:
        lines.append(f"\n⏳ Ещё в пределах горизонта (не учтены): {pending}")
    lines.append(
        "\nℹ️ Симуляция по 1m-свечам: при касании TP и SL в одной свече засчитывается SL; "
        "окно ожидания лимитки считается по целым минутам после сигнала."
    )
    return "\n".join(lines)
