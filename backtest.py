"""Бэктест по записанным сигналам бота.

Каждый отправленный сигнал (карточка) сохраняется в data.json. Кнопка «Бэктест» берёт последние
сигналы, подтягивает 1m-свечи Bybit ПОСЛЕ сигнала и симулирует, что сработало бы первым: TP или SL.
Если TP и SL попали в одну свечу — консервативно считаем SL.
Комиссии вычитаются из каждой сделки, безубыток (BE) не моделируется.
"""
from typing import Any, Dict, List


def simulate(
    side: str,
    entry: float,
    candles: List[Dict[str, float]],
    tp_pct: float,
    sl_pct: float,
    horizon_min: int,
    complete: bool,
) -> Dict[str, Any]:
    """candles — 1m свечи по возрастанию времени, начиная со следующей минуты после сигнала.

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


def format_report(
    results: List[Dict[str, Any]],
    tp_pct: float,
    sl_pct: float,
    horizon_min: int,
    fee_pct: float,
    notional: float,
) -> str:
    done = [r for r in results if r["outcome"] in ("TP", "SL", "TIMEOUT")]
    pending = len(results) - len(done)
    head = (
        f"🧪 <b>Бэктест сигналов</b>\n"
        f"TP +{tp_pct:g}% / SL -{sl_pct:g}% | горизонт {horizon_min} мин | комиссии {fee_pct:g}% | "
        f"номинал ${notional:,.0f}\n"
    )
    if not done:
        return head + f"Пока нечего считать: {pending} сигн. ещё в пределах горизонта."

    lines = [head, f"<b>Все сигналы:</b> {_line(done, fee_pct, notional)}"]

    groups: Dict[str, List[Dict[str, Any]]] = {}
    for r in done:
        groups.setdefault(r.get("ai") or "без оценки", []).append(r)
    if len(groups) > 1 or "без оценки" not in groups:
        lines.append("\n<b>По вердикту скоринга/AI:</b>")
        for key in ("APPROVE", "CAUTION", "REJECT", "без оценки"):
            if key in groups:
                lines.append(f"• {key}: {_line(groups[key], fee_pct, notional)}")

    taken = [r for r in done if r.get("entered")]
    if taken:
        lines.append(f"\n<b>Взятые в сделку:</b> {_line(taken, fee_pct, notional)}")
    if pending:
        lines.append(f"\n⏳ Ещё в пределах горизонта (не учтены): {pending}")
    lines.append("\nℹ️ Симуляция по 1m-свечам: при касании TP и SL в одной свече засчитывается SL.")
    return "\n".join(lines)
