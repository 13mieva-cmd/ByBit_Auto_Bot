"""Генерация тёмного PNG-графика в памяти (io.BytesIO, без записи на диск)."""
import io
from datetime import datetime, timezone
from typing import Dict, List, Optional

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Rectangle  # noqa: E402

BG = "#0d1117"
PANEL = "#111823"
GRID = "#1f2a37"
TXT = "#c9d1d9"
UP = "#26a69a"
DOWN = "#ef5350"


def build_chart(
    symbol: str,
    side: str,
    candles: List[Dict[str, float]],
    signal_price: float,
    tp_price: float,
    sl_price: float,
    high4h: Optional[float],
    low4h: Optional[float],
    bars: int = 90,
    limit_price: Optional[float] = None,
) -> bytes:
    """Возвращает PNG (bytes). Свечи 1m + объёмы + уровни 4H + вход/TP/SL."""
    data = candles[-bars:]
    if not data:
        raise ValueError("нет свечей для графика")

    fig, (ax, axv) = plt.subplots(
        2, 1, figsize=(10, 6), dpi=110, sharex=True,
        gridspec_kw={"height_ratios": [4, 1], "hspace": 0.04},
        facecolor=BG,
    )
    for a in (ax, axv):
        a.set_facecolor(PANEL)
        a.tick_params(colors=TXT, labelsize=8)
        a.grid(color=GRID, linewidth=0.5, alpha=0.8)
        for sp in a.spines.values():
            sp.set_color(GRID)

    # Свечи
    for i, c in enumerate(data):
        color = UP if c["c"] >= c["o"] else DOWN
        ax.vlines(i, c["l"], c["h"], color=color, linewidth=1.0)
        body_low = min(c["o"], c["c"])
        body_h = max(abs(c["c"] - c["o"]), signal_price * 1e-5)
        ax.add_patch(Rectangle((i - 0.35, body_low), 0.7, body_h, facecolor=color, edgecolor=color))
        axv.bar(i, c["v"], width=0.7, color=color, alpha=0.7)

    # Диапазон по Y: свечи + план сделки; 4H уровни — только если рядом
    extra = [limit_price] if limit_price else []
    lows = [min(c["l"] for c in data), sl_price, tp_price, signal_price] + extra
    highs = [max(c["h"] for c in data), sl_price, tp_price, signal_price] + extra
    near = signal_price * 0.03
    notes = []
    if high4h is not None:
        if abs(high4h - signal_price) <= near:
            highs.append(high4h)
        else:
            notes.append(f"4H High {high4h:g} ({(high4h - signal_price) / signal_price * 100:+.2f}%) — за пределами графика")
    if low4h is not None:
        if abs(low4h - signal_price) <= near:
            lows.append(low4h)
        else:
            notes.append(f"4H Low {low4h:g} ({(low4h - signal_price) / signal_price * 100:+.2f}%) — за пределами графика")
    lo, hi = min(lows), max(highs)
    pad = (hi - lo) * 0.06 or signal_price * 0.001
    ax.set_ylim(lo - pad, hi + pad)
    n = len(data)
    ax.set_xlim(-1, n + 14)

    def hline(y, color, label, style="--", width=1.2):
        if y is None or not (lo - pad <= y <= hi + pad):
            return
        ax.axhline(y, color=color, linestyle=style, linewidth=width, alpha=0.9)
        ax.text(n + 0.5, y, f" {label} {y:g}", color=color, fontsize=8, va="center", fontweight="bold")

    hline(high4h, "#ffa726", "4H High")
    hline(low4h, "#ab47bc", "4H Low")
    hline(signal_price, "#ffffff", "SIGNAL", style="-", width=1.0)
    hline(limit_price, "#26c6da", "LIMIT", style="-.", width=1.3)
    hline(tp_price, "#00e676", "TP")
    hline(sl_price, "#ff1744", "SL")

    # Зоны TP / SL
    ax.axhspan(min(signal_price, tp_price), max(signal_price, tp_price), color="#00e676", alpha=0.06)
    ax.axhspan(min(signal_price, sl_price), max(signal_price, sl_price), color="#ff1744", alpha=0.06)

    # Метка сигнала на последней свече
    ax.scatter([n - 1], [signal_price], color="#ffffff", s=30, zorder=5)

    for k, note in enumerate(notes):
        ax.text(0.01, 0.97 - 0.05 * k, note, transform=ax.transAxes, color="#ffa726",
                fontsize=8, va="top")

    title_side = "LONG" if side == "Buy" else "SHORT"
    ax.set_title(f"{symbol} · 1m · {title_side} сигнал", color=TXT, fontsize=11, loc="left")

    # Подписи времени
    step = max(n // 9, 1)
    ticks = list(range(0, n, step))
    labels = [
        datetime.fromtimestamp(data[i]["t"] / 1000, tz=timezone.utc).strftime("%H:%M") for i in ticks
    ]
    axv.set_xticks(ticks)
    axv.set_xticklabels(labels)
    axv.set_ylabel("Vol", color=TXT, fontsize=8)

    buf = io.BytesIO()
    fig.savefig(buf, format="png", facecolor=BG, bbox_inches="tight")
    plt.close(fig)
    return buf.getvalue()
