"""Тёмный PNG-график сделки в памяти (BytesIO): 50 минутных свечей, EMA 50/200, объёмы со всплеском
и все ценовые уровни с плашками-подписями. Без записи на диск."""
import asyncio
import io
import threading
from datetime import datetime, timezone

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

import config  # noqa: E402
from context_analyzer import ema, fp  # noqa: E402

_lock = threading.Lock()
BG = "#0e1621"
GREEN, RED, BLUE = "#2ebd85", "#f6465d", "#2f8cff"
WHITE, GRAY = "#ffffff", "#8b97a7"
ORANGE, PURPLE, SPIKE = "#ff9f1a", "#b084f5", "#ffd60a"
SPIKE_X = 3.0        # объём свечи ≥ 3× среднего за предыдущие 20 свечей — «аномальный всплеск»
LABEL_ZONE = 0.42    # доля ширины, добавленная справа под плашки с подписями


def _spread(ys, gap, lo, hi):
    """Раздвигает подписи по вертикали, чтобы плашки не налезали друг на друга."""
    order = sorted(range(len(ys)), key=lambda i: ys[i])
    pos = [ys[i] for i in order]
    for k in range(1, len(pos)):
        pos[k] = max(pos[k], pos[k - 1] + gap)
    if pos and pos[-1] > hi:
        pos[-1] = hi
        for k in range(len(pos) - 2, -1, -1):
            pos[k] = min(pos[k], pos[k + 1] - gap)
    if pos and pos[0] < lo:
        pos[0] = lo
        for k in range(1, len(pos)):
            pos[k] = max(pos[k], pos[k - 1] + gap)
    out = [0.0] * len(ys)
    for k, i in enumerate(order):
        out[i] = pos[k]
    return out


def _render(candles, r) -> bytes:
    n = min(config.CHART_CANDLES, len(candles))
    off = len(candles) - n
    closes = [c["c"] for c in candles]
    e50, e200 = ema(closes, 50)[off:], ema(closes, 200)[off:]
    cs = candles[off:]
    vols = [c["v"] for c in candles]
    spikes = []
    for k in range(n):
        i = off + k
        prev = vols[max(0, i - 20):i]
        base = sum(prev) / len(prev) if prev else 0.0
        spikes.append(base > 0 and vols[i] >= SPIKE_X * base)

    up = r["side"] == "LONG"
    price_now = r.get("price_now") or cs[-1]["c"]
    trade = [  # (цена, цвет линии, текст плашки, цвет текста, стиль)
        (r["peak"], WHITE, f"Пик импульса  {fp(r['peak'])}", "#000000", ":"),
        (r["limit"], BLUE, f"Лимитка входа (-{round(r.get('pullback', config.PULLBACK_RETRACE_PCT) * 100)}%)  {fp(r['limit'])}", WHITE, "-"),
        (r["tp_price"], GREEN, f"Take-Profit (+{r['tp_pct']:.2f}%)  {fp(r['tp_price'])}", "#000000", "-"),
        (r["sl_price"], RED, f"Stop-Loss (-{r['sl_pct']:.2f}%)  {fp(r['sl_price'])}", WHITE, "-"),
    ]
    lo = min([c["l"] for c in cs] + [t[0] for t in trade])
    hi = max([c["h"] for c in cs] + [t[0] for t in trade])
    span = max(hi - lo, price_now * 1e-4)

    h4 = []
    edge_notes = []  # 4H-уровни, лежащие слишком далеко: вместо линии — пометка у края графика
    for key, name in (("h4_high", "4H High"), ("h4_low", "4H Low")):
        if r.get(key) is None:
            continue
        y = r[key]
        out = max(y - hi, lo - y, 0.0)
        txt = f"{name}  {fp(y)}  ({(y / price_now - 1) * 100:+.2f}%)"
        if out <= 0.6 * span:
            h4.append((y, GRAY, txt, "#000000", "--"))
        else:
            edge_notes.append((y > hi, txt))
    lines = trade + h4
    lo2 = min([lo] + [t[0] for t in h4])
    hi2 = max([hi] + [t[0] for t in h4])
    pad = (hi2 - lo2) * 0.05
    ymin, ymax = lo2 - pad, hi2 + pad

    with _lock:
        fig, (ax, axv) = plt.subplots(2, 1, figsize=(10, 6.4), sharex=True, facecolor=BG,
                                      gridspec_kw={"height_ratios": [4.2, 1], "hspace": 0.05})
        for a in (ax, axv):
            a.set_facecolor(BG)
            a.tick_params(colors="#8b97a7", labelsize=8)
            for s in a.spines.values():
                s.set_color("#243142")
            a.grid(color="#1b2838", linewidth=0.5)
        for i, c in enumerate(cs):
            col = GREEN if c["c"] >= c["o"] else RED
            ax.vlines(i, c["l"], c["h"], color=col, linewidth=1)
            ax.bar(i, max(abs(c["c"] - c["o"]), c["c"] * 1e-5), bottom=min(c["o"], c["c"]), width=0.6, color=col)
            axv.bar(i, c["v"], width=0.7, color=SPIKE if spikes[i] else col, alpha=0.95 if spikes[i] else 0.45)
        xs = list(range(n))
        nan = float("nan")
        ax.plot(xs, [v if v is not None else nan for v in e50], color=ORANGE, linewidth=1.6, label="EMA 50")
        ax.plot(xs, [v if v is not None else nan for v in e200], color=PURPLE, linewidth=1.6, label="EMA 200")

        x_end = n + n * LABEL_ZONE
        ax.set_xlim(-1, x_end)
        ax.set_ylim(ymin, ymax)
        gap = (ymax - ymin) * 0.052
        ypos = _spread([ln[0] for ln in lines], gap, ymin + gap * 0.5, ymax - gap * 0.5)
        for (y, col, txt, tcol, ls), yl in zip(lines, ypos):
            ax.hlines(y, -1, n + 0.4, color=col, linestyle=ls, linewidth=1.2, alpha=0.95)
            ax.plot([n + 0.4, n + 1.4], [y, yl], color=col, linewidth=0.8)
            ax.text(n + 1.6, yl, txt, color=tcol, fontsize=7.6, fontweight="bold", va="center", ha="left",
                    bbox=dict(boxstyle="round,pad=0.25", facecolor=col, edgecolor="none"))
        for is_top, txt in edge_notes:
            ax.text(0.01, 0.985 if is_top else 0.015, ("▲ " if is_top else "▼ ") + txt, transform=ax.transAxes,
                    color=GRAY, fontsize=8, va="top" if is_top else "bottom", ha="left")

        ticks = list(range(0, n, 10))
        axv.set_xticks(ticks)
        axv.set_xticklabels([datetime.fromtimestamp(cs[i]["t"] / 1000, timezone.utc).strftime("%H:%M") for i in ticks])
        ax.tick_params(labelbottom=False)
        axv.set_xlabel("время UTC · жёлтые столбцы — всплеск объёма", color="#8b97a7", fontsize=8)
        axv.set_yticks([])
        side_col = GREEN if up else RED
        ax.set_title(f"{r['symbol']} (1m) | {r['side']} | Скоринг: {r['score']}/100 | 24ч: {r['ch24']:+.1f}%",
                     color=side_col, fontsize=12, fontweight="bold", loc="left")
        ax.legend(loc="upper left", fontsize=8, facecolor=BG, edgecolor="#243142", labelcolor="white",
                  bbox_to_anchor=(0.0, 0.93 if edge_notes else 1.0))
        buf = io.BytesIO()
        fig.savefig(buf, format="png", dpi=150, facecolor=fig.get_facecolor(), bbox_inches="tight")
        plt.close(fig)
    return buf.getvalue()


async def build_chart(candles, res) -> bytes:
    return await asyncio.to_thread(_render, candles, res)
