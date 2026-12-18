"""Тёмный PNG-график в памяти (BytesIO), без записи на диск."""
import asyncio
import io
import threading

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from context_analyzer import ema, fp  # noqa: E402

_lock = threading.Lock()
BG = "#0e1621"
GREEN, RED = "#2ebd85", "#f6465d"


def _render(candles, r) -> bytes:
    n = 120
    closes = [c["c"] for c in candles]
    e50, e200 = ema(closes, 50)[-n:], ema(closes, 200)[-n:]
    cs = candles[-n:]
    nan = float("nan")
    with _lock:
        fig, (ax, axv) = plt.subplots(2, 1, figsize=(10, 6), sharex=True, facecolor=BG,
                                      gridspec_kw={"height_ratios": [4, 1], "hspace": 0.05})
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
            axv.bar(i, c["v"], width=0.7, color=col, alpha=0.7)
        xs = range(len(cs))
        ax.plot(xs, [v if v is not None else nan for v in e50], color="#f0b90b", linewidth=1.1, label="EMA 50")
        ax.plot(xs, [v if v is not None else nan for v in e200], color="#4da3ff", linewidth=1.1, label="EMA 200")
        lines = [
            (r["peak"], "#ffffff", f"Пик импульса {fp(r['peak'])}"),
            (r["limit"], "#4da3ff", f"Лимитка на откат {fp(r['limit'])}"),
            (r["tp_price"], GREEN, f"Take-Profit {fp(r['tp_price'])}"),
            (r["sl_price"], RED, f"Stop-Loss {fp(r['sl_price'])}"),
        ]
        for y, col, lab in lines:
            ax.axhline(y, color=col, linestyle="--", linewidth=1, label=lab)
        ys = [c["h"] for c in cs] + [c["l"] for c in cs] + [y for y, _, _ in lines]
        pad = (max(ys) - min(ys)) * 0.04
        ax.set_ylim(min(ys) - pad, max(ys) + pad)
        ax.set_title(f"{r['symbol']}  {r['side']}  скоринг {r['score']}/100  (1m)", color="white", fontsize=11)
        ax.legend(loc="upper left", fontsize=7, facecolor=BG, edgecolor="#243142", labelcolor="white")
        buf = io.BytesIO()
        fig.savefig(buf, format="png", dpi=110, facecolor=fig.get_facecolor(), bbox_inches="tight")
        plt.close(fig)
    return buf.getvalue()


async def build_chart(candles, res) -> bytes:
    return await asyncio.to_thread(_render, candles, res)
