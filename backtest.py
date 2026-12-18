"""Приближённый бэктест на минутных свечах (кнопка «Бэктест»).

Ограничения: нет тиковых данных и стакана — 4-секундный импульс заменён 1-минутной свечой,
дельта оценивается по положению закрытия внутри свечи, 24ч-фильтр и фандинг не учитываются.
Если SL и TP попали в одну свечу — считаем, что сработал SL (консервативно).
"""
import asyncio

import config
from context_analyzer import atr_pct, calc_levels, ema


async def fetch_history(api, symbol, pages):
    data = []
    end = None
    for _ in range(pages):
        chunk = await api.klines(symbol, "1", 1000, end=end)
        if not chunk:
            break
        data = chunk + data
        end = chunk[0]["t"] - 1
    return data


def simulate(sym, k, btc):
    closes = [c["c"] for c in k]
    e50, e200 = ema(closes, 50), ema(closes, 200)
    notional = config.MARGIN_USDT * config.LEVERAGE
    out = []
    n = len(k)
    i = 205
    while i < n - 2:
        c = k[i]
        rng = c["h"] - c["l"]
        base = sum(x["v"] for x in k[i - 5:i]) / 5
        if rng <= 0 or base <= 0 or c["o"] <= 0 or c["v"] / base < config.VOL_SPIKE_X or c["turn"] < config.MIN_VOL_USD:
            i += 1
            continue
        move = (c["c"] - c["o"]) / c["o"] * 100
        side = None
        if config.MOVE_MIN <= move <= config.MOVE_MAX and (c["c"] - c["l"]) / rng >= config.DELTA_MIN:
            side = "LONG"
        elif -config.MOVE_MAX <= move <= -config.MOVE_MIN and (c["h"] - c["c"]) / rng >= config.DELTA_MIN:
            side = "SHORT"
        if not side:
            i += 1
            continue
        d = 1 if side == "LONG" else -1
        price = c["c"]
        ch15 = (price / closes[i - 15] - 1) * 100
        if side == "LONG":
            trend = price > e50[i] > e200[i] and e50[i] > e50[i - 10] and ch15 <= config.MAX_15M_MOVE
        else:
            trend = price < e50[i] < e200[i] and e50[i] < e50[i - 10] and ch15 >= -config.MAX_15M_MOVE
        b_now, b_2 = btc.get(c["t"]), btc.get(c["t"] - 120_000)
        if not trend or not b_now or not b_2:
            i += 1
            continue
        btc2 = (b_now["c"] / b_2["c"] - 1) * 100
        if (side == "LONG" and btc2 < -config.BTC_GUARD_PCT) or (side == "SHORT" and btc2 > config.BTC_GUARD_PCT):
            i += 1
            continue
        btc_move = (b_now["c"] - b_now["o"]) / b_now["o"] * 100
        if move * d - btc_move * d < config.BTC_ALPHA_MIN:
            i += 1
            continue
        start, peak = (c["l"], c["h"]) if side == "LONG" else (c["h"], c["l"])
        lv = calc_levels(side, start, peak, atr_pct(k[:i + 1]))
        entry, sl, tp = lv["limit"], lv["sl_price"], lv["tp_price"]
        nxt = k[i + 1]
        filled = nxt["l"] <= entry if side == "LONG" else nxt["h"] >= entry
        if not filled:
            i += 1
            continue
        be = False
        exit_p, kind, j_end = k[min(n - 1, i + 240)]["c"], "time", min(n - 1, i + 240)
        for j in range(i + 1, min(n, i + 241)):
            cj = k[j]
            if side == "LONG":
                if cj["l"] <= sl:
                    exit_p, kind, j_end = sl, ("be" if be else "sl"), j
                    break
                if cj["h"] >= tp:
                    exit_p, kind, j_end = tp, "tp", j
                    break
                if not be and cj["h"] >= entry * (1 + lv["sl_pct"] * config.BE_TRIGGER_X / 100):
                    sl, be = entry * (1 + config.BE_OFFSET_PCT / 100), True
            else:
                if cj["h"] >= sl:
                    exit_p, kind, j_end = sl, ("be" if be else "sl"), j
                    break
                if cj["l"] <= tp:
                    exit_p, kind, j_end = tp, "tp", j
                    break
                if not be and cj["l"] <= entry * (1 - lv["sl_pct"] * config.BE_TRIGGER_X / 100):
                    sl, be = entry * (1 - config.BE_OFFSET_PCT / 100), True
        pnl_pct = (exit_p - entry) / entry * 100 * d - (config.FEE_MAKER_PCT + config.FEE_TAKER_PCT)
        out.append({"symbol": sym, "side": side, "pnl": notional * pnl_pct / 100, "kind": kind})
        i = j_end + 1
    return out


async def run_backtest(api, symbols):
    syms = symbols[:config.BACKTEST_SYMBOLS]
    btc_list = await fetch_history(api, "BTCUSDT", config.BACKTEST_PAGES)
    btc = {c["t"]: c for c in btc_list}
    sem = asyncio.Semaphore(4)

    async def one(s):
        async with sem:
            try:
                k = await fetch_history(api, s, config.BACKTEST_PAGES)
            except Exception:  # noqa: BLE001
                return []
        return await asyncio.to_thread(simulate, s, k, btc)

    parts = await asyncio.gather(*[one(s) for s in syms])
    trades = [t for p in parts for t in p]
    wins = [t["pnl"] for t in trades if t["pnl"] > 0]
    losses = [t["pnl"] for t in trades if t["pnl"] <= 0]
    total = sum(t["pnl"] for t in trades)
    kinds = {k: sum(1 for t in trades if t["kind"] == k) for k in ("tp", "sl", "be", "time")}
    return {
        "symbols": len(syms), "hours": config.BACKTEST_PAGES * 1000 / 60, "trades": len(trades),
        "winrate": (len(wins) / len(trades) * 100) if trades else 0.0, "total": total,
        "avg": total / len(trades) if trades else 0.0,
        "pf": (sum(wins) / abs(sum(losses))) if losses and sum(losses) != 0 else float("inf") if wins else 0.0,
        "kinds": kinds,
    }
