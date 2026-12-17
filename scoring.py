"""Детерминированный скоринг сигнала (замена AI): 0 внешних вызовов, результат мгновенный.

Максимум 10 баллов:
  запас хода до 4H уровня .... 0–3
  откат от пика импульса ..... 0–2
  чистота агрессивной дельты . 0–2
  сила vs BTC + попутный BTC . 0–2
  стакан без встречной плиты . 0–1
  штраф за перегретый фандинг  −1
Вердикт: >= SCORE_APPROVE_MIN -> APPROVE, < SCORE_CAUTION_MIN -> REJECT, иначе CAUTION.
Результат совместим с форматом AI-отзыва: {score, verdict, action, model}.
"""
from typing import Any, Dict, List

import config


def score_signal(sig: Dict[str, Any], wick: Dict[str, Any], levels: Dict[str, Any], wall: Dict[str, Any]) -> Dict[str, Any]:
    buy = sig["side"] == "Buy"
    pts = 0
    good: List[str] = []
    bad: List[str] = []

    # 1) запас хода до ближайшего 4H уровня на пути сделки (0–3)
    if levels.get("high") is None:
        pts += 1
    elif levels["broke_out"]:
        pts += 3
        good.append(f"пробой {levels['target_name']}")
    else:
        d = levels["target_dist_pct"]
        if d >= config.TP_PCT * 1.5:
            pts += 3
            good.append(f"до {levels['target_name']} {d:.2f}% — запас большой")
        elif d >= config.LEVEL_MIN_ROOM_PCT:
            pts += 2
            good.append(f"до {levels['target_name']} {d:.2f}%")
        elif d >= 0.5:
            pts += 1
            bad.append(f"до {levels['target_name']} всего {d:.2f}%")
        else:
            bad.append(f"упор в {levels['target_name']} ({d:.2f}%)")

    # 2) откат от пика импульса (0–2)
    pb = wick["pullback_ratio"]
    if pb <= 0.10:
        pts += 2
        good.append(f"откат {pb * 100:.0f}% — импульс чистый")
    elif pb <= config.ANTI_WICK_MAX_PULLBACK:
        pts += 1
    else:
        bad.append(f"откат {pb * 100:.0f}% — тень против входа")

    # 3) агрессивная дельта (0–2)
    ds = sig["dir_share"]
    if ds >= 0.90:
        pts += 2
        good.append(f"дельта {ds * 100:.0f}%")
    elif ds >= 0.80:
        pts += 1
    else:
        bad.append(f"дельта всего {ds * 100:.0f}%")

    # 4) сила относительно BTC (0–1) и попутный BTC за 2 мин (0–1)
    rel = (sig["chg"] - sig["btc_4s"]) if buy else (sig["btc_4s"] - sig["chg"])
    if rel >= 2 * config.REL_STRENGTH_PCT:
        pts += 1
        good.append(f"обгоняет BTC на {rel:.2f}%")
    btc_dir = sig["btc_2m"] if buy else -sig["btc_2m"]
    if btc_dir >= 0:
        pts += 1
    else:
        bad.append(f"BTC против сделки ({sig['btc_2m']:+.2f}% за 2м)")

    # 5) стакан (0–1)
    if wall["has_wall"]:
        bad.append(f"встречная плита ${wall['notional'] / 1000:.0f}k на {wall['dist_pct']:.2f}%")
    else:
        pts += 1

    # штраф за переполненный фандинг в сторону сделки
    fr = sig["funding"]
    if (buy and fr > config.FUNDING_WARN) or (not buy and fr < -config.FUNDING_WARN):
        pts -= 1
        bad.append(f"фандинг {fr * 100:+.3f}% — толпа в ту же сторону")

    score = max(1, min(10, pts))
    if score >= config.SCORE_APPROVE_MIN:
        action = "APPROVE"
    elif score < config.SCORE_CAUTION_MIN:
        action = "REJECT"
    else:
        action = "CAUTION"

    parts = (bad[:3] if action != "APPROVE" else good[:3]) or (good[:2] or bad[:2])
    verdict = "; ".join(parts) if parts else "без выраженных плюсов и минусов"
    return {"score": score, "verdict": verdict, "action": action, "model": "score"}
