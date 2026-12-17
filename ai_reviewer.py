"""Vision AI-аналитик на Google Gemini (google-genai, бесплатный тариф AI Studio).

Любой сбой (нет ключа, 429, таймаут, невалидный JSON) -> возвращаем None,
бот просто отправляет карточку без AI-блока.
"""
import asyncio
import json
import logging
import re
import time
from typing import Any, Dict, Optional

import config

try:
    from google import genai
    from google.genai import types
except Exception:  # пакет не установлен
    genai = None
    types = None

log = logging.getLogger("ai")

SYSTEM_PROMPT = (
    "Ты — жёсткий риск-менеджер проп-трейдинговой компании. Тебе показывают 1-минутный график "
    "криптофьючерса с сигналом импульсного входа (цена сигнала, Take-Profit, Stop-Loss, уровни 4H High/Low) "
    "и сводку рыночных метрик. Оцени: структуру свечей (длинные тени против сделки, перегретость, "
    "истощение импульса), близость уровней сопротивления/поддержки на пути к TP, чистоту импульса "
    "и риск того, что вход — это погоня за ценой на конце движения. Будь скептичен: лучше пропустить "
    "хороший сетап, чем взять плохой. Отвечай СТРОГО валидным JSON без markdown и пояснений вне JSON:\n"
    '{"score": <целое 1-10>, "verdict": "<2-3 предложения на русском: почему сетап сильный или в чём подвох>", '
    '"action": "APPROVE" | "CAUTION" | "REJECT"}'
)

_VALID_ACTIONS = {"APPROVE", "CAUTION", "REJECT"}


def build_summary(sig: Dict[str, Any], wick: Dict[str, Any], levels: Dict[str, Any], wall: Dict[str, Any], plan: Dict[str, Any]) -> str:
    side_txt = "LONG" if sig["side"] == "Buy" else "SHORT"
    lines = [
        f"Монета: {sig['symbol']}, направление: {side_txt}",
        f"Импульс за {config.IMPULSE_WINDOW_SEC}с: {sig['chg']:+.2f}%",
        f"Всплеск объёма: x{sig['ratio']:.1f} от среднего, ${sig['vol']:,.0f} за {config.IMPULSE_WINDOW_SEC}с",
        f"Агрессивная дельта: {sig['dir_share'] * 100:.0f}% в сторону сделки",
        f"BTC: {sig['btc_2m']:+.2f}% за 2 мин, {sig['btc_4s']:+.2f}% за 4с",
        f"Фандинг: {sig['funding'] * 100:+.4f}%",
        f"Откат от пика импульса: {wick['pullback_ratio'] * 100:.0f}% амплитуды (лимит {config.ANTI_WICK_MAX_PULLBACK * 100:.0f}%)",
    ]
    if levels.get("high") is not None:
        if levels["broke_out"]:
            lines.append(f"Цена уже пробила {levels['target_name']} (уровень на пути сделки)")
        else:
            lines.append(f"До {levels['target_name']}: {levels['target_dist_pct']:.2f}% (TP = {config.TP_PCT:.2f}%)")
        lines.append(f"До 4H High: {levels['dist_high_pct']:+.2f}%, до 4H Low: {-levels['dist_low_pct']:+.2f}%")
    if wall["has_wall"]:
        lines.append(
            f"СТАКАН: встречная плита ${wall['notional']:,.0f} на расстоянии {wall['dist_pct']:.2f}% (x{wall['ratio']:.1f} от среднего уровня)"
        )
    else:
        lines.append(f"Стакан: встречных плит в {config.WALL_RANGE_PCT}% нет (макс. x{wall['ratio']:.1f})")
    lines.append(f"План: вход {plan['entry']}, TP {plan['tp']} (+{config.TP_PCT}%), SL {plan['sl']} (-{config.SL_PCT}%)")
    return "\n".join(lines)


class AIReviewer:
    def __init__(self) -> None:
        self.client = None
        self._blocked_until = 0.0
        if config.AI_MODE != "gemini":
            return
        if config.GEMINI_API_KEY and genai is not None:
            try:
                self.client = genai.Client(api_key=config.GEMINI_API_KEY)
            except Exception as e:
                log.warning("Не удалось создать Gemini-клиент: %s", e)
        elif not config.GEMINI_API_KEY:
            log.info("GEMINI_API_KEY не задан — карточки без AI-блока")
        else:
            log.warning("Пакет google-genai не установлен — карточки без AI-блока")

    @property
    def enabled(self) -> bool:
        return self.client is not None

    @staticmethod
    def _parse(text: Optional[str]) -> Optional[Dict[str, Any]]:
        if not text:
            return None
        t = text.strip()
        t = re.sub(r"^```(?:json)?\s*|\s*```$", "", t, flags=re.IGNORECASE)
        try:
            data = json.loads(t)
        except json.JSONDecodeError:
            m = re.search(r"\{.*\}", t, flags=re.DOTALL)
            if not m:
                return None
            try:
                data = json.loads(m.group(0))
            except json.JSONDecodeError:
                return None
        if isinstance(data, list) and data:
            data = data[0]
        if not isinstance(data, dict):
            return None
        try:
            score = int(round(float(data.get("score"))))
        except (TypeError, ValueError):
            return None
        action = str(data.get("action", "")).upper().strip()
        if action not in _VALID_ACTIONS:
            action = "CAUTION"
        return {
            "score": max(1, min(10, score)),
            "verdict": str(data.get("verdict", "")).strip(),
            "action": action,
        }

    @staticmethod
    def _gen_config(use_thinking: bool):
        """Конфиг запроса. Для Gemini 3.x/4 просим LOW-thinking: быстрее и не съедает лимит токенов."""
        kwargs: Dict[str, Any] = dict(
            system_instruction=SYSTEM_PROMPT,
            response_mime_type="application/json",
            temperature=0.2,
            max_output_tokens=config.AI_MAX_OUTPUT_TOKENS,
        )
        if use_thinking:
            try:
                kwargs["thinking_config"] = types.ThinkingConfig(thinking_level="LOW")
            except Exception:  # старая версия google-genai без thinking_level
                pass
        return types.GenerateContentConfig(**kwargs)

    async def review(self, img_bytes: bytes, summary: str) -> Optional[Dict[str, Any]]:
        if not self.client or types is None:
            return None
        if time.time() < self._blocked_until:
            return None

        contents = [
            types.Part.from_bytes(data=img_bytes, mime_type="image/png"),
            "Сводка метрик сигнала:\n" + summary,
        ]
        deadline = time.time() + config.AI_TOTAL_BUDGET_SEC  # запоздавший сигнал бесполезен — карточку не задерживаем
        for model in config.GEMINI_MODELS:
            use_thinking = True
            overload_retries = 1
            while True:
                left = deadline - time.time()
                if left < 3:
                    log.warning("AI: бюджет времени %dс исчерпан, карточка без AI", config.AI_TOTAL_BUDGET_SEC)
                    self._blocked_until = time.time() + config.AI_BACKOFF_SEC
                    return None
                try:
                    resp = await asyncio.wait_for(
                        self.client.aio.models.generate_content(
                            model=model, contents=contents, config=self._gen_config(use_thinking),
                        ),
                        timeout=min(config.AI_TIMEOUT_SEC, left),
                    )
                    data = self._parse(getattr(resp, "text", None))
                    if data:
                        data["model"] = model
                        return data
                    log.warning("AI (%s): не удалось разобрать ответ", model)
                    break
                except asyncio.TimeoutError:
                    log.warning("AI (%s): таймаут", model)
                    break
                except Exception as e:
                    msg = str(e)
                    up = msg.upper()
                    if use_thinking and "thinking" in msg.lower():
                        log.info("AI (%s): thinking_level не принят, повтор без него", model)
                        use_thinking = False
                        continue
                    if ("503" in msg or "UNAVAILABLE" in up or "OVERLOADED" in up) and overload_retries > 0:
                        overload_retries -= 1
                        log.warning("AI (%s): перегрузка 503, повтор через 1.5с", model)
                        await asyncio.sleep(1.5)
                        continue
                    if "429" in msg or "RESOURCE_EXHAUSTED" in up:
                        log.warning("AI (%s): лимит тарифа (429)", model)
                    else:
                        log.warning("AI (%s): %s", model, msg[:200])
                    break
        # все модели не ответили — не долбим API какое-то время
        self._blocked_until = time.time() + config.AI_BACKOFF_SEC
        return None
