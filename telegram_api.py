"""Минимальный асинхронный клиент Telegram Bot API (long polling)."""
import json
import logging

import aiohttp

log = logging.getLogger("tg")

MAIN_KEYBOARD = {
    "keyboard": [
        [{"text": "Статус"}, {"text": "Статистика"}],
        [{"text": "Мои сделки"}, {"text": "Бэктест"}],
        [{"text": "Подключить авто-торговлю"}, {"text": "Отключить авто-торговлю"}],
        [{"text": "Включить live trading"}, {"text": "Выключить live trading"}],
        [{"text": "Я вышел"}, {"text": "Сброс"}],
        [{"text": "Экспорт"}],
    ],
    "resize_keyboard": True,
    "is_persistent": True,
}

COMMANDS = [
    ("status", "Статус бота"), ("stats", "Статистика сделок"), ("trades", "Мои сделки"),
    ("backtest", "Бэктест (приближённый)"), ("auto_on", "Включить авто-торговлю"),
    ("auto_off", "Выключить авто-торговлю"), ("live_on", "Включить live trading"),
    ("live_off", "Выключить live trading (DEMO)"), ("exited", "Я вышел из сделки вручную"),
    ("unlock", "Снять Kill-Switch"), ("export", "Выгрузить сделки (CSV + state.json)"), ("reset", "Сброс PnL и Kill-Switch"),
]


class Telegram:
    def __init__(self, token, chat_id):
        self.chat_id = str(chat_id) if chat_id else ""
        self.base = f"https://api.telegram.org/bot{token}"
        self.session = None

    async def start(self):
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=45))

    async def close(self):
        if self.session:
            await self.session.close()

    async def _post(self, method, data=None, form=None):
        try:
            if form is not None:
                async with self.session.post(f"{self.base}/{method}", data=form) as r:
                    js = await r.json()
            else:
                async with self.session.post(f"{self.base}/{method}", json=data or {}) as r:
                    js = await r.json()
        except Exception as e:  # noqa: BLE001
            log.warning("TG %s: %s", method, e)
            return None
        if not js.get("ok"):
            log.warning("TG %s: %s", method, js.get("description"))
            return None
        return js.get("result")

    async def send(self, text, markup=None, chat_id=None, reply_to=None):
        chat = chat_id or self.chat_id
        if not chat:
            return None
        chunks = [text[i:i + 3900] for i in range(0, len(text), 3900)] or [""]
        res = None
        for i, ch in enumerate(chunks):
            data = {"chat_id": chat, "text": ch, "parse_mode": "HTML", "disable_web_page_preview": True}
            if markup and i == len(chunks) - 1:
                data["reply_markup"] = markup
            if reply_to and i == 0:
                data["reply_parameters"] = {"message_id": reply_to, "allow_sending_without_reply": True}
            res = await self._post("sendMessage", data)
        return res

    async def send_photo(self, png: bytes, caption, markup=None):
        if len(caption) > 1000:  # лимит подписи 1024
            res = await self.send_photo(png, caption[:200].split("\n")[0], None)
            await self.send(caption, markup)
            return res
        form = aiohttp.FormData()
        form.add_field("chat_id", self.chat_id)
        form.add_field("caption", caption)
        form.add_field("parse_mode", "HTML")
        if markup:
            form.add_field("reply_markup", json.dumps(markup))
        form.add_field("photo", png, filename="chart.png", content_type="image/png")
        res = await self._post("sendPhoto", form=form)
        if res is None:
            res = await self.send(caption, markup)
        return res

    async def edit_text(self, chat_id, message_id, text, markup=None):
        """Редактирование текста карточки; markup=None снимает кнопки."""
        return await self._post("editMessageText", {
            "chat_id": chat_id, "message_id": message_id, "text": text[:4096], "parse_mode": "HTML",
            "disable_web_page_preview": True, "reply_markup": markup or {"inline_keyboard": []}})

    async def edit_caption(self, chat_id, message_id, caption, markup=None):
        return await self._post("editMessageCaption", {
            "chat_id": chat_id, "message_id": message_id, "caption": caption[:1024], "parse_mode": "HTML",
            "reply_markup": markup or {"inline_keyboard": []}})

    async def send_document(self, data: bytes, filename, caption=""):
        form = aiohttp.FormData()
        form.add_field("chat_id", self.chat_id)
        if caption:
            form.add_field("caption", caption[:1000])
        form.add_field("document", data, filename=filename, content_type="application/octet-stream")
        return await self._post("sendDocument", form=form)

    async def answer_cb(self, cb_id, text="", alert=False):
        return await self._post("answerCallbackQuery", {"callback_query_id": cb_id, "text": text, "show_alert": alert})

    async def edit_markup(self, chat_id, message_id, markup=None):
        return await self._post("editMessageReplyMarkup", {
            "chat_id": chat_id, "message_id": message_id, "reply_markup": markup or {"inline_keyboard": []}})

    async def set_commands(self):
        return await self._post("setMyCommands", {"commands": [
            {"command": c, "description": d} for c, d in COMMANDS]})

    async def updates(self, offset):
        data = {"timeout": 25, "allowed_updates": ["message", "callback_query"]}
        if offset is not None:
            data["offset"] = offset
        return await self._post("getUpdates", data)
