# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 3, 13)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/AntiLogin/MetaBanner.jpeg
# pallet = #32537e

import asyncio
import logging
import re
import time
from datetime import datetime

from telethon.tl.functions.messages import EditForumTopicRequest
from telethon.tl.types import Message

from telethon.tl.types import InputRichMessageHTML
from telethon.tl import types as _topic_types, functions as _topic_functions
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

TELEGRAM_SERVICE_ID = 777000
CODE_RE = re.compile(r"(?<![0-9])([0-9]{6})(?![0-9])")

TOPIC_ICON = 5386654279341747455


async def _retry_topic_send(send, refresh):
    try:
        return await send()
    except Exception:
        await refresh()
        return await send()


async def _apply_topic_icon(client, peer, topic, icon_id):
    if getattr(topic, "icon_emoji_id", None) == icon_id:
        return
    try:
        await client(EditForumTopicRequest(peer=peer, topic_id=topic.id, icon_emoji_id=icon_id))
    except Exception:
        pass


TOPIC_VIDEO_URL = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Assets/ExecuteForge.mp4"


async def _topic_video(client, peer):
    import asyncio
    import time
    from urllib.request import urlopen

    def download():
        with urlopen(TOPIC_VIDEO_URL, timeout=12) as response:
            data = response.read(2_000_001)
        if len(data) > 2_000_000 or data[4:8] != b"ftyp":
            raise ValueError("Invalid topic video")
        return data

    if not hasattr(client, "_ef_video_lock"):
        client._ef_video_lock = asyncio.Lock()
    async with client._ef_video_lock:
        until, video = getattr(client, "_ef_topic_video", (0, None))
        if time.monotonic() < until:
            return video
        data = await asyncio.to_thread(download)
        media = _topic_types.InputMediaUploadedDocument(
            file=await client.upload_file(data, file_name="ExecuteForge.mp4"),
            mime_type="video/mp4",
            nosound_video=True,
            attributes=[
                _topic_types.DocumentAttributeVideo(
                    duration=3.75, w=1920, h=1080, supports_streaming=True, nosound=True,
                ),
                _topic_types.DocumentAttributeFilename("ExecuteForge.mp4"),
            ],
        )
        result = await client(_topic_functions.messages.UploadMediaRequest(peer, media))
        doc = result.document
        video = _topic_types.InputDocument(doc.id, doc.access_hash, doc.file_reference)
        client._ef_topic_video = (time.monotonic() + 900, video)
        return video


async def _send_rich_topic(client, chat_id, topic_id, text, with_video=False, silent=None):
    peer = await client.get_input_entity(chat_id)
    plain, entities = await client._parse_message_text(text, "html")
    markup = _rich_html(text)
    files = None
    if with_video:
        try:
            video = await _topic_video(client, peer)
            files = [_topic_types.InputRichFileDocument("dintro", video)]
            markup = '<video src="tg://video?id=dintro"></video>' + markup
        except Exception as exc:
            if getattr(exc, "seconds", None):
                raise
            logger.warning("Topic video unavailable: %s", type(exc).__name__)
    request = _topic_functions.messages.SendMessageRequest(
        peer=peer, message=plain, entities=entities, no_webpage=True, silent=silent,
        reply_to=_topic_types.InputReplyToMessage(topic_id),
        rich_message=_topic_types.InputRichMessageHTML(markup, files=files, noautolink=True),
    )
    try:
        return await client(request)
    except Exception as exc:
        if not files or type(exc).__name__ not in {
            "FileReferenceExpiredError", "FileReferenceInvalidError",
            "MediaInvalidError", "VideoContentTypeInvalidError", "DocumentInvalidError",
        }:
            raise
        client._ef_topic_video = (0, None)
        logger.warning("Topic video rejected: %s", type(exc).__name__)
        request.rich_message = _topic_types.InputRichMessageHTML(_rich_html(text), noautolink=True)
        return await client(request)

def _rich_html(text):
    heading, separator, body = text.partition("\n")
    if heading.strip() and "<" not in heading:
        heading = f"<b>{heading.strip()}</b>"
        text = heading + separator + body
    if not re.search(r"<(?:blockquote|pre|tg-|table|h[1-6])", text, re.I):
        if body.strip() and re.fullmatch(r"<b>[^<>]+</b>", heading):
            text = f"{heading}<blockquote>{body.strip()}</blockquote>"
    parts = re.split(r"(<pre\b[^>]*>.*?</pre\s*>)", text, flags=re.I | re.S)
    for index in range(0, len(parts), 2):
        part = re.sub(r"(?:\r?\n[ \t]*|<br\s*/?>)+", "<br>", parts[index], flags=re.I)
        parts[index] = re.sub(r"^<br>|<br>$|(?<=</blockquote>)<br>|<br>(?=<blockquote\b)", "", part, flags=re.I)
    return "".join(parts)


@loader.tds
class AntiLogin(loader.Module):
    """Forwards Telegram login codes to a trusted contact to invalidate them"""

    strings = {
        "name": "AntiLogin",
        "panel": (
            "<blockquote><b>AntiLogin</b></blockquote>\n"
            "<blockquote>Status: <b>{status}</b>\n"
            "Trusted contact: {contact}\n"
            "Codes intercepted: <b>{intercepted}</b>\n"
            "Last code: <b>{last}</b>\n"
            "Version: <b>{version}</b></blockquote>\n"
            "<blockquote expandable>How it works: when Telegram sends a login code to this account, AntiLogin forwards only the 5 digits to the trusted contact. Sharing the code from this account instantly invalidates it, so a stolen session cannot finish signing in and you get an Incomplete login attempt alert instead.</blockquote>"
        ),
        "status_active": "Active",
        "status_disabled": "Disabled",
        "contact_none": "<b>not set</b>",
        "btn_enable": "Enable in this PM",
        "btn_disable": "Disable",
        "btn_test": "Test forward",
        "btn_close": "Close",
        "stats_never": "never",
        "no_target": "Set a trusted contact first",
        "test_sent": "Test code sent",
        "test_failed": "Send failed: {error}",
        "btn_back": "Back",
        "test_sent_screen": (
            "<blockquote><b>Test code sent</b>\n"
            "To: {contact}\n"
            "Code: <code>00000</code>\n"
            "Check the trusted PM: if the code arrived, the whole chain works.</blockquote>"
        ),
        "test_failed_screen": (
            "<blockquote><b>Test send failed</b>\n"
            "Error: <code>{error}</code></blockquote>"
        ),
        "pm_only": "Open this panel in a PM with the trusted person",
        "reloaded": (
            "<blockquote><b>AntiLogin reloaded</b></blockquote>\n"
            "<blockquote>Version: <b>{version}</b>\n"
            "Status: <b>{status}</b>\n"
            "Trusted contact: {contact}\n"
            "Everything works</blockquote>"
        ),
        "greeting": (
            "<blockquote><b>AntiLogin is ready</b></blockquote>\n"
            "<blockquote>Version: <b>{version}</b>\n"
            "Status: <b>{status}</b>\n"
            "Trusted contact: {contact}\n"
            "Use <code>{prefix}al</code> to open the control panel.\n"
            "Everything works</blockquote>"
        ),
        "log_code_sent": (
            "<blockquote><b>Login code intercepted</b></blockquote>\n"
            "<blockquote>Forwarded to: <a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code>\n"
            "The code is now invalidated</blockquote>"
        ),
        "log_code_failed": (
            "<blockquote><b>Login code intercepted</b></blockquote>\n"
            "<blockquote>Forward to <code>{uid}</code> failed: <code>{error}</code></blockquote>"
        ),
        "log_trusted_set": (
            "<blockquote><b>Trusted contact updated</b></blockquote>\n"
            "<blockquote>Login codes will be forwarded to <a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code></blockquote>"
        ),
        "log_disabled": (
            "<blockquote><b>AntiLogin disabled</b></blockquote>\n"
            "<blockquote>Login codes will not be forwarded</blockquote>"
        ),
        "log_test": (
            "<blockquote><b>AntiLogin test</b></blockquote>\n"
            "<blockquote>Test code forwarded to <a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code></blockquote>"
        ),
    }

    strings_ru = {
        "panel": (
            "<blockquote><b>AntiLogin</b></blockquote>\n"
            "<blockquote>Статус: <b>{status}</b>\n"
            "Доверенный контакт: {contact}\n"
            "Перехвачено кодов: <b>{intercepted}</b>\n"
            "Последний код: <b>{last}</b>\n"
            "Версия: <b>{version}</b></blockquote>\n"
            "<blockquote expandable>Как это работает: когда Telegram присылает код входа на этот аккаунт, AntiLogin пересылает только 5 цифр доверенному контакту. Отправка кода с этого аккаунта мгновенно инвалидирует его, поэтому украденная сессия не может завершить вход, а ты получаешь уведомление о заблокированной попытке.</blockquote>"
        ),
        "status_active": "Активен",
        "status_disabled": "Выключен",
        "contact_none": "<b>не задан</b>",
        "btn_enable": "Включить в этой личке",
        "btn_disable": "Выключить",
        "btn_test": "Тест пересылки",
        "btn_close": "Закрыть",
        "stats_never": "никогда",
        "no_target": "Сначала задай доверенный контакт",
        "test_sent": "Тестовый код отправлен",
        "test_failed": "Ошибка отправки: {error}",
        "btn_back": "Назад",
        "test_sent_screen": (
            "<blockquote><b>Тестовый код отправлен</b>\n"
            "Кому: {contact}\n"
            "Код: <code>00000</code>\n"
            "Проверь личку доверенного: если код дошёл, вся цепочка работает.</blockquote>"
        ),
        "test_failed_screen": (
            "<blockquote><b>Тест не отправлен</b>\n"
            "Ошибка: <code>{error}</code></blockquote>"
        ),
        "pm_only": "Открой эту панель в личке с доверенным человеком",
        "reloaded": (
            "<blockquote><b>AntiLogin перезагружен</b></blockquote>\n"
            "<blockquote>Версия: <b>{version}</b>\n"
            "Статус: <b>{status}</b>\n"
            "Доверенный контакт: {contact}\n"
            "Всё работает</blockquote>"
        ),
        "greeting": (
            "<blockquote><b>AntiLogin готов к работе</b></blockquote>\n"
            "<blockquote>Версия: <b>{version}</b>\n"
            "Статус: <b>{status}</b>\n"
            "Доверенный контакт: {contact}\n"
            "Используй <code>{prefix}al</code> для открытия панели управления.\n"
            "Всё работает</blockquote>"
        ),
        "log_code_sent": (
            "<blockquote><b>Перехвачен код входа</b></blockquote>\n"
            "<blockquote>Переслан: <a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code>\n"
            "Код инвалидирован</blockquote>"
        ),
        "log_code_failed": (
            "<blockquote><b>Перехвачен код входа</b></blockquote>\n"
            "<blockquote>Не удалось переслать <code>{uid}</code>: <code>{error}</code></blockquote>"
        ),
        "log_trusted_set": (
            "<blockquote><b>Доверенный контакт обновлён</b></blockquote>\n"
            "<blockquote>Коды входа будут пересылаться пользователю <a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code></blockquote>"
        ),
        "log_disabled": (
            "<blockquote><b>AntiLogin выключен</b></blockquote>\n"
            "<blockquote>Коды входа не будут пересылаться</blockquote>"
        ),
        "log_test": (
            "<blockquote><b>Тест AntiLogin</b></blockquote>\n"
            "<blockquote>Тестовый код переслан пользователю <a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code></blockquote>"
        ),
    }

    def __init__(self):
        self._topic = None
        self._asset_channel = None
        self._name_cache = {}

    async def client_ready(self, client, db):
        self._client = client
        self._db = db
        self._asset_channel = db.get("feroku.forums", "channel_id", None) or db.get("heroku.forums", "channel_id", None)
        if not self._asset_channel:
            logger.warning("[AntiLogin] forum channel_id not found in DB, module works without topic logs")
            return
        try:
            self._topic = await utils.asset_forum_topic(
                self._client,
                self._db,
                self._asset_channel,
                "AntiLogin",
                description="AntiLogin debug log: login code forwarding events.",
                icon_emoji_id=TOPIC_ICON,
            )
            await _apply_topic_icon(self._client, self._asset_channel, self._topic, TOPIC_ICON)
        except Exception as e:
            logger.error("[AntiLogin] Failed to create/get forum topic: %s", e)
            return

        chat_id = int(f"-100{self._asset_channel}")
        greeting_key = f"antilogin_greeted_{self._asset_channel}_{self._topic.id}"
        already_greeted = self.get(greeting_key, False)
        values = {
            "version": ".".join(map(str, __version__)),
            "status": await self._status_text(),
            "contact": await self._contact_text(),
            "prefix": self.get_prefix(),
        }
        if already_greeted:
            await self._send_lifecycle(chat_id, self.strings["reloaded"].format(**values))
        else:
            if await self._send_lifecycle(chat_id, self.strings["greeting"].format(**values)):
                self.set(greeting_key, True)

    def _target(self):
        return self.get("target", None)

    def _stats(self):
        return dict(self.get("stats", {}) or {})

    def _bump_stats(self):
        st = self._stats()
        st["intercepted"] = int(st.get("intercepted", 0)) + 1
        st["last_ts"] = time.time()
        self.set("stats", st)

    def _last_text(self) -> str:
        ts = self._stats().get("last_ts")
        if not ts:
            return self.strings["stats_never"]
        return datetime.fromtimestamp(ts).strftime("%d.%m.%Y %H:%M:%S")

    async def _status_text(self):
        return self.strings["status_active"] if self._target() else self.strings["status_disabled"]

    async def _resolve_name(self, uid: int) -> str:
        cached = self._name_cache.get(uid)
        if cached:
            return cached
        name = str(uid)
        try:
            entity = await self._client.get_entity(uid)
            first = getattr(entity, "first_name", None) or ""
            last = getattr(entity, "last_name", None) or ""
            name = f"{first} {last}".strip() or getattr(entity, "title", None) or name
        except Exception as e:
            logger.error("[AntiLogin] Failed to resolve user %s: %s", uid, e)
        if len(self._name_cache) > 500:
            self._name_cache.clear()
        self._name_cache[uid] = name
        return name

    async def _contact_text(self) -> str:
        uid = self._target()
        if not uid:
            return self.strings["contact_none"]
        name = await self._resolve_name(uid)
        return f"<a href='tg://user?id={uid}'>{utils.escape_html(name)}</a> <code>{uid}</code>"

    def _panel_markup(self):
        toggle = {
            "text": self.strings["btn_disable"] if self._target() else self.strings["btn_enable"],
            "callback": self._cb_toggle,
            "style": "danger" if self._target() else "success",
        }
        test = {"text": self.strings["btn_test"], "callback": self._cb_test, "style": "primary"}
        close = {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}
        return [[toggle], [test, close]]

    async def _panel_text(self):
        return self.strings["panel"].format(
            status=await self._status_text(),
            contact=await self._contact_text(),
            intercepted=self._stats().get("intercepted", 0),
            last=self._last_text(),
            version=".".join(map(str, __version__)),
        )

    @loader.command(
        ru_doc="Панель AntiLogin: пересылка кодов входа доверенному контакту",
        en_doc="AntiLogin panel: forward login codes to a trusted contact",
    )
    async def al(self, message: Message):
        """AntiLogin panel: forward login codes to a trusted contact"""
        await self._form_rich(
            text=await self._panel_text(),
            message=message,
            reply_markup=self._panel_markup(),
        )

    async def _cb_toggle(self, call: InlineCall):
        if self._target():
            self.set("target", None)
            await self._send_log(self.strings["log_disabled"])
        else:
            chat = (getattr(call, "form", None) or {}).get("chat")
            if not chat or int(chat) <= 0:
                return await call.answer(self.strings["pm_only"], show_alert=True)
            uid = int(chat)
            self.set("target", uid)
            name = await self._resolve_name(uid)
            await self._send_log(self.strings["log_trusted_set"].format(name=utils.escape_html(name), uid=uid))
        await self._edit_rich(call, text=await self._panel_text(), reply_markup=self._panel_markup())

    def _back_markup(self):
        return [[{"text": self.strings["btn_back"], "callback": self._cb_back, "style": "primary"}]]

    async def _cb_back(self, call: InlineCall):
        await self._edit_rich(call, text=await self._panel_text(), reply_markup=self._panel_markup())

    async def _cb_test(self, call: InlineCall):
        uid = self._target()
        if not uid:
            return await call.answer(self.strings["no_target"], show_alert=True)
        try:
            await self._client.send_message(uid, "00000")
        except Exception as e:
            return await self._edit_rich(
                call,
                text=self.strings["test_failed_screen"].format(error=utils.escape_html(str(e)[:100])),
                reply_markup=self._back_markup(),
            )
        name = await self._resolve_name(uid)
        await self._send_log(self.strings["log_test"].format(name=utils.escape_html(name), uid=uid))
        await self._edit_rich(
            call,
            text=self.strings["test_sent_screen"].format(contact=await self._contact_text()),
            reply_markup=self._back_markup(),
        )

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    async def _refresh_topic(self):
        self._topic = await utils.asset_forum_topic(
            self._client,
            self._db,
            self._asset_channel,
            "AntiLogin",
            description="AntiLogin debug log: login code forwarding events.",
            icon_emoji_id=TOPIC_ICON,
        )
        await _apply_topic_icon(self._client, self._asset_channel, self._topic, TOPIC_ICON)

    async def _send_lifecycle(self, chat_id, text):
        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, chat_id, self._topic.id, text, with_video=True),
                self._refresh_topic,
            )
        except Exception as exc:
            logger.warning("Topic notification failed: %s", type(exc).__name__)
        else:
            return True

    async def _send_log(self, text: str):
        if not self._topic or not self._asset_channel:
            return
        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, int(f"-100{self._asset_channel}"), self._topic.id, text),
                self._refresh_topic,
            )
        except Exception as e:
            logger.error("[AntiLogin] Failed to send log to topic: %s", e)

    @loader.watcher()
    async def watcher(self, message: Message):
        try:
            if not isinstance(message, Message) or getattr(message, "out", False):
                return
            if getattr(message, "sender_id", None) != TELEGRAM_SERVICE_ID:
                return
            target = self._target()
            if not target:
                return
            text = getattr(message, "raw_text", None) or ""
            m = CODE_RE.search(text)
            if not m:
                return
            code = m.group(1)
            try:
                await self._client.send_message(target, code)
            except Exception as e:
                logger.error("[AntiLogin] Failed to forward login code: %s", e)
                try:
                    await asyncio.sleep(2)
                    await self._client.send_message(target, code)
                except Exception as e2:
                    logger.error("[AntiLogin] Retry failed to forward login code: %s", e2)
                    await self._send_log(self.strings["log_code_failed"].format(
                        uid=target, error=utils.escape_html(str(e2)[:200])))
                    return
            self._bump_stats()
            name = await self._resolve_name(target)
            await self._send_log(self.strings["log_code_sent"].format(
                name=utils.escape_html(name), uid=target))
        except Exception as e:
            logger.error("[AntiLogin] Watcher error: %s", e)

    @staticmethod
    def _rich_message(text):
        return InputRichMessageHTML(_rich_html(text), noautolink=True)

    async def _form_rich(self, *, text, **kwargs):
        rows = kwargs.pop("reply_markup", [])
        rich = self._rich_message(text)
        if hasattr(self.inline, "_rich_controls") and not getattr(rich, "files", None):
            return await self.inline.form(
                text=text, rich_message=rich.html, rich_controls=True, reply_markup=rows, **kwargs,
            )
        form = await self.inline.form(text=text, rich_message=rich, reply_markup=rows, **kwargs)
        if form:
            await self._edit_rich(form, text, reply_markup=rows)
        return form

    async def _edit_rich(self, call, text, **kwargs):
        manager = self.inline
        unit = manager._units.get(call.unit_id)
        if unit is None:
            return False
        rows = [[dict(button) for button in row] for row in manager._normalize_markup(kwargs.get("reply_markup") or [])]
        if manager._prepare_buttons(rows) is None:
            raise ValueError("Invalid button markup")
        controls = []
        for row in rows:
            buttons = []
            for button in row:
                if "callback" in button:
                    kind, key, value = "callback_data", "data", button["_callback_data"]
                elif "input" in button:
                    kind, key, value = "switch_inline_query_current_chat", "query", button["_switch_query"] + " "
                elif "url" in button:
                    kind, key, value = "url", "url", button["url"]
                else:
                    raise ValueError("Unsupported button")
                style = button.get("style")
                style_attr = f' style="{style}"' if style in {"primary", "success", "danger"} else ""
                buttons.append(
                    f'<tg-button type="{kind}"{style_attr} {key}="{escape_attribute(str(value), quote=True)}">'
                    f'{escape_attribute(str(button["text"]))}</tg-button>'
                )
            for offset in range(0, len(buttons), 8):
                controls.append('<tg-button-row align="center">' + "".join(buttons[offset:offset + 8]) + "</tg-button-row>")
        rich = InputRichMessageHTML(self._rich_message(text).html + "".join(controls), noautolink=True)
        inline_id = unit.get("inline_message_id") or call.inline_message_id
        if isinstance(inline_id, str):
            message_id, peer, dc_id, access_hash = telethon_utils.resolve_inline_message_id(inline_id)
            if isinstance(peer, rich_types.PeerUser):
                owner_id = peer.user_id
            elif isinstance(peer, rich_types.PeerChannel):
                owner_id = peer.channel_id
            elif isinstance(peer, rich_types.PeerChat):
                owner_id = peer.chat_id
            else:
                raise ValueError("Invalid inline message peer")
            inline_id = rich_types.InputBotInlineMessageID64(dc_id, owner_id, message_id, access_hash)
        bot = manager._bot_client
        request = EditInlineBotMessageRequest(
            id=inline_id, message=self.strings["name"], no_webpage=True,
            rich_message=rich,
        )
        if inline_id.dc_id == bot.session.dc_id:
            await bot(request)
        else:
            sender = await bot._borrow_exported_sender(inline_id.dc_id)
            try:
                await bot._call(sender, request)
            finally:
                await bot._return_exported_sender(sender)
        for old_row in manager._normalize_markup(unit.get("buttons") or []):
            for old_button in old_row:
                callback_data = old_button.get("_callback_data")
                if callback_data:
                    manager._custom_map.pop(callback_data, None)
        unit["buttons"] = rows
        return call
