# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 1, 7)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/MiniAppDumper/MetaBanner.jpeg
# pallet = #354070

import logging

from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.types import Message, User

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

MAX_BUTTONS = 15
DEFAULT_SCAN_LIMIT = 30


async def _answer_ui(message, text):
    markup = _rich_html(text)
    if "<" not in markup:
        markup = f"<b>{markup}</b>"
    if getattr(message, "inline_manager", None) is not None:
        return await message.edit(rich_html=markup)
    return await utils.answer(message, text, rich_message=markup)


def _rich_html(text):
    import re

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
class MiniAppDumper(loader.Module):
    """Dump direct Mini App URLs and bot IDs from bot chats and button messages"""

    strings = {
        "name": "MiniAppDumper",
        "not_bot": (
            "<blockquote><b>MiniAppDumper</b>\n"
            "Works only in a PM with a bot or as a reply to a bot's message with buttons</blockquote>"
        ),
        "no_apps": (
            "<blockquote><b>MiniAppDumper</b> | {bot}</blockquote>\n"
            "<blockquote>ID: <code>{uid}</code></blockquote>\n"
            "<blockquote>No mini apps found: no menu app and no buttons in the last {scan} messages</blockquote>"
        ),
        "result": (
            "<blockquote><b>MiniAppDumper</b> | {bot}</blockquote>\n"
            "<blockquote>ID: <code>{uid}</code></blockquote>\n"
            "{sections}"
        ),
        "sec_menu": "<blockquote><b>Menu app:</b> {title}\n{url}</blockquote>\n",
        "sec_buttons": "<blockquote><b>Buttons ({count}):</b>\n{items}</blockquote>",
        "btn_close": "Close",
        "loading": (
            "<blockquote><b>MiniAppDumper</b>\n"
            "Fetching data...</blockquote>"
        ),
        "cfg_scan_limit": "Maximum number of recent messages to scan for buttons",
    }

    strings_ru = {
        "not_bot": (
            "<blockquote><b>MiniAppDumper</b>\n"
            "Работает только в ЛС с ботом или реплаем на сообщение бота с кнопками</blockquote>"
        ),
        "no_apps": (
            "<blockquote><b>MiniAppDumper</b> | {bot}</blockquote>\n"
            "<blockquote>ID: <code>{uid}</code></blockquote>\n"
            "<blockquote>Миниаппы не найдены: ни меню-аппа, ни кнопок в последних {scan} сообщениях</blockquote>"
        ),
        "result": (
            "<blockquote><b>MiniAppDumper</b> | {bot}</blockquote>\n"
            "<blockquote>ID: <code>{uid}</code></blockquote>\n"
            "{sections}"
        ),
        "sec_menu": "<blockquote><b>Меню-апп:</b> {title}\n{url}</blockquote>\n",
        "sec_buttons": "<blockquote><b>Кнопки ({count}):</b>\n{items}</blockquote>",
        "btn_close": "Закрыть",
        "loading": (
            "<blockquote><b>MiniAppDumper</b>\n"
            "Загружаю данные...</blockquote>"
        ),
        "cfg_scan_limit": "Сколько последних сообщений проверять на наличие кнопок",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "SCAN_LIMIT",
                DEFAULT_SCAN_LIMIT,
                lambda: self.strings["cfg_scan_limit"],
                validator=loader.validators.Integer(minimum=1, maximum=300),
            ),
        )

    async def client_ready(self, client, db):
        self._client = client
        self._db = db

    def _close_rows(self):
        return [[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]]

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    def _bot_link(self, ent) -> str:
        name = getattr(ent, "first_name", None) or getattr(ent, "title", None) or "Bot"
        username = getattr(ent, "username", None)
        if username:
            return f"<a href='https://t.me/{username}'>{utils.escape_html(name)}</a> @{username}"
        return f"<b>{utils.escape_html(name)}</b>"

    def _button_url(self, btn) -> str:
        url = getattr(btn, "url", None)
        if url:
            return url
        inner = getattr(btn, "type", None)
        return getattr(inner, "url", None) or ""

    def _markup_buttons(self, markup) -> list:
        found = []
        for row in getattr(markup, "rows", None) or []:
            for btn in getattr(row, "buttons", None) or []:
                url = self._button_url(btn)
                if url:
                    found.append((getattr(btn, "text", "") or "button", url))
        return found

    async def _menu_button(self, ent):
        try:
            full = await self._client(GetFullUserRequest(ent))
            info = getattr(full.full_user, "bot_info", None)
            btn = getattr(info, "menu_button", None)
            url = getattr(btn, "url", None)
            if url:
                return getattr(btn, "text", "") or "Menu", url
        except Exception as e:
            logger.warning("[MiniAppDumper] GetFullUser failed: %s", e)
        return None

    async def _scan_buttons(self, ent, limit: int) -> list:
        found = []
        try:
            async for m in self._client.iter_messages(ent, limit=limit):
                for text, url in self._markup_buttons(getattr(m, "reply_markup", None)):
                    if (text, url) not in found:
                        found.append((text, url))
                if len(found) >= MAX_BUTTONS:
                    break
        except Exception as e:
            logger.warning("[MiniAppDumper] Message scan failed: %s", e)
        return found[:MAX_BUTTONS]

    @loader.command(
        ru_doc="Прямые URL миниаппа и ID бота (в ЛС с ботом или реплаем на сообщение с кнопкой)",
        en_doc="Direct Mini App URLs and bot ID (in a bot PM or as a reply to a button message)",
    )
    async def mad(self, message: Message):
        """Direct Mini App URLs and bot ID (in a bot PM or as a reply to a button message)"""
        status = await _answer_ui(message, self.strings["loading"])
        reply = await message.get_reply_message()

        buttons = []
        ent = None
        if reply:
            buttons = self._markup_buttons(getattr(reply, "reply_markup", None))
            try:
                ent = await reply.get_sender()
            except Exception:
                ent = None

        if not (isinstance(ent, User) and getattr(ent, "bot", False)):
            try:
                chat_ent = await self._client.get_entity(message.chat_id)
            except Exception:
                chat_ent = None
            if isinstance(chat_ent, User) and getattr(chat_ent, "bot", False):
                ent = chat_ent

        if not (isinstance(ent, User) and getattr(ent, "bot", False)):
            await _answer_ui(status, self.strings["not_bot"])
            return

        bot_link = self._bot_link(ent)
        menu = await self._menu_button(ent)
        scan_limit = self.config["SCAN_LIMIT"] or DEFAULT_SCAN_LIMIT
        if not buttons:
            buttons = await self._scan_buttons(ent, scan_limit)

        if not menu and not buttons:
            await _answer_ui(
                status,
                self.strings["no_apps"].format(bot=bot_link, uid=ent.id, scan=scan_limit),
            )
            return

        sections = ""
        if menu:
            sections += self.strings["sec_menu"].format(
                title=utils.escape_html(menu[0]),
                url=f"<code>{utils.escape_html(menu[1])}</code>",
            )
        if buttons:
            items = "\n".join(
                f"{utils.escape_html(text)} - <code>{utils.escape_html(url)}</code>"
                for text, url in buttons
            )
            sections += self.strings["sec_buttons"].format(count=len(buttons), items=items)

        result = self.strings["result"].format(bot=bot_link, uid=ent.id, sections=sections.strip())
        if getattr(status, "inline_manager", None) is not None:
            return await self._edit_rich(status, result, reply_markup=self._close_rows())
        await self._form_rich(
            text=result,
            message=message,
            reply_markup=self._close_rows(),
            silent=True,
        )

    @staticmethod
    def _rich_message(text):
        return InputRichMessageHTML(_rich_html(text), noautolink=True)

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
