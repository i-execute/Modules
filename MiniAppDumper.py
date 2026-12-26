# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 1, 2)
# meta developer: Execute_forge.t.me
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/MiniAppDumper/MetaBanner.jpeg

import logging

from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.types import Message, User

from telethon.tl.types import InputRichMessageHTML
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

MAX_BUTTONS = 15
DEFAULT_SCAN_LIMIT = 30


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
        message = await utils.answer(message, self.strings["loading"])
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
            await utils.answer(message, self.strings["not_bot"])
            return

        bot_link = self._bot_link(ent)
        menu = await self._menu_button(ent)
        scan_limit = self.config["SCAN_LIMIT"] or DEFAULT_SCAN_LIMIT
        if not buttons:
            buttons = await self._scan_buttons(ent, scan_limit)

        if not menu and not buttons:
            await utils.answer(
                message,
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

        await self._form_rich(
            text=self.strings["result"].format(bot=bot_link, uid=ent.id, sections=sections.strip()),
            message=message,
            reply_markup=self._close_rows(),
            silent=True,
        )

    @staticmethod
    def _rich_message(text):
        return InputRichMessageHTML(text.replace("\n", "<br>"), noautolink=True)

    async def _form_rich(self, *, text, **kwargs):
        return await self.inline.form(text=text, rich_message=self._rich_message(text), **kwargs)
