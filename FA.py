# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 5, 10)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/FA/MetaBanner.jpeg
# pallet = #434971

import random
import re
import time
import asyncio
import logging
from datetime import datetime, timezone

from telethon.tl.functions.channels import EditAdminRequest, EditBannedRequest
from telethon.tl.types import (
    Channel,
    Chat,
    ChatBannedRights,
    ChatAdminRights,
    User,
    Message,
    ChannelForbidden,
    ChatForbidden,
)
from telethon.errors import (
    FloodWaitError,
    ChatAdminRequiredError,
    UserAdminInvalidError,
)
from telethon.utils import get_peer_id

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

BAN_RIGHTS = dict(
    view_messages=True, send_messages=True, send_media=True, send_stickers=True,
    send_gifs=True, send_games=True, send_inline=True, send_polls=True, embed_link_previews=True,
)
MUTE_RIGHTS = dict(
    send_messages=True, send_media=True, send_stickers=True, send_gifs=True,
    send_games=True, send_inline=True, send_polls=True, embed_link_previews=True,
)
UNBAN_RIGHTS = dict(
    view_messages=False, send_messages=False, send_media=False, send_stickers=False,
    send_gifs=False, send_games=False, send_inline=False, send_polls=False, embed_link_previews=False,
)

CACHE_TTL = 300
G_PAGE_SIZE = 12
RIGHTS_PER_PAGE = 5
RIGHTS_KEYS = [
    ("change_info", "r_change_info"),
    ("post_messages", "r_post_messages"),
    ("edit_messages", "r_edit_messages"),
    ("delete_messages", "r_delete_messages"),
    ("ban_users", "r_ban_users"),
    ("invite_users", "r_invite_users"),
    ("pin_messages", "r_pin_messages"),
    ("add_admins", "r_add_admins"),
    ("anonymous", "r_anonymous"),
    ("manage_call", "r_manage_call"),
    ("manage_topics", "r_manage_topics"),
]
TIME_RE = re.compile(r"(\d+)([smhdw])")
TIME_MUL = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}


def _escape(text):
    if text is None:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _fmt_duration(seconds):
    if not seconds:
        return None
    parts = []
    for unit, mul in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1)):
        n, seconds = divmod(int(seconds), mul)
        if n:
            parts.append(f"{n}{unit}")
    return " ".join(parts)


PROMOTE_RIGHTS = ("delete_messages", "ban_users", "pin_messages", "invite_users", "manage_call",
                  "manage_topics", "change_info", "add_admins", "manage_ranks",
                  "post_stories", "edit_stories", "delete_stories", "manage_welcome_messages",
                  "manage_linked_peers")


async def _answer_ui(message, text):
    markup = _rich_html(text)
    if "<" not in markup:
        markup = f"<b>{markup}</b>"
    if getattr(message, "inline_manager", None) is not None:
        return await message.edit(rich_html=markup)
    return await utils.answer(message, text, rich_message=markup)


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
class FA(loader.Module):
    """Feroku Admin Tools: local/global ban, mute, swmute"""

    strings = {
        "ineligible": "<b>Choose an unrestricted group member</b>",
        "supergroup": "<b>Supergroups only</b>",
        "already_admin": "<b>Already an administrator</b>",
        "promoting": "Promote",
        "permissions": "Delete messages|Ban users|Pin|Invite|Calls|Topics|Chat info|Add admins|Edit member tags|Post stories|Edit stories|Delete stories|Welcome messages|Linked chats",
        "full_admin": "Full admin without anonymity",
        "ranks": "Helper|Moderator|Manager",
        "custom": "Custom",
        "choose_rights": "Permissions",
        "allow": "true",
        "deny": "false",
        "title": "Admin title",
        "title_prompt": "Enter a title (up to 16 characters, no emoji)",
        "title_clear": "Clear title",
        "title_error": "Use 1 to 16 characters without emoji or line breaks.",
        "grant": "Promote",
        "levels": "Ranks",
        "granted": "<b>Administrator</b> · {user}",
        "rights_loading": "Checking permissions…",
        "rights_failed": "Could not load chats",
        "name": "FA",

        "not_group": "<b>This command works only in groups</b>",
        "no_target": "<b>Reply to a message or provide username/id</b>",
        "resolve_fail": "<b>Cannot resolve user</b> <code>{arg}</code>",
        "self_action": "<b>You cannot do this to yourself</b>",
        "no_rights": "<b>Not enough admin rights in this chat</b>",
        "admin_target": "<b>Cannot restrict a chat admin</b>",
        "fail": "<b>Failed</b>\n<code>{error}</code>",

        "forever": "forever",
        "no_reason": "not specified",

        "banned": (
            "<b>Ban</b>\n"
            "<blockquote>User: {user} <code>{uid}</code>\n"
            "Time: <code>{time}</code>\n"
            "Reason: <code>{reason}</code></blockquote>"
        ),
        "unbanned": "<b>Unban</b>\n<blockquote>User: {user} <code>{uid}</code></blockquote>",
        "muted": (
            "<b>Mute</b>\n"
            "<blockquote>User: {user} <code>{uid}</code>\n"
            "Time: <code>{time}</code>\n"
            "Reason: <code>{reason}</code></blockquote>"
        ),
        "unmuted": "<b>Unmute</b>\n<blockquote>User: {user} <code>{uid}</code></blockquote>",
        "kicked": (
            "<b>Kick</b>\n"
            "<blockquote>User: {user} <code>{uid}</code>\n"
            "Reason: <code>{reason}</code></blockquote>"
        ),
        "swmuted": (
            "<b>Swmute</b>\n"
            "<blockquote>User: {user} <code>{uid}</code>\n"
            "Time: <code>{time}</code>\n"
            "New messages will be deleted</blockquote>"
        ),
        "swunmuted": "<b>Swmute removed</b>\n<blockquote>User: {user} <code>{uid}</code></blockquote>",
        "sw_not_muted": "<b>User is not swmuted here</b>",
        "mute_only_groups": (
            "<b>Mute works only in groups, supergroups and forums</b>\n"
            "<blockquote>In channels and legacy groups only ban is possible</blockquote>"
        ),
        "g_skip_channel": "channel: ban only",
        "g_skip_smallgroup": "legacy group: no mute",

        "act_gban": "Global ban",
        "act_gunban": "Global unban",
        "act_gmute": "Global mute",
        "act_gunmute": "Global unmute",

        "g_scan": "<b>{action}</b>\n<blockquote>User: {user} <code>{uid}</code>\nScanning admin chats...</blockquote>",
        "g_progress": (
            "<b>{action}</b>\n"
            "<blockquote>User: {user} <code>{uid}</code>\n"
            "Processing chats: <code>{done}/{total}</code>...</blockquote>"
        ),
        "g_flood": (
            "<b>{action}</b>\n"
            "<blockquote>FloodWait: waiting {wait} + {rand}s\n"
            "Progress: {done}/{total}</blockquote>"
        ),
        "g_result": (
            "<b>{action}</b>\n"
            "<blockquote>User: {user} <code>{uid}</code>\n"
            "{time}"
            "Reason: <code>{reason}</code>\n"
            "Done: <b>{ok}</b>/{total}, failed: <b>{failed}</b></blockquote>"
        ),
        "g_time_line": "Time: <code>{time}</code>\n",
        "btn_prev": "Prev",
        "btn_next": "Next",
        "g_no_chats": "<b>No chats where you have ban rights</b>",

        "gchats": "<b>Chats with your ban rights ({n}):</b>\n<blockquote>{list}</blockquote>",

        "sw_list": "<b>Swmuted users ({scope}):</b>\n<blockquote>{list}</blockquote>",
        "sw_empty": "<b>Swmute list is empty</b>",
        "sw_scope_chat": "this chat",
        "sw_scope_global": "global",
        "sw_left": "left: {time}",
        "sw_forever": "forever",

        "btn_close": "Close",
        "btn_back": "Back",
        "pager": "Page {n}/{m}",
        "rights_menu": "<b>Admin Rights</b>\nSelect right type:",
        "rights_list": "<b>Mode: {mode}</b>\nChats where you can:{pager}",
        "btn_mode_ban": "Ban",
        "btn_mode_mute": "Mute",
        "mode_ban": "Ban",
        "mode_mute": "Mute",
        "no_rights_chats": "<b>No chats with {mode} rights</b>",
        "rights_detail": (
            "<b>{title}</b>\n"
            "<blockquote>Type: <code>{kind}</code>\n"
            "ID: <code>{cid}</code>\n"
            "Role: <code>{role}</code></blockquote>\n"
            "<blockquote expandable>{rights}</blockquote>"
        ),
        "kind_group": "Group",
        "kind_channel": "Channel",
        "role_creator": "Creator",
        "role_admin": "Admin",
        "role_member": "Member",
        "no_admin_chats": "<b>No chats where you are admin</b>",
        "r_change_info": "Change info",
        "r_post_messages": "Post messages",
        "r_edit_messages": "Edit messages",
        "r_delete_messages": "Delete messages",
        "r_ban_users": "Ban / restrict",
        "r_invite_users": "Invite users",
        "r_pin_messages": "Pin messages",
        "r_add_admins": "Add admins",
        "r_anonymous": "Anonymous admin",
        "r_manage_call": "Manage calls",
        "r_manage_topics": "Manage topics",
    }

    strings_ru = {
        "ineligible": "<b>Выбери участника группы без ограничений</b>",
        "supergroup": "<b>Нужна супергруппа</b>",
        "already_admin": "<b>Уже администратор</b>",
        "promoting": "Назначение",
        "permissions": "Удалять сообщения|Блокировки|Закрепление|Приглашения|Звонки|Темы|Инфо чата|Назначение админов|Теги участников|Публикация историй|Редактирование историй|Удаление историй|Приветствия|Связанные чаты",
        "full_admin": "Все права без анонимности",
        "ranks": "Помощник|Модератор|Управляющий",
        "custom": "Выбрать права",
        "choose_rights": "Права",
        "allow": "можно",
        "deny": "нельзя",
        "title": "Должность",
        "title_prompt": "Введи должность до 16 символов без эмодзи",
        "title_clear": "Убрать должность",
        "title_error": "Введи от 1 до 16 символов без эмодзи и переносов строк.",
        "grant": "Назначить",
        "levels": "Ранги",
        "granted": "<b>Администратор</b> · {user}",
        "rights_loading": "Проверяю права…",
        "rights_failed": "Не удалось загрузить чаты",
        "not_group": "<b>Эта команда работает только в группах</b>",
        "no_target": "<b>Ответь на сообщение или укажи юзернейм/id</b>",
        "resolve_fail": "<b>Не удалось найти пользователя</b> <code>{arg}</code>",
        "self_action": "<b>Нельзя применить к самому себе</b>",
        "no_rights": "<b>Недостаточно прав администратора в этом чате</b>",
        "admin_target": "<b>Нельзя ограничить администратора чата</b>",
        "fail": "<b>Ошибка</b>\n<code>{error}</code>",

        "forever": "навсегда",
        "no_reason": "не указана",

        "banned": (
            "<b>Бан</b>\n"
            "<blockquote>Пользователь: {user} <code>{uid}</code>\n"
            "Срок: <code>{time}</code>\n"
            "Причина: <code>{reason}</code></blockquote>"
        ),
        "unbanned": "<b>Разбан</b>\n<blockquote>Пользователь: {user} <code>{uid}</code></blockquote>",
        "muted": (
            "<b>Мут</b>\n"
            "<blockquote>Пользователь: {user} <code>{uid}</code>\n"
            "Срок: <code>{time}</code>\n"
            "Причина: <code>{reason}</code></blockquote>"
        ),
        "unmuted": "<b>Размут</b>\n<blockquote>Пользователь: {user} <code>{uid}</code></blockquote>",
        "kicked": (
            "<b>Кик</b>\n"
            "<blockquote>Пользователь: {user} <code>{uid}</code>\n"
            "Причина: <code>{reason}</code></blockquote>"
        ),
        "swmuted": (
            "<b>Свмут</b>\n"
            "<blockquote>Пользователь: {user} <code>{uid}</code>\n"
            "Срок: <code>{time}</code>\n"
            "Новые сообщения будут удаляться</blockquote>"
        ),
        "swunmuted": "<b>Свмут снят</b>\n<blockquote>Пользователь: {user} <code>{uid}</code></blockquote>",
        "sw_not_muted": "<b>Пользователь не в свмуте здесь</b>",
        "mute_only_groups": (
            "<b>Мут работает только в группах, супергруппах и форумах</b>\n"
            "<blockquote>В каналах и старых группах возможен только бан</blockquote>"
        ),
        "g_skip_channel": "канал: только бан",
        "g_skip_smallgroup": "старая группа: без мута",

        "act_gban": "Глобальный бан",
        "act_gunban": "Глобальный разбан",
        "act_gmute": "Глобальный мут",
        "act_gunmute": "Глобальный размут",

        "g_scan": "<b>{action}</b>\n<blockquote>Пользователь: {user} <code>{uid}</code>\nСканирую чаты с правами...</blockquote>",
        "g_progress": (
            "<b>{action}</b>\n"
            "<blockquote>Пользователь: {user} <code>{uid}</code>\n"
            "Обработано чатов: <code>{done}/{total}</code>...</blockquote>"
        ),
        "g_flood": (
            "<b>{action}</b>\n"
            "<blockquote>Флудвейт: жду {wait} + {rand} сек\n"
            "Прогресс: {done}/{total}</blockquote>"
        ),
        "g_result": (
            "<b>{action}</b>\n"
            "<blockquote>Пользователь: {user} <code>{uid}</code>\n"
            "{time}"
            "Причина: <code>{reason}</code>\n"
            "Готово: <b>{ok}</b>/{total}, ошибок: <b>{failed}</b></blockquote>"
        ),
        "g_time_line": "Время: <code>{time}</code>\n",
        "btn_prev": "Назад",
        "btn_next": "Вперед",
        "g_no_chats": "<b>Нет чатов, где у тебя есть права на бан</b>",

        "gchats": "<b>Чаты с твоими правами на бан ({n}):</b>\n<blockquote>{list}</blockquote>",

        "sw_list": "<b>Свмут-список ({scope}):</b>\n<blockquote>{list}</blockquote>",
        "sw_empty": "<b>Свмут-список пуст</b>",
        "sw_scope_chat": "этот чат",
        "sw_scope_global": "глобально",
        "sw_left": "осталось: {time}",
        "sw_forever": "навсегда",

        "btn_close": "Закрыть",
        "btn_back": "Назад",
        "pager": "Страница {n}/{m}",
        "rights_menu": "<b>Права администратора</b>\nВыбери тип прав:",
        "rights_list": "<b>Режим: {mode}</b>\nЧаты, где можешь:{pager}",
        "btn_mode_ban": "Бан",
        "btn_mode_mute": "Мут",
        "mode_ban": "Бан",
        "mode_mute": "Мут",
        "no_rights_chats": "<b>Нет чатов с правом на {mode}</b>",
        "rights_detail": (
            "<b>{title}</b>\n"
            "<blockquote>Тип: <code>{kind}</code>\n"
            "ID: <code>{cid}</code>\n"
            "Роль: <code>{role}</code></blockquote>\n"
            "<blockquote expandable>{rights}</blockquote>"
        ),
        "kind_group": "Группа",
        "kind_channel": "Канал",
        "role_creator": "Создатель",
        "role_admin": "Админ",
        "role_member": "Участник",
        "no_admin_chats": "<b>Нет чатов, где ты админ</b>",
        "r_change_info": "Смена инфо",
        "r_post_messages": "Публикация постов",
        "r_edit_messages": "Правка сообщений",
        "r_delete_messages": "Удаление сообщений",
        "r_ban_users": "Бан / ограничения",
        "r_invite_users": "Приглашение юзеров",
        "r_pin_messages": "Закреп сообщений",
        "r_add_admins": "Добавление админов",
        "r_anonymous": "Анонимный админ",
        "r_manage_call": "Управление звонками",
        "r_manage_topics": "Управление темами",
    }

    def __init__(self):
        self._db = None
        self._client = None
        self._tg_id = None
        self._admin_cache = {"exp": 0, "chats": []}
        self._rights_cache = {"exp": 0, "chats": []}
        self._del_tasks = set()
        self._g_pager = None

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

    async def client_ready(self, client, db):
        self._client = client
        self._db = db
        self._promotion_lock = asyncio.Lock()
        legacy = db.get("FAD", "swmute", None)
        if legacy and db.get("FA", "swmute", None) is None:
            db.set("FA", "swmute", legacy)
        me = await client.get_me()
        self._tg_id = me.id if me else getattr(client, "tg_id", None)

    async def on_unload(self):
        for task in list(self._del_tasks):
            task.cancel()
        self._del_tasks.clear()


    def _ulink(self, user):
        first = getattr(user, "first_name", None) or ""
        last = getattr(user, "last_name", None) or ""
        name = f"{first} {last}".strip() or getattr(user, "title", None) or str(getattr(user, "id", "?"))
        return f'<a href="tg://user?id={user.id}">{_escape(name)}</a>'

    def _time_str(self, period):
        return _fmt_duration(period) or self.strings["forever"]

    def _until(self, period):
        if not period:
            return 0
        return datetime.fromtimestamp(time.time() + period, tz=timezone.utc)

    def _parse_time_tokens(self, tokens):
        total = 0
        used = 0
        for tok in tokens:
            t = tok.lower()
            if not re.fullmatch(r"(\d+[smhdw])+", t):
                break
            for n, u in re.findall(r"(\d+)([smhdw])", t):
                total += int(n) * TIME_MUL[u]
            used += 1
        return total, used

    async def _parse(self, message, allow_time=True):
        """Returns (user, period, reason, silent, error_key_or_arg)"""
        args = utils.get_args_raw(message).split()
        silent = "-s" in args or "s" in args
        while "-s" in args:
            args.remove("-s")
        while "s" in args:
            args.remove("s")
        reply = await message.get_reply_message()
        user = None
        if reply and getattr(reply, "sender_id", None):
            try:
                user = await self._client.get_entity(reply.sender_id)
            except Exception:
                user = None
        elif args:
            a = args[0]
            if re.fullmatch(r"-?\d{3,}", a) or a.lstrip("@") and re.fullmatch(r"@?[A-Za-z0-9_]{3,}", a):
                try:
                    ident = int(a) if re.fullmatch(r"-?\d+", a) else a
                    user = await self._client.get_entity(ident)
                except Exception:
                    return None, 0, "", silent, ("resolve_fail", a)
                args = args[1:]
        if not user:
            return None, 0, "", silent, ("no_target", None)
        if self._tg_id and getattr(user, "id", None) == self._tg_id:
            return None, 0, "", silent, ("self_action", None)
        period = 0
        if allow_time:
            period, used = self._parse_time_tokens(args)
            args = args[used:]
        reason = " ".join(args).strip() or self.strings["no_reason"]
        return user, period, reason, silent, None

    def _group_check(self, message):
        return not getattr(message, "is_private", False) and getattr(message, "chat_id", None)

    async def _edit_permissions_safe(self, chat, user_id, until_ts, rights):
        rights = dict(rights)
        last = None
        for _ in range(4):
            try:
                return await self._client(EditBannedRequest(
                    channel=chat,
                    participant=user_id,
                    banned_rights=ChatBannedRights(until_date=until_ts, **rights),
                ))
            except TypeError as e:
                m = re.search(r"keyword argument '(\w+)'", str(e))
                if m and m.group(1) in rights:
                    rights.pop(m.group(1))
                    last = e
                    continue
                raise
        raise last or TypeError("EditBannedRequest: unsupported rights kwargs")

    async def _apply_local(self, message, op, user, period):
        cid = message.chat_id
        if op == "ban":
            try:
                ent = await message.get_chat()
            except Exception:
                ent = None
            if isinstance(ent, Chat):
                await self._client.kick_participant(cid, user.id)
                return
            await self._edit_permissions_safe(cid, user.id, self._until(period), BAN_RIGHTS)
        elif op == "mute":
            await self._edit_permissions_safe(cid, user.id, self._until(period), MUTE_RIGHTS)
        elif op == "unban" or op == "unmute":
            await self._edit_permissions_safe(cid, user.id, 0, UNBAN_RIGHTS)
        elif op == "kick":
            await self._client.kick_participant(cid, user.id)

    async def _guard_local(self, message, op, user, period, reason, ok_key):
        if op in ("mute", "unmute"):
            try:
                ent = await message.get_chat()
            except Exception:
                ent = None
            if (isinstance(ent, Channel) and getattr(ent, "broadcast", False)) or isinstance(ent, Chat):
                await _answer_ui(message, self.strings["mute_only_groups"])
                return
        try:
            await self._apply_local(message, op, user, period)
        except ChatAdminRequiredError:
            await _answer_ui(message, self.strings["no_rights"])
            return
        except UserAdminInvalidError:
            await _answer_ui(message, self.strings["admin_target"])
            return
        except FloodWaitError as e:
            await asyncio.sleep(min(int(e.seconds), 60) + 1)
            try:
                await self._apply_local(message, op, user, period)
            except Exception as e2:
                await _answer_ui(message, self.strings["fail"].format(error=_escape(str(e2)[:200])))
                return
        except Exception as e:
            await _answer_ui(message, self.strings["fail"].format(error=_escape(str(e)[:200])))
            return
        await _answer_ui(
            message,
            self.strings[ok_key].format(
                user=self._ulink(user),
                uid=user.id,
                time=self._time_str(period),
                reason=_escape(reason),
            ),
        )


    def _can_ban(self, ent):
        if isinstance(ent, (ChannelForbidden, ChatForbidden)):
            return False
        if isinstance(ent, Chat):
            if getattr(ent, "migrated_to", None) or getattr(ent, "deactivated", False):
                return False
            return bool(getattr(ent, "creator", False) or getattr(ent, "admin_rights", None))
        if isinstance(ent, Channel):
            if getattr(ent, "creator", False):
                return True
            ar = getattr(ent, "admin_rights", None)
            return bool(ar and getattr(ar, "ban_users", False))
        return False

    async def _get_admin_chats(self, force=False):
        if not force and self._admin_cache["chats"] and self._admin_cache["exp"] > time.time():
            return self._admin_cache["chats"]
        chats = []
        seen = set()
        async for d in self._client.iter_dialogs():
            ent = d.entity
            try:
                pid = get_peer_id(d.dialog.peer)
            except Exception:
                pid = getattr(ent, "id", id(ent))
            if pid in seen:
                continue
            seen.add(pid)
            if self._can_ban(ent):
                chats.append(ent)
        self._admin_cache = {"exp": time.time() + CACHE_TTL, "chats": chats}
        return chats

    async def _apply_global_one(self, ent, user, op, period):
        if op in ("mute", "unmute"):
            if isinstance(ent, Channel) and getattr(ent, "broadcast", False):
                return "channel"
            if isinstance(ent, Chat):
                return "smallgroup"
        if op == "ban":
            if isinstance(ent, Chat):
                await self._client.kick_participant(ent, user.id)
                return "ok"
            await self._edit_permissions_safe(ent, user.id, self._until(period), BAN_RIGHTS)
        elif op == "mute":
            await self._edit_permissions_safe(ent, user.id, self._until(period), MUTE_RIGHTS)
        else:
            await self._edit_permissions_safe(ent, user.id, 0, UNBAN_RIGHTS)
        return "ok"

    async def _global_run(self, message, op, allow_time=True):
        user, period, reason, silent, err = await self._parse(message, allow_time=allow_time)
        if err:
            key, arg = err
            text = self.strings[key] if arg is None else self.strings[key].format(arg=_escape(arg))
            await _answer_ui(message, text)
            return
        action = self.strings[f"act_g{op}"]
        original = message
        force = "-f" in utils.get_args_raw(message)
        message = await _answer_ui(
            message,
            self.strings["g_scan"].format(action=action, user=self._ulink(user), uid=user.id),
        )
        chats = await self._get_admin_chats(force=force)
        if not chats:
            await _answer_ui(message, self.strings["g_no_chats"])
            return
        ok, failed = [], []
        total = len(chats)
        for i, ent in enumerate(chats, 1):
            title = _escape(getattr(ent, "title", None) or str(getattr(ent, "id", "?")))
            while True:
                try:
                    marker = await self._apply_global_one(ent, user, op, period)
                except FloodWaitError as e:
                    wait_secs = e.seconds
                    rand_secs = random.randint(1, 10)
                    try:
                        await _answer_ui(
                            message,
                            self.strings["g_flood"].format(
                                action=action, wait=wait_secs, rand=rand_secs, done=i - 1, total=total
                            ),
                        )
                    except Exception:
                        pass
                    await asyncio.sleep(wait_secs + rand_secs)
                    continue
                except Exception as e:
                    failed.append(f"{title}: {_escape(type(e).__name__)}")
                    break
                else:
                    if marker == "ok":
                        ok.append(title)
                    else:
                        failed.append(f"{title}: {self.strings['g_skip_' + marker]}")
                    break
            await asyncio.sleep(0.2)
            if i % 10 == 0 and i < total:
                try:
                    await _answer_ui(
                        message,
                        self.strings["g_progress"].format(
                            action=action, user=self._ulink(user), uid=user.id, done=i, total=total
                        ),
                    )
                except Exception:
                    pass
        time_line = (
            self.strings["g_time_line"].format(time=self._time_str(period))
            if op in ("ban", "mute")
            else ""
        )
        summary = self.strings["g_result"].format(
            action=action,
            user=self._ulink(user),
            uid=user.id,
            time=time_line,
            reason=_escape(reason),
            ok=len(ok),
            total=total,
            failed=len(failed),
        )
        if silent or not (ok or failed):
            await _answer_ui(message, summary)
            return
        entries = failed + ok
        self._g_pager = {"summary": summary, "entries": entries}
        pages = max(1, (len(entries) + G_PAGE_SIZE - 1) // G_PAGE_SIZE)
        if getattr(message, "inline_manager", None) is not None:
            await self._edit_rich(message, self._g_page_text(0), reply_markup=self._g_page_markup(0, pages))
            return
        await self._form_rich(
            text=self._g_page_text(0),
            message=original,
            reply_markup=self._g_page_markup(0, pages),
            silent=True,
        )

    def _g_page_text(self, page):
        st = self._g_pager or {"summary": "", "entries": []}
        entries = st["entries"]
        pages = max(1, (len(entries) + G_PAGE_SIZE - 1) // G_PAGE_SIZE)
        page = max(0, min(page, pages - 1))
        part = entries[page * G_PAGE_SIZE:(page + 1) * G_PAGE_SIZE]
        body = "\n".join(part) if part else "-"
        return f"{st['summary']}\n<blockquote>{body}</blockquote>\n{page + 1}/{pages}"

    def _g_page_markup(self, page, pages):
        rows = []
        nav = []
        if page > 0:
            nav.append({"text": self.strings["btn_prev"], "callback": self._cb_g_page, "args": (page - 1,), "style": "primary"})
        if page < pages - 1:
            nav.append({"text": self.strings["btn_next"], "callback": self._cb_g_page, "args": (page + 1,), "style": "primary"})
        if nav:
            rows.append(nav)
        rows.append([{"text": self.strings["btn_close"], "callback": self._cb_rights_close, "style": "danger"}])
        return rows

    async def _cb_g_page(self, call: InlineCall, page: int):
        entries = (self._g_pager or {}).get("entries", [])
        pages = max(1, (len(entries) + G_PAGE_SIZE - 1) // G_PAGE_SIZE)
        page = max(0, min(int(page), pages - 1))
        await self._edit_rich(call, text=self._g_page_text(page), reply_markup=self._g_page_markup(page, pages))


    def _sw_all(self):
        return dict(self._db.get("FA", "swmute", {})) if self._db else {}

    def _sw_save(self, data):
        if self._db:
            self._db.set("FA", "swmute", data)

    def _sw_add(self, scope, user_id, until):
        data = self._sw_all()
        data.setdefault(scope, {})[str(user_id)] = int(until)
        self._sw_save(data)

    def _sw_remove(self, scope, user_id):
        data = self._sw_all()
        if str(user_id) in data.get(scope, {}):
            data[scope].pop(str(user_id))
            self._sw_save(data)
            return True
        return False

    def _sw_active(self, scope):
        now = time.time()
        return {
            uid: until
            for uid, until in self._sw_all().get(scope, {}).items()
            if until == 0 or until > now
        }

    async def _sw_list_show(self, message, scope):
        active = self._sw_active(scope)
        if not active:
            await _answer_ui(message, self.strings["sw_empty"])
            return
        lines = []
        now = time.time()
        for uid, until in active.items():
            try:
                ent = await self._client.get_entity(int(uid))
                link = self._ulink(ent)
            except Exception:
                link = "?"
            if until:
                left = self.strings["sw_left"].format(time=_fmt_duration(int(until - now)) or "<1s")
            else:
                left = self.strings["sw_forever"]
            lines.append(f"{link} <code>{uid}</code> ({left})")
        scope_name = self.strings["sw_scope_global"] if scope == "global" else self.strings["sw_scope_chat"]
        await _answer_ui(
            message,
            self.strings["sw_list"].format(scope=scope_name, list="\n".join(lines)),
        )

    async def _sw_do(self, message, scope, add):
        user, period, reason, silent, err = await self._parse(message, allow_time=add)
        if err:
            key, arg = err
            text = self.strings[key] if arg is None else self.strings[key].format(arg=_escape(arg))
            await _answer_ui(message, text)
            return
        if add:
            until = int(time.time() + period) if period else 0
            self._sw_add(scope, user.id, until)
            await _answer_ui(
                message,
                self.strings["swmuted"].format(
                    user=self._ulink(user), uid=user.id, time=self._time_str(period)
                ),
            )
        else:
            if self._sw_remove(scope, user.id):
                await _answer_ui(
                    message,
                    self.strings["swunmuted"].format(user=self._ulink(user), uid=user.id),
                )
            else:
                await _answer_ui(message, self.strings["sw_not_muted"])


    async def _grantable(self, chat_id, uid):
        chat = await self._client.get_entity(chat_id, force=True)
        if not isinstance(chat, Channel) or not chat.megagroup:
            return (), "supergroup"
        rights = chat.admin_rights
        if not chat.creator and not getattr(rights, "add_admins", False):
            return (), "no_rights"
        member = await self._client.get_permissions(chat, uid)
        if getattr(member, "is_banned", False) or getattr(member, "has_left", False):
            return (), "ineligible"
        if member.is_admin or member.is_creator:
            return (), "already_admin"
        supported = ChatAdminRights()
        allowed = tuple(
            name for name in PROMOTE_RIGHTS
            if hasattr(supported, name)
            and (name != "manage_topics" or chat.forum)
            and (chat.creator or getattr(rights, name, False))
        )
        return allowed, None if allowed else "no_rights"

    def _promotion(self, chat_id, uid, label, allowed, selected, rank=""):
        t = self.strings
        labels = dict(zip(PROMOTE_RIGHTS, t["permissions"].split("|")))
        ranks = t["ranks"].split("|")
        args = (chat_id, uid, label, allowed)
        rows = []
        text = f"<b>{t['promoting']}</b> · {label}"
        if rank:
            text += f"\n<b>{t['title']}</b> · <code>{_escape(rank)}</code>"
        if selected is None:
            seen = set()
            for title, limit in zip(ranks, (1, 3, 5)):
                grants = tuple(k for k in PROMOTE_RIGHTS[:limit] if k in allowed)
                if not grants or grants in seen:
                    continue
                seen.add(grants)
                rows.append([{"text": title, "callback": self._promote_menu, "args": (*args, grants, rank)}])
                text += f"\n<blockquote><b>{title}</b> · {', '.join(labels[k] for k in grants)}</blockquote>"
            ranks_grid = [row[0] for row in rows]
            rows = [ranks_grid[i:i + 2] for i in range(0, len(ranks_grid), 2)]
            rows.append([{"text": t["full_admin"], "callback": self._promote_menu, "args": (*args, allowed, rank)}])
            rows.append([{"text": t["custom"], "callback": self._promote_menu, "args": (*args, (), rank)}])
        else:
            text += f"\n<blockquote>{t['choose_rights']} · <b>{len(selected)}/{len(allowed)}</b></blockquote>"
            buttons = []
            for key in allowed:
                active = key in selected
                updated = tuple(k for k in allowed if (k in selected) != (k == key))
                buttons.append({
                    "text": f"{labels[key]} · {t['allow' if active else 'deny']}",
                    "style": "success" if active else "danger",
                    "callback": self._promote_menu, "args": (*args, updated, rank),
                })
            rows.extend(buttons[i:i + 2] for i in range(0, len(buttons), 2))
            title_row = [{"text": t["title"], "input": t["title_prompt"], "handler": self._admin_title,
                          "args": (*args, selected, rank)}]
            if rank:
                title_row.append({"text": t["title_clear"], "callback": self._promote_menu,
                                  "args": (*args, selected, "")})
            rows.append(title_row)
            if selected:
                rows.append([{"text": t["grant"], "style": "success", "callback": self._grant,
                              "args": (chat_id, uid, selected, rank)}])
            rows.append([{"text": t["levels"], "callback": self._promote_menu, "args": (*args, None, rank)}])
        rows[-1].append({"text": t["btn_close"], "action": "close"})
        return text, rows

    async def _promote_menu(self, call, chat_id, uid, label, allowed, selected, rank=""):
        if call.sender_id != self._tg_id:
            return
        text, rows = self._promotion(chat_id, uid, label, allowed, selected, rank)
        await self._edit_rich(call, text, reply_markup=rows)

    async def _admin_title(self, call, value, chat_id, uid, label, allowed, selected, rank):
        if call.sender_id != self._tg_id:
            return
        value = value.strip()
        if not value or len(value.encode("utf-16-le")) > 32 or not value.isprintable() or re.search(
            r"[\U0001F000-\U0001FAFF\u2600-\u27bf\ufe0f\u20e3]", value
        ):
            text, rows = self._promotion(chat_id, uid, label, allowed, selected, rank)
            return await self._edit_rich(call, f"{text}\n<b>{self.strings['title_error']}</b>", reply_markup=rows)
        await self._promote_menu(call, chat_id, uid, label, allowed, selected, value)

    async def _grant(self, call, chat_id, uid, selected, rank=""):
        if call.sender_id != self._tg_id or uid == self._tg_id or not selected:
            return
        await self._edit_rich(call, f"<b>{self.strings['rights_loading']}</b>", reply_markup=[])
        try:
            async with self._promotion_lock:
                allowed, error = await self._grantable(chat_id, uid)
                if error or not set(selected).issubset(allowed):
                    return await self._edit_rich(call, self.strings[error or "no_rights"], reply_markup=[])
                user = await self._client.get_entity(uid)
                rights = ChatAdminRights(anonymous=False, **dict.fromkeys(selected, True))
                await self._client(EditAdminRequest(chat_id, user, rights, rank))
        except Exception as exc:
            return await self._edit_rich(call, self.strings["fail"].format(error=_escape(type(exc).__name__)), reply_markup=[])
        await self._edit_rich(call, self.strings["granted"].format(user=self._ulink(user)), reply_markup=[])

    @loader.command(
        ru_doc="[a] [@юзер|ID|реплай] - назначить администратора по рангу или выбрать права вручную (a).",
        en_doc="[a] [@user|ID|reply] - promote by rank or choose permissions manually (a).",
    )
    async def promote(self, message: Message):
        """[a] [@user|ID|reply] - promote by rank or choose permissions manually (a)."""
        if not self._group_check(message):
            return await _answer_ui(message, self.strings["not_group"])
        args = utils.get_args_raw(message).split()
        custom = "a" in args
        if custom:
            args.remove("a")
        reply = await message.get_reply_message() if not args else None
        target = args[0] if len(args) == 1 else getattr(reply, "sender_id", None)
        if not target:
            return await _answer_ui(message, self.strings["no_target"])
        form = await self._form_rich(message=message, text=f"<b>{self.strings['rights_loading']}</b>",
                                      force_me=True, reply_markup=[])
        if not form:
            return await _answer_ui(message, f"<b>{self.strings['rights_failed']}</b>")
        try:
            user = await self._client.get_entity(int(target) if str(target).isdigit() else target)
            if not isinstance(user, User) or user.deleted:
                return await self._edit_rich(form, self.strings["no_target"])
            if user.id == self._tg_id:
                return await self._edit_rich(form, self.strings["self_action"])
            allowed, error = await self._grantable(message.chat_id, user.id)
            if error:
                return await self._edit_rich(form, self.strings[error])
            text, rows = self._promotion(
                message.chat_id, user.id, self._ulink(user), allowed, () if custom else None
            )
        except Exception as exc:
            return await self._edit_rich(form, self.strings["fail"].format(error=_escape(type(exc).__name__)))
        await self._edit_rich(form, text, reply_markup=rows)

    @loader.command(ru_doc="<реплай|юзер> [время] [причина] - бан в этом чате", en_doc="<reply|user> [time] [reason] - ban in this chat")
    async def ban(self, message: Message):
        """<reply|user> [time] [reason] - ban in this chat"""
        if not self._group_check(message):
            await _answer_ui(message, self.strings["not_group"])
            return
        user, period, reason, silent, err = await self._parse(message)
        if err:
            key, arg = err
            await _answer_ui(message, self.strings[key] if arg is None else self.strings[key].format(arg=_escape(arg)))
            return
        await self._guard_local(message, "ban", user, period, reason, "banned")

    @loader.command(ru_doc="<реплай|юзер> - разбан в этом чате", en_doc="<reply|user> - unban in this chat")
    async def unban(self, message: Message):
        """<reply|user> - unban in this chat"""
        if not self._group_check(message):
            await _answer_ui(message, self.strings["not_group"])
            return
        user, period, reason, silent, err = await self._parse(message, allow_time=False)
        if err:
            key, arg = err
            await _answer_ui(message, self.strings[key] if arg is None else self.strings[key].format(arg=_escape(arg)))
            return
        await self._guard_local(message, "unban", user, 0, reason, "unbanned")

    @loader.command(ru_doc="<реплай|юзер> [время] [причина] - мут в этом чате", en_doc="<reply|user> [time] [reason] - mute in this chat")
    async def mute(self, message: Message):
        """<reply|user> [time] [reason] - mute in this chat"""
        if not self._group_check(message):
            await _answer_ui(message, self.strings["not_group"])
            return
        user, period, reason, silent, err = await self._parse(message)
        if err:
            key, arg = err
            await _answer_ui(message, self.strings[key] if arg is None else self.strings[key].format(arg=_escape(arg)))
            return
        await self._guard_local(message, "mute", user, period, reason, "muted")

    @loader.command(ru_doc="<реплай|юзер> - снять мут в этом чате", en_doc="<reply|user> - unmute in this chat")
    async def unmute(self, message: Message):
        """<reply|user> - unmute in this chat"""
        if not self._group_check(message):
            await _answer_ui(message, self.strings["not_group"])
            return
        user, period, reason, silent, err = await self._parse(message, allow_time=False)
        if err:
            key, arg = err
            await _answer_ui(message, self.strings[key] if arg is None else self.strings[key].format(arg=_escape(arg)))
            return
        await self._guard_local(message, "unmute", user, 0, reason, "unmuted")

    @loader.command(ru_doc="<реплай|юзер> [причина] - кик из этого чата", en_doc="<reply|user> [reason] - kick from this chat")
    async def kick(self, message: Message):
        """<reply|user> [reason] - kick from this chat"""
        if not self._group_check(message):
            await _answer_ui(message, self.strings["not_group"])
            return
        user, period, reason, silent, err = await self._parse(message, allow_time=False)
        if err:
            key, arg = err
            await _answer_ui(message, self.strings[key] if arg is None else self.strings[key].format(arg=_escape(arg)))
            return
        await self._guard_local(message, "kick", user, 0, reason, "kicked")

    @loader.command(ru_doc="<реплай|юзер> [время] - свмут в этом чате (удаление сообщений)", en_doc="<reply|user> [time] - swmute in this chat (delete messages)")
    async def swmute(self, message: Message):
        """<reply|user> [time] - swmute in this chat (delete messages)"""
        if not self._group_check(message):
            await _answer_ui(message, self.strings["not_group"])
            return
        await self._sw_do(message, str(message.chat_id), True)

    @loader.command(ru_doc="<реплай|юзер> - снять свмут в этом чате", en_doc="<reply|user> - remove swmute in this chat")
    async def swunmute(self, message: Message):
        """<reply|user> - remove swmute in this chat"""
        if not self._group_check(message):
            await _answer_ui(message, self.strings["not_group"])
            return
        await self._sw_do(message, str(message.chat_id), False)

    @loader.command(ru_doc="Свмут-список этого чата", en_doc="Swmute list of this chat")
    async def swlist(self, message: Message):
        """Swmute list of this chat"""
        if not self._group_check(message):
            await _answer_ui(message, self.strings["not_group"])
            return
        await self._sw_list_show(message, str(message.chat_id))


    @loader.command(ru_doc="<реплай|юзер> [время] [причина] [-s] [-f] - бан во всех чатах, где ты админ", en_doc="<reply|user> [time] [reason] [-s] [-f] - ban in all your admin chats")
    async def gban(self, message: Message):
        """<reply|user> [time] [reason] [-s] [-f] - ban in all your admin chats"""
        await self._global_run(message, "ban")

    @loader.command(ru_doc="<реплай|юзер> [-s] [-f] - разбан во всех чатах, где ты админ", en_doc="<reply|user> [-s] [-f] - unban in all your admin chats")
    async def gunban(self, message: Message):
        """<reply|user> [-s] [-f] - unban in all your admin chats"""
        await self._global_run(message, "unban", allow_time=False)

    @loader.command(ru_doc="<реплай|юзер> [время] [причина] [-s] [-f] - мут во всех чатах, где ты админ", en_doc="<reply|user> [time] [reason] [-s] [-f] - mute in all your admin chats")
    async def gmute(self, message: Message):
        """<reply|user> [time] [reason] [-s] [-f] - mute in all your admin chats"""
        await self._global_run(message, "mute")

    @loader.command(ru_doc="<реплай|юзер> [-s] [-f] - размут во всех чатах, где ты админ", en_doc="<reply|user> [-s] [-f] - unmute in all your admin chats")
    async def gunmute(self, message: Message):
        """<reply|user> [-s] [-f] - unmute in all your admin chats"""
        await self._global_run(message, "unmute", allow_time=False)

    @loader.command(ru_doc="<реплай|юзер> [время] - глобальный свмут (удаление сообщений везде)", en_doc="<reply|user> [time] - global swmute (delete messages everywhere)")
    async def gswmute(self, message: Message):
        """<reply|user> [time] - global swmute (delete messages everywhere)"""
        await self._sw_do(message, "global", True)

    @loader.command(ru_doc="<реплай|юзер> - снять глобальный свмут", en_doc="<reply|user> - remove global swmute")
    async def gswunmute(self, message: Message):
        """<reply|user> - remove global swmute"""
        await self._sw_do(message, "global", False)

    @loader.command(ru_doc="Глобальный свмут-список", en_doc="Global swmute list")
    async def gswlist(self, message: Message):
        """Global swmute list"""
        await self._sw_list_show(message, "global")


    async def _get_rights_chats(self, force=False):
        """All chats where you are admin/creator (any rights), Statistics-style scan"""
        if not force and self._rights_cache["chats"] and self._rights_cache["exp"] > time.time():
            return self._rights_cache["chats"]
        chats = []
        seen = set()
        async for d in self._client.iter_dialogs():
            ent = d.entity
            try:
                pid = get_peer_id(d.dialog.peer)
            except Exception:
                pid = getattr(ent, "id", id(ent))
            if pid in seen:
                continue
            seen.add(pid)
            if isinstance(ent, (ChannelForbidden, ChatForbidden)):
                continue
            if isinstance(ent, Chat):
                if getattr(ent, "migrated_to", None) or getattr(ent, "deactivated", False):
                    continue
                if getattr(ent, "creator", False) or getattr(ent, "admin_rights", None):
                    chats.append(ent)
            elif isinstance(ent, Channel):
                if getattr(ent, "creator", False) or getattr(ent, "admin_rights", None):
                    chats.append(ent)
        self._rights_cache = {"exp": time.time() + CACHE_TTL, "chats": chats}
        return chats

    def _rights_kind(self, ent):
        if isinstance(ent, Channel) and getattr(ent, "broadcast", False) and not getattr(ent, "megagroup", False):
            return self.strings["kind_channel"]
        return self.strings["kind_group"]

    def _rights_detail_text(self, ent):
        creator = bool(getattr(ent, "creator", False))
        ar = getattr(ent, "admin_rights", None)
        role = self.strings["role_creator"] if creator else (
            self.strings["role_admin"] if ar else self.strings["role_member"]
        )
        lines = []
        for key, skey in RIGHTS_KEYS:
            granted = creator or bool(ar and getattr(ar, key, False))
            lines.append(f"{self.strings[skey]}: [{'+' if granted else '-'}]")
        return self.strings["rights_detail"].format(
            title=_escape(getattr(ent, "title", None) or "?"),
            kind=self._rights_kind(ent),
            cid=getattr(ent, "id", "?"),
            role=role,
            rights="\n".join(lines),
        )

    def _rights_mode_filter(self, ent, mode):
        if getattr(ent, "creator", False):
            return True
        ar = getattr(ent, "admin_rights", None)
        if not ar:
            return False
        if getattr(ar, "ban_users", False):
            return True
        return mode == "mute" and bool(getattr(ar, "delete_messages", False))

    def _rights_mode_chats(self, mode):
        return [c for c in self._rights_cache["chats"] if self._rights_mode_filter(c, mode)]

    def _rights_markup(self, chats, mode, page):
        total_pages = max(1, (len(chats) + RIGHTS_PER_PAGE - 1) // RIGHTS_PER_PAGE)
        page = max(0, min(page, total_pages - 1))
        markup = []
        start = page * RIGHTS_PER_PAGE
        for i, ent in enumerate(chats[start:start + RIGHTS_PER_PAGE]):
            tag = "[C]" if getattr(ent, "creator", False) else "[A]"
            title = (getattr(ent, "title", None) or "?")[:26]
            markup.append([{
                "text": f"{tag} {title}"[:34],
                "callback": self._cb_rights_detail,
                "args": (mode, start + i, page),
                "style": "primary",
            }])
        nav = []
        if page > 0:
            nav.append({"text": "<", "callback": self._cb_rights_list, "args": (mode, page - 1)})
        if page < total_pages - 1:
            nav.append({"text": ">", "callback": self._cb_rights_list, "args": (mode, page + 1)})
        if nav:
            markup.append(nav)
        markup.append([{"text": self.strings["btn_back"], "callback": self._cb_rights_menu, "style": "primary"}])
        markup.append([{"text": self.strings["btn_close"], "callback": self._cb_rights_close, "style": "danger"}])
        return markup, page, total_pages

    def _mode_select_markup(self):
        return [
            [
                {"text": self.strings["btn_mode_ban"], "callback": self._cb_rights_list, "args": ("ban", 0), "style": "primary"},
                {"text": self.strings["btn_mode_mute"], "callback": self._cb_rights_list, "args": ("mute", 0), "style": "primary"},
            ],
            [{"text": self.strings["btn_close"], "callback": self._cb_rights_close, "style": "danger"}],
        ]

    async def _cb_rights_menu(self, call: InlineCall):
        await self._edit_rich(call, self.strings["rights_menu"], reply_markup=self._mode_select_markup())

    async def _load_rights(self, call):
        if self._rights_cache["chats"] and self._rights_cache["exp"] > time.time():
            return True
        await self._edit_rich(call, self.strings["rights_loading"], reply_markup=[])
        try:
            await self._get_rights_chats()
        except Exception:
            await self._edit_rich(
                call,
                self.strings["rights_failed"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_rights_menu, "style": "primary"}]],
            )
            return False
        return True

    async def _cb_rights_list(self, call: InlineCall, mode="ban", page=0):
        mode = "mute" if str(mode) == "mute" else "ban"
        try:
            page = int(page)
        except (TypeError, ValueError):
            page = 0
        if not await self._load_rights(call):
            return
        chats = self._rights_mode_chats(mode)
        back_close = [
            [
                {"text": self.strings["btn_back"], "callback": self._cb_rights_menu, "style": "primary"},
                {"text": self.strings["btn_close"], "callback": self._cb_rights_close, "style": "danger"},
            ],
        ]
        if not chats:
            await self._edit_rich(
                call,
                self.strings["no_rights_chats"].format(mode=self.strings[f"mode_{mode}"]),
                reply_markup=back_close,
            )
            return
        markup, page, total_pages = self._rights_markup(chats, mode, page)
        pager = ("\n" + self.strings["pager"].format(n=page + 1, m=total_pages)) if total_pages > 1 else ""
        await self._edit_rich(
            call,
            self.strings["rights_list"].format(mode=self.strings[f"mode_{mode}"], pager=pager),
            reply_markup=markup,
        )

    async def _cb_rights_detail(self, call: InlineCall, mode="ban", idx=0, page=0):
        mode = "mute" if str(mode) == "mute" else "ban"
        try:
            idx = int(idx)
        except (TypeError, ValueError):
            idx = 0
        try:
            page = int(page)
        except (TypeError, ValueError):
            page = 0
        if not await self._load_rights(call):
            return
        chats = self._rights_mode_chats(mode)
        if not 0 <= idx < len(chats):
            await self._cb_rights_menu(call)
            return
        text = self._rights_detail_text(chats[idx])
        await self._edit_rich(
            call,
            text,
            reply_markup=[
                [
                    {"text": self.strings["btn_back"], "callback": self._cb_rights_list, "args": (mode, page), "style": "primary"},
                    {"text": self.strings["btn_close"], "callback": self._cb_rights_close, "style": "danger"},
                ],
            ],
        )

    async def _cb_rights_close(self, call: InlineCall):
        await call.delete()

    async def _open_rights_menu(self, message, force=False):
        chats = await self._get_rights_chats(force=force)
        if not chats:
            await _answer_ui(message, self.strings["no_admin_chats"])
            return
        await self._form_rich(
            text=self.strings["rights_menu"],
            message=message,
            reply_markup=self._mode_select_markup(),
            silent=True,
        )

    @loader.command(
        ru_doc="Чаты, где ты админ (инлайн-браузер прав)",
        en_doc="Chats where you are admin (inline rights browser)",
    )
    async def gchats(self, message: Message):
        """Chats where you are admin (inline rights browser)"""
        await self._open_rights_menu(message, force="-f" in utils.get_args_raw(message))


    def _fire_delete(self, chat_id: int, ids: list):
        """Instant delete dispatch: no queue, no delay; capped task set guards RAM"""
        if len(self._del_tasks) >= 5000:
            return
        task = asyncio.ensure_future(self._delete_chunk(chat_id, list(ids)))
        self._del_tasks.add(task)
        task.add_done_callback(self._del_tasks.discard)

    async def _delete_chunk(self, chat_id: int, ids: list) -> bool:
        """Delete with flood retry; on persistent failure bisect down to single messages"""
        try:
            await self._client.delete_messages(chat_id, ids)
            return True
        except FloodWaitError as e:
            try:
                await asyncio.sleep(min(int(getattr(e, "seconds", 5)), 60) + 1)
                await self._client.delete_messages(chat_id, ids)
                return True
            except Exception:
                pass
        except Exception as e:
            logger.error("[FA] Swmute delete error: %s", e)
        if len(ids) > 1:
            mid = len(ids) // 2
            ok_left = await self._delete_chunk(chat_id, ids[:mid])
            ok_right = await self._delete_chunk(chat_id, ids[mid:])
            return ok_left and ok_right
        return False


    async def watcher(self, message: Message):
        if not isinstance(message, Message) or not self._db:
            return
        if getattr(message, "out", False) or not getattr(message, "is_group", False):
            return
        sender = getattr(message, "sender_id", None)
        if not sender or sender == self._tg_id:
            return
        now = time.time()
        for scope in ("global", str(getattr(message, "chat_id", ""))):
            entry = self._sw_all().get(scope, {}).get(str(sender))
            if entry is not None and (entry == 0 or entry > now):
                self._fire_delete(message.chat_id, [message.id])
                return
