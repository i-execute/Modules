# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (2, 10, 0)
# meta developer: Execute_forge.t.me

import asyncio
import base64
import hashlib
import io
import json
import logging
import os
import re
import secrets
import tempfile
import time
import zlib
from collections import Counter, OrderedDict
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from html import escape, unescape
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp
from PIL import Image, ImageDraw, ImageFont
from telethon import events
from telethon import utils as tg_utils
from telethon.errors import BadRequestError
from telethon.tl import functions
from telethon.tl import types as tl
from telethon.tl.types import (
    Channel,
    ChannelForbidden,
    Chat,
    ChatForbidden,
    Message,
    User,
)
from telethon.utils import get_input_user, get_peer_id

from .. import loader, utils

logger = logging.getLogger(__name__)
PERIODS = ("day", "week", "month", "year")
TRACKERS = ("messages", "text", "media", "dialogs", "reactions", "commands", "inline", "runtime")
LEGACY = ("messages", "commands", "stickers", "photos", "videos", "inline")
RANKS = ("chat", "cmd", "mod", "pack", "in_pack", "sticker")
CHAT_TYPES = ("private", "groups", "channels")
HISTORY = 730
EPOCH = date(1970, 1, 1)
BLOCK_LIMIT = 16 * 1024 * 1024
ICONS = {
    "overview": (5936143551854285132, '\U0001f4ca'),
    "loading": (5891211339170326418, '\u231b\ufe0f'),
    "settings": (5904258298764334001, '\u2699\ufe0f'),
    "dialogs": (6032609071373226027, '\U0001f465'),
    "media": (6030506650522096180, '\U0001f4f7'),
    "activity": (5938539885907415367, '\U0001f4c8'),
    "account": (6032994772321309200, '\U0001f464'),
    "messages": (6030784887093464891, '\U0001f4ac'),
    "commands": (6039404727542747508, '\u2328'),
    "more": (5776424837786374634, '\U0001f39b'),
    "app": (6028115612163641653, '\u2601'),
    "close": (6030757850274336631, '\u274c'),
    "back": (5960671702059848143, '\u2b05\ufe0f'),
    "refresh": (6030657343744644592, '\U0001f501'),
    "modules": (6037475557082403885, '\U0001f4c1'),
    "inline": (6030400221232501136, '\U0001f916'),
    "runtime": (6037268453759389862, '\u23f2\ufe0f'),
    "records": (6037428784888549034, '\U0001f947'),
    "history": (5850317551090800862, "\u23f0"),
    "day": (5850317551090800862, '\u23f0'),
    "week": (5775896410780079073, '\U0001f553'),
    "month": (6037268453759389862, '\u23f2\ufe0f'),
    "year": (5891211339170326418, '\u231b\ufe0f'),
    "text": (5920046907782074235, '\U0001f4dd'),
    "reactions": (6037533152593842454, '\u2764\ufe0f'),
    "chart": (5938539885907415367, '\U0001f4c8'),
    "heat": (6032949275732742941, '\U0001f3af'),
    "wrapped": (5773677501825945508, '\U0001f381'),
    "verify": (6032850693348399258, '\U0001f50e'),
    "publish": (6039573425268201570, '\U0001f4e4'),
    "verify_botfather": (6030400221232501136, '\U0001f916'),
    "register": (6032924188828767321, '\u2795'),
}


class _Panel:
    def __init__(self, owner, chat_id):
        self.sender_id = owner
        self.chat_id = chat_id
        self.key = secrets.token_hex(12)
        self.message_id = None
        self.inline_id = None
        self.result = None
        self.actions = {}
        self.ready = asyncio.Event()
        self.lock = asyncio.Lock()
        self.expires = time.monotonic() + 86400


@loader.tds
class Statistics(loader.Module):
    """Account statistics and personal activity reports"""

    strings = {
        "name": "Statistics",
        "account_stats": "<b>Account Statistics</b>\n<blockquote><b>Folders:</b> <code>{folders}</code>\n<b>Total chats:</b> <code>{chats}</code>\n<b>Archived:</b> <code>{archived}</code></blockquote>\n<blockquote><b>Users:</b> <code>{users}</code>\n<b>Bots:</b> <code>{bots}</code>\n<b>Groups:</b> <code>{groups}</code> (forums: <code>{forums}</code>)\n<b>Channels:</b> <code>{channels}</code>\n<b>Channel direct messages:</b> <code>{monoforums}</code>\n<b>Deleted accounts:</b> <code>{deleted}</code></blockquote>\n<blockquote><b>Contacts:</b> <code>{contacts}</code>\n<b>Blocked:</b> <code>{blocked}</code></blockquote>\n<blockquote><b>Timezone:</b> UTC{timezone_str}\n<b>Current time:</b> {current_time}</blockquote>",
        "overview": "Overview",
        "history": "History",
        "older": "Earlier",
        "newer": "Later",
        "archive": "Old counters",
        "navigation": "Messages|Media|Dialogs|Commands|History|Records|More|Close",
        "account": "Account",
        "messages": "Sent",
        "incoming": "Received",
        "chat_type": "Chat type",
        "sent_col": "Sent",
        "received_col": "Received",
        "direct_label": "Direct",
        "group_label": "Groups",
        "channel_label": "Channels",
        "top_private": "Top DMs",
        "top_groups": "Top groups",
        "by_sent": "By messages sent",
        "unsplit": "Earlier totals, both directions",
        "all_chats": "All chats",
        "media_type": "Media",
        "all_messages": "All messages",
        "replies": "Replies",
        "forwards": "Forwards",
        "edits": "Edits",
        "letters": "Characters",
        "words": "Words",
        "length": "Mean text length",
        "response": "Mean direct reply, s",
        "reactions_sent": "Reactions given",
        "reactions_received": "Reactions received",
        "media": "Media",
        "stickers": "Stickers",
        "photos": "Photos",
        "videos": "Videos",
        "gifs": "GIF",
        "documents": "Documents",
        "music": "Audio",
        "voice": "Voice notes",
        "voice_s": "Voice duration, s",
        "round": "Video notes",
        "round_s": "Video notes, s",
        "dialogs": "Dialogs",
        "active": "Active dialogs",
        "new": "First seen dialogs",
        "private": "Direct messages",
        "groups": "Group messages",
        "channels": "Channel posts",
        "commands": "Commands",
        "modules": "Modules",
        "failed": "Failed",
        "success": "Completed",
        "latency": "Mean duration, ms",
        "inline": "Via bots",
        "more": "More",
        "unknown": "Unavailable",
        "forms": "Forms opened",
        "buttons": "Button taps",
        "inputs": "Input submissions",
        "queries": "Inline queries",
        "runtime": "Feroku",
        "starts": "Feroku starts",
        "uptime": "Online, min",
        "activity": "Activity",
        "records": "Records",
        "peak": "Peak hour",
        "best": "Best day",
        "streak": "Current streak, days",
        "longest": "Longest streak",
        "change": "Sent vs previous period",
        "periods": "Day Week Month Year",
        "day": "Today",
        "week": "Week",
        "month": "Month",
        "year": "Year",
        "invalid": "Choose two dates in the last 730 days, oldest first.",
        "loading": "<b>Collecting account statistics…</b>",
        "labels": "<b>Fetching names from Telegram…</b>",
        "failure": "<b>Statistics</b>\n<blockquote>Could not complete the operation. Try again.</blockquote>",
        "wrapped": "Period recap",
        "chart": "Daily activity",
        "heat": "By weekday and hour",
        "top": "Top 5",
        "back": "Back",
        "close": "Close",
        "refresh": "Refresh",
        "settings": "Trackers",
        "on": "On",
        "off": "Off",
        "text": "Text",
        "reactions": "Reactions",
        "season": "Available from December 1 through January 10",
        "invitation": "<b>Your {year} in Telegram</b>\n<blockquote>Your year in review is ready. Open it by January 10.</blockquote>",
        "app": "Year in review",
        "verify": "Check URL",
        "verify_botfather": "Check in BotFather",
        "missing_app": "Telegram could not find the Statistics link. BotFather will check for existing apps before registration.",
        "register": "Register Statistics",
        "checking_bot": "<b>Checking BotFather…</b>",
        "exists": "An app may already exist. Set its direct link in MINI_APP_LINK.",
        "stopped": "Unexpected BotFather reply. Registration stopped. Check /myapps before retrying.",
        "verified": "Telegram URL matches. No changes needed.",
        "different": "Telegram points to a different URL. Nothing was changed.",
        "needs_open": "Open this app in Telegram once to confirm, then check again.",
        "no_link": "Set MINI_APP_LINK to the direct link for this inline bot.",
        "unconfirmed": "Telegram could not confirm the URL. Try again later.",
        "hosting_up": "Serverless page is available.",
        "publish_failed": "Could not publish the snapshot.",
        "hosting_down": "Serverless health check failed.",
        "preview": "Cover image",
        "publish": "Publish snapshot",
        "opening": "<b>Checking Mini App…</b>",
        "deploy": "<b>Publishing Mini App…</b>",
        "configured": "Set TGCLOUD_TOKEN in the module configuration. Use a separate CLI access token.",
        "notice": "Publish your annual totals without names to your Telegram Serverless app. Only your account can request the report. Register this URL in BotFather.",
        "conflict": "Unrelated static files found. Deployment stopped to preserve them.",
        "app_setup": "Mini App setup",
        "open": "Open Mini App",
        "available": "Activity since",
        "partial": "Some account data is unavailable.",
        "nodata": "No data yet",
        "limit": "Limited to recent chats",
        "tz": "UTC offset in hours",
        "banner": "Account banner URL",
        "token": "Telegram Serverless CLI access token",
        "link": "Mini App link from BotFather",
        "sync": "Restore missing Mini App files automatically",
        "stickertop": "Sticker sets",
        "ratio": "Sent share",
        "snapshot": "Last snapshot",
        "timeline": "Daily messages",
        "hourly": "By hour",
        "days": "Mon Tue Wed Thu Fri Sat Sun",
    }

    strings_ru = {
        "account_stats": "<b>Статистика аккаунта</b>\n<blockquote><b>Папки:</b> <code>{folders}</code>\n<b>Всего чатов:</b> <code>{chats}</code>\n<b>В архиве:</b> <code>{archived}</code></blockquote>\n<blockquote><b>Пользователи:</b> <code>{users}</code>\n<b>Боты:</b> <code>{bots}</code>\n<b>Группы:</b> <code>{groups}</code> (форумы: <code>{forums}</code>)\n<b>Каналы:</b> <code>{channels}</code>\n<b>Личка каналов:</b> <code>{monoforums}</code>\n<b>Удаленные аккаунты:</b> <code>{deleted}</code></blockquote>\n<blockquote><b>Контакты:</b> <code>{contacts}</code>\n<b>Заблокировано:</b> <code>{blocked}</code></blockquote>\n<blockquote><b>Часовой пояс:</b> UTC{timezone_str}\n<b>Текущее время:</b> {current_time}</blockquote>",
        "overview": "Обзор",
        "history": "История",
        "older": "Раньше",
        "newer": "Позже",
        "archive": "Старые счётчики",
        "navigation": "Сообщ.|Медиа|Чаты|Команды|История|Рекорды|Ещё|Закрыть",
        "account": "Аккаунт",
        "messages": "Отправлено",
        "incoming": "Получено",
        "chat_type": "Тип чата",
        "sent_col": "Отправлено",
        "received_col": "Получено",
        "direct_label": "Личные",
        "group_label": "Группы",
        "channel_label": "Каналы",
        "top_private": "Топ ЛС",
        "top_groups": "Топ групп",
        "by_sent": "По числу моих сообщений",
        "unsplit": "Ранее, без разбивки",
        "all_chats": "Все чаты",
        "media_type": "Медиа",
        "all_messages": "Все сообщения",
        "replies": "Ответы",
        "forwards": "Пересылки",
        "edits": "Правки",
        "letters": "Символы",
        "words": "Слова",
        "length": "Средняя длина текста",
        "response": "Среднее время ответа в ЛС, с",
        "reactions_sent": "Реакции от меня",
        "reactions_received": "Реакции мне",
        "media": "Медиа",
        "stickers": "Стикеры",
        "photos": "Фото",
        "videos": "Видео",
        "gifs": "GIF",
        "documents": "Документы",
        "music": "Музыка",
        "voice": "Голосовые",
        "voice_s": "Голосовые, с",
        "round": "Кружочки",
        "round_s": "Кружочки, с",
        "dialogs": "Диалоги",
        "active": "Активные диалоги",
        "new": "Впервые замечены",
        "private": "Личные сообщения",
        "groups": "Сообщения в группах",
        "channels": "Посты каналов",
        "commands": "Команды",
        "modules": "Модули",
        "failed": "Ошибки",
        "success": "Завершено",
        "latency": "Среднее время, мс",
        "inline": "Через ботов",
        "more": "Ещё",
        "unknown": "Нет доступа",
        "forms": "Открыто форм",
        "buttons": "Нажатия",
        "inputs": "Вводы",
        "queries": "Инлайн-запросы",
        "runtime": "Feroku",
        "starts": "Запуски Feroku",
        "uptime": "В сети, мин",
        "activity": "Активность",
        "records": "Рекорды",
        "peak": "Пиковый час",
        "best": "Лучший день",
        "streak": "Серия дней",
        "longest": "Лучшая серия",
        "change": "К прошлому периоду",
        "periods": "День Нед Мес Год",
        "day": "Сегодня",
        "week": "Неделя",
        "month": "Месяц",
        "year": "Год",
        "invalid": "Укажи две даты за последние 730 дней, сначала раннюю.",
        "loading": "<b>Собираю статистику аккаунта…</b>",
        "labels": "<b>Получаю названия из Telegram…</b>",
        "failure": "<b>Statistics</b>\n<blockquote>Не удалось выполнить операцию. Попробуй ещё раз.</blockquote>",
        "wrapped": "Итоги периода",
        "chart": "По дням",
        "heat": "По дням недели и часам",
        "top": "Топ 5",
        "back": "Назад",
        "close": "Закрыть",
        "refresh": "Обновить",
        "settings": "Трекеры",
        "on": "Вкл",
        "off": "Выкл",
        "text": "Текст",
        "reactions": "Реакции",
        "season": "Доступно с 1 декабря по 10 января включительно",
        "invitation": "<b>Твой {year} год в Telegram</b>\n<blockquote>Итоги года уже доступны. Загляни в мини-приложение до конца 10 января.</blockquote>",
        "app": "Итоги года",
        "verify": "Проверить URL",
        "verify_botfather": "Проверить в BotFather",
        "missing_app": "Telegram не нашёл ссылку Statistics. Перед регистрацией проверю список приложений у BotFather.",
        "register": "Создать Statistics",
        "checking_bot": "<b>Проверяю BotFather…</b>",
        "exists": "Приложение уже может существовать. Укажи его прямую ссылку в MINI_APP_LINK.",
        "stopped": "Неожиданный ответ BotFather. Регистрация остановлена. Перед повтором проверь /myapps.",
        "verified": "URL в Telegram совпадает. Изменения не нужны.",
        "different": "В Telegram указан другой URL. Настройки не изменены.",
        "needs_open": "Сначала открой приложение в Telegram и подтверди запуск. Затем повтори проверку.",
        "no_link": "Укажи в MINI_APP_LINK прямую ссылку на приложение этого инлайн-бота.",
        "unconfirmed": "Не удалось подтвердить URL через Telegram. Повтори проверку позже.",
        "hosting_up": "Страница Serverless доступна.",
        "publish_failed": "Не удалось опубликовать сводку.",
        "hosting_down": "Страница Serverless не прошла проверку.",
        "preview": "Обложка",
        "publish": "Обновить снимок",
        "opening": "<b>Проверяю приложение…</b>",
        "deploy": "<b>Публикую приложение…</b>",
        "configured": "Укажи TGCLOUD_TOKEN в конфиге модуля. Нужен отдельный токен CLI.",
        "notice": "Опубликуй итоги года без имён в Telegram Serverless. Запросить отчёт сможет только твой аккаунт. Укажи этот URL в BotFather.",
        "conflict": "Найдены другие статические файлы. Публикация остановлена, чтобы их сохранить.",
        "app_setup": "Настроить Mini App",
        "open": "Открыть приложение",
        "available": "Наблюдение с",
        "partial": "Часть данных аккаунта недоступна.",
        "nodata": "Пока нет данных",
        "limit": "Учтены недавние чаты",
        "tz": "Смещение UTC в часах",
        "banner": "Ссылка на баннер аккаунта",
        "token": "Токен CLI Telegram Serverless",
        "link": "Ссылка на приложение из BotFather",
        "sync": "Автоматически восстанавливать отсутствующие файлы приложения",
        "stickertop": "Наборы стикеров",
        "ratio": "Доля исходящих",
        "snapshot": "Последний снимок",
        "timeline": "Сообщения по дням",
        "hourly": "По часам",
        "days": "Пн Вт Ср Чт Пт Сб Вс",
    }

    def _tz(self):
        return timezone(timedelta(hours=self.config["timezone_offset"]))

    def _now(self):
        return datetime.now(self._tz())

    def _now_str(self):
        return self._now().strftime("%d.%m.%Y %H:%M:%S")

    def _tz_label(self):
        o = self.config["timezone_offset"]
        return f"+{o}" if o >= 0 else str(o)

    def _dialog_kind(self, ent):
        if isinstance(ent, User):
            if getattr(ent, "deleted", False):
                return "deleted"
            if getattr(ent, "bot", False):
                return "bots"
            if getattr(ent, "is_self", False):
                return None
            return "users"
        if isinstance(ent, Channel):
            if getattr(ent, "monoforum", False):
                return "monoforums"
            if getattr(ent, "broadcast", False):
                return "channels"
            return "groups"
        if isinstance(ent, Chat):
            return "groups"
        return None

    async def _count_dialogs(self):
        counts = dict.fromkeys(
            ("users", "bots", "groups", "forums", "channels", "monoforums", "deleted", "chats", "archived"),
            0,
        )
        seen = set()
        try:
            async for d in self._client.iter_dialogs():
                ent = d.entity
                try:
                    key = get_peer_id(d.dialog.peer)
                except Exception:
                    key = d.id
                if key in seen:
                    continue
                seen.add(key)
                if isinstance(ent, Chat) and (
                    getattr(ent, "migrated_to", None) or getattr(ent, "deactivated", False)
                ):
                    continue
                counts["chats"] += 1
                if d.archived:
                    counts["archived"] += 1
                if isinstance(ent, (ChannelForbidden, ChatForbidden)):
                    continue
                kind = self._dialog_kind(ent)
                if kind:
                    counts[kind] += 1
                if kind == "groups" and getattr(ent, "forum", False):
                    counts["forums"] += 1
        except Exception:
            counts["partial"] = True
        return counts

    def __init__(self):
        def option(name, default, label, validator):
            return loader.ConfigValue(name, default, lambda: self.strings[label], validator=validator)

        self._premium = False
        self.config = loader.ModuleConfig(
            option("timezone_offset", 3, "tz", loader.validators.Integer(minimum=-12, maximum=14)),
            option("banner_url", "", "banner", loader.validators.String()),
            option("TGCLOUD_TOKEN", "", "token", loader.validators.Hidden()),
            option("MINI_APP_LINK", "", "link", loader.validators.String()),
            option("AUTO_RESTORE", False, "sync", loader.validators.Boolean()),
        )

    def _dates(self, period):
        today = self._now().date()
        if period == "day":
            return today, today
        if period == "week":
            return today - timedelta(days=today.weekday()), today
        if period == "month":
            return today.replace(day=1), today
        if period == "year":
            return today.replace(month=1, day=1), today
        start, end = map(date.fromisoformat, period.split())
        if start == end and start <= today and (
            start.isoformat() in self._data["days"]
            or start.isoformat() == self._data["legacy"].get("day", [None])[0]
        ):
            return start, end
        if not today - timedelta(days=HISTORY - 1) <= start <= end <= today:
            raise ValueError
        return start, end

    def _initial(self):
        return dict(
            since=self._now().date().isoformat(),
            legacy={},
            days={},
            disabled=[],
            salt=secrets.token_hex(16),
            seen={},
            record=[0, ""],
        )

    @staticmethod
    def _pack(value):
        raw = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
        if len(raw) > BLOCK_LIMIT:
            raise ValueError("Statistics block too large")
        return base64.b64encode(zlib.compress(raw, 6)).decode("ascii")

    @staticmethod
    def _unpack(value):
        stream = zlib.decompressobj()
        raw = stream.decompress(base64.b64decode(value, validate=True), BLOCK_LIMIT + 1)
        if not stream.eof or stream.unused_data or len(raw) > BLOCK_LIMIT:
            raise ValueError("Invalid Statistics block")
        return json.loads(raw)

    def _restore(self, stored):
        data = deepcopy(stored) if stored else self._initial()
        seen_block = data.pop("seen_z1", None)
        if seen_block is not None:
            tags = self._unpack(seen_block)
            if not isinstance(tags, list) or len(tags) != len(set(tags)):
                raise ValueError("Invalid Statistics dialog index")
            data["seen"] = dict.fromkeys(tags, 1)
        tags = list(data["seen"])
        months = data.pop("months_z1", {})
        days = data["days"]
        changed = {day[:7] for day in days}
        for month, block in months.items():
            for day, counters in self._unpack(block).items():
                key = (EPOCH + timedelta(days=int(day))).isoformat()
                if key[:7] != month or key in days or not isinstance(counters, dict):
                    raise ValueError("Invalid Statistics history")
                if "chat" in counters:
                    chats = {}
                    for ref, count in counters["chat"].items():
                        if ref.startswith("@"):
                            index = int(ref[1:])
                            if not 0 <= index < len(tags):
                                raise ValueError("Invalid Statistics dialog reference")
                            ref = tags[index]
                        chats[ref] = count
                    counters["chat"] = chats
                days[key] = counters
        self._seen_block = seen_block
        self._tag_ids = {tag: i for i, tag in enumerate(tags)}
        self._months = months
        self._changed_months = changed
        self._open_day = None
        return data

    def _snapshot(self):
        today = self._now().date().isoformat()
        days = self._data["days"]
        if today != self._open_day:
            self._changed_months.add(today[:7])
            if self._open_day:
                self._changed_months.add(self._open_day[:7])
        seen = self._data["seen"]
        if self._seen_block is None or len(seen) != len(self._tag_ids):
            self._tag_ids = {tag: i for i, tag in enumerate(seen)}
            self._seen_block = self._pack(list(seen))
        if self._changed_months:
            grouped = {month: {} for month in self._changed_months}
            for day, counters in days.items():
                if day == today or day[:7] not in grouped:
                    continue
                row = counters.copy()
                if "chat" in row:
                    row["chat"] = {
                        f"@{self._tag_ids[tag]}" if tag in self._tag_ids else tag: count
                        for tag, count in row["chat"].items()
                    }
                grouped[day[:7]][(date.fromisoformat(day) - EPOCH).days] = row
            for month, rows in grouped.items():
                if rows:
                    self._months[month] = self._pack(rows)
                else:
                    self._months.pop(month, None)
            self._changed_months.clear()
            self._open_day = today
        snapshot = {k: deepcopy(v) for k, v in self._data.items() if k not in ("days", "seen")}
        snapshot["days"] = {today: deepcopy(days[today])} if today in days else {}
        snapshot["months_z1"] = self._months.copy()
        snapshot["seen_z1"] = self._seen_block
        return snapshot

    def _import_counters(self):
        legacy = self._data.setdefault("legacy", {})
        for period in PERIODS:
            if period in legacy:
                continue
            reset = self.get(f"cnt_{period}_reset_ts")
            if not isinstance(reset, (int, float)) or not reset:
                continue
            try:
                start = datetime.fromtimestamp(reset, self._tz()).date()
            except (ValueError, OverflowError, OSError):
                continue
            counts = {}
            for key in LEGACY:
                value = self.get(f"cnt_{period}_{key}", 0)
                if isinstance(value, int) and value > 0:
                    counts[key] = value
            if counts:
                legacy[period] = [start.isoformat(), counts]

    async def client_ready(self, client, db):
        self._client, self._db = client, db
        self._owner = client.tg_id
        self._rich_bot = None
        self._panels = OrderedDict()
        self._premium = False
        if hasattr(client, "get_me"):
            try:
                me = await asyncio.wait_for(client.get_me(), 10)
                self._premium = bool(getattr(me, "premium", False))
            except Exception as exc:
                logger.debug("Statistics account status: %s", type(exc).__name__)
        self._data = self._restore(self.get("activity_v2"))
        self._streak_cache = None
        notices = self._data.setdefault("recap_notices", {})
        if old_year := self._data.pop("recap_notice", None):
            notices[str(old_year)] = True
        self._import_counters()
        self._disabled = set(self._data["disabled"])
        self._dirty = True
        self._names = OrderedDict()
        self._packs = OrderedDict()
        self._pack_refs = OrderedDict()
        self._recent = OrderedDict()
        self._pending = OrderedDict()
        self._reaction_state = OrderedDict()
        self._account_cache = None
        self._account_lock = asyncio.Lock()
        self._cloud_lock = asyncio.Lock()
        self._clock = time.monotonic()
        self._last_check = -1800
        self._check_day = None
        self._hooks = hasattr(self.allmodules, "subscribe_activity")
        if self._hooks:
            self.allmodules.subscribe_activity(self._event)
        if "runtime" not in self._disabled and not getattr(self.allmodules, "_statistics_started", False):
            self._add(starts=1)
        self.allmodules._statistics_started = True
        self._flush()
        self._url_status = None
        self._url_lock = asyncio.Lock()
        binding = self._data.get("mini_app", {})
        if binding.get("link") != self._app_link() or binding.get("url") != self._base_url():
            self._data.pop("mini_app", None)
            self._dirty = True
            self._flush()
        self._startup = self.create_task(self._startup_cloud()) if self._base_url() else None
        self._worker = self.create_task(self._maintain())

    async def on_unload(self):
        self._detach()
        if startup := getattr(self, "_startup", None):
            startup.cancel()
            await asyncio.gather(startup, return_exceptions=True)
        if getattr(self, "_hooks", False):
            self.allmodules.unsubscribe_activity(self._event)
        if worker := getattr(self, "_worker", None):
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
            self._tick()
            self._flush()

    def _tick(self):
        now = time.monotonic()
        seconds = int(now - self._clock)
        self._clock += seconds
        if seconds and "runtime" not in self._disabled:
            self._add(seconds=seconds)

    def _flush(self):
        if self._dirty:
            self._data["disabled"] = sorted(self._disabled)
            if self.set("activity_v2", self._snapshot()) is not False:
                self._dirty = False

    async def _maintain(self):
        while True:
            await asyncio.sleep(30)
            try:
                self._expire_panels()
                self._tick()
                self._flush()
                now = self._now()
                day = now.date()
                if self._base_url() and (
                    self._check_day != day or time.monotonic() - self._last_check >= 1800
                ):
                    self._check_day = day
                    self._last_check = time.monotonic()
                    async with self._cloud_lock:
                        await self._season_sync(now)
            except Exception as exc:
                logger.warning("Statistics maintenance: %s", type(exc).__name__)

    @staticmethod
    def _season(now):
        if now.month == 12:
            return now.year
        if now.month == 1 and now.day <= 10:
            return now.year - 1
        return None

    async def _startup_cloud(self):
        try:
            async with self._cloud_lock:
                now = self._now()
                await self._season_sync(now, startup=True)
                self._check_day = now.date()
                self._last_check = time.monotonic()
        except Exception as exc:
            logger.warning("Statistics Serverless startup: %s", type(exc).__name__)

    async def _season_sync(self, now, startup=False):
        year = self._season(now)
        fresh = self._data.get("recap_sync") == self._sync_key(now)
        notified = self._data["recap_notices"].get(str(year), False)
        if not startup and (not year or (fresh and notified and not self.config["AUTO_RESTORE"])):
            return
        if startup:
            await self._publish("year", check_only=fresh or not year)
            if not await self._healthy() or not year:
                return
        link = self._app_link()
        if not link or await self._check_url() not in ("verified", "needs_open"):
            return
        if not startup and (not fresh or self.config["AUTO_RESTORE"]):
            if not await self._ensure_app("year", publish=not fresh):
                return
        if notified or self._season(self._now()) != year:
            return
        if not startup and fresh and not self.config["AUTO_RESTORE"] and not await self._healthy():
            return
        markup = self.inline.generate_markup([[{"text": self.strings["open"], "url": link}]])
        await self.inline.bot.send_message(
            self._owner, self.strings["invitation"].format(year=year), reply_markup=markup
        )
        self._data["recap_notices"][str(year)] = True
        self._dirty = True
        self._flush()

    def _sync_key(self, now):
        return [now.date().isoformat(), self._base_url(), self.config["timezone_offset"], HEALTH]

    def _bucket(self):
        today = self._now().date()
        key = today.isoformat()
        days = self._data["days"]
        if key != self._open_day:
            self._changed_months.add(key[:7])
        days.setdefault(key, {})
        self._dirty = True
        return days[key]

    def _add(self, **values):
        bucket = self._bucket()
        for k, v in values.items():
            bucket[k] = bucket.get(k, 0) + v
        if values.get("messages") and bucket["messages"] > self._data["record"][0]:
            self._data["record"] = [bucket["messages"], self._now().date().isoformat()]

    def _rank(self, kind, key):
        bucket = self._bucket()
        table = bucket.setdefault(kind, {})
        if key not in table and len(table) >= 256:
            bucket["limited"] = 1
            return
        table[key] = table.get(key, 0) + 1

    def _event(self, kind, command="", module="", elapsed_ms=0):
        if kind.startswith("command_") and "commands" not in self._disabled:
            if kind == "command_started":
                self._add(commands=1)
                self._rank("cmd", command)
                self._rank("mod", module)
            elif kind in ("command_finished", "command_failed"):
                self._add(ms=elapsed_ms, **{"success" if kind == "command_finished" else "failed": 1})
        elif kind in ("inline_input", "form_opened") and "inline" not in self._disabled:
            self._add(**{"forms" if kind == "form_opened" else "inputs": 1})

    @staticmethod
    def _remember(table, key, value):
        table[key] = value
        table.move_to_end(key)
        if len(table) > 4096:
            table.popitem(last=False)

    def _tag(self, chat):
        return hashlib.blake2s(
            str(chat).encode(), key=bytes.fromhex(self._data["salt"]), digest_size=8
        ).hexdigest()

    def _dialog(self, message, chat, out):
        tag = self._tag(chat)
        name = tg_utils.get_display_name(message.chat)
        if name:
            self._remember(self._names, tag, name)
        private = message.is_private
        kind = 0 if private else 1 if message.is_group else 2
        direction = "out_" if out else "in_"
        bucket = self._bucket()
        counter = direction + CHAT_TYPES[kind]
        bucket[counter] = bucket.get(counter, 0) + 1
        chats = bucket.setdefault("chat", {})
        counts = chats.get(tag)
        if not isinstance(counts, list):
            counts = [kind, 0, 0]
            if tag in chats:
                counts.append(chats[tag])
            chats[tag] = counts
        counts[1 if out else 2] += 1
        seen = self._data["seen"]
        if tag not in seen:
            if len(seen) < 10000:
                seen[tag] = 1
                self._add(new=1)
            else:
                self._add(limited=1)
        if not private or chat == self._owner:
            return
        if not out:
            self._remember(self._pending, chat, time.monotonic())
        elif chat in self._pending:
            self._add(reply_s=int(time.monotonic() - self._pending.pop(chat)), answered=1)

    def _media(self, m, out):
        def count(**values):
            if out:
                self._add(**values)
            else:
                self._add(**{"in_" + k: v for k, v in values.items()})

        if m.sticker:
            count(stickers=1)
            for attr in m.sticker.attributes:
                if isinstance(attr, tl.DocumentAttributeSticker):
                    pack = getattr(attr.stickerset, "short_name", None) or getattr(
                        attr.stickerset, "id", None
                    )
                    if pack:
                        self._rank("pack" if out else "in_pack", str(pack))
                        self._remember(self._pack_refs, str(pack), attr.stickerset)
                    break
        elif m.photo and not m.web_preview:
            count(photos=1)
        elif m.voice or m.video_note:
            duration = round(m.file.duration or 0)
            if m.voice:
                count(voice=1, voice_s=duration)
            else:
                count(round=1, round_s=duration)
        elif m.gif:
            count(gifs=1)
        elif m.video:
            count(videos=1)
        elif m.audio:
            count(music=1)
        elif m.document:
            count(documents=1)

    @loader.watcher("only_messages")
    async def watcher(self, message: Message):
        if not isinstance(message, Message) or message.action or not message.chat_id or not message.id:
            return
        chat = message.chat_id
        out = bool(message.out or message.sender_id == self._owner)
        key = (chat, message.id)
        if key in self._recent:
            return
        self._remember(self._recent, key, out)
        values = {}
        if "messages" not in self._disabled:
            values["messages" if out else "incoming"] = 1
            if out:
                values[f"h{self._now().hour}"] = 1
                if message.is_reply:
                    values["replies"] = 1
                if message.fwd_from:
                    values["forwards"] = 1
        if out and "text" not in self._disabled and message.raw_text:
            values.update(letters=len(message.raw_text), words=len(message.raw_text.split()), texts=1)
        if out and message.via_bot_id and "inline" not in self._disabled:
            values["inline"] = 1
        if values:
            self._add(**values)
        if "dialogs" not in self._disabled:
            self._dialog(message, chat, out)
        if "media" not in self._disabled and message.media:
            self._media(message, out)
        if not out:
            return
        if not self._hooks and "commands" not in self._disabled and not message.fwd_from:
            for prefix in sorted(self.get_prefixes(), key=len, reverse=True):
                if (message.raw_text or "").startswith(prefix):
                    parts = message.raw_text[len(prefix) :].split()
                    if parts:
                        cmd, fn = self.allmodules.dispatch(parts[0])
                        if fn:
                            self._event(
                                "command_started", cmd.split()[0], type(getattr(fn, "__self__", fn)).__name__
                            )
                    break

    @loader.raw_handler(tl.UpdateEditMessage, tl.UpdateEditChannelMessage, tl.UpdateMessageReactions)
    async def activity_update(self, update):
        if not isinstance(update, tl.UpdateMessageReactions):
            m = update.message
            if (
                "messages" not in self._disabled
                and getattr(m, "out", False)
                and getattr(m, "edit_date", None)
                and not m.edit_hide
            ):
                self._add(edits=1)
            return
        if "reactions" in self._disabled or update.reactions.min:
            return
        key = (get_peer_id(update.peer), update.msg_id)
        counts = update.reactions.results
        own = {bytes(r.reaction) for r in counts if r.chosen_order is not None}
        others = max(0, sum(r.count for r in counts) - len(own))
        old = self._reaction_state.get(key)
        self._remember(self._reaction_state, key, (own, others))
        if old is None and key not in self._recent:
            return
        prior, total = old or (set(), 0)
        self._add(
            reactions_sent=len(own - prior),
            reactions_received=max(0, others - total) if self._recent.get(key) else 0,
        )

    @loader.need_update("inline_query")
    async def on_query(self, event):
        if event.sender_id == self._owner and "inline" not in self._disabled:
            self._add(queries=1)

    @loader.need_update("callback_query")
    async def on_button(self, event):
        if event.sender_id == self._owner and "inline" not in self._disabled:
            self._add(buttons=1)

    @loader.need_update("chosen_inline_result")
    async def on_chosen(self, event):
        if self._hooks or event.user_id != self._owner or "inline" in self._disabled:
            return
        parts = event.query.split()
        if not parts:
            return
        units = getattr(self.inline, "_units", {})
        unit = units.get(event.query)
        if unit and unit.get("type") == "form" and unit.get("_chosen_result_id", event.id) == event.id:
            self._event("form_opened")
            return
        for unit in units.values():
            buttons = getattr(self.inline, "_input_buttons", None)
            if buttons:
                items = buttons(unit)
            else:
                items = (button for row in unit.get("buttons", []) for button in (row if isinstance(row, list) else [row]))
            if any(isinstance(b, dict) and "input" in b and b.get("_switch_query") == parts[0] for b in items):
                self._event("inline_input")
                return

    async def _resolve(self, section, missing):
        if section == "dialogs":
            if missing:
                async for dialog in self._client.iter_dialogs():
                    tag = self._tag(dialog.id)
                    if tag in missing and dialog.name:
                        self._remember(self._names, tag, dialog.name)
                        missing.remove(tag)
                        if not missing:
                            break
        elif section == "media":
            if any(key.isdigit() and key not in self._pack_refs for key in missing):
                installed = await self._client(functions.messages.GetAllStickersRequest(hash=0))
                for pack in installed.sets:
                    if str(pack.id) in missing:
                        self._remember(self._packs, str(pack.id), (pack.title, pack.short_name))
            for key in missing - self._packs.keys():
                ref = self._pack_refs.get(key)
                if not ref and not key.isdigit():
                    ref = tl.InputStickerSetShortName(key)
                if ref:
                    try:
                        pack = (await self._client(functions.messages.GetStickerSetRequest(ref, hash=0))).set
                    except BadRequestError:
                        continue
                    self._remember(self._packs, key, (pack.title, pack.short_name))

    async def _labels(self, call, section, report):
        kind, cache = ("chat", self._names) if section == "dialogs" else ("pack", self._packs)
        if section == "dialogs":
            keys = {key for key, _ in report["ranks"][kind].most_common(5)}
            for category in ("private", "groups"):
                keys.update(tag for tag, _ in self._top_chats(report, category))
        else:
            keys = {key for key, _ in (report["ranks"]["pack"] + report["ranks"]["in_pack"]).most_common(5)}
        missing = keys - cache.keys()
        if not missing:
            return
        await self._edit(call, self.strings["labels"], reply_markup=[])
        try:
            await asyncio.wait_for(self._resolve(section, missing), 8)
        except Exception as exc:
            logger.debug("Statistics labels: %s", type(exc).__name__)

    def _report(self, period):
        start, end = self._dates(period)
        size = (end - start).days + 1
        days = self._data["days"]
        totals = Counter()
        ranks = {k: Counter() for k in RANKS}
        peers = {kind: {} for kind in CHAT_TYPES}
        series = []
        heat = [[0] * 24 for _ in range(7)]
        previous = 0
        for offset in range(size):
            current = start + timedelta(days=offset)
            previous += days.get((current - timedelta(days=size)).isoformat(), {}).get("messages", 0)
            row = days.get(current.isoformat(), {})
            series.append(row.get("messages", 0))
            for key, v in row.items():
                if key == "chat":
                    for tag, counts in v.items():
                        if isinstance(counts, int):
                            ranks["chat"][tag] += counts
                            continue
                        category, sent, received, *old = counts
                        ranks["chat"][tag] += sent + received + sum(old)
                        pair = peers[CHAT_TYPES[category]].setdefault(tag, [0, 0])
                        pair[0] += sent
                        pair[1] += received
                elif key in ranks:
                    ranks[key].update(v)
                else:
                    totals[key] += v
            for i in range(24):
                heat[current.weekday()][i] += row.get(f"h{i}", 0)
        legacy = self._data["legacy"].get("day" if period not in PERIODS and size == 1 else period)
        if legacy and legacy[0] == start.isoformat():
            totals.update(legacy[1])
        hours = [totals[f"h{i}"] for i in range(24)]
        today = self._now().date()
        key = (today, bool(days.get(str(today), {}).get("messages")))
        if self._streak_cache is None or self._streak_cache[0] != key or self._streak_cache[1] is not days:
            longest = streak = 0
            for i in range(HISTORY - 1, -1, -1):
                active = days.get((today - timedelta(days=i)).isoformat(), {}).get("messages")
                streak = streak + 1 if active else 0
                longest = max(longest, streak)
            self._streak_cache = (key, days, streak, longest)
        _, _, streak, longest = self._streak_cache
        record, when = self._data["record"]
        sent = totals["messages"]
        totals.update(active=len(ranks["chat"]), streak=streak, longest=longest)
        totals["best"] = f"{when} · {record}" if record else "-"
        totals["peak"] = f"{hours.index(max(hours)):02}:00" if any(hours) else "-"
        totals["change"] = (
            f"{(sent - previous) * 100 / previous:+.1f}%"
            if previous
            and (start - timedelta(days=size)).isoformat()
            >= max(self._data["since"], (today - timedelta(days=HISTORY - 1)).isoformat())
            else "-"
        )
        totals["ratio"] = (
            f"{sent * 100 / (sent + totals['incoming']):.1f}%" if sent + totals["incoming"] else "-"
        )
        totals["uptime"] = totals["seconds"] // 60
        for key, num, den in (
            ("length", "letters", totals["texts"]),
            ("response", "reply_s", totals["answered"]),
            ("latency", "ms", totals["success"] + totals["failed"]),
        ):
            totals[key] = round(totals[num] / den, 1) if den else "-"
        return dict(
            start=str(start), end=str(end), totals=totals, ranks=ranks, peers=peers, series=series, heat=heat, hours=hours
        )

    def _account_cached(self):
        return self._account_cache is not None and time.monotonic() - self._account_cache[0] < 300

    async def _account(self, refresh):
        from telethon.tl.functions.contacts import GetBlockedRequest, GetContactsRequest
        from telethon.tl.functions.messages import GetDialogFiltersRequest

        async with self._account_lock:
            if not refresh and self._account_cached():
                return self._account_cache[1]
            data = await self._count_dialogs()
            partial = data.pop("partial", False)
            for key, req, extract in (
                ("contacts", GetContactsRequest(hash=0), lambda r: sum(not u.is_self for u in r.users)),
                (
                    "folders",
                    GetDialogFiltersRequest(),
                    lambda r: sum(hasattr(f, "id") for f in getattr(r, "filters", r)),
                ),
                (
                    "blocked",
                    GetBlockedRequest(offset=0, limit=1),
                    lambda r: r.count if hasattr(r, "count") else len(r.blocked),
                ),
            ):
                try:
                    data[key] = extract(await asyncio.wait_for(self._client(req), 12))
                except Exception:
                    partial = True
                    data[key] = "?"
            if partial:
                data["partial"] = True
            else:
                self._data["account"] = dict(data, date=self._now_str())
                self._dirty = True
            self._account_cache = (time.monotonic(), data)
            return data

    def _account_text(self, data):
        text = self.strings["account_stats"].format(
            **data, timezone_str=self._tz_label(), current_time=self._now_str()
        )
        if data.get("partial"):
            text += "\n" + self.strings["partial"]
        return text

    @staticmethod
    def _top_chats(report, kind):
        return sorted(
            report["peers"][kind].items(),
            key=lambda item: (-item[1][0], -item[1][1], item[0]),
        )[:5]

    def _direction_table(self, title, rows):
        t = self.strings
        header = f"<b>{title} · {t['sent_col']} / {t['received_col']}</b>"
        values = [f"{label} <b>{sent} / {received}</b>" for label, sent, received in rows]
        return "<blockquote>" + "\n".join([header, *values]) + "</blockquote>"

    def _dialog_tables(self, report):
        t = self.strings
        v = report["totals"]
        labels = (t["direct_label"], t["group_label"], t["channel_label"])
        rows = [(label, v["out_" + kind], v["in_" + kind]) for kind, label in zip(CHAT_TYPES, labels)]
        rows.insert(0, (t["all_chats"], sum(row[1] for row in rows), sum(row[2] for row in rows)))
        earlier = any(v[k] for k in CHAT_TYPES)
        tables = []
        if not earlier or rows[0][1] or rows[0][2]:
            tables.append(self._direction_table(t["chat_type"], rows))
        if earlier:
            totals = " · ".join(f"{label} <b>{v[k]}</b>" for k, label in zip(CHAT_TYPES, labels))
            tables.append(f"<i>{t['unsplit']}</i>\n{totals}")
        if report["peers"]["private"] or report["peers"]["groups"]:
            tables.append(f"<i>{t['by_sent']}</i>")
        for kind in ("private", "groups"):
            leaders = self._top_chats(report, kind)
            if leaders:
                rows = [
                    (escape(" ".join(self._names.get(tag, t["unknown"]).split())[:24]), sent, received)
                    for tag, (sent, received) in leaders
                ]
                tables.append(self._direction_table(t["top_" + kind], rows))
        return tables

    def _render(self, section, report, compact=False):
        t = self.strings
        v = report["totals"]
        fields = {
            "overview": "active peak" if compact else "messages incoming commands active peak",
            "history": "messages incoming commands active peak photos videos stickers",
            "messages": "messages incoming replies forwards edits words letters length response reactions_sent reactions_received",
            "media": "photos videos stickers gifs documents music voice voice_s round round_s",
            "dialogs": "active new",
            "commands": "commands success failed latency",
            "modules": "commands",
            "inline": "inline forms buttons inputs queries",
            "runtime": "starts uptime",
            "records": "best streak longest",
            "wrapped": "messages incoming active change",
            "chart": "messages incoming change",
            "activity": "messages peak change",
        }
        if not self._hooks:
            fields["commands"] = "commands"
        if section == "more":
            return f"<b>Statistics · {t['more']}</b>\n<i>{t['available']} {self._data['since']}</i>"
        heading = t["all_messages"] if section == "messages" else t[section]
        period = report["start"]
        if period != report["end"]:
            period += " / " + report["end"]
        lines = [
            f"<b>Statistics · {heading}</b>",
            f"<code>{period} · UTC{self._tz_label()}</code>",
        ]
        if section == "settings":
            return lines[0] + "\n<blockquote>" + t["settings"] + "</blockquote>"
        rows = [f"{t[key]} <b>{v[key]}</b>" for key in fields[section].split()]
        if section == "media":
            values = [(t[key], v[key], v["in_" + key]) for key in fields[section].split()]
            lines.append(self._direction_table(t["media_type"], values))
        else:
            lines.append("<blockquote>" + "\n".join(rows) + "</blockquote>")
        if section == "dialogs":
            lines.extend(self._dialog_tables(report))
        for kind in {
            "dialogs": [] if any(report["peers"].values()) else ["chat"],
            "commands": ["cmd"],
            "modules": ["mod"],
            "media": ["pack"],
        }.get(section, []):
            counts = report["ranks"][kind]
            if kind == "pack":
                counts = counts + report["ranks"]["in_pack"]
            if not counts:
                continue
            if kind != "pack":
                lines.append("<b>" + t["top"] + "</b>")
            ranking = []
            for key, n in counts.most_common(5):
                if kind == "chat":
                    label = escape(" ".join(self._names.get(key, t["unknown"]).split())[:32])
                elif kind == "pack":
                    title, short = self._packs.get(key, (t["unknown"], ""))
                    label = escape(" ".join(title.split())[:32])
                    if re.fullmatch(r"[a-zA-Z0-9_]+", short):
                        label = f'<a href="https://t.me/addstickers/{short}">{label}</a>'
                else:
                    label = f"<code>{escape(key[:30])}</code>"
                if kind == "pack":
                    ranking.append((label, report["ranks"]["pack"][key], report["ranks"]["in_pack"][key]))
                else:
                    ranking.append(f"{label} · <b>{n}</b> ({100 * n / counts.total():.1f}%)")
            if kind == "pack":
                lines.append(self._direction_table(t["stickertop"], ranking))
            else:
                lines.append("<blockquote>" + "\n".join(ranking) + "</blockquote>")
        if section == "activity" and not compact:
            lines.append("<b>" + t["hourly"] + "</b>")
            hours = report["hours"]
            for i in range(0, 24, 4):
                lines.append(
                    "<code>" + "   ".join(f"{h:02}h {hours[h]}" for h in range(i, i + 4)) + "</code>"
                )
            lines.append(" · ".join(f"{d} {sum(row)}" for d, row in zip(t["days"].split(), report["heat"])))
        if v["limited"]:
            lines.append(t["limit"])
        return "\n".join(lines)

    def _button(self, key, fn, *args, active=False):
        return {
            "text": self.strings[key],
            "_icon": key,
            "callback": fn,
            "args": args,
            "style": "success" if active else "primary",
        }

    def _markup(self, section, period):
        b = self._button
        close = {"text": self.strings["close"], "action": "close", "style": "danger"}
        back = b("back", self._page, "overview", period)
        if section == "settings":
            rows = []
            for key in TRACKERS:
                enabled = key not in self._disabled
                btn = b(key, self._toggle, key, period, active=enabled)
                btn["text"] += " · " + self.strings["on" if enabled else "off"]
                if not rows or len(rows[-1]) == 4:
                    rows.append([])
                rows[-1].append(btn)
            if self._season(self._now()):
                setup = b("app", self._cloud, "year")
                setup["text"] = self.strings["app_setup"]
                rows.append([setup])
            return rows + [[back, close]]
        if section == "account":
            return [[b("refresh", self._page, section, period, True), back, close]]
        dates = [b(p, self._page, section, p, active=p == period) for p in PERIODS]
        rows = [dates]
        if section == "overview":
            rows.append([b(k, self._page, k, period) for k in ("messages", "media", "dialogs", "commands")])
            rows.append([
                b("history", self._history, period),
                b("records", self._page, "records", period),
                b("more", self._page, "more", period),
                close,
            ])
            for button, label in zip(rows[-2] + rows[-1], self.strings["navigation"].split("|")):
                button["text"] = label
        elif section == "more":
            rows = [
                [b(k, self._page, k, period) for k in ("account", "activity", "modules", "inline")],
                [b(k, self._page, k, period) for k in ("runtime", "wrapped", "chart", "settings")],
                [back, close],
            ]
            now = self._now()
            if self._season(now):
                link = self._app_link()
                if (
                    link and self._url_status and self._url_status[0] == (link, self._base_url())
                    and self._url_status[2] == "verified" and self._data.get("recap_sync") == self._sync_key(now)
                ):
                    rows[-1].insert(0, {"text": self.strings["app"], "url": link, "_icon": "app"})
                else:
                    rows[-1].insert(0, b("app", self._cloud, "year"))
        else:
            rows.append([back, b("refresh", self._page, section, period, True), b("more", self._page, "more", period), close])
        return rows

    async def _history(self, call, period, selected=None):
        today = self._now().date().isoformat()
        saved = set(self._data["days"])
        legacy = self._data["legacy"]
        if "day" in legacy:
            saved.add(legacy["day"][0])
        dates = sorted(day for day in saved if day < today)
        b = self._button
        controls = []
        if dates:
            index = dates.index(selected) if selected in dates else len(dates) - 1
            day = dates[index]
            report = self._report(f"{day} {day}")
            text = self._render("history", report)
            if index:
                controls.append(b("older", self._history, period, dates[index - 1]))
            if index + 1 < len(dates):
                controls.append(b("newer", self._history, period, dates[index + 1]))
        else:
            text = f"<b>{self.strings['history']}</b>\n<i>{self.strings['nodata']}</i>"
        if any(any(values.values()) for _, values in legacy.values()):
            controls.append(b("archive", self._archive, period))
        controls.append(b("back", self._page, "overview", period))
        await self._edit(call, text, [controls])

    async def _archive(self, call, period):
        lines = [f"<b>{self.strings['archive']}</b>"]
        for key, (start, counts) in self._data["legacy"].items():
            if not any(counts.values()):
                continue
            lines.append(f"<b>{self.strings[key]} · {start}</b>")
            metrics = [f"{self.strings[k]} <b>{counts[k]}</b>" for k in LEGACY if counts.get(k)]
            lines.append("<blockquote>" + "\n".join(metrics) + "</blockquote>")
        await self._edit(call, "\n".join(lines), [[self._button("back", self._history, period)]])

    async def _toggle(self, call, key, period):
        self._tick()
        self._disabled.symmetric_difference_update({key})
        if key == "dialogs":
            self._pending.clear()
        if key == "reactions":
            self._reaction_state.clear()
        self._dirty = True
        self._flush()
        await self._page(call, "settings", period)

    async def _close(self, call):
        if call.message_id:
            await self._client.delete_messages(call.chat_id, [call.message_id])
        else:
            await self._edit(call, f"<b>{self.strings['close']}</b>", [])
        self._panels.pop(call.key, None)

    def _rich_label(self, key, label, active=False):
        if not self._premium:
            text = tl.TextPlain(label)
            return tl.TextBold(text) if active else text
        doc, alt = ICONS.get(key, ICONS["overview"])
        title = tl.TextPlain(" " + label)
        return tl.TextConcat([tl.TextCustomEmoji(doc, alt), tl.TextBold(title) if active else title])

    @staticmethod
    def _rich_text(value):
        parts = []
        for chunk in re.split(r'(<(?:b|i|code|a href="[^"]+")>.*?</(?:b|i|code|a)>)', value):
            if not chunk:
                continue
            link = re.fullmatch(r'<a href="([^"]+)">(.*?)</a>', chunk)
            style = re.fullmatch(r"<(b|i|code)>(.*?)</\1>", chunk)
            if link:
                parts.append(tl.TextUrl(tl.TextPlain(unescape(link[2])), unescape(link[1]), 0))
            elif style:
                constructor = {"b": tl.TextBold, "i": tl.TextItalic, "code": tl.TextFixed}[style[1]]
                parts.append(constructor(tl.TextPlain(unescape(style[2]))))
            else:
                parts.append(tl.TextPlain(unescape(chunk)))
        return parts[0] if len(parts) == 1 else tl.TextConcat(parts)

    def _rich_group(self, body):
        header, _, values = body.partition("\n")
        sent, received = self.strings["sent_col"], self.strings["received_col"]
        suffix = f" · {sent} / {received}</b>"
        if header.startswith("<b>") and header.endswith(suffix):
            columns = (header[3:-len(suffix)], sent, received)
            rows = [tl.PageTableRow([
                tl.PageTableCell(text=tl.TextBold(tl.TextPlain(label)), header=True, align_center=True)
                for label in columns
            ])]
            for line in values.splitlines():
                label, _, pair = line.rpartition(" <b>")
                left, right = pair.removesuffix("</b>").split(" / ")
                rows.append(tl.PageTableRow([
                    tl.PageTableCell(text=self._rich_text(label)),
                    tl.PageTableCell(text=tl.TextBold(tl.TextPlain(left)), align_center=True),
                    tl.PageTableCell(text=tl.TextPlain(right), align_center=True),
                ]))
            return tl.PageBlockTable(tl.TextPlain(""), rows, compact=True, striped=True)
        rows = []
        for line in body.splitlines():
            account = re.fullmatch(r"<b>(.+?):</b> (.+)", line)
            metric = re.fullmatch(r"(.+?) (?:· )?<b>(.+?)</b>(.*)", line)
            if account:
                label, value = account.groups()
            elif metric:
                label, number, suffix = metric.groups()
                value = f"<b>{number}</b>{suffix}"
            else:
                return tl.PageBlockParagraph(self._rich_text(body))
            rows.append(tl.PageTableRow([
                tl.PageTableCell(text=self._rich_text(label), valign_middle=True),
                tl.PageTableCell(text=self._rich_text(value), align_right=True, valign_middle=True),
            ]))
        return tl.PageBlockTable(tl.TextPlain(""), rows, compact=True, striped=True)

    def _rich_button(self, actions, key_id, button):
        label = button["text"]
        key = button.get("_icon", "app")
        active = button.get("style") == "success"
        if key in PERIODS and button.get("callback") == self._page:
            label = self.strings["periods"].split()[PERIODS.index(key)]
        if "url" in button:
            action = tl.InlineButtonTypeUrl(button["url"])
        else:
            if button.get("action") == "close":
                key, callback = "close", self._close
            else:
                callback = button["callback"]
            data = f"stat.{key_id}.{secrets.token_hex(10)}".encode()
            actions[data] = (callback, button.get("args", ()))
            action = tl.InlineButtonTypeCallback(data)
        return tl.TextButton(self._rich_label(key, label, active), action)

    def _rich_view(self, text, rows, key_id=None):
        actions = {}
        key_id = key_id or secrets.token_hex(12)
        heading, _, body = text.partition("\n")
        title = heading.removeprefix("<b>").removesuffix("</b>")
        section = title.removeprefix("Statistics · ")
        key = next((k for k in ICONS if section == self.strings[k]), "overview")
        if section == self.strings["all_messages"]:
            key = "messages"
        if not rows:
            key = "loading"
        blocks = [tl.PageBlockHeading3(self._rich_label(key, title, True))]
        for part in re.split(r"(<blockquote>.*?</blockquote>)", body, flags=re.S):
            if part.startswith("<blockquote>"):
                blocks.append(self._rich_group(part[12:-13]))
                continue
            for line in part.splitlines():
                if line:
                    block = tl.PageBlockHeading5 if line.startswith("<b>") else tl.PageBlockParagraph
                    blocks.append(block(self._rich_text(line)))
        if rows and tuple(b.get("_icon") for b in rows[0]) == PERIODS:
            cells = [
                tl.PageTableCell(text=self._rich_button(actions, key_id, button), align_center=True)
                for button in rows[0]
            ]
            blocks.insert(2, tl.PageBlockTable(tl.TextPlain(""), [tl.PageTableRow(cells)], compact=True))
            rows = rows[1:]
        controls = [self._rich_button(actions, key_id, button) for row in rows for button in row]
        if controls:
            table_rows = []
            for index in range(0, len(controls), 4):
                group = controls[index:index + 4]
                table_rows.append(tl.PageTableRow([
                    tl.PageTableCell(
                        text=item, align_center=True, valign_middle=True,
                        colspan=4 // len(group) if len(group) < 3 else 2 if len(group) == 3 and i == 2 else None,
                    )
                    for i, item in enumerate(group)
                ]))
            blocks.append(tl.PageBlockTable(tl.TextPlain(""), table_rows, compact=True, bordered=True))
        return tl.InputRichMessage(blocks, noautolink=True), actions

    def _listen(self):
        bot = self.inline._bot_client
        if bot is None:
            raise RuntimeError("Inline bot offline")
        if bot is not self._rich_bot:
            self._detach()
            bot.add_event_handler(self._raw_update, events.Raw(types=(
                tl.UpdateBotInlineQuery, tl.UpdateBotInlineSend, tl.UpdateInlineBotCallbackQuery,
            )))
            self._rich_bot = bot
        return bot

    def _detach(self):
        if self._rich_bot is not None:
            self._rich_bot.remove_event_handler(self._raw_update, events.Raw)
            self._rich_bot = None
        self._panels.clear()

    def _expire_panels(self):
        now = time.monotonic()
        for key, panel in list(self._panels.items()):
            if panel.expires <= now:
                self._panels.pop(key, None)

    async def _raw_update(self, update):
        if update.user_id != self._owner:
            return
        if isinstance(update, tl.UpdateInlineBotCallbackQuery):
            data = update.data or b""
            if not data.startswith(b"stat."):
                return
            key = data.split(b".", 2)[1].decode("ascii", "ignore")
        else:
            key = update.query
        panel = self._panels.get(key)
        if not panel or panel.expires <= time.monotonic():
            return
        if isinstance(update, tl.UpdateBotInlineQuery):
            if panel.result is None or update.offset:
                return
            await self._rich_bot(functions.messages.SetInlineBotResultsRequest(
                query_id=update.query_id, results=[panel.result], cache_time=0, private=True,
            ))
            return
        if isinstance(update, tl.UpdateBotInlineSend):
            if update.id == key and update.msg_id and panel.inline_id is None:
                panel.inline_id = update.msg_id
                panel.ready.set()
            return
        if not panel.inline_id or bytes(update.msg_id) != bytes(panel.inline_id):
            return
        try:
            await self._rich_bot(functions.messages.SetBotCallbackAnswerRequest(update.query_id, 0))
        except BadRequestError:
            pass
        async with panel.lock:
            action = panel.actions.get(data)
            if not action or self._panels.get(key) is not panel:
                return
            callback, args = action
            try:
                await callback(panel, *args)
            except Exception as exc:
                logger.warning("Statistics action: %s", type(exc).__name__)
                if not panel.actions:
                    await self._page(panel, "overview", "day")

    async def _upload_photo(self, image):
        bot = self._rich_bot
        peer = await bot.get_input_entity(self._owner)
        if isinstance(image, str):
            media = tl.InputMediaPhotoExternal(image)
        else:
            image.seek(0)
            file = await bot.upload_file(image, file_name=image.name)
            media = tl.InputMediaUploadedPhoto(file)
        uploaded = await bot(functions.messages.UploadMediaRequest(peer, media))
        photo = uploaded.photo
        return tl.InputPhoto(photo.id, photo.access_hash, photo.file_reference)

    async def _send_edit(self, panel, rich, actions, text):
        bot = self._rich_bot
        if self._panels.get(panel.key) is not panel or bot is None:
            return
        request = functions.messages.EditInlineBotMessageRequest(
            id=panel.inline_id, message=unescape(re.sub(r"<[^>]+>", "", text)),
            no_webpage=True, rich_message=rich,
        )
        dc = panel.inline_id.dc_id
        if dc == bot.session.dc_id:
            result = await bot(request)
        else:
            sender = await bot._borrow_exported_sender(dc)
            try:
                result = await bot._call(sender, request)
            finally:
                await bot._return_exported_sender(sender)
        if not result:
            raise RuntimeError("Statistics edit rejected")
        panel.actions = actions

    async def _edit(self, call, text, reply_markup, image=None, fallback=None):
        text = "\n".join(line.strip() for line in text.splitlines() if line.strip())
        if not text.startswith("<b>"):
            text = f"<b>Statistics</b>\n<blockquote>{text}</blockquote>"
        if image is not None:
            try:
                photo = await asyncio.wait_for(self._upload_photo(image), 25)
                rich, actions = self._rich_view(text, reply_markup, call.key)
                index = 3 if reply_markup and tuple(b.get("_icon") for b in reply_markup[0]) == PERIODS else 2
                caption = tl.PageCaption(tl.TextEmpty(), tl.TextEmpty())
                rich.blocks.insert(index, tl.PageBlockPhoto(photo.id, caption))
                rich.photos = [photo]
                await self._send_edit(call, rich, actions, text)
                return
            except (BadRequestError, TimeoutError, OSError, ValueError, TypeError, AttributeError) as exc:
                logger.debug("Statistics chart: %s", type(exc).__name__)
        text = fallback or text
        rich, actions = self._rich_view(text, reply_markup, call.key)
        await self._send_edit(call, rich, actions, text)

    async def _page(self, call, section, period, refresh=False):
        if section == "account":
            if refresh or not self._account_cached():
                await self._edit(call, self.strings["loading"], reply_markup=[])
            try:
                text = self._account_text(await asyncio.wait_for(self._account(refresh), 90))
                banner = self.config["banner_url"]
                if banner and banner.startswith("https://"):
                    return await self._edit(call, text, self._markup(section, period), image=banner)
            except Exception:
                text = self.strings["failure"]
        else:
            try:
                report = self._report(period)
                if section in ("overview", "dialogs", "media", "activity", "commands", "modules", "records", "wrapped", "chart", "messages"):
                    if section in ("dialogs", "media"):
                        await self._labels(call, section, report)
                    await self._summary(call, period, report, section)
                    return
                text = self._render(section, report)
            except ValueError:
                period = "day"
                text = self.strings["invalid"]
        await self._edit(call, text, reply_markup=self._markup(section, period))

    @loader.command(
        ru_doc="Открыть статистику аккаунта и активности.", en_doc="Open account and activity statistics."
    )
    async def stat(self, message: Message):
        """Open account and activity statistics."""
        report = self._report("day")
        try:
            panel = await self._rich_form(message, report)
        except Exception as exc:
            logger.warning("Statistics rich form: %s", type(exc).__name__)
            await utils.answer(message, self.strings["failure"])
            return
        try:
            async with panel.lock:
                await self._summary(panel, "day", report)
        except Exception as exc:
            logger.warning("Statistics first edit: %s", type(exc).__name__)
        if message.out:
            try:
                await message.delete()
            except Exception as exc:
                logger.debug("Statistics command cleanup: %s", type(exc).__name__)

    async def _rich_form(self, message, report):
        bot = self._listen()
        self._expire_panels()
        panel = _Panel(self._owner, message.chat_id)
        text = self._render("overview", report)
        rich, panel.actions = self._rich_view(text, self._markup("overview", "day"), panel.key)
        placeholder = tl.KeyboardInlineButton("\u00ad", tl.InlineButtonTypeCallback(b"noop"))
        markup = tl.ReplyInlineMarkup([tl.KeyboardInlineButtonRow([placeholder])])
        panel.result = tl.InputBotInlineResult(
            id=panel.key, type="article", title="Statistics",
            send_message=tl.InputBotInlineMessageRichMessage(rich, reply_markup=markup),
        )
        peer = await self._client.get_input_entity(message.chat_id)
        user = get_input_user(await self._client.get_input_entity(self.inline.bot_username))
        if user.user_id != self.inline.bot_id:
            raise ValueError("Inline bot mismatch")
        reply = getattr(message, "reply_to", None)
        anchor = getattr(reply, "reply_to_msg_id", None)
        topic = None
        if getattr(reply, "forum_topic", False):
            topic = reply.reply_to_top_id or anchor
            if anchor == topic:
                anchor = None
        self._panels[panel.key] = panel
        while len(self._panels) > 32:
            self._panels.popitem(last=False)
        try:
            results = await asyncio.wait_for(self._client(functions.messages.GetInlineBotResultsRequest(
                bot=user, peer=peer, query=panel.key, offset="",
            )), 15)
            if not any(item.id == panel.key for item in results.results) or bot is not self._rich_bot:
                raise RuntimeError("Statistics inline result unavailable")
            panel.result = None
            request = functions.messages.SendInlineBotResultRequest(
                peer=peer, query_id=results.query_id, id=panel.key, silent=True,
                reply_to=tl.InputReplyToMessage(reply_to_msg_id=anchor or message.id, top_msg_id=topic),
            )
            sent = await self._client(request)
            panel.message_id = next((
                item.id for item in getattr(sent, "updates", ())
                if isinstance(item, tl.UpdateMessageID) and item.random_id == request.random_id
            ), getattr(sent, "id", None))
            await asyncio.wait_for(panel.ready.wait(), 10)
            self._event("form_opened")
            return panel
        except BaseException:
            self._panels.pop(panel.key, None)
            if panel.message_id:
                await self._client.delete_messages(panel.chat_id, [panel.message_id])
            raise
        finally:
            panel.result = None

    async def _summary(self, form, period, report, section="overview"):
        text = self._render(section, report)
        markup = self._markup(section, period)
        kind = {"activity": "heat", "messages": "chart"}.get(section, section)
        image = None
        try:
            image = await asyncio.to_thread(self._draw, kind, report)
        except Exception as exc:
            logger.warning("Statistics preview: %s", type(exc).__name__)
        fallback = None
        if image and section in ("overview", "activity"):
            fallback, text = text, self._render(section, report, compact=True)
        await self._edit(form, text, markup, image=image, fallback=fallback)

    def _draw(self, kind, r):
        t = self.strings
        image = Image.new("L", (1200, 820), 10)
        draw = ImageDraw.Draw(image)
        ink = 235
        dim = 167
        white = 255
        gray = 145

        def text(x, y, value, size, color=ink, bold=False):
            try:
                font = ImageFont.truetype("DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf", size)
            except OSError:
                font = ImageFont.load_default(size)
            draw.text((x, y), str(value), fill=color, font=font)

        draw.rounded_rectangle((56, 46, 70, 67), 6, fill=white)
        text(86, 42, "FEROKU    /    STATISTICS", 23, white, True)
        heading = t[kind] + " · " + t["sent_col"] if kind == "media" else t[kind]
        text(60, 88, heading, 41, ink, True)
        dates = r["end"] if r["start"] == r["end"] else r["start"] + "   /   " + r["end"]
        text(760, 102, dates, 25, dim)
        totals = r["totals"]
        keys = {
            "media": ("photos", "videos", "voice"),
            "records": ("streak", "longest", "peak"),
            "commands": ("commands", "failed", "latency"),
            "modules": ("commands", "success", "failed"),
            "dialogs": ("active", "new", "response"),
        }.get(kind, ("messages", "incoming", "commands"))
        for i, k in enumerate(keys):
            x = 60 + i * 366
            draw.rounded_rectangle((x, 190, x + 346, 330), 20, fill=32)
            text(x + 24, 214, t[k], 19, dim)
            text(x + 24, 254, totals[k], 39, white if i == 0 else ink, True)
        if kind == "wrapped":
            top = r["ranks"]["cmd"].most_common(1)
            peak = max(r["series"])
            best = (date.fromisoformat(r["start"]) + timedelta(days=r["series"].index(peak))).isoformat()
            items = [
                ("best", f"{best} · {peak}" if peak else "-"),
                ("peak", totals["peak"]),
                ("active", totals["active"]),
                ("commands", top[0][0][:15] if top else "-"),
            ]
            for index, (key, value) in enumerate(items):
                x = 60 + (index % 2) * 550
                y = 382 + index // 2 * 155
                text(x, y, t[key], 23, dim)
                text(x, y + 45, value, 34, white if not index else ink, True)
            text(60, 694, t["change"] + "   " + totals["change"], 25, gray)
        elif kind == "heat":
            for day, row in enumerate(r["heat"]):
                y = 405 + day * 43
                text(60, y, t["days"].split()[day], 21, dim)
                for h, v in enumerate(row):
                    x = 134 + h * 42
                    if not day and h % 3 == 0:
                        text(x, 367, f"{h:02}", 18, dim)
                    scale = (v / max(1, max(map(max, r["heat"])))) ** 0.5
                    draw.rounded_rectangle(
                        (x, y, x + 35, y + 34),
                        6,
                        fill=32 + int(scale * 223),
                    )
        elif kind in ("commands", "modules", "dialogs", "media"):
            if kind == "media":
                rows = [
                    (t[k], totals[k])
                    for k in ("photos", "videos", "stickers", "voice", "round", "music", "documents", "gifs")
                ]
                rows = sorted((pair for pair in rows if pair[1]), key=lambda v: -v[1])[:5]
            else:
                key = {"commands": "cmd", "modules": "mod", "dialogs": "chat"}[kind]
                rows = r["ranks"][key].most_common(5)
            if kind == "dialogs":
                text(60, 350, t["all_messages"] + " · " + t["all_chats"], 21, dim)
            if not rows:
                text(60, 475, t["nodata"], 32, dim)
            for i, (label, n) in enumerate(rows):
                y = 393 + i * 66
                text(60, y, self._names.get(label, t["unknown"])[:16] if kind == "dialogs" else label[:16], 24)
                draw.rounded_rectangle(
                    (370, y + 6, 370 + max(8, int(610 * n / rows[0][1])), y + 28),
                    8,
                    fill=white if i == 0 else gray,
                )
                text(1004, y, n, 23, dim)
        else:
            hourly = r["start"] == r["end"]
            series = r["hours"] if hourly else r["series"]
            step = (len(series) + 59) // 60
            values = [sum(series[i : i + step]) for i in range(0, len(series), step)]
            text(60, 375, t["hourly" if hourly else "timeline"], 24, dim)
            if kind == "records":
                text(580, 375, t["best"] + "   " + str(totals["best"]), 24, white)
            width = 1080 / max(8, len(values))
            for i, v in enumerate(values):
                x = int(60 + i * width)
                height = max(4, round(244 * v / max(1, max(values))))
                draw.rounded_rectangle(
                    (x, 688 - height, x + int(width * 0.76), 688),
                    4,
                    fill=white if v and v == max(values) else gray if v else 55,
                )
                if i % max(1, (len(values) + 7) // 8) == 0:
                    label = (
                        f"{i:02}h"
                        if hourly
                        else (date.fromisoformat(r["start"]) + timedelta(days=i * step)).strftime("%d.%m")
                    )
                    text(x, 702, label, 17, dim)
        draw.line((60, 744, 1140, 744), fill=50, width=2)
        text(60, 761, f"{t['available']} {self._data['since']}     /     UTC{self._tz_label()}", 20, dim)
        image_file = io.BytesIO()
        image_file.name = "Statistics.png"
        image.save(image_file, "PNG")
        image_file.seek(0)
        return image_file

    def _base_url(self):
        token = self.config["TGCLOUD_TOKEN"] or ""
        if re.fullmatch(r"app[0-9]+:[A-Za-z0-9_-]+", token):
            return "https://" + token.split(":")[0] + ".tgcloud.ai/Feroku/Statistics/"
        return ""

    async def _healthy(self):
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
            async with session.get(self._base_url() + "health/", allow_redirects=False) as response:
                if response.status == 404:
                    return False
                response.raise_for_status()
                if response.status != 200:
                    raise RuntimeError
                try:
                    body = await response.content.readexactly(len(HEALTH) + 1)
                except asyncio.IncompleteReadError as exc:
                    body = exc.partial
                return body.strip() == HEALTH.encode()

    async def _ensure_app(self, period, publish=False):
        if publish:
            await self._publish(period)
            return await self._healthy()
        healthy = await self._healthy()
        if self.config["AUTO_RESTORE"]:
            restored = await self._publish(period, check_only=healthy)
            if restored:
                return await self._healthy()
        return healthy

    async def _cli(self, root, *args):
        env = {**os.environ, "TGCLOUD_TOKEN": self.config["TGCLOUD_TOKEN"], "CI": "1"}
        proc = await asyncio.create_subprocess_exec(
            "npx",
            "--yes",
            "--ignore-scripts",
            "@tgcloud/cli@0.3.0",
            *args,
            cwd=root,
            env=env,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            if await asyncio.wait_for(proc.wait(), 90):
                raise RuntimeError
        finally:
            if proc.returncode is None:
                try:
                    os.killpg(proc.pid, 9)
                except ProcessLookupError:
                    pass
                await proc.wait()

    def _payload(self, period="year"):
        now = self._now()
        year = self._season(now)
        if not year:
            return None
        start = date(year, 1, 1)
        end = min(now.date(), date(year, 12, 31))
        days = self._data["days"]
        totals = Counter()
        heat = [[0] * 24 for _ in range(7)]
        months = [0] * 12
        series = []
        previous = []
        dialogs = set()
        ranks = {k: Counter() for k in ("cmd", "mod", "pack", "in_pack", "sticker")}
        peers = {kind: Counter() for kind in CHAT_TYPES}
        peak = active = streak = longest = 0
        best = None
        metrics = set((
            "messages incoming replies forwards edits words letters texts reply_s answered "
            "reactions_sent reactions_received commands success failed ms inline forms buttons inputs queries "
            "starts seconds new limited private groups channels"
        ).split())
        for key in "photos videos stickers gifs documents music voice voice_s round round_s".split():
            metrics.update((key, "in_" + key))
        for kind in CHAT_TYPES:
            metrics.update(("in_" + kind, "out_" + kind))
        for offset in range((end - start).days + 1):
            day = start + timedelta(days=offset)
            row = days.get(str(day), {})
            sent = row.get("messages", 0)
            series.append([sent, row.get("incoming", 0)])
            months[day.month - 1] += sent
            totals.update({k: row[k] for k in metrics.intersection(row)})
            streak = streak + 1 if sent else 0
            longest = max(longest, streak)
            if sent:
                active += 1
                if sent > peak:
                    best, peak = str(day), sent
            for hour in range(24):
                heat[day.weekday()][hour] += row.get(f"h{hour}", 0)
            for key, counts in ranks.items():
                counts.update(row.get(key, {}))
            for tag, pair in row.get("chat", {}).items():
                dialogs.add(tag)
                if isinstance(pair, list):
                    kind, out, *_ = pair
                    peers[CHAT_TYPES[kind]][tag] += out
            if day.month != 2 or day.day != 29:
                previous.append(days.get(str(day.replace(year=year - 1)), {}).get("messages", 0))
        legacy = self._data["legacy"].get("year")
        undated = {}
        if legacy and legacy[0] == str(start):
            undated = {k: v for k, v in legacy[1].items() if k in LEGACY}
            totals.update(undated)
        totals["active"] = len(dialogs)
        account = self._data.get("account") or {}
        fields = "chats users bots groups forums channels monoforums deleted archived contacts folders blocked"
        account_counts = {k: account[k] for k in fields.split() if isinstance(account.get(k), int)}
        keys = "messages incoming active commands photos videos voice stickers replies forwards".split()
        packs = ranks["pack"] + ranks["in_pack"]
        prior = sum(previous) if self._data["since"] <= f"{year-1}-01-01" else None
        return dict(
            year=year, start=str(start), end=str(end), updated=self._now_str(),
            cards=[[self.strings[k], totals[k]] for k in keys],
            months=months, hours=list(map(sum, zip(*heat))), active=active, best=best, peak=peak,
            offset=self.config["timezone_offset"], totals=totals, heat=heat, series=series,
            longest=longest, streak=streak, since=self._data["since"], undated=undated, previous=prior,
            top={k: [[name[:32], n] for name, n in ranks[k].most_common(5)] for k in ("cmd", "mod")},
            chats={kind: [n for _, n in counts.most_common(5) if n] for kind, counts in peers.items()},
            packs=[[ranks["pack"][tag], ranks["in_pack"][tag]] for tag, _ in packs.most_common(5)],
            stickers=[n for _, n in ranks["sticker"].most_common(5)],
            account=account_counts, accountDate=account.get("date"), disabled=sorted(self._disabled),
        )

    async def _web(self):
        if getattr(self, "_web_cache", None):
            return self._web_cache
        directory = Path(globals().get("__file__") or ".").parent / "Storage" / "Statistics" / "WEB"
        if directory.is_dir():
            try:
                local = await asyncio.to_thread(lambda: {k: (directory / k).read_bytes() for k in WEB_FILES})
                self._web_cache = self._bundle(local)
                return self._web_cache
            except (OSError, ValueError):
                logger.debug("Statistics local web assets unavailable or outdated")

        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=12), connector=aiohttp.TCPConnector(limit=3),
            headers={"Accept-Encoding": "identity"},
        ) as session:
            async def fetch(name):
                for attempt in range(2):
                    try:
                        async with session.get(WEB_URL + name) as response:
                            response.raise_for_status()
                            return await response.read()
                    except (asyncio.TimeoutError, aiohttp.ClientConnectionError, aiohttp.ClientPayloadError):
                        if attempt:
                            raise
                        await asyncio.sleep(0.5)

            assets = dict(zip(WEB_FILES, await asyncio.gather(*(fetch(k) for k in WEB_FILES))))
        self._web_cache = self._bundle(assets)
        return self._web_cache

    @staticmethod
    def _bundle(assets):
        if hashlib.sha256(b"\0".join(assets[k] for k in WEB_FILES)).hexdigest() != WEB_HASH:
            raise ValueError("Invalid Statistics assets")
        css = assets["style.css"].decode()
        for name, blob in assets.items():
            if name.endswith(".woff2"):
                css = css.replace(name, "data:font/woff2;base64," + base64.b64encode(blob).decode())
        html = assets["index.html"].decode().replace('<link rel="stylesheet" href="style.css">', f"<style>{css}</style>")
        for name in ("winter.js", "story.js"):
            html = html.replace(f'<script src="{name}"></script>', "<script>" + assets[name].decode() + "</script>")
        licenses = "\n".join(escape(blob.decode()) for name, blob in assets.items() if name.endswith(".txt"))
        return html.replace("</body>", f"<template>{licenses}</template></body>")

    def _write_project(self, root, payload, html):
        dist = root / "dist" / "Feroku" / "Statistics"
        (dist / "health").mkdir(parents=True, exist_ok=True)
        (dist / "health" / "index.html").write_text(HEALTH, encoding="utf-8")
        (dist / "index.html").write_text(html, encoding="utf-8")
        endpoints = root / "tgcloud" / "endpoints"
        endpoints.mkdir(parents=True, exist_ok=True)
        source = "export default function () { return null; }"
        if payload:
            year = payload["year"]
            tz = timezone(timedelta(hours=payload["offset"]))
            opens = int(datetime(year, 12, 1, tzinfo=tz).timestamp()) * 1000
            closes = int(datetime(year + 1, 1, 11, tzinfo=tz).timestamp()) * 1000
            source = (
                "export default function (input, ctx) {\n"
                f"  if (ctx.initData?.user?.id !== {int(self._owner)}) return null;\n"
                "  const now = Date.now();\n"
                f"  if (now < {opens} || now >= {closes}) return null;\n"
                f"  return {json.dumps(payload, separators=(',', ':'))};\n"
                "}\n"
            )
        (endpoints / "Feroku_Statistics.js").write_text(source, encoding="utf-8")
        self._write_routes(root, {})

    @staticmethod
    def _write_routes(root, existing):
        config = dict(existing)
        config["source"] = "dist"
        base = "/Feroku/Statistics"
        routes = {
            prefix + suffix: prefix + "/index.html"
            for prefix in (base, base + "/health")
            for suffix in ("", "/")
        }
        redirects = [{"from": key, "to": target, "status": 302} for key, target in routes.items()]
        config["redirects"] = redirects + [
            rule for rule in config.get("redirects", []) if rule.get("from") not in routes
        ]
        (root / "tgcloud.jsonc").write_text(json.dumps({"static": config}), encoding="utf-8")

    async def _preserve_pages(self, root, manifest, other):
        if len(other) > 128 or any(
            not re.fullmatch(r"Feroku/[a-zA-Z0-9_]+/(?:[a-zA-Z0-9_-]+/)*[a-zA-Z0-9_-]+[.][a-zA-Z0-9]+", name)
            for name in other
        ):
            raise FileExistsError
        if (
            any(
                not isinstance(manifest[name].get("size"), int) or manifest[name]["size"] < 0
                for name in other
            )
            or sum(manifest[name]["size"] for name in other) > 16 * 1024 * 1024
        ):
            raise FileExistsError
        base = self._base_url().split("/Feroku/")[0]
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
            for name in sorted(other):
                meta = manifest[name]
                async with session.get(f"{base}/{name}", allow_redirects=False) as response:
                    if response.status != 200:
                        raise FileExistsError
                    content = await response.content.readexactly(meta["size"])
                if hashlib.sha256(content).hexdigest() != meta["hash"]:
                    raise FileExistsError
                path = root / "dist" / name
                path.parent.mkdir(parents=True, exist_ok=True)
                await asyncio.to_thread(path.write_bytes, content)

    async def _publish(self, period, check_only=False):
        sync_key = self._sync_key(self._now())
        html = await self._web()
        payload = self._payload()
        with tempfile.TemporaryDirectory(prefix="feroku-stats-") as tmp:
            root = Path(tmp)
            await asyncio.to_thread(self._write_project, root, payload, html)
            await self._cli(root, "fetch")
            snapshot = root / ".tgcloud" / "static.json"
            remote_endpoint = root / ".tgcloud" / "remote" / "endpoints" / "Feroku_Statistics.js"
            endpoint = "tgcloud/endpoints/Feroku_Statistics.js"
            endpoint_hash = hashlib.sha256((root / endpoint).read_bytes()).hexdigest()
            targets = [endpoint]
            if snapshot.exists():
                remote = json.loads(await asyncio.to_thread(snapshot.read_text, encoding="utf-8"))
                manifest = remote["manifest"]
                files = {
                    "Feroku/Statistics/index.html": html,
                    "Feroku/Statistics/health/index.html": HEALTH,
                }
                changed = any(
                    manifest.get(k, {}).get("hash") != hashlib.sha256(v.encode()).hexdigest()
                    for k, v in files.items()
                )
                if check_only and not changed and remote_endpoint.is_file():
                    remote_hash = hashlib.sha256(await asyncio.to_thread(remote_endpoint.read_bytes)).hexdigest()
                    expected = self._data.get("endpoint_hash") if payload else endpoint_hash
                    if remote_hash == expected:
                        return False
                if changed and set(manifest) - files.keys():
                    await asyncio.wait_for(
                        self._preserve_pages(root, manifest, set(manifest) - files.keys()), 60
                    )
                if changed:
                    await asyncio.to_thread(self._write_routes, root, remote.get("config") or {})
                    targets.append("dist")
            else:
                targets.append("dist")
            await self._cli(root, "push", *targets)
        self._data["snapshot"] = payload["updated"] if payload else "-"
        self._data["endpoint_hash"] = endpoint_hash
        self._data["recap_sync"] = sync_key
        self._data["snapshot_period"] = "year"
        self._dirty = True
        self._flush()
        return True

    def _app_link(self):
        link = self.config["MINI_APP_LINK"] or ""
        match = re.fullmatch(r"https://t[.]me/([a-zA-Z0-9_]+)/([a-zA-Z0-9_]+)/?", link)
        bot = getattr(getattr(self, "inline", None), "bot_username", None)
        if not link and bot:
            return f"https://t.me/{bot.lstrip('@')}/statistics"
        if not match or not bot or match[1].casefold() != bot.lstrip("@").casefold():
            return None
        return link.rstrip("/")

    @staticmethod
    def _matches_url(actual, expected):
        parsed = urlsplit(actual)
        target = urlsplit(expected)
        return (
            parsed.scheme == "https"
            and parsed.netloc.lower() == target.netloc.lower()
            and parsed.path in {target.path, target.path.rstrip("/"), target.path + "index.html"}
        )

    async def _telegram_url_status(self, link, expected):
        peer = await self._client.get_input_entity(self.inline.bot_username)
        if not isinstance(peer, tl.InputPeerUser) or peer.user_id != self.inline.bot_id:
            return "no_link"
        name = link.rsplit("/", 1)[1]
        app = tl.InputBotAppShortName(get_input_user(peer), name)
        try:
            info = await self._client(functions.messages.GetBotAppRequest(app=app, hash=0))
        except BadRequestError as exc:
            if not self.config["MINI_APP_LINK"] and exc.message in {
                "BOT_APP_INVALID",
                "BOT_APP_SHORTNAME_INVALID",
            }:
                return "missing_app"
            return "unconfirmed"
        registered = info.app
        if not isinstance(registered, tl.BotApp) or registered.short_name.casefold() != name.casefold():
            return "unconfirmed"
        if info.inactive:
            return "needs_open"
        view = await self._client(
            functions.messages.RequestAppWebViewRequest(
                peer=peer,
                app=tl.InputBotAppID(registered.id, registered.access_hash),
                platform="tdesktop",
                write_allowed=False,
            )
        )
        return "verified" if self._matches_url(view.url, expected) else "different"

    def _save_binding(self, link, expected, status):
        self._url_status = ((link, expected), time.monotonic(), status)
        if status == "unconfirmed":
            return
        self._data["mini_app"] = dict(link=link, url=expected, configured=status == "verified")
        self._dirty = True
        self._flush()

    async def _check_url(self, refresh=False):
        async with self._url_lock:
            link = self._app_link()
            expected = self._base_url()
            if not link or not expected:
                return "no_link"
            binding = self._data.get("mini_app", {})
            if not refresh and binding == dict(link=link, url=expected, configured=True):
                self._url_status = ((link, expected), time.monotonic(), "verified")
                return "verified"
            if not refresh and self._url_status:
                key, when, status = self._url_status
                if key == (link, expected) and time.monotonic() - when < 300:
                    return status
            try:
                status = await asyncio.wait_for(self._telegram_url_status(link, expected), 15)
            except Exception:
                status = "unconfirmed"
            self._save_binding(link, expected, status)
            return status

    async def _botfather_card(self, conv, bot, link):
        sent = await conv.send_message("/myapps")
        listing = await conv.get_response(sent)
        if listing.sender_id != bot.id or listing.raw_text.strip() != "Choose a web app:":
            return None
        username, short_name = link.split("/")[-2:]
        label = f"{short_name} @{username}".casefold()
        buttons = [
            button
            for row in (listing.buttons or [])
            for button in row
            if button.text.strip().casefold() == label
        ]
        if len(buttons) != 1:
            return None
        edit = asyncio.ensure_future(conv.get_edit(sent))
        try:
            await buttons[0].click()
            card = await edit
        finally:
            edit.cancel()
            await asyncio.gather(edit, return_exceptions=True)
        if card.id != listing.id or card.sender_id != bot.id:
            return None
        direct = re.search(r"^Direct Link:\s*(https://\S+)", card.raw_text, re.M)
        if not direct or direct[1].rstrip("/").casefold() != link.casefold():
            return None
        return card

    async def _check_botfather(self, call, period):
        if call.sender_id != self._owner:
            return
        await self._edit(call, self.strings["checking_bot"], reply_markup=[])
        status = "unconfirmed"
        try:
            link = self._app_link()
            expected = self._base_url()
            if link and expected:
                bot = await asyncio.wait_for(self._client.get_entity("BotFather"), 15)
                if bot.bot and bot.verified and bot.username.casefold() == "botfather":
                    async with self._client.conversation(bot, timeout=15, exclusive=True) as conv:
                        card = await asyncio.wait_for(self._botfather_card(conv, bot, link), 30)
                    addr = re.search(r"^Web App URL:\s*(https://\S+)", card.raw_text, re.M) if card else None
                    if addr:
                        status = "verified" if self._matches_url(addr[1], expected) else "different"
                        self._save_binding(link, expected, status)
        except Exception as exc:
            logger.warning("Statistics BotFather check: %s", type(exc).__name__)
        await self._edit(call, self.strings[status], reply_markup=[[self._button("back", self._cloud, period)]])

    async def _register_statistics(self, call, period):
        if getattr(call, "sender_id", None) != self._owner:
            return
        await self._edit(call, self.strings["checking_bot"], reply_markup=[])
        result = "stopped"
        try:
            async with self._cloud_lock:
                if self.config["MINI_APP_LINK"]:
                    result = "exists"
                elif self._base_url() and await self._healthy():
                    status = await self._check_url(refresh=True)
                    if status == "missing_app":
                        result = await self._new_statistics_app()
                    else:
                        result = status
                else:
                    result = "hosting_down"
        except Exception as exc:
            logger.warning("Statistics registration stopped: %s", type(exc).__name__)
        if result == "registered":
            await self._cloud(call, period, refresh=True)
        else:
            await self._edit(call, self.strings[result], reply_markup=[[self._button("back", self._cloud, period)]])

    async def _new_statistics_app(self):
        username = self.inline.bot_username.lstrip("@")
        url = self._base_url()
        if not url or self.config["MINI_APP_LINK"]:
            return "exists"
        cover = Path.cwd() / "Storage" / "Statistics" / "WebApp.jpg"
        if not cover.is_file():
            return "stopped"
        bot = await asyncio.wait_for(self._client.get_entity("BotFather"), 15)
        if not (bot.bot and bot.verified and bot.username.casefold() == "botfather"):
            return "stopped"
        async with self._client.conversation(bot, timeout=20, exclusive=True) as conv:

            async def ask(value):
                sent = (
                    await conv.send_file(str(value), force_document=False)
                    if isinstance(value, Path)
                    else await conv.send_message(value)
                )
                reply = await conv.get_response(sent)
                if reply.sender_id != bot.id or not reply.raw_text:
                    raise ValueError
                return reply

            listing = await ask("/myapps")
            if (
                listing.buttons
                or "/newapp" not in listing.raw_text
                or not re.search(
                    r"(?:no (?:web |mini )?apps|do not have any|don't have any|no applications)",
                    listing.raw_text,
                    re.I,
                )
            ):
                return "exists"
            finished = False
            try:
                reply = await ask("/newapp")
                if reply.raw_text != "Alright, a new web app. Which bot will be offering the web app?":
                    return "stopped"
                choices = [
                    b.text
                    for row in (reply.buttons or [])
                    for b in row
                    if b.text.lstrip("@").lower() == username.lower()
                ]
                if len(choices) != 1:
                    return "stopped"
                for value, expected in (
                    (
                        choices[0],
                        f"Creating a new web app for @{username}. Please enter a title for the web app.",
                    ),
                    ("Statistics", "Please enter a short description of the web app."),
                    (
                        "Personal Feroku activity reports, message counts and charts.",
                        "Please upload a photo, 640x360 pixels.",
                    ),
                    (cover, "Now upload a demo GIF or send /empty to skip this step."),
                    (
                        "/empty",
                        "No problem, you can always add a GIF later using the /editapp command. Now please send me the Web App URL that will be opened when users follow a web app direct link.",
                    ),
                ):
                    reply = await ask(value)
                    if reply.raw_text.strip().casefold() != expected.casefold():
                        return "stopped"
                if url != self._base_url() or self.config["MINI_APP_LINK"]:
                    return "stopped"
                prompt = (await ask(url)).raw_text.lower()
                if "short name" not in prompt or not any(
                    word in prompt for word in ("choose", "enter", "send", "provide")
                ):
                    return "stopped"
                reply = await ask("statistics")
                link = f"https://t.me/{username}/statistics"
                if not re.search(re.escape(link) + r"(?![a-z0-9_/])", reply.raw_text, re.I):
                    return "stopped"
                finished = True
                self.config["MINI_APP_LINK"] = link
                self._url_status = None
                return "registered"
            finally:
                if not finished:
                    await ask("/cancel")

    async def _cloud(self, call, period, publish=False, refresh=False):
        t = self.strings
        rows = [[self._button("back", self._page, "overview", period)]]
        if not self._season(self._now()):
            await self._edit(call, t["season"], reply_markup=rows)
            return
        url = self._base_url()
        if not url:
            await self._edit(call, t["configured"], reply_markup=rows)
            return
        await self._edit(call, t["deploy" if publish else "opening"], reply_markup=[])
        status = await self._check_url(refresh)
        ready = False
        try:
            async with self._cloud_lock:
                ready = await self._ensure_app(period, True) if publish else await self._healthy()
            hosting = "hosting_up" if ready else "hosting_down"
        except FileExistsError:
            hosting = "conflict"
        except Exception as exc:
            logger.warning("Statistics Mini App: %s", type(exc).__name__)
            hosting = "publish_failed" if publish else "hosting_down"
        lines = [
            f"<b>{t['app']}</b>",
            f"<blockquote>{t[status]}\n{t[hosting]}</blockquote>",
            f"<code>{escape(url)}</code>",
        ]
        if status != "verified":
            lines.append(t["notice"])
            rows.insert(
                0,
                [
                    {"text": "BotFather", "url": "https://t.me/BotFather", "style": "primary"},
                    {
                        "text": t["preview"],
                        "url": "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Statistics/WebApp.jpg",
                        "style": "primary",
                    },
                ],
            )
        link = self._app_link()
        if link:
            rows.insert(0, [self._button("verify_botfather", self._check_botfather, period)])
        if ready and status == "missing_app" and not self.config["MINI_APP_LINK"]:
            rows.insert(0, [self._button("register", self._register_statistics, period)])
        if ready and link and status in ("verified", "needs_open"):
            rows.insert(0, [{"text": t["open"], "url": link, "style": "success"}])
        if ready:
            lines.append(f"{t['snapshot']} · {self._data.get('snapshot', '-')}")
        rows.insert(
            0,
            [
                self._button("verify", self._cloud, period, False, True),
                self._button("publish", self._cloud, period, True),
            ],
        )
        await self._edit(call, "\n".join(lines), reply_markup=rows)


HEALTH = "Feroku/Statistics/v6"
WEB_URL = "https://raw.githubusercontent.com/i-execute/Modules/ba39ba618b006ac77f0fc7138cbcbfaecdaa975a/Storage/Statistics/WEB/"
WEB_FILES = (
    "index.html", "style.css", "winter.js", "story.js",
    "serif-latin.woff2", "serif-cyrillic.woff2", "sans-latin.woff2", "sans-cyrillic.woff2",
    "Cormorant-LICENSE.txt", "Manrope-LICENSE.txt",
)
WEB_HASH = "dae81607dcce6ea9aef58c91dc02082cd696579889c2625b54c123753dedc98c"
