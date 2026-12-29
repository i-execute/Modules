# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (3, 6, 7)
# meta developer: Execute_forge.t.me
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Statistics/MetaBanner.jpeg

import shutil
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
from functools import lru_cache
from pathlib import Path
from string import Template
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



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/Statistics-{uid}"
    os.makedirs(path, mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if os.fstat(fd).st_uid != os.geteuid():
            raise PermissionError(path)
        os.fchmod(fd, 0o700)
        with os.scandir(fd) as entries:
            for entry in entries:
                try:
                    if entry.is_dir(follow_symlinks=False):
                        shutil.rmtree(os.path.join(path, entry.name))
                    else:
                        os.unlink(entry.name, dir_fd=fd)
                except FileNotFoundError:
                    pass
    finally:
        os.close(fd)
    return path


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
        "runtime": "Userbot",
        "starts": "Userbot starts",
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
        "app": "Year in review",
        "guide": "Open setup guide",
        "setup_heading": "Connect your Mini App",
        "onboarding": "In @BotFather, set Web App URL to your project root. Copy the Mini App’s Direct Link into MINI_APP_LINK in Statistics settings.",
        "setup_cover": "Cover · 640×360",
        "setup_no_root": "Set TGCLOUD_TOKEN in Statistics settings first. The guide shows how to find your project root.",
        "verify": "Check URL",
        "missing_app": "The shared Mini App is not registered yet. Run .stat to try again.",
        "verified": "Telegram URL matches. No changes needed.",
        "different": "Telegram points to a different URL. Nothing was changed.",
        "needs_open": "Open this app in Telegram once to confirm, then check again.",
        "no_link": "Set MINI_APP_LINK to the direct link for this inline bot.",
        "unconfirmed": "Telegram could not confirm the URL. Try again later.",
        "hosting_up": "Serverless page is available.",
        "publish_failed": "The snapshot could not be published. Run .stat to retry.",
        "hosting_down": "The report page is not ready yet. Run .stat to retry.",
        "preview": "Cover image",
        "publish": "Publish snapshot",
        "opening": "<b>Checking Mini App…</b>",
        "deploy": "<b>Publishing Mini App…</b>",
        "configured": "Set TGCLOUD_TOKEN in the module configuration. Use a separate CLI access token.",
        "notice": "Publish your annual totals without names to your Telegram Serverless app. Only your account can request the report.",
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
        "runtime": "Userbot",
        "starts": "Запуски юзербота",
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
        "app": "Итоги года",
        "guide": "Открыть инструкцию",
        "setup_heading": "Подключите Mini App",
        "onboarding": "В @BotFather укажите корень проекта в поле Web App URL. Скопируйте Direct Link мини-приложения в MINI_APP_LINK в настройках Statistics.",
        "setup_cover": "Обложка · 640×360",
        "setup_no_root": "Сначала укажите TGCLOUD_TOKEN в настройках Statistics. Как найти корневой URL своего проекта, показано в инструкции.",
        "verify": "Проверить URL",
        "missing_app": "Общее приложение пока не подтверждено. Повтори .stat позже.",
        "verified": "URL в Telegram совпадает. Изменения не нужны.",
        "different": "В Telegram указан другой URL. Настройки не изменены.",
        "needs_open": "Сначала открой приложение в Telegram и подтверди запуск. Затем повтори проверку.",
        "no_link": "Укажи в MINI_APP_LINK прямую ссылку на приложение этого инлайн-бота.",
        "unconfirmed": "Не удалось подтвердить URL через Telegram. Повтори проверку позже.",
        "hosting_up": "Страница Serverless доступна.",
        "publish_failed": "Не удалось опубликовать сводку. Повтори .stat позже.",
        "hosting_down": "Страница отчёта пока недоступна. Повтори .stat позже.",
        "preview": "Обложка",
        "publish": "Обновить снимок",
        "opening": "<b>Проверяю приложение…</b>",
        "deploy": "<b>Публикую приложение…</b>",
        "configured": "Укажи TGCLOUD_TOKEN в конфиге модуля. Нужен отдельный токен CLI.",
        "notice": "Опубликуй итоги года без имён в Telegram Serverless. Запросить отчёт сможет только твой аккаунт.",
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
        return timezone(timedelta(hours=self.config["TIMEZONE_OFFSET"]))

    def _now(self):
        return datetime.now(self._tz())

    def _now_str(self):
        return self._now().strftime("%d.%m.%Y %H:%M:%S")

    def _tz_label(self):
        o = self.config["TIMEZONE_OFFSET"]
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
        self._premium = False

        def option(name, default, label, validator):
            return loader.ConfigValue(name, default, lambda: self.strings[label], validator=validator)

        self.config = loader.ModuleConfig(
            option("TIMEZONE_OFFSET", 3, "tz", loader.validators.Integer(minimum=-12, maximum=14)),
            option("BANNER_URL", "", "banner", loader.validators.String()),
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
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        self._client, self._db = client, db
        self._owner = client.tg_id
        self._rich_bot = None
        self._panels = OrderedDict()
        profile = getattr(client, "feroku_me", None)
        self._premium = getattr(profile, "premium", None) is True
        if hasattr(client, "get_me"):
            try:
                me = await asyncio.wait_for(client.get_me(), 10)
                if me is not None:
                    self._premium = getattr(me, "premium", None) is True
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
        self._hosting_status = None
        if self._data.pop("mini_app", None) is not None:
            self._dirty = True
            self._flush()
        self._startup = None
        self._worker = self.create_task(self._maintain())
        await self.inline_ready()

    async def inline_ready(self):
        if (self._startup is None and getattr(getattr(self, "inline", None), "bot_id", None)
                and getattr(self.inline, "bot_username", None)):
            self._startup = self.create_task(self._onboard())

    async def _onboard(self):
        owner = getattr(self, "_owner", None)
        if type(owner) is not int or owner <= 0:
            return
        try:
            async with self._cloud_lock:
                root = self._root_url()
                status = await self._check_url(refresh=True) if root and self._app_link() else "no_link"
                if status not in {"no_link", "missing_app", "different", "needs_open"}:
                    return
                if self.get("setup_notice_v1", False):
                    return
                details = f"Web App URL: {root}" if root else self.strings["setup_no_root"]
                links = ([("Web App URL", root)] if root else []) + [
                    (self.strings["setup_cover"], SETUP_COVER),
                    (self.strings["guide"], SETUP_GUIDE),
                ]
                bot = self.inline.bot
                send_rich = getattr(bot, "send_rich_message", None)
                card = None
                if callable(send_rich) and all(callable(getattr(tl, name, None)) for name in
                                               ("PageBlockButtonRow", "PageButton", "InlineButtonTypeUrl", "InputRichMessage")):
                    card = tl.InputRichMessage([
                        tl.PageBlockParagraph(tl.TextPlain("Execute Forge  /  Userbot")),
                        tl.PageBlockHeading3(tl.TextPlain(self.strings["setup_heading"])),
                        tl.PageBlockParagraph(tl.TextPlain(self.strings["onboarding"])),
                        tl.PageBlockParagraph(tl.TextPlain(details)),
                        tl.PageBlockButtonRow([
                            tl.PageButton(tl.TextPlain(label), tl.InlineButtonTypeUrl(url))
                            for label, url in links
                        ], align_center=True),
                    ], noautolink=True)
                if self.set("setup_notice_v1", True) is False:
                    return
                if card is not None:
                    await send_rich(owner, rich_message=card)
                else:
                    lines = [self.strings["onboarding"], "", details]
                    lines.extend(f"{label}: {url}" for label, url in links if url != root)
                    await bot.send_message(owner, "\n".join(lines), disable_web_page_preview=True)
        except Exception as exc:
            logger.warning("Statistics setup notice: %s", type(exc).__name__)

    async def on_unload(self):
        try:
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
        finally:
            if getattr(self, "_tmp_uid", None):
                await asyncio.to_thread(_reset_tmp, self._tmp_uid)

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
            except Exception as exc:
                logger.warning("Statistics maintenance: %s", type(exc).__name__)

    @staticmethod
    def _season(now):
        if now.month == 12:
            return now.year
        if now.month == 1 and now.day <= 10:
            return now.year - 1
        return None

    async def _prepare_recap(self, now):
        if not self._season(now):
            return "season", None
        if not self._base_url():
            return "configured", None
        if not self._app_link():
            return "no_link", None
        status = await self._check_url()
        if status != "verified":
            return status, None
        try:
            live = await self._healthy()
            if not live and self._hosting_status == "conflict":
                return "conflict", None
            if not live and self._hosting_status == "unavailable":
                return "hosting_down", None
        except (aiohttp.ClientError, OSError, asyncio.TimeoutError):
            return "hosting_down", None
        fresh = self._data.get("recap_sync") == self._sync_key(now)
        try:
            if not live or not fresh or self.config["AUTO_RESTORE"]:
                published = await self._publish("year", check_only=fresh)
                if (published or not live) and not await self._healthy():
                    return ("conflict" if self._hosting_status == "conflict" else "hosting_down"), None
        except FileExistsError:
            return "conflict", None
        except Exception as exc:
            logger.warning("Statistics recap preparation: %s", type(exc).__name__)
            return "publish_failed", None
        link = self._launch_link() if status == "verified" else None
        return ("verified", link) if link else (status if status != "verified" else "unconfirmed", None)

    def _sync_key(self, now):
        return [now.date().isoformat(), self._base_url(), self.config["TIMEZONE_OFFSET"], HEALTH, "studio-atlas-v4"]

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
            "_key": key,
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
                if not rows or len(rows[-1]) == 3:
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
                link = self._launch_link()
                if (
                    link and self._hosting_status == "ready" and not self.config["AUTO_RESTORE"]
                    and self._data.get("recap_sync") == self._sync_key(now)
                ):
                    rows[-1].insert(0, {"text": self.strings["app"], "url": link, "_key": "app"})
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
        key = button.get("_key", "app")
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
        key = next((name for name in ICONS if self.strings[name] == section), "overview")
        if section == self.strings["all_messages"]:
            key = "messages"
        elif text == self.strings["loading"]:
            key = "loading"
        elif section == self.strings["archive"]:
            key = "history"
        blocks = [tl.PageBlockHeading3(self._rich_label(key, title, True))]
        for part in re.split(r"(<blockquote>.*?</blockquote>)", body, flags=re.S):
            if part.startswith("<blockquote>"):
                blocks.append(self._rich_group(part[12:-13]))
                continue
            for line in part.splitlines():
                if line:
                    block = tl.PageBlockHeading5 if line.startswith("<b>") else tl.PageBlockParagraph
                    blocks.append(block(self._rich_text(line)))
        if rows and tuple(b.get("_key") for b in rows[0]) == PERIODS:
            cells = [
                tl.PageTableCell(text=self._rich_button(actions, key_id, button), align_center=True,
                                 header=button.get("style") == "success", valign_middle=True)
                for button in rows[0]
            ]
            blocks.insert(2, tl.PageBlockTable(tl.TextPlain(""), [tl.PageTableRow(cells)], compact=True))
            rows = rows[1:]
        table_rows = []
        columns = 12 if len(rows) > 1 else 6
        for row in rows:
            controls = [self._rich_button(actions, key_id, button) for button in row]
            offset = 0
            while offset < len(controls):
                remaining = len(controls) - offset
                width = min(3, remaining)
                if remaining == 4:
                    width = 4 if columns == 12 and len(row) == 4 else 2
                group = controls[offset:offset + width]
                table_rows.append(tl.PageTableRow([
                    tl.PageTableCell(
                        text=item, align_center=True, valign_middle=True,
                        colspan=columns // width,
                    )
                    for item in group
                ]))
                offset += width
        if table_rows:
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
                index = 3 if reply_markup and tuple(b.get("_key") for b in reply_markup[0]) == PERIODS else 2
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
                banner = self.config["BANNER_URL"]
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

    @staticmethod
    @lru_cache(maxsize=96)
    def _banner_font(size, bold):
        for family in ((("DejaVuSans-Bold.ttf", "LiberationSans-Bold.ttf") if bold else
                        ("DejaVuSans.ttf", "LiberationSans-Regular.ttf"))):
            try:
                return ImageFont.truetype(family, size), False
            except OSError:
                continue
        return ImageFont.load_default(size=size), True

    def _draw(self, kind, r):
        t, totals = self.strings, r["totals"]
        ru = t["overview"] == self.strings_ru["overview"]

        def tx(english, russian):
            return russian if ru else english

        bg, ink, muted, line, white = 18, 245, 196, 81, 255
        image = Image.new("L", (1200, 820), bg)
        draw = ImageDraw.Draw(image)

        def label(x, y, value, size, maximum, color=ink, bold=False, right=False):
            marks = dict.fromkeys(map(ord, "\u061c\u200e\u200f\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069"))
            value = " ".join(str(value).translate(marks).split())
            font, fallback = self._banner_font(size, bold)
            if fallback:
                letters = "абвгдеёжзийклмнопрстуфхцчшщъыьэюя"
                latin = "a b v g d e yo zh z i y k l m n o p r s t u f kh ts ch sh shch ' y ' e yu ya".split()
                table = dict(zip(letters, latin))
                table.update({k.upper(): v.capitalize() for k, v in tuple(table.items())})
                value = "".join(table.get(c, c) for c in value)
            if len(value) > 160:
                value = value[:159] + "…"

            def width(s):
                left, _, end, _ = draw.textbbox((0, 0), s, font=font)
                return end - left

            while width(value) > maximum and size > 22:
                size -= 2
                font = self._banner_font(size, bold)[0]
            if width(value) > maximum:
                lo, hi = 0, len(value)
                while lo < hi:
                    mid = (lo + hi + 1) // 2
                    if width(value[:mid] + "…") <= maximum:
                        lo = mid
                    else:
                        hi = mid - 1
                value = value[:lo] + "…"
            draw.text((x - width(value) if right else x, y), value, font=font, fill=color, anchor="lt")

        def integer(v):
            if isinstance(v, int):
                return f"{v:,}".replace(",", " ")
            if isinstance(v, float):
                value = str(int(v)) if v.is_integer() else str(v)
                return value.replace(".", ",") if ru else value
            return str(v)

        def rule(y, x0=58, x1=1142):
            draw.line((x0, y, x1, y), fill=line, width=2)

        def no_data(y=551):
            label(60, y, t["nodata"], 38, 1040, muted)

        def bars(x, y, width, n, peak, hollow=False, height=18, fill=ink):
            if n <= 0 or peak <= 0:
                return
            right = x + max(1, round(width * n / peak)) - 1
            if hollow:
                draw.rectangle((x, y, right, y + height), outline=fill, width=3)
            else:
                draw.rectangle((x, y, right, y + height), fill=fill)

        def block(title, detail=None):
            label(58, 450, title, 30, 665, ink, True)
            if detail:
                label(1142, 455, detail, 27, 375, muted, right=True)

        def short_date(d):
            return d.strftime("%d.%m") if ru else d.strftime("%m/%d")

        months = tx("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec",
                    "янв фев мар апр май июн июл авг сен окт ноя дек").split()
        keys = {
            "media": ("photos", "videos", "voice"), "records": ("longest", "streak", "peak"),
            "commands": ("commands", "failed", "latency"), "modules": ("commands", "success", "failed"),
            "dialogs": ("active", "new", "response"),
        }.get(kind, ("messages", "incoming", "commands"))

        draw.rectangle((58, 40, 74, 70), fill=white)
        label(92, 40, "EXECUTE FORGE", 33, 565, ink, True)
        label(1142, 47, "USERBOT   /   STATISTICS", 26, 450, muted, right=True)
        rule(92)
        heading = (t["activity"] if kind == "heat" else
                   tx("Messages", "Сообщения") if kind == "chart" else t[kind])
        label(58, 119, heading, 50, 648, ink, True)
        dates = r["end"] if r["start"] == r["end"] else r["start"] + "  /  " + r["end"]
        label(1142, 138, dates, 30, 415, muted, right=True)
        unit_label = t[keys[0]] + tx(" (days)", " (дней)") if kind == "records" else t[keys[0]]
        hero = totals[keys[0]]
        if isinstance(hero, int) and len(str(abs(hero))) >= 13:
            draw.rectangle((58, 194, 1142, 337), fill=ink)
            label(83, 207, unit_label, 27, 1031, 49)
            label(80, 252, integer(hero), 78, 1036, bg, True)
            for x, key in zip((60, 619), keys[1:]):
                label(x, 355, f"{t[key]}: {integer(totals[key])}", 33, 518, muted)
        else:
            draw.rectangle((58, 194, 748, 391), fill=ink)
            label(84, 220, unit_label, 32, 638, 49)
            label(80, 277, integer(hero), 102, 641, bg, True)
            rule(293, 792, 1142)
            for i, key in enumerate(keys[1:]):
                y = 198 + i * 108
                label(792, y, t[key], 28, 349, muted)
                label(789, y + 38, integer(totals[key]), 45, 349, ink, True)
        rule(419)

        if kind == "overview":
            outgoing, incoming = totals["messages"], totals["incoming"]
            volume = outgoing + incoming
            block(tx("Message traffic", "Поток сообщений"), tx("Total: ", "Всего: ") + integer(volume))
            if not volume:
                no_data()
            else:
                for i, (name, value) in enumerate(((t["messages"], outgoing), (t["incoming"], incoming))):
                    y = 527 + 82 * i
                    label(58, y, name, 32, 265)
                    bars(342, y + 5, 556, value, volume, hollow=bool(i), height=24)
                    fraction = integer(round(100 * value / volume, 1)) + "%"
                    label(1142, y - 2, fraction, 36, 210, ink, True, right=True)

        elif kind == "heat":
            peak = max((max(row, default=0) for row in r["heat"]), default=0)
            block(t["heat"], tx("Peak: ", "Максимум: ") + integer(peak))
            if not peak:
                no_data()
            else:
                for h in (0, 6, 12, 18, 23):
                    label(151 + h * 42, 500, f"{h:02d}", 24, 43, muted)
                for i, (day_label, row) in enumerate(zip(t["days"].split(), r["heat"][:7])):
                    y = 541 + i * 25
                    label(64, y - 1, day_label, 22, 79, muted)
                    for h, n in enumerate(row[:24]):
                        x = 151 + 42 * h
                        if n > 0:
                            level = 106 + round(139 * (n / peak) ** .55)
                            draw.rectangle((x, y, x + 34, y + 18), fill=level)
                            if n == peak:
                                draw.rectangle((x + 14, y + 6, x + 19, y + 11), fill=bg)
                        else:
                            draw.line((x + 11, y + 9, x + 23, y + 9), fill=127, width=3)

        elif kind in {"media", "commands", "modules", "dialogs"}:
            if kind == "media":
                items = sorted(((t[k], totals[k]) for k in
                                ("photos", "videos", "stickers", "voice", "round", "music", "documents", "gifs")
                                if totals[k] > 0), key=lambda kv: -kv[1])
                title = tx("Sent media by type", "Отправлено по типам")
            else:
                key = {"commands": "cmd", "modules": "mod", "dialogs": "chat"}[kind]
                items = [(k, n) for k, n in r["ranks"][key].most_common(5) if n > 0]
                title = {"commands": tx("Most used commands", "Частые команды"),
                         "modules": tx("Most used modules", "Частые модули"),
                         "dialogs": tx("Activity by chat", "Активность по диалогам")}[kind]
            block(title)
            if not items:
                no_data()
            else:
                for i, (name, n) in enumerate(items[:5]):
                    y = 512 + 43 * i
                    display = tx("Chat ", "Диалог ") + f"{i+1:02d}" if kind == "dialogs" else name
                    label(61, y, display, 29, 325)
                    bars(408, y + 6, 488, n, items[0][1], height=15, fill=white if i == 0 else 186)
                    label(1142, y, integer(n), 29, 215, muted, right=True)

        elif kind == "wrapped":
            series = r["series"]
            begin = date.fromisoformat(r["start"])
            by_weekday = [0] * 7
            for i, count in enumerate(series):
                by_weekday[(begin.weekday() + i) % 7] += count
            peak = max(by_weekday)
            active = sum(n > 0 for n in series)
            block(tx("Sent by weekday", "Отправлено по дням недели"),
                  tx("Days with sends: ", "Дней с отправками: ") + integer(active))
            if not peak:
                no_data()
            else:
                for i, (day_label, count) in enumerate(zip(t["days"].split(), by_weekday)):
                    x = 70 + 152 * i
                    label(x, 512, integer(count), 27, 139, muted)
                    if count:
                        height = max(1, round(96 * count / peak))
                        draw.rectangle((x, 651-height+1, x+82, 651), fill=white if count == peak else 169)
                    label(x, 678, day_label, 29, 135, ink, True)
                rule(654)

        elif kind == "records":
            best = totals.get("best")
            seq = r["series"]
            highest = max(seq, default=0)
            block(tx("Daily records", "Дневные рекорды"))
            label(60, 519, tx("Period peak", "Максимум за период"), 31, 505, muted)
            label(648, 519, tx("All-time best", "За всё время"), 31, 490, muted)
            draw.line((611, 524, 611, 681), fill=line, width=2)
            if highest:
                when = date.fromisoformat(r["start"]) + timedelta(days=seq.index(highest))
                label(58, 568, integer(highest), 61, 519, ink, True)
                label(60, 650, when.isoformat(), 30, 515, muted)
            else:
                label(58, 578, tx("No record", "Нет записи"), 36, 510, muted)
            if isinstance(best, str) and " · " in best:
                stamp, value = best.split(" · ", 1)
                label(645, 568, integer(int(value)) if value.isascii() and value.isdigit() else value,
                      61, 492, ink, True)
                label(648, 650, stamp, 30, 490, muted)
            else:
                label(645, 578, tx("No record", "Нет записи"), 36, 490, muted)

        else:
            daily = r["start"] == r["end"]
            start = date.fromisoformat(r["start"])
            labels, values, observed = [], [], []
            series = r["hours"] if daily else r["series"]
            from_day = date.fromisoformat(self._data["since"])
            saved_days = self._data["days"]
            def known_day(dt, sent):
                return (dt >= from_day or sent > 0
                        or saved_days.get(dt.isoformat(), {}).get("incoming", 0) > 0)
            if not daily and from_day > start:
                prior = min(len(series), (from_day-start).days)
                first = next((i for i in range(prior) if known_day(start+timedelta(days=i),series[i])), prior)
                start += timedelta(days=first)
                series = series[first:]
            if daily:
                title = tx("Sent per hour", "Отправлено по часам")
                for i, n in enumerate(series[:24]):
                    labels.append(f"{i:02d}"); values.append(n); observed.append(known_day(start, n))
            elif len(series) > 45:
                title = tx("Sent per month", "Отправлено по месяцам")
                month_key = None
                crosses_year = start.year != date.fromisoformat(r["end"]).year
                for i, n in enumerate(series):
                    current = start + timedelta(days=i)
                    if month_key != (current.year, current.month):
                        month_key = (current.year, current.month)
                        labels.append(months[current.month - 1] + (f" {current.year}" if crosses_year else ""))
                        values.append(0); observed.append(False)
                    values[-1] += n
                    observed[-1] |= known_day(current, n)
            else:
                title = tx("Sent per day", "Отправлено по дням")
                for i, n in enumerate(series):
                    current = start + timedelta(days=i)
                    labels.append(short_date(current)); values.append(n); observed.append(known_day(current, n))
            peak = max(values, default=0)
            block(title, tx("Peak: ", "Максимум: ") + integer(peak) if any(observed) else None)
            if not peak:
                empty = (tx("No observed dates", "Нет наблюдавшихся дат") if not any(observed)
                         else tx("No sends with a recorded time", "Нет отправок с известным временем") if daily
                         else tx("No dated sends in this period", "Нет отправок с датой за период"))
                label(60, 551, empty, 38, 1040, muted)
            else:
                baseline = 652
                x0, width = 64, 1069
                draw.line((58, baseline + 2, 1142, baseline + 2), fill=line, width=2)
                cell = width / len(values)
                if not all(observed):
                    label(60, 710, tx("× not observed", "× нет наблюдений"), 23, 1000, muted)
                for i, n in enumerate(values):
                    left = x0 + round(i * cell)
                    if not observed[i]:
                        x = left + min(8, round(cell/3))
                        draw.line((x-3, baseline-8, x+3, baseline-2), fill=muted, width=2)
                        draw.line((x+3, baseline-8, x-3, baseline-2), fill=muted, width=2)
                    if n <= 0:
                        continue
                    span = max(2, round(min(cell * .68, 96)))
                    h = max(1, round(142 * n / peak))
                    draw.rectangle((left, baseline - h + 1, left + span - 1, baseline),
                                   fill=white if n == peak else 169)
                marks = sorted({round(k * (len(values)-1) / 3) for k in range(4)})
                for i in marks:
                    x = x0 + round(i * cell)
                    if len(values) <= 3 or i != marks[-1] or x < 1030:
                        label(x, 675, labels[i], 26, min(160, 1142-x), muted)
                    else:
                        label(1142, 675, labels[i], 26, 156, muted, right=True)

        rule(743)
        label(58, 769, f"{t['available']} {self._data['since']}", 26, 825, muted)
        label(1142, 769, f"UTC{self._tz_label()}", 26, 230, muted, right=True)
        out = io.BytesIO()
        out.name = "Statistics.png"
        image.convert("RGB").save(out, "PNG")
        out.seek(0)
        return out

    def _base_url(self):
        token = self.config["TGCLOUD_TOKEN"] or ""
        if re.fullmatch(r"app[0-9]+:[A-Za-z0-9_-]+", token):
            return "https://" + token.split(":")[0] + ".tgcloud.ai/Feroku/Statistics/"
        return ""

    def _root_url(self):
        base = self._base_url()
        return base.split("/Feroku/")[0] + "/" if base else ""

    async def _healthy(self):
        self._hosting_status = None
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
            for url, is_root in ((self._base_url() + "health/", False),
                                 (self._root_url(), True)):
                async with session.get(url, allow_redirects=False) as response:
                    if response.status == 404:
                        self._hosting_status = "absent"
                        return False
                    if response.status != 200:
                        self._hosting_status = "unavailable"
                        response.raise_for_status()
                        return False
                    wanted = HEALTH.encode()
                    try:
                        body = await response.content.readexactly(4097 if is_root else len(wanted) + 1)
                    except asyncio.IncompleteReadError as exc:
                        body = exc.partial
                    accepted = (hashlib.sha256(body).hexdigest() in ROOT_HASHES if is_root else body == wanted)
                    if not accepted:
                        if is_root:
                            self._hosting_status = "conflict"
                        return False
        self._hosting_status = "ready"
        return True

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
        env = {**os.environ, "TMPDIR": str(root), "TGCLOUD_TOKEN": self.config["TGCLOUD_TOKEN"], "CI": "1"}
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
        prior_start = date(year - 1, 1, 1)
        prior_end = date(year - 1, end.month, end.day)
        prior = (sum(days.get(str(prior_start + timedelta(days=n)), {}).get("messages", 0)
                     for n in range((prior_end - prior_start).days + 1))
                 if self._data["since"] <= str(prior_start) else None)
        return dict(
            year=year, start=str(start), end=str(end), updated=self._now_str(),
            cards=[[self.strings[k], totals[k]] for k in keys],
            months=months, hours=list(map(sum, zip(*heat))), active=active, best=best, peak=peak,
            offset=self.config["TIMEZONE_OFFSET"], totals=totals, heat=heat, series=series,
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
                self._web_cache = self._assemble(local)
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
        self._web_cache = self._assemble(assets)
        return self._web_cache

    @staticmethod
    def _bundle(assets):
        if hashlib.sha256(b"\0".join(assets[k] for k in WEB_FILES)).hexdigest() != WEB_HASH:
            raise ValueError("Invalid Statistics assets")
        stylesheet = assets["style.css"].decode()
        for name in WEB_FILES:
            if name.endswith(".woff2"):
                stylesheet = stylesheet.replace(name, "data:font/woff2;base64," + base64.b64encode(assets[name]).decode())
        return Template(assets["index.html"].decode()).substitute(
            stylesheet=stylesheet,
            winter=assets["winter.js"].decode(),
            story=assets["story.js"].decode(),
            telegram=assets["telegram.js"].decode(),
            licenses="\n".join(escape(assets[name].decode()) for name in WEB_FILES if name.endswith("-LICENSE.txt")),
        )

    @classmethod
    def _assemble(cls, assets):
        html = cls._bundle(assets)
        return {
            "index.html": html,
            **{name: assets[name].decode() for name in ("router.html", "health.txt", "endpoint.js.tpl", "endpoint-disabled.js")},
        }

    @staticmethod
    def _static_files(web):
        return {
            "index.html": web["router.html"],
            "Feroku/Statistics/index.html": web["index.html"],
            "Feroku/Statistics/health/index.html": web["health.txt"],
        }

    def _write_project(self, root, payload, web):
        for name, body in self._static_files(web).items():
            path = root / "dist" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body, encoding="utf-8")
        endpoints = root / "tgcloud" / "endpoints"
        endpoints.mkdir(parents=True, exist_ok=True)
        source = web["endpoint-disabled.js"]
        if payload:
            year = payload["year"]
            tz = timezone(timedelta(hours=payload["offset"]))
            opens = int(datetime(year, 12, 1, tzinfo=tz).timestamp()) * 1000
            closes = int(datetime(year + 1, 1, 11, tzinfo=tz).timestamp()) * 1000
            source = Template(web["endpoint.js.tpl"]).substitute(
                owner=int(self._owner),
                opens=opens,
                closes=closes,
                payload=json.dumps(payload, separators=(",", ":")),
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
        web = await self._web()
        payload = self._payload()
        with tempfile.TemporaryDirectory(dir=self._tmp, prefix="project_") as tmp:
            root = Path(tmp)
            await asyncio.to_thread(self._write_project, root, payload, web)
            await self._cli(root, "fetch")
            snapshot = root / ".tgcloud" / "static.json"
            remote_endpoint = root / ".tgcloud" / "remote" / "endpoints" / "Feroku_Statistics.js"
            endpoint = "tgcloud/endpoints/Feroku_Statistics.js"
            endpoint_hash = hashlib.sha256((root / endpoint).read_bytes()).hexdigest()
            targets = [endpoint]
            if snapshot.exists():
                remote = json.loads(await asyncio.to_thread(snapshot.read_text, encoding="utf-8"))
                manifest = remote["manifest"]
                existing_root = manifest.get("index.html")
                if (existing_root is not None and existing_root.get("hash") not in ROOT_HASHES
                    or any(r.get("from") in {"/", "/index.html", "/*", "*"}
                           for r in (remote.get("config") or {}).get("redirects", []))):
                    self._hosting_status = "conflict"
                    raise FileExistsError("serverless root is already in use")
                files = self._static_files(web)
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

    def _binding_key(self):
        bot = getattr(getattr(self, "inline", None), "bot_id", None)
        root = self._root_url()
        if not self._owner or not isinstance(bot, int) or bot <= 0 or not root:
            return None
        return f"binding-v1:{self._owner}:{bot}:{urlsplit(root).hostname}"

    def _binding(self):
        key = self._binding_key()
        return self._db.get("FerokuServerless", key, {}) if key else {}

    def _app_link(self):
        key = self._binding_key()
        bot = getattr(getattr(self, "inline", None), "bot_username", "") or ""
        if not key or not re.fullmatch(r"[a-zA-Z0-9_]+", bot.lstrip("@")):
            return None
        link = self.config["MINI_APP_LINK"] or ""
        match = re.fullmatch(r"https://t[.]me/([a-zA-Z0-9_]+)/([a-zA-Z0-9_]+)/?", link)
        if not match or match[1].casefold() != bot.lstrip("@").casefold():
            return None
        return link.rstrip("/")

    def _launch_link(self):
        link = self._app_link()
        if (link and self._url_status and self._url_status[0] == (link, self._root_url())
            and self._url_status[2] == "verified" and self._binding().get("link") == link):
            return link + "?startapp=statistics&mode=fullscreen"
        return None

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
            if exc.message in {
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
        if status == "verified" and self._binding_key():
            value = {"link": link, "root": expected}
            if self._binding() != value and self._db.set("FerokuServerless", self._binding_key(), value) is False:
                raise RuntimeError("Could not save shared Mini App binding")

    async def _check_url(self, refresh=False):
        async with self._url_lock:
            link = self._app_link()
            expected = self._root_url()
            scope = self._binding_key()
            if not link or not expected:
                return "no_link"
            if not refresh and self._url_status:
                key, when, status = self._url_status
                if key == (link, expected) and time.monotonic() - when < 300:
                    return status
            try:
                status = await asyncio.wait_for(self._telegram_url_status(link, expected), 15)
            except Exception:
                status = "unconfirmed"
            if scope != self._binding_key() or link != self._app_link():
                return "unconfirmed"
            self._save_binding(link, expected, status)
            if status == "verified" and self.get("setup_notice_v1", False):
                self.set("setup_notice_v1", False)
            return status

    async def _cloud(self, call, period, publish=False, refresh=False):
        if getattr(call, "sender_id", None) != self._owner:
            return
        async with self._cloud_lock:
            status, link = await self._prepare_recap(self._now())
        text = f"<b>{self.strings['app']}</b>"
        rows = [[{"text": self.strings["open"], "url": link}]] if link else []
        if status in {"configured", "no_link", "different", "needs_open", "missing_app"}:
            rows.append([{"text": self.strings["guide"], "url": SETUP_GUIDE}])
        rows.append([self._button("back", self._page, "more", period)])
        if not link:
            text += "\n" + self.strings[status]
        await self._edit(call, text, reply_markup=rows)


SETUP_COVER = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Statistics/WebApp.jpg"
SETUP_GUIDE = "https://github.com/i-execute/Modules/blob/main/Storage/Statistics/SETUP.md"
ROOT_HASH = "1440ba214a03edeccf5ddb76663585dd4f6ef54de187841b9bfa09858155a7d2"
ROOT_HASHES = {ROOT_HASH, "c5c5e35c65404a5605e3c538ef2c212407dbfd46aac7c64c9f05621b382aed90", "f4b04d4daff986c7c9ac42771866ec94bfd123d80b0dcdafbdb0c819b729e38c"}
HEALTH = "Feroku/Statistics/v7"
WEB_URL = "https://raw.githubusercontent.com/i-execute/Modules/1576da54a38a0961c051f7d633a71b06ffdbcd37/Storage/Statistics/WEB/"
WEB_FILES = (
    "index.html", "style.css", "winter.js", "story.js",
    "serif-latin.woff2", "serif-cyrillic.woff2", "sans-latin.woff2", "sans-cyrillic.woff2",
    "Cormorant-LICENSE.txt", "Manrope-LICENSE.txt", "telegram.js", "router.html",
    "health.txt", "endpoint.js.tpl", "endpoint-disabled.js",
)
WEB_HASH = "11b168f75bfacd681bab62d65cf9676cc48732eb4b9e409f1633279bc0d9b904"
