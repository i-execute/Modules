# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (3, 6, 0)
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
from functools import lru_cache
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
        self._client, self._db = client, db
        self._owner = client.tg_id
        self._rich_bot = None
        self._panels = OrderedDict()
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

    @staticmethod
    def _rich_label(label, active=False):
        text = tl.TextPlain(label)
        return tl.TextBold(text) if active else text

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
                callback = self._close
            else:
                callback = button["callback"]
            data = f"stat.{key_id}.{secrets.token_hex(10)}".encode()
            actions[data] = (callback, button.get("args", ()))
            action = tl.InlineButtonTypeCallback(data)
        return tl.TextButton(self._rich_label(label, active), action)

    def _rich_view(self, text, rows, key_id=None):
        actions = {}
        key_id = key_id or secrets.token_hex(12)
        heading, _, body = text.partition("\n")
        title = heading.removeprefix("<b>").removesuffix("</b>")
        blocks = [tl.PageBlockHeading3(self._rich_label(title, True))]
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
            for url, expected in ((self._base_url() + "health/", HEALTH),
                                  (self._root_url(), ROOT_ROUTER)):
                async with session.get(url, allow_redirects=False) as response:
                    if response.status == 404:
                        self._hosting_status = "absent"
                        return False
                    if response.status != 200:
                        self._hosting_status = "unavailable"
                        response.raise_for_status()
                        return False
                    wanted = expected.encode()
                    try:
                        body = await response.content.readexactly(4097 if expected == ROOT_ROUTER else len(wanted) + 1)
                    except asyncio.IncompleteReadError as exc:
                        body = exc.partial
                    accepted = (hashlib.sha256(body).hexdigest() in ROOT_HASHES if expected == ROOT_ROUTER else body == wanted)
                    if not accepted:
                        if expected == ROOT_ROUTER:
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
        css = assets["style.css"].decode() + "\n" + MINI_APP_CSS
        for name, blob in assets.items():
            if name.endswith(".woff2"):
                css = css.replace(name, "data:font/woff2;base64," + base64.b64encode(blob).decode())
        html = assets["index.html"].decode().replace('content="#090a0b"', 'content="#0b0b0b"').replace(">Feroku<", ">Execute Forge<").replace("Feroku · Telegram", "Execute Forge · Userbot").replace('<link rel="stylesheet" href="style.css">', f"<style>{css}</style>")
        for name in ("winter.js", "story.js"):
            source = assets[name].decode()
            if name == "winter.js":
                source = source.replace("const x = canvas.getContext('2d')", "let x, g; const still = document.createElement('canvas')").replace(
                    "const still = document.createElement('canvas'), g = still.getContext('2d')",
                    "try { x=canvas.getContext('2d'); g=still.getContext('2d') } catch (_) {}\n"
                    "  if(!x || !g || typeof ResizeObserver !== 'function' || typeof IntersectionObserver !== 'function') "
                    "{ if(toggle){toggle.disabled=true;toggle.hidden=true}return }")
                source = source.replace("    const scale = card ? 2.5", "    if(!w||!h){cancelAnimationFrame(frame);return}\n"
                                        "    const scale = card ? 2.5", 1)
            if name == "story.js":
                source = source.replace("app?.expand?.()", ";" + FULLSCREEN_JS + ";")
                source = (source.replace("Год с Feroku","Год с юзерботом").replace("Your year with Feroku","Your year with Userbot")
                          .replace("Запуски Feroku","Запуски юзербота").replace("Feroku launches","Userbot launches"))
                source = (source.replace("app?.setHeaderColor?.('#090a0b')", "app?.setHeaderColor?.('#0b0b0b')")
                          .replace("String(titles.length-1).padStart", "String(titles.length).padStart")
                          .replace("status.textContent=tr('Собираем итоги…'", "q('.title p').textContent=tr('Итоги года','Year in review'); status.textContent=tr('Собираем итоги…'")
                          .replace("q('#contents span').textContent=titles[index]",
                                   "q('#contents').dataset.index=pad(index+1)+'/'+pad(pages.length);q('#contents span').textContent=titles[index]")
                          .replace("const links=pages.map", "modal.querySelector('strong').textContent=tr('Содержание','Contents'); modal.setAttribute('aria-label',modal.querySelector('strong').textContent); const links=pages.map")
                          .replace("if(retry)button(status", "const note=status.textContent; status.replaceChildren(); add(status,'p','status-note',note); if(retry)button(status")
                          .replace("'#08090a':'#fff'", "'#090909':'#fff'")
                          .replace("(data.length-1)", "Math.max(1,data.length-1)"))
                a, b = source.index("function postcard("), source.index("function render(d)")
                source = source[:a] + POSTCARD_JS + source[b:]
                source = source.replace("b.style.background='rgba(255,255,255,'+(.03+amount*.94)+')'",
                    "const tone=Math.round(28+206*Math.min(1,amount)); b.style.background=`rgb(${tone} ${tone} ${tone})`").replace(
                    "b.style.color=amount>.44?'#090909':'#fff'", "b.style.color=tone>=118?'#000':'#fff'").replace(
                    "if(d.previous)add", "if(d.previous!=null)add")
                source = source.replace("if(retry)button(status,tr('Повторить','Try again'),load,'pill')",
                    "if(retry){const again=button(status,tr('Повторить','Try again'),"
                    "()=>{if(again.isConnected&&!again.disabled){again.disabled=true;load()}},'pill')}")
                source = source.replace("tr('Отправлено за тот же период год назад: ','Sent in the same period last year: ')+fmt(d.previous)",
                    "tr('Годом ранее, ','Prior year, ')+dateLabel(new Date(d.year-1,0,1),{day:'numeric',month:'short'})"
                    "+String.fromCharCode(8211)+dateLabel(new Date(d.year-1,dateOf(d.end).getMonth(),dateOf(d.end).getDate()),"
                    "{day:'numeric',month:'short',year:'numeric'})+tr(': отправлено ',': ')+fmt(d.previous)"
                    "+tr(' (по датированным записям).',' sent (dated records).')")
                source = (source.replace("tr('Дней на связи','Active days')", "tr('Дней с отправками','Days you sent messages')")
                          .replace("tr('Время до ответа','Average reply time')", "tr('Среднее время ответа в личных чатах','Average reply time in DMs')")
                          .replace("Названия остаются на устройстве. Показаны отправленные сообщения.",
                                   "В отчёте нет названий чатов. Здесь только отправленные сообщения.")
                          .replace("Names stay private. Counts show sent messages.",
                                   "Chat names are omitted. These counts include only sent messages.")
                          .replace("tr('Нет записей','No entries')", "tr('Нет отправок с известной датой','No dated sends')")
                          .replace("tr('Нет сообщений с отметкой времени.','No timestamped messages.')",
                                   "tr('Нет отправок с известным временем.','No sends with a recorded time.')")
                          .replace("day.textContent+' '+value.textContent",
                                   "day.textContent+': '+tr('отправлено ','sent ')+fmt(data[n][0])+', '+tr('получено ','received ')+fmt(data[n][1])"))
                source = _improve_plot_semantics(source)
                source = source.replace("function load(){\n", RECAP_RESUME_JS + "\nfunction load(){\n  const requestHint=recapAccountHint();\n", 1)
                source = REVIEW_GUARD_JS + "\n" + source.replace(
                    "    render(data)", "    const checked=reviewSnapshot(data); if(!checked)return failure(true);"
                    " if(recapAccountHint()!==requestHint)return failure(false);"
                    " render(checked); protectResumedReport(checked,requestHint)"
                )
            html = html.replace(f'<script src="{name}"></script>', "<script>" + source + "</script>")
        html = _optimize_atlas(_apply_web_layout(html)).replace("</style>", TG_UX_CSS + RECAP_RESUME_CSS + "</style>", 1)
        html = html.replace("</body>", "<script>" + TG_UX_JS + "</script></body>", 1)
        licenses = "\n".join(escape(blob.decode()) for name, blob in assets.items() if name.endswith(".txt"))
        return html.replace("</body>", f"<template>{licenses}</template></body>")

    def _write_project(self, root, payload, html):
        dist = root / "dist" / "Feroku" / "Statistics"
        (dist / "health").mkdir(parents=True, exist_ok=True)
        (dist / "health" / "index.html").write_text(HEALTH, encoding="utf-8")
        (dist / "index.html").write_text(html, encoding="utf-8")
        (root / "dist/index.html").write_text(ROOT_ROUTER, encoding="utf-8")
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
                existing_root = manifest.get("index.html")
                if (existing_root is not None and existing_root.get("hash") not in ROOT_HASHES
                    or any(r.get("from") in {"/", "/index.html", "/*", "*"}
                           for r in (remote.get("config") or {}).get("redirects", []))):
                    self._hosting_status = "conflict"
                    raise FileExistsError("serverless root is already in use")
                files = {
                    "index.html": ROOT_ROUTER,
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


def _improve_plot_semantics(source):
    def edit(old, new):
        nonlocal source
        if source.count(old) != 1:
            raise ValueError("Unexpected statistics story chart: " + old[:50])
        source = source.replace(old, new, 1)

    edit("function messages(d,v){", """
function chartStart(d){
  return Math.round((Date.parse(d.since+'T00:00:00Z')-Date.parse(d.start+'T00:00:00Z'))/864e5)
}
function chartSeen(row,i,from){return Boolean(row&&(i>=from||row[0]>0||row[1]>0))}
function messages(d,v){""")
    edit("const data=[],first=[]", "const data=[],first=[],last=[],observed=[],partial=[],from=chartStart(d)")
    edit("first.push(i)\n      }\n      data[data.length-1][0]+=out", """first.push(i);last.push(i);observed.push(false);partial.push(false)
      }
      const bin=data.length-1
      last[bin]=i
      if(!chartSeen(d.series[i],i,from)){partial[bin]=true;return}
      observed[bin]=true
      data[data.length-1][0]+=out""")
    edit("const max=Math.max(1,...data.flat())", """const left=observed.indexOf(true),right=observed.lastIndexOf(true)
    if(left<0){add(panel,'p','muted',tr('За этот период нет наблюдений.','No observations in this period.'));return}
    for(const entries of [data,first,last,observed,partial]){
      entries.splice(right+1);entries.splice(0,left)
    }
    const largest=Math.max(0,...data.flat()),max=largest||1
    const xAt=i=>data.length===1?180:i*360/Math.max(1,data.length-1)
    const chunks=[]
    observed.forEach((ok,i)=>{if(ok){if(!i||!observed[i-1])chunks.push([]);chunks[chunks.length-1].push(i)}})""")
    begin=source.index("      const coords=data.map(")
    end=source.index("\n    }).join('')",begin)
    edit(source[begin:end], """      const color=k?'#bdbdbd':'#fff'
      return chunks.map(indices=>{
        const coords=indices.map(i=>xAt(i).toFixed(2)+','+(180-data[i][k]*172/max).toFixed(2)).join(' ')
        if(indices.length===1){const [x,y]=coords.split(',');return '<circle cx="'+x+'" cy="'+y+'" r="'+(k?4:2)+'" fill="'+color+'"/>'}
        return '<polyline points="'+coords+'" stroke="'+color+'" stroke-width="'+(k?1.7:2.1)+'"'+(k?' stroke-dasharray="4 3"':'')+' fill="none"/>'
      }).join('')""")
    edit("slider.value=peak(data.map(a=>a[0]))", "slider.value=peak(data.map((a,i)=>observed[i]?a[0]:-1))")
    edit("marker.setAttribute('transform','translate('+n*360/Math.max(1,data.length-1)+' 0)')",
         "marker.style.display=observed[n]?'':'none'\n      marker.setAttribute('transform','translate('+xAt(n)+' 0)')")
    edit("if(!mode)day.textContent+=' - '+dateLabel(new Date(d.year,0,first[n+1]||d.series.length))",
         """if(!mode&&last[n]>first[n])day.textContent+=' - '+dateLabel(new Date(d.year,0,last[n]+1))
      if(!observed[n]){
        value.textContent=tr('Нет наблюдений','No observations')
        slider.setAttribute('aria-valuetext',day.textContent+': '+value.textContent);return
      }
      if(partial[n])day.textContent+=tr(' (часть периода)',' (partial)')""")
    edit("i*45+'H360", "(8+i*43)+'H360")
    edit("    legend(panel)\n  })\n  if(d.previous!=null)", """    legend(panel)
    const key=panel.lastElementChild
    key.querySelectorAll('i').forEach((el,k)=>{el.style.cssText='display:inline-block;width:17px;height:0;border-radius:0;background:none;vertical-align:middle;border-top:2px '+(k?'dashed #bdbdbd':'solid #fff')})
    const axis=add(panel,'p','muted plot-scale',largest?tr('Шкала: от 0 до ','Scale: 0 to ')+fmt(largest):
      tr('За этот период сообщения не записаны.','No messages recorded in this period.'))
    axis.style.marginTop='8px'
  })
  if(d.previous!=null)""")
    edit("const height=7+55*n/max", "const height=62*n/max")
    edit("const time=add(center,'strong'),count=add(center,'small')", """const time=add(center,'strong'),count=add(center,'small')
    center.style.inset='0 26%'
    center.style.gridTemplateColumns='minmax(0,1fr)'
    count.style.overflowWrap='anywhere'""")
    edit("function select(i){\n      range.value=i", "function select(i,empty=false){\n      range.value=i")
    edit("time.textContent=hour(i)\n      count.textContent=tr('Отправлено ','Sent ')+fmt(entries[i])",
         """time.textContent=empty?String.fromCharCode(8212):hour(i)
      count.textContent=empty?tr('Нет данных','No hourly data'):tr('Отправлено ','Sent ')+fmt(entries[i])
      range.setAttribute('aria-valuetext',empty?tr('Нет отправок с известным временем','No timed sends'):hour(i)+': '+count.textContent)""")
    edit("'rgba(217,222,230,'", "'rgba(222,222,222,'")
    edit("select(peak(entries))", "select(peak(entries),!entries.some(Boolean))")
    edit("tr('Дней с сообщениями','Active days')", "tr('Дней с отправками','Days you sent messages')")
    edit("const first=new Date(d.year,0,1)", "const first=Date.UTC(d.year,0,1),from=chartStart(d)")
    edit("Math.round((start-first)/86400000)", "(Date.UTC(d.year,m,1)-first)/86400000")
    edit("label.textContent=dateLabel(start,{month:'long'})+' · '+fmt(d.months[m])",
         """const known=counts.map((row,i)=>chartSeen(row,offset+i,from))
    const none=tr('Нет наблюдений','No observations')
    const has=known.some(Boolean)
    label.textContent=dateLabel(start,{month:'long'})+' · '+(has?fmt(d.months[m]):none)
    day.textContent=dateLabel(start,{month:'long'})
    sent.textContent=has?'':none""")
    edit("const index=peak(counts.map(a=>a[0]))",
         """let index=-1
    counts.forEach((row,i)=>{if(known[i]&&(index<0||row[0]>counts[index][0]||
      (row[0]===counts[index][0]&&row[1]>counts[index][1])))index=i})""")
    edit("b.disabled=!counts[i]", """b.disabled=!known[i]
      b.setAttribute('aria-label',dateLabel(new Date(d.year,m,i+1))+': '+(known[i]?tr('Отправлено ','Sent ')+fmt(n):
        (counts[i]?none:tr('Вне периода','Outside report period'))))""")
    return source


def _optimize_atlas(html):
    if "function mountYearAtlas(" not in html:
        return html
    begin = "  const sky=add(label,'div','ridge')"
    end = "  add(title,'h2','',heading)"
    if html.count(begin) == html.count(end) == 1:
        start = html.index(begin)
        stop = html.index(end, start)
        html = html[:start] + html[stop:]
    return (html.replace(
        "const fmt = n => Number(n || 0).toLocaleString(locale,{maximumFractionDigits:1})",
        "const numberFormat=new Intl.NumberFormat(locale,{maximumFractionDigits:1}); "
        "const fmt=n=>numberFormat.format(Number(n||0))", 1)
        .replace("const dateLabel = (d,options={day:'numeric', month:'long'}) => d.toLocaleDateString(locale,options)",
                 "const defaultDate={day:'numeric',month:'long'}; const dateFormats=new Map(); "
                 "const dateLabel=(d,options=defaultDate)=>{const k=JSON.stringify(options); "
                 "if(!dateFormats.has(k))dateFormats.set(k,new Intl.DateTimeFormat(locale,options)); "
                 "return dateFormats.get(k).format(d)}", 1))


def _apply_web_layout(html):
    mount = "  postcard(d,v)\n  navigation()\n}"
    if html.count(mount) != 1 or html.count("function render(d){") != 1:
        return html
    return (html.replace("</style>", WEB_LAYOUT_CSS + "</style>", 1)
            .replace("function render(d){", WEB_LAYOUT_JS + "\nfunction render(d){", 1)
            .replace(mount, "  postcard(d,v)\n  mountYearAtlas(d,v)\n}", 1))

WEB_LAYOUT_CSS = r"""
html[data-atlas-view]{scroll-behavior:auto;--atlas-line:#3c3c3c;--atlas-muted:#b8b8b8;--atlas-pad:clamp(16px,5.5vw,36px);--atlas-top:calc(var(--top) + 70px)}
.atlas-shell{width:100%;isolation:isolate}
html[data-atlas-view]:not([data-atlas-view=cover]) #cover{position:fixed;inset:0;transform:translateX(-104%);visibility:hidden;pointer-events:none;width:100vw}
.atlas-rail{display:none}
html[data-atlas-view] #contents::after{display:none}
html[data-atlas-view] #contents:not([data-index=""])::after{display:block}
html[data-atlas-view] .toolbar{display:flex;justify-content:flex-start;gap:8px}
html[data-atlas-view] #contents{order:0}
html[data-atlas-view] #snow,html[data-atlas-view] #share{order:1;margin-inline-start:auto}
.atlas-return{order:-1}
html[data-atlas-view] .atlas-return{flex-direction:row-reverse;gap:2px;background:#ededed;color:#151515;border-color:#ededed;padding:0 12px 0 7px}
.atlas-return svg{width:18px;height:18px}
html:not([data-atlas-view=cover])[data-atlas-view] header{background:#0d0d0df7;padding-bottom:8px;border-bottom:1px solid #252525}
html:not([data-atlas-view=cover])[data-atlas-view] .toolbar button{border-radius:8px}
html[data-atlas-view] .toolbar button svg{flex-shrink:0}
#atlas,.atlas-shell .chapter{width:100%;max-width:1180px;margin:0 auto;padding:var(--atlas-top) max(var(--atlas-pad),var(--ef-safe-r,0px)) calc(30px + var(--bottom)) max(var(--atlas-pad),var(--ef-safe-l,0px))}
#atlas{display:grid;align-content:start;gap:26px}
.atlas-paper{background:#e9e9e9;color:#111;min-width:0;padding:16px clamp(16px,4.7vw,34px) 20px;position:relative;overflow-wrap:anywhere}
.atlas-edition{display:flex;align-items:center;justify-content:space-between;border-bottom:1px solid #a6a6a6;padding-bottom:8px;color:#434343;font:650 12px/1.35 Manrope,sans-serif}
.atlas-headline{font:500 clamp(41px,10.7vw,69px)/.98 Story,Georgia,serif;letter-spacing:-.043em;margin:19px 0 7px}
.atlas-period{font:500 13px/1.5 Manrope,sans-serif;color:#555}
.atlas-score{display:grid;grid-template-columns:minmax(0,1.56fr) minmax(0,1fr);align-items:end;gap:12px;padding:24px 0 15px}
.atlas-caption,.atlas-metrics dt{font:600 12px/1.4 Manrope,sans-serif;color:#484848}
.atlas-number{display:block;font:650 clamp(30px,8.2vw,58px)/1.14 Manrope,sans-serif;font-variant-numeric:tabular-nums;letter-spacing:-.05em;overflow-wrap:anywhere}
.atlas-score-text{min-width:0;container-type:inline-size}
.atlas-wide-total{grid-template-columns:1fr}
.atlas-wide-total .atlas-mini-chart{display:none}
@supports(width:1cqw){.atlas-number{white-space:nowrap;font-size:clamp(16px,min(30cqw,calc(154cqw / var(--digits,6))),58px)}}
.atlas-number.atlas-number-long{font-size:clamp(22px,6.3vw,39px)}
.atlas-mini-chart{min-width:0;margin:0}.atlas-chart-label{font-size:10px;font-weight:600;line-height:1.35;color:#4e4e4e;display:block;margin-top:3px;overflow-wrap:normal}
.atlas-spark{display:grid;align-items:end;grid-template-columns:repeat(12,minmax(0,1fr));gap:3px;height:42px;border-bottom:1px solid #929292;padding-bottom:2px}
.atlas-spark i{height:var(--height);background:#888}
.atlas-spark i[data-active=true]{min-height:2px}
.atlas-spark .peak{background:#1b1b1b}
.atlas-no-months{border-bottom-style:dashed}
.atlas-metrics{display:grid;grid-template-columns:1fr 1fr;border-top:1px solid #aaa;margin:0;padding-top:13px;gap:12px}
.atlas-metrics div{min-width:0}
.atlas-metrics dd{color:#151515;font:650 clamp(19px,5.5vw,30px)/1.2 Manrope,sans-serif;font-variant-numeric:tabular-nums;letter-spacing:-.035em;text-align:left;overflow-wrap:anywhere;margin-top:3px}
.atlas-directory{min-width:0}
.atlas-directory-head{display:flex;align-items:baseline;justify-content:space-between;border-bottom:1px solid #5b5b5b;padding:0 0 8px;gap:12px}
.atlas-directory-head h3{margin:0;font:500 clamp(28px,7vw,37px)/1 Story,Georgia,serif}
.atlas-directory-head span,.atlas-order{font:600 12px/1.2 Manrope,sans-serif;color:#aaa;font-variant-numeric:tabular-nums}
.atlas-list{padding:0;margin:0;list-style:none}
.atlas-list-row{display:grid;width:100%;grid-template-columns:2ch minmax(0,1fr) 22px;gap:13px;align-items:center;text-align:left;padding:13px 0;border-bottom:1px solid #383838}
.atlas-row-copy{display:grid;gap:2px}
.atlas-row-copy strong{font:650 clamp(15px,4.1vw,18px)/1.32 Manrope,sans-serif;color:#f4f4f4}
.atlas-row-copy small{color:#b4b4b4;font-weight:450;font-size:12px;line-height:1.35}
.atlas-list-row svg,.atlas-next svg,.atlas-card-action svg{width:18px;height:18px}
.atlas-side-actions{padding-top:15px}
.atlas-card-action{display:inline-flex;align-items:center;gap:9px;min-height:44px;background:#222;border:1px solid #4d4d4d;border-radius:8px;padding:8px 12px}
.atlas-card-action svg{order:-1}
.atlas-shell .chapter{display:block;min-height:65svh;background:#0d0d0d}
.atlas-shell .chapter .intro,.atlas-shell .chapter .inner,.atlas-chapter-foot{max-width:740px;width:100%;margin-inline:auto}
.atlas-shell .chapter .intro{position:static;animation:none;translate:none}
.atlas-shell .chapter .inner{animation:none;translate:none}
.atlas-shell .chapter .folio{min-height:0;border-bottom:0;font-weight:600;letter-spacing:.02em;text-transform:none;color:#b8b8b8;font-size:12px;margin:0 0 8px;line-height:1.5}
.atlas-shell .chapter .ridge{display:none}
.atlas-shell .chapter h2{margin-bottom:10px;font-size:clamp(39px,10.7vw,65px);line-height:1.02}
.atlas-shell .chapter .lead{max-width:48ch;color:#bdbdbd;font-size:14px;line-height:1.55;margin-bottom:12px}
.atlas-shell .pair{margin:17px 0 18px;background:transparent;border-radius:0;border:0;border-block:1px solid #4a4a4a}
.atlas-shell .pair>div{padding:11px 6px 12px 0}.atlas-shell .pair>div+div{border:0;padding-left:9px}
.atlas-shell .pair strong{font-weight:620;font-size:clamp(22px,6.8vw,40px);font-variant-numeric:tabular-nums}
.atlas-shell .pair small{margin-top:3px}
.atlas-shell .chapter .line,.atlas-shell .chapter .legend{gap:12px}
.atlas-shell .chapter dt{min-width:0}.atlas-shell .chapter dd{min-width:0;overflow-wrap:anywhere}
.atlas-shell .chapter .line{align-items:baseline}
.atlas-chapter-foot{margin-top:28px;border-top:1px solid #5b5b5b}
.atlas-next{display:flex;justify-content:space-between;align-items:center;text-align:left;gap:16px;width:100%;padding:14px 0}
.atlas-next span{display:grid;gap:3px}.atlas-next small{color:#aaa;font-size:12px}.atlas-next strong{font:550 22px/1.1 Story,serif}
html[data-atlas-view] nav .atlas-menu-row:before{content:attr(data-number)}
html[data-atlas-view] nav .atlas-menu-row[aria-current=page]{background:#eaeaea;color:#111}
html[data-atlas-view] nav .atlas-menu-row[aria-current=page]:before{color:#444}
html[data-atlas-view] main :is(h1,h2):focus{outline:none}
@media(min-width:740px) and (max-width:959px){
 #atlas{max-width:820px;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:30px}
 .atlas-paper{align-self:start}
}
@media(min-width:960px){
 html[data-atlas-view]:not([data-atlas-view=cover]) .atlas-shell{width:min(1180px,100%);margin:auto;display:grid;grid-template-columns:clamp(182px,18vw,232px) minmax(0,1fr);column-gap:clamp(22px,3vw,46px);padding-inline:max(26px,var(--ef-safe-l,0px)) max(26px,var(--ef-safe-r,0px))}
 .atlas-shell main{min-width:0}
 html[data-atlas-view]:not([data-atlas-view=cover]) .atlas-rail{display:flex;flex-direction:column;align-self:start;position:sticky;top:calc(var(--top) + 73px);margin-top:calc(var(--top) + 73px);max-height:calc(100svh - var(--top) - 85px);overflow-y:auto;scrollbar-width:thin;padding-right:15px;border-right:1px solid #393939}
 .atlas-rail button{display:flex;align-items:center;gap:12px;text-align:left;width:100%;min-height:44px;padding:9px;border-radius:6px;color:#d4d4d4;font-size:14px}
 .atlas-rail button[aria-current=page]{background:#e9e9e9;color:#111}.atlas-rail button[aria-current=page] .atlas-order{color:#555}
 .atlas-rail-mark{display:flex;justify-content:space-between;align-items:baseline;gap:8px;color:#ededed;font-weight:650;font-size:17px;padding-bottom:12px;border-bottom:1px solid #444;margin-bottom:10px}
 .atlas-rail-mark span,.atlas-rail-label{color:#aaa;font-weight:550;font-size:12px}
 .atlas-rail-label{margin:18px 9px 5px}
 .atlas-rail .atlas-rail-home{margin-top:12px;border-top:1px solid #353535;border-radius:0;color:#bfbfbf}
 #atlas,.atlas-shell .chapter{padding-inline:0;padding-top:calc(var(--top) + 74px)}
 .atlas-shell .chapter .intro,.atlas-shell .chapter .inner,.atlas-chapter-foot{margin-inline:0}
 html[data-atlas-view] .toolbar{width:min(1128px,100%);max-width:1128px}
 .atlas-shell .chapter .inner{max-width:720px}
}
@media(min-width:960px){
 html[data-atlas-view=atlas]:not([data-atlas-view=cover]) .atlas-shell{display:block;width:min(1180px,100%)}
 html[data-atlas-view=atlas] .atlas-rail{display:none}
 #atlas{grid-template-columns:minmax(0,.98fr) minmax(0,1.02fr);gap:clamp(28px,5vw,60px)}
 .atlas-paper{position:sticky;align-self:start;top:calc(var(--top) + 74px)}
 html:not([data-atlas-view=cover])[data-atlas-view] #share{width:auto;padding:0 12px;gap:8px}
 html:not([data-atlas-view=cover])[data-atlas-view] #share:after{content:attr(aria-label);font-size:13px;font-weight:600}
}
@media(min-width:1180px){
 #atlas{grid-template-columns:minmax(340px,.98fr) minmax(330px,1.02fr);gap:clamp(30px,5vw,60px)}
 .atlas-paper{position:sticky;align-self:start;top:calc(var(--top) + 74px)}
}
@media(orientation:portrait) and (max-width:740px){
 #cover .title{top:max(17%,calc(var(--top) + 52px))}
}
@media(orientation:portrait) and (max-height:700px){
 #cover{min-height:0;height:100vh;height:100svh}
 #cover .title{top:max(13svh,calc(var(--top) + 52px))}
 #cover h1{font-size:clamp(67px,14svh,95px)}
 #cover #status{bottom:max(10px,var(--bottom));gap:5px}
}
@media(max-height:520px) and (orientation:landscape){
 .atlas-headline{font-size:clamp(35px,5vw,48px);margin-top:11px}
 .atlas-score{padding-block:12px 10px}.atlas-number{font-size:clamp(26px,4.6vw,43px)}
 .atlas-paper{padding-block:12px 11px}.atlas-metrics{padding-top:8px}.atlas-metrics dd{font-size:19px}
 #cover{height:max(310px,100svh);min-height:0}#cover .title{top:16%}
 #cover h1{font-size:clamp(64px,25svh,106px)}
 #cover .title p{margin-top:3px;font-size:15px}
 #cover #status{bottom:max(7px,var(--ef-safe-b,0px));gap:2px}
 #cover #status small{font-size:11px}
 #atlas,.atlas-shell .chapter{padding-top:calc(var(--top) + 65px)}
}
@media(prefers-reduced-motion:no-preference){
 .atlas-arrive:not(#cover){animation:atlas-turn .19s ease-out}
 @keyframes atlas-turn{from{opacity:.9;transform:translateY(4px)}to{opacity:1;transform:none}}
}
@media(hover:hover){
 .atlas-list-row:hover,.atlas-next:hover{background:#1b1b1b}
 .atlas-rail button:not([aria-current]):hover,.atlas-menu-row:not([aria-current]):hover{background:#242424}
}
@media(max-width:520px) and (orientation:portrait){
 #postcard[open]{padding-inline:14px}
}
@media(min-width:600px) and (max-height:520px) and (orientation:landscape){
 #postcard[open]{
  width:min(660px,92vw);display:grid;grid-template-columns:minmax(0,.84fr) minmax(0,1.16fr);
  grid-template-areas:"picture title" "picture download" "picture help";gap:6px 20px;
  padding:12px 17px;text-align:left;align-content:center;
 }
 #postcard[open] form{grid-area:title;align-self:end;margin:0}
 #postcard[open] img{grid-area:picture;justify-self:center;align-self:center;max-width:100%;width:auto;
  max-height:calc(100vh - var(--top) - var(--bottom) - 44px);max-height:calc(100dvh - var(--top) - var(--bottom) - 44px);margin:0}
 #postcard[open] a{grid-area:download;align-self:center;text-align:center;min-height:44px}
 #postcard[open] small{grid-area:help;align-self:start;margin:0;line-height:1.45}
}
html:not([data-atlas-view=cover])[data-atlas-view] header{background:#0d0d0d}
html[data-atlas-view] .atlas-return{background:transparent;color:#e5e5e5;border-color:#494949}
.atlas-shell .chapter .folio{align-items:center;gap:14px}
.atlas-shell .chapter .folio:after{content:'';margin-left:auto;width:calc(var(--atlas-count,7)*12px - 3px);height:5px;
 background:linear-gradient(#e7e7e7 0 0) calc(var(--atlas-step,0)*12px) center/9px 5px no-repeat,
 repeating-linear-gradient(to right,#686868 0 9px,transparent 9px 12px) left center/100% 2px no-repeat}
.atlas-chapter-foot{border-top:0}
.atlas-next{padding:10px 0 11px;border-block:1px solid #525252;min-height:64px}
.atlas-next strong{font:600 clamp(17px,4.7vw,21px)/1.2 Manrope,sans-serif;letter-spacing:-.02em}
.atlas-next svg{box-sizing:content-box;background:#e7e7e7;color:#121212;border-radius:50%;width:17px;height:17px;padding:8px;flex-shrink:0}
.atlas-rail button[aria-current=page]{background:#252525;border-radius:0;color:#f7f7f7;box-shadow:inset 2px 0 #e7e7e7}
.atlas-rail button[aria-current=page] .atlas-order{color:#d7d7d7}
@media(max-width:480px){html[data-atlas-view] #contents:not([data-index=""])::after{display:none}}
@media(min-width:960px){.atlas-shell .chapter .intro,.atlas-chapter-foot{max-width:720px}}
@media(prefers-reduced-motion:no-preference) and (hover:hover){.atlas-next svg,.atlas-list-row svg{transition:transform .15s ease-out}.atlas-next:hover svg,.atlas-list-row:hover svg{transform:translateX(2px)}}
html[data-atlas-view] .toolbar{container:atlas-tools / inline-size}
.atlas-return span{min-width:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
@media(max-width:739px){html[data-atlas-view] #share,html[data-atlas-view] #snow{flex:0 0 44px}}
@container atlas-tools (max-width:16em){
 html[data-atlas-view] .atlas-return{width:44px;min-width:44px;flex:0 0 44px;padding:0;justify-content:center}
 .atlas-return span{display:none}
}
.atlas-paper{container:atlas-paper / inline-size}
.atlas-shell .chapter{container:atlas-chapter / inline-size}
.atlas-shell .chapter h2,.atlas-shell .chapter dt,.atlas-shell .pair small{overflow-wrap:anywhere}
.atlas-shell .chapter h2{hyphens:auto}
.atlas-shell .chapter .line dd{flex-shrink:0;max-width:55%}
@container atlas-paper (max-width:14em){
 .atlas-score{grid-template-columns:minmax(0,1fr);gap:10px}
 .atlas-score .atlas-number{white-space:normal}
 .atlas-spark{max-width:12em}
 .atlas-metrics dt{overflow-wrap:anywhere}
}
@container atlas-chapter (max-width:13em){
 .atlas-shell .pair{grid-template-columns:minmax(0,1fr)}
 .atlas-shell .pair>div+div{border-top:1px solid #444;padding-left:0}
 .atlas-shell .tabs,.atlas-shell .week{flex-wrap:wrap}
 .atlas-shell .tabs button,.atlas-shell .week button{flex:1 1 max-content;min-width:min-content;padding-inline:.18em}
}
html[data-atlas-view=cover] .atlas-shell{container:atlas-cover-shell / inline-size}
@media(orientation:portrait) and (min-height:701px){
 @container atlas-cover-shell (max-width:15em){
  #cover h1{scale:.72}
 }
}
@media(orientation:landscape) and (max-height:520px){
 @container atlas-cover-shell (max-width:34em){
  #cover{grid-template-columns:repeat(2,minmax(0,1fr));align-content:center;align-items:center;gap:12px;
   padding:calc(var(--top) + 52px) max(var(--pad),var(--ef-safe-r,0px)) max(8px,var(--bottom)) max(var(--pad),var(--ef-safe-l,0px));
   min-height:100svh;height:auto}
  #cover .title,#cover #status{position:relative;inset:auto;width:100%;min-width:0}
  #cover .title p{overflow-wrap:anywhere}
 }
}
"""

WEB_LAYOUT_JS = r"""
function mountYearAtlas(d,v){
  const root=document.documentElement, cover=q('#cover'), main=q('main'), toolbar=q('.toolbar');
  const sections=Array.from(main.querySelectorAll('section.chapter'));
  const modal=q('dialog:not(#postcard)'), contents=q('#contents'), share=q('#share'), snow=q('#snow');
  const indexName=tr('Обзор','Overview'), chapterName=tr('Главы','Chapters'), backName=tr('К обзору','Back to overview');
  const chapterIds=sections.map(el=>el.id), names=Object.fromEntries(sections.map((el,i)=>[el.id,titles[i+1]]));
  names.cover=tr('Обложка','Cover'); names.atlas=indexName;
  const monthValues=Array.from({length:12},(_,i)=>Math.max(0,Number(d.months?.[i])||0));
  const monthEnd=Math.max(0,Math.min(11,dateOf(d.end).getMonth()));
  const monthStart=Math.max(0,Math.min(monthEnd,dateOf(d.start).getMonth()));
  const last=dateOf(d.end), first=dateOf(d.start), since=dateOf(d.since);
  const imported=new Set();
  if(first<since){
    const epoch=Date.parse(d.start+'T00:00:00Z'), span=1+(Date.parse(d.end+'T00:00:00Z')-epoch)/86400000;
    for(let i=0,n=Math.min(d.series?.length||0,366,span);i<n;i++){
      const row=d.series[i];if(row&&(row[0]>0||row[1]>0))imported.add(new Date(epoch+i*86400000).getUTCMonth());
    }
  }
  const tracked=monthValues.map((n,i)=>i>=monthStart&&i<=monthEnd&&
    (n>0||imported.has(i)||new Date(d.year,i+1,0,23,59,59)>=since));
  const maxMonth=Math.max(0,...monthValues.filter((_,i)=>tracked[i]));
  const monthLabel=i=>dateLabel(new Date(d.year,i,15),{month:'long'});
  const prettyDate=t=>dateLabel(t,{month:'short',day:'numeric'});
  const dates=prettyDate(first)+' '+String.fromCharCode(0x2013)+' '+prettyDate(last);
  const meta={
    messages:tr('Отправленные и полученные','Sent and received'),
    calendar:tr('Активные дни и серии','Active days and streaks'),
    rhythm:tr('По часам и дням недели','By hour and weekday'),
    dialogues:tr('Личные чаты, группы и каналы','Direct chats, groups and channels'),
    media:tr('Фото, голосовые и файлы','Photos, voice notes and files'),
    automation:tr('Команды, модули и инлайн','Commands, modules and inline'),
    final:tr('Главные числа и снимок аккаунта','Key figures and account snapshot')
  };
  const views=new Map([[cover.id,cover],...sections.map(el=>[el.id,el])]);
  const shell=document.createElement('div'); shell.className='atlas-shell'; main.before(shell); shell.append(main);
  const rail=document.createElement('aside');rail.className='atlas-rail';rail.setAttribute('aria-label',tr('Навигация по отчёту','Report navigation'));shell.prepend(rail);
  const atlas=document.createElement('section');atlas.id='atlas';atlas.hidden=true;cover.after(atlas);views.set('atlas',atlas);
  const back=button(toolbar,'',()=>go('atlas'),'atlas-return');add(back,'span','',tr('К обзору','Overview'));back.id='atlas-return';back.setAttribute('aria-label',backName);
  icon(back,'M14.5 5.5 8 12l6.5 6.5');toolbar.prepend(back);
  const tocButtons=[], routeButtons=[], atlasButtons=new Map();
  const slice=(id)=>chapterIds.indexOf(id)+1;
  const routeButton=(host,label,id,cls='')=>{
    const b=button(host,label,()=>go(id),cls);b.dataset.atlasRoute=id;
    routeButtons.push(b);return b;
  };
  const mark=add(rail,'div','atlas-rail-mark','Execute Forge');
  add(mark,'span','',String(d.year));
  routeButton(rail,names.atlas,'atlas','atlas-rail-index');
  add(rail,'p','atlas-rail-label',chapterName);
  for(const id of chapterIds){
    const row=routeButton(rail,'',id,'atlas-rail-row');
    add(row,'span','atlas-order',pad(slice(id)));add(row,'span','',names[id]);
  }
  routeButton(rail,names.cover,'cover','atlas-rail-home');
  const paper=add(atlas,'div','atlas-paper');
  const edition=add(paper,'div','atlas-edition'); add(edition,'span','','Execute Forge');add(edition,'span','',String(d.year));
  const headline=add(paper,'h2','atlas-headline',tr('Год в цифрах','The year in numbers'));
  const period=add(paper,'p','atlas-period',dates);
  if(since>first&&since<=last){
    period.append(document.createTextNode(' · '+tr('сбор с ','tracking since ')+prettyDate(since)));
  }
  const score=add(paper,'div','atlas-score');
  const scoreText=add(score,'div','atlas-score-text');
  add(scoreText,'span','atlas-caption',tr('Отправлено сообщений','Messages sent'));
  const total=add(scoreText,'strong','atlas-number',fmt(v.messages));
  scoreText.style.setProperty('--digits',String(Math.max(4,total.textContent.length)));
  if(total.textContent.length>9){total.classList.add('atlas-number-long');score.classList.add('atlas-wide-total')}
  const figure=add(score,'figure','atlas-mini-chart');
  const chart=add(figure,'div','atlas-spark');chart.setAttribute('aria-hidden','true');
  if(maxMonth>0){
    for(let i=0;i<12;i++){
      const bar=add(chart,'i'), inPeriod=tracked[i];bar.dataset.active=String(inPeriod&&monthValues[i]>0);
      bar.dataset.observed=String(inPeriod);
      bar.style.setProperty('--height',(inPeriod?Math.max(0,Math.min(100,monthValues[i]/maxMonth*100)):0)+'%');
      if(inPeriod&&monthValues[i]===maxMonth)bar.classList.add('peak');
    }
  }else{
    chart.classList.add('atlas-no-months');
  }
  const cap=add(figure,'figcaption','atlas-chart-label',maxMonth>0?tr('По месяцам','By month'):tr('Нет отправок с известной датой','No dated sends'));
  const peaks=[];
  if(maxMonth>0){
    for(let i=monthStart;i<=monthEnd;i++)if(tracked[i]&&monthValues[i]===maxMonth)peaks.push(i);
    const month=monthLabel(peaks[0]);
    cap.textContent=peaks.length===1?tr('Пик: ','Peak: ')+month:tr('Пик в '+peaks.length+' месяцах',peaks.length+' months tied');
  }
  const zero=[], unknown=[];
  monthValues.forEach((n,i)=>{if(!tracked[i])unknown.push(monthLabel(i));else if(n===0)zero.push(monthLabel(i))});
  let desc=tr('Отправлено по месяцам. ','Messages sent by month. ')+cap.textContent;
  if(maxMonth>0)desc+=' · '+fmt(maxMonth);
  if(peaks.length>1)desc+='. '+tr('Месяцы пика: ','Peak months: ')+peaks.map(monthLabel).join(', ');
  if(zero.length)desc+='. '+tr('Без зарегистрированных отправок: ','Observed zero sends: ')+zero.join(', ');
  if(unknown.length)desc+='. '+tr('Нет наблюдений: ','Not observed: ')+unknown.join(', ');
  figure.setAttribute('role','img');figure.setAttribute('aria-label',desc);figure.title=desc;
  const metrics=add(paper,'dl','atlas-metrics');
  for(const [label,value] of [[tr('Дней с отправками','Days with sent messages'),d.active],[tr('Активных диалогов','Active chats'),v.active]]){
    const cell=add(metrics,'div');add(cell,'dt','',label);add(cell,'dd','',fmt(value));
  }
  const index=add(atlas,'div','atlas-directory');
  const titleRow=add(index,'div','atlas-directory-head');add(titleRow,'h3','',chapterName);add(titleRow,'span','',String(sections.length));
  const list=add(index,'ol','atlas-list');
  for(const id of chapterIds){
    const row=routeButton(add(list,'li'),'',id,'atlas-list-row');atlasButtons.set(id,row);
    const order=add(row,'span','atlas-order',pad(slice(id)));order.setAttribute('aria-hidden','true');
    const words=add(row,'span','atlas-row-copy');add(words,'strong','',names[id]);add(words,'small','',meta[id]||'');
    icon(row,'M5 12h13m-5-5 5 5-5 5');
  }
  const sideline=add(index,'div','atlas-side-actions');
  const postcardAction=button(sideline,tr('Открытка года','Year postcard'),()=>share.click(),'atlas-card-action');
  icon(postcardAction,'M4 5h16v14H4zM4 15l4-4 4 3 3-4 5 5');
  shell.style.setProperty('--atlas-count',String(sections.length));
  for(const [i,el] of sections.entries()){
    el.style.setProperty('--atlas-step',String(i));
    const folio=el.querySelector('.folio span'); if(folio)folio.textContent=tr('Глава ','Chapter ')+pad(i+1)+' / '+pad(sections.length);
    const h=el.querySelector('h2'); h.tabIndex=-1;
    const foot=add(el,'div','atlas-chapter-foot');
    const nextId=chapterIds[i+1]||'atlas';
    const b=routeButton(foot,'',nextId,'atlas-next');
    const wording=add(b,'span');add(wording,'small','',nextId==='atlas'?tr('Завершение отчёта','End of report'):tr('Следующая глава','Next chapter'));
    add(wording,'strong','',nextId==='atlas'?backName:names[nextId]);icon(b,'M4 12h15m-6-6 6 6-6 6');
    const home=el.querySelector('.home');if(home)home.onclick=()=>go('cover');
  }
  const nav=modal.querySelector('nav');nav.replaceChildren();nav.setAttribute('aria-label',chapterName);
  const tocTitle=modal.querySelector('strong');tocTitle.textContent=tr('Содержание','Contents'); modal.setAttribute('aria-label',tocTitle.textContent);
  modal.querySelector('button').ariaLabel=tr('Закрыть','Close');
  modal.onclick=e=>{if(e.target===modal)modal.close()};
  for(const id of ['cover','atlas',...chapterIds]){
    const b=button(nav,names[id],()=>{modal.close();go(id)},'atlas-menu-row');b.dataset.atlasRoute=id;
    b.dataset.number=id==='cover'?'◌':id==='atlas'?'≡':pad(slice(id));
    icon(b,'M6 12h12m-5-5 5 5-5 5');tocButtons.push(b);
  }
  let current=null,scrollIndex=0;
  function go(id,initial=false){
    if(!views.has(id))return;
    if(id===current){ if(!initial&&id==='atlas')window.scrollTo({top:0,behavior:'instant'});return; }
    const before=current;
    if(before==='atlas')scrollIndex=window.scrollY;
    if(before && views.get(before)?.contains(document.activeElement))document.activeElement.blur();
    current=id;root.dataset.atlasView=id;
    const onCover=id==='cover', onIndex=id==='atlas';
    cover.inert=!onCover;if(onCover)cover.removeAttribute('aria-hidden');else cover.setAttribute('aria-hidden','true');
    for(const [key,el] of views)if(key!=='cover')el.hidden=key!==id;
    const active=views.get(id);
    rail.hidden=onCover||onIndex;back.hidden=onCover||onIndex;share.hidden=onCover;snow.hidden=!onCover||snow.disabled;
    q('header').hidden=false;
    const label=contents.querySelector('span');label.textContent=chapterName;
    contents.dataset.index=onCover||onIndex?'':pad(slice(id))+'/'+pad(chapterIds.length);
    contents.ariaLabel=tr('Содержание. ','Contents. ')+names[id];contents.setAttribute('aria-haspopup','dialog');
    for(const b of [...tocButtons,...routeButtons]){
      if(b.dataset.atlasRoute===id)b.setAttribute('aria-current','page');else b.removeAttribute('aria-current');
    }
    const heading=onCover?cover.querySelector('h1'):active.querySelector('h2');
    heading.tabIndex=-1;
    const restore=onIndex&&before&&before!=='cover'&&atlasButtons.has(before);
    if(!initial){
      const target=restore?atlasButtons.get(before):heading;
      target.focus({preventScroll:true});
      if(restore){
        window.scrollTo({top:scrollIndex,behavior:'instant'});
        const rect=target.getBoundingClientRect();
        if(rect.top<65||rect.bottom>innerHeight)target.scrollIntoView({block:'center',behavior:'instant'});
      }else window.scrollTo({top:0,behavior:'instant'});
      active.classList.remove('atlas-arrive');
      if(!onCover){void active.offsetWidth;active.classList.add('atlas-arrive')}
    }
    document.dispatchEvent(new CustomEvent('atlas:view',{detail:{id,heading}}));
  }
  contents.onclick=()=>{if(!modal.open)modal.showModal()};
  const entry=q('#status .pill');entry.onclick=()=>go('atlas');
  entry.replaceChildren(document.createTextNode(tr('Открыть обзор','Open overview')));icon(entry,'M4 12h15m-6-6 6 6-6 6');
  q('#status small').textContent=tr('Итоги и главы за ','Highlights and chapters for ')+d.year;
  document.addEventListener('atlas:navigate',e=>{const id=e.detail?.id;if(id==='atlas'||id==='cover')go(id)});
  go('cover',true);
}
"""

"""Bundle locally after layout styles and scripts; no other runtime files/dependencies."""
RECAP_RESUME_CSS = 'html[data-recap-parked] body,html[data-recap-parked] body *{visibility:hidden!important}html[data-recap-parked] .recap-private-notice,html[data-recap-parked] .recap-private-notice *{visibility:visible!important}html[data-recap-parked] .recap-private-notice{position:fixed;inset:auto 12px 40%;text-align:center;z-index:20}'

RECAP_RESUME_JS = r"""
function recapAccountHint(){try{const id=window.Telegram?.WebApp?.initDataUnsafe?.user?.id;return Number.isSafeInteger(id)?id:null}catch(_){return null}}
function protectResumedReport(d,original) {
  const root=document.documentElement;
  const from=Date.UTC(d.year,11,1)-d.offset*3600000, cutoff=Date.UTC(d.year+1,0,11)-d.offset*3600000;
  const started=Date.now(), clockTrusted=started>=from && started<cutoff;
  let parked=false,reloading=false,priorFocus=null;
  function mask(){if(reloading)return;if(!parked)priorFocus=document.activeElement;parked=true;root.setAttribute('data-recap-parked','')}
  function resume(force=false){
    if(reloading || (!parked && !force) || document.hidden || app?.isActive===false)return;
    const hint=recapAccountHint(),now=Date.now();
    const expired=clockTrusted && now>=cutoff;
    if(hint===original && !expired){
      parked=false;root.removeAttribute('data-recap-parked');
      if(document.activeElement===document.body && priorFocus?.isConnected && priorFocus!==document.body)priorFocus.focus({preventScroll:true});
      priorFocus=null;return;
    }
    reloading=true;parked=false;
    for(const dlg of document.querySelectorAll('dialog[open]'))dlg.close();
    for(const el of document.querySelectorAll('#postcard img,#postcard a')){el.removeAttribute('src');el.removeAttribute('href')}
    for(const node of document.querySelectorAll('#atlas,.chapter,.atlas-rail'))node.replaceChildren();
    const notice=document.createElement('div');notice.className='recap-private-notice';const status=document.createElement('p');status.setAttribute('role','status');
    status.textContent=tr('Сеанс изменился. Если сводка не откроется, откройте её заново в Telegram.','Your session changed. If the recap does not open, reopen it in Telegram.');
    const retry=document.createElement('button');retry.type='button';retry.textContent=tr('Обновить','Reload');
    const reload=()=>{try{location.reload()}catch(_){}};retry.onclick=reload;notice.append(status,retry);document.body.append(notice);
    root.setAttribute('data-recap-parked','');retry.focus({preventScroll:true});
    if(hint!==null)reload();
  }
  document.addEventListener('visibilitychange',()=>document.hidden?mask():resume());
  window.addEventListener('pagehide',e=>{if(e.persisted)mask()});
  window.addEventListener('pageshow',e=>{if(e.persisted)resume(true)});
  window.addEventListener('focus',()=>resume());
  try{app?.onEvent?.('deactivated',mask);app?.onEvent?.('activated',()=>resume());}catch(_){}
  if(document.hidden || app?.isActive===false)mask();
}
"""

TG_UX_CSS = r"""
:root{
 --ef-safe-l:max(env(safe-area-inset-left,0px),var(--tg-safe-area-inset-left,0px),var(--tg-content-safe-area-inset-left,0px));
 --ef-safe-r:max(env(safe-area-inset-right,0px),var(--tg-safe-area-inset-right,0px),var(--tg-content-safe-area-inset-right,0px));
 --top:max(10px,env(safe-area-inset-top,0px),calc(var(--tg-safe-area-inset-top,0px) + var(--tg-content-safe-area-inset-top,0px)));
 --bottom:max(16px,env(safe-area-inset-bottom,0px),calc(var(--tg-safe-area-inset-bottom,0px) + var(--tg-content-safe-area-inset-bottom,0px)));
}
html[data-atlas-view]{scroll-padding-block-start:var(--atlas-top)}
header{padding-left:max(var(--pad),var(--ef-safe-l));padding-right:max(var(--pad),var(--ef-safe-r))}
dialog[open]{
 inset:var(--top) var(--ef-safe-r) var(--bottom) var(--ef-safe-l);
 max-width:calc(100% - var(--ef-safe-l) - var(--ef-safe-r) - 16px);
 max-height:calc(100vh - var(--top) - var(--bottom) - 8px);
 max-height:calc(100dvh - var(--top) - var(--bottom) - 8px);
 margin:auto;overscroll-behavior:contain;
}
dialog form strong{min-width:0;overflow-wrap:anywhere}
dialog form button{flex:0 0 44px}
.plot:focus-within{outline:2px solid currentColor;outline-offset:2px}
@media (prefers-reduced-motion:reduce){html:focus-within{scroll-behavior:auto}}
"""

TG_UX_JS = r"""(() => {
  const doc=document, root=doc.documentElement;
  const contents=doc.getElementById('contents'), share=doc.getElementById('share');
  const menu=doc.querySelector('dialog:not(#postcard)'), card=doc.getElementById('postcard');
  if(!menu || !card || !contents || !share)return;
  if(!menu.id)menu.id='atlas-contents-dialog';
  const pairs=[[menu,contents],[card,share]];
  const view=()=>root.dataset.atlasView || 'cover';
  const order=pairs.map(([dlg])=>dlg).filter(dlg=>dlg.open);
  const activeDialog=()=>[...order].reverse().find(dlg=>dlg.open) ||
    doc.activeElement?.closest?.('dialog[open]') || pairs.find(([dlg])=>dlg.open)?.[0];
  const host=window.Telegram?.WebApp;
  let nativeBack=null,owned=false,suspended=false;
  try{
    if(host && host.platform!=='unknown' && host.isVersionAtLeast?.('6.1')){
      const b=host.BackButton;
      if(b && ['onClick','offClick','show','hide'].every(k=>typeof b[k]==='function'))nativeBack=b;
    }
  }catch(_){}
  const goBack=()=>{
    const dlg=activeDialog();
    if(dlg){dlg.close();return;}
    const current=view();
    if(current==='cover')return;
    doc.dispatchEvent(new CustomEvent('atlas:navigate',{detail:{id:current==='atlas'?'cover':'atlas'}}));
  };
  function release(){
    if(!owned || !nativeBack)return;
    owned=false;
    try{nativeBack.offClick(goBack);}catch(_){}
    try{nativeBack.hide();}catch(_){}
  }
  function sync(){
    for(const [dlg,trigger] of pairs)trigger.setAttribute('aria-expanded',String(dlg.open));
    if(!nativeBack || suspended)return;
    const wants=!!activeDialog() || view()!=='cover';
    if(!wants){release();return;}
    try{
      if(!owned && !nativeBack.isVisible){
        owned=true;nativeBack.onClick(goBack);nativeBack.show();
      }
    }catch(_){release();}
  }
  const returns=new Map();
  doc.addEventListener('click',event=>{
    const button=event.target?.closest?.('button');
    if(button!==contents && button!==share)return;
    const active=doc.activeElement;
    const origin=!event.isTrusted && active?.matches('button,a[href]') && !active.closest('dialog')
      ?active:button;
    returns.set(button===contents?menu:card,{origin,id:view()});
  },true);
  for(const [dlg,trigger] of pairs){
    dlg.addEventListener('close',()=>{
      const entry=returns.get(dlg);returns.delete(dlg);
      if(entry?.id===view() && doc.activeElement===doc.body && entry.origin.isConnected &&
         !entry.origin.disabled && entry.origin.getClientRects().length){
        entry.origin.focus({preventScroll:true});
      }
    });
    trigger.setAttribute('aria-haspopup','dialog');
    trigger.setAttribute('aria-controls',dlg.id);
    const heading=dlg.querySelector('form strong');
    if(heading){
      if(!heading.id)heading.id=dlg.id+'-title';
      dlg.setAttribute('aria-labelledby',heading.id);
    }
    const tip=dlg===card && dlg.querySelector('small');
    if(tip){if(!tip.id)tip.id=dlg.id+'-help';dlg.setAttribute('aria-describedby',tip.id);}
    const nav=dlg.querySelector('nav');
    if(nav && heading)nav.setAttribute('aria-labelledby',heading.id);
  }
  const obs=new MutationObserver(records=>{
    for(const {target:dlg} of records){
      const i=order.indexOf(dlg);if(i!==-1)order.splice(i,1);
      if(dlg.open)order.push(dlg);
    }
    sync();
  });
  for(const [dlg] of pairs)obs.observe(dlg,{attributes:true,attributeFilter:['open']});
  doc.addEventListener('atlas:view',sync);
  window.addEventListener('pagehide',()=>{suspended=true;release()});
  window.addEventListener('pageshow',()=>{suspended=false;sync()});
  sync();
})()"""


REVIEW_GUARD_JS = r"""
function reviewSnapshot(d){
  const obj=x=>x!==null&&typeof x==='object'&&!Array.isArray(x);
  const count=x=>typeof x==='number'&&Number.isFinite(x)&&x>=0;
  const whole=x=>Number.isSafeInteger(x)&&x>=0;
  const vec=(xs,n)=>Array.isArray(xs)&&xs.length===n&&xs.every(whole);
  const bounded=(xs,n,p)=>Array.isArray(xs)&&xs.length<=n&&xs.every(p);
  const dateOK=s=>typeof s==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(s)&&
    Number.isFinite(Date.parse(s+'T12:00:00Z'))&&new Date(s+'T12:00:00Z').toISOString().slice(0,10)===s;
  const numericMap=m=>obj(m)&&Object.keys(m).length<=170&&Object.values(m).every(count);
  if(!obj(d)||!Number.isInteger(d.year)||d.year<1970||d.year>9999||!dateOK(d.start)||!dateOK(d.end)||
    d.start.slice(0,4)!==String(d.year)||d.end.slice(0,4)!==String(d.year)||d.end<d.start||
    !numericMap(d.totals)||!bounded(d.series,366,x=>vec(x,2))||d.series.length===0||
    !vec(d.months,12)||!vec(d.hours,24)||!Array.isArray(d.heat)||d.heat.length!==7||!d.heat.every(r=>vec(r,24)))return null;
  const dayCount=1+(Date.parse(d.end+'T00:00:00Z')-Date.UTC(d.year,0,1))/86400000;
  if(d.start!==String(d.year)+'-01-01'||d.series.length!==dayCount)return null;
  if(!dateOK(d.since)||(d.best!=null&&(!dateOK(d.best)||d.best<d.start||d.best>d.end))||
     !Number.isInteger(d.offset)||d.offset< -14||d.offset>14||typeof d.updated!=='string'||d.updated.length>64||
     !['active','streak','longest','peak'].every(key=>whole(d[key]))||(d.previous!=null&&!whole(d.previous)))return null;
  if(!['messages','incoming','active','commands','words'].every(k=>d.totals[k]==null||whole(d.totals[k])))return null;
  if(d.accountDate!=null&&(typeof d.accountDate!=='string'||d.accountDate.length>64))return null;
  const ranks=entry=>Array.isArray(entry)&&entry.length===2&&typeof entry[0]==='string'&&entry[0].length<=128&&whole(entry[1]);
  const top=d.top??{}, chats=d.chats??{}, account=d.account??{}, undated=d.undated??{};
  if(!obj(top)||!obj(chats)||!numericMap(account)||!numericMap(undated)||
     !bounded(d.packs??[],10,x=>vec(x,2))||!bounded(d.stickers??[],10,whole)||
     !bounded(d.disabled??[],24,k=>typeof k==='string'&&k.length<=40)||
     !['cmd','mod'].every(k=>bounded(top[k]??[],10,ranks))||
     !['private','groups','channels'].every(k=>bounded(chats[k]??[],10,whole)))return null;
  return {...d,account,undated,packs:d.packs??[],stickers:d.stickers??[],disabled:d.disabled??[],
    top:{cmd:top.cmd??[],mod:top.mod??[]},chats:{private:chats.private??[],groups:chats.groups??[],channels:chats.channels??[]}};
}
"""

MINI_APP_CSS = """
:root{--night:#0b0b0b;--frost:#fafafa;--mist:#bababa;--edge:#353535;--pad:clamp(16px,5.6vw,32px);--bottom:max(16px,env(safe-area-inset-bottom),var(--tg-content-safe-area-inset-bottom,0px))}
html{background:var(--night);accent-color:#e6e6e6}
::selection{background:#e8e8e8;color:#101010}
#landscape,.ridge svg,.plot svg,.clock svg,.orbit svg{filter:grayscale(1)}
header{padding-inline:var(--pad);background:linear-gradient(#0b0b0bf2 0%,#0b0b0b9c 68%,transparent)}
.toolbar button{padding:0 12px;border:1px solid #474747;border-radius:22px;background:#141414f5;font-weight:650;line-height:1}
#contents{gap:9px;min-width:0;max-width:calc(100% - 58px)}
#contents span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0}
#contents::after{content:attr(data-index);font:600 10px/1.1 Manrope,sans-serif;color:#c1c1c1;font-variant-numeric:tabular-nums;letter-spacing:.08em;border-left:1px solid #484848;padding-left:9px}
#share,#snow{margin:0;width:44px;padding:0}
#snow[aria-pressed=false]{opacity:1;color:#aaa}
.signature{font:650 12px/1.25 Manrope,sans-serif;letter-spacing:.18em;text-transform:uppercase}
.signature i{width:26px}
#status{bottom:calc(var(--bottom) + 2.5svh)}
#status .pill{min-width:min(100%,206px);background:#fafafa;color:#101010;border:1px solid #fafafa}
#status small{text-shadow:0 1px 5px #000;color:#ddd}
#status .status-note{margin:0 auto;max-width:32ch;background:#101010e8;color:#ececec;border:1px solid #535353;border-radius:14px;padding:12px 16px;font-size:14px}
.chapter{padding:calc(var(--top) + 76px) var(--pad) 44px;background:var(--night)}
.chapter:nth-of-type(even),#calendar,#final{background:#111}
.folio{margin-bottom:20px;align-items:center;color:#c5c5c5;min-height:41px;letter-spacing:.15em}
.folio span{padding:0}
.ridge{width:32%;max-width:145px}
h2{font-size:clamp(39px,10.8vw,64px);line-height:1.04;margin-bottom:12px}
.lead{font-size:15px;line-height:1.55;color:#c9c9c9;margin-bottom:10px}
.pair{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:0;background:#191919;border:1px solid #383838;border-radius:14px;overflow:hidden;margin:17px 0}
.pair>div{padding:14px 13px}.pair>div+div{border-left:1px solid #383838}
.pair strong{font-variant-numeric:tabular-nums;font-weight:700;font-size:clamp(22px,6.6vw,35px);line-height:1.18}
.pair small{margin-top:5px;color:#c5c5c5;font-size:12px}
.tabs,.week{padding:3px;gap:2px;background:#181818;border:1px solid #3c3c3c;border-radius:12px}
.tabs button,.week button{border-radius:8px;line-height:1.2}
.tabs button[aria-pressed=true],.week button[aria-pressed=true]{color:#111;background:#f2f2f2}
.month button{outline-offset:0;border-radius:8px}
.month button[aria-pressed=true]{outline:2px solid #fff;box-shadow:inset 0 0 0 2px #151515}
.monthbar button{border:1px solid #444;background:#191919;border-radius:12px}
.bar{background:#303030}.bar i,.swatch{background:#eee}.bar i+i,.swatch.alt{background:#878787}
.swatch.alt{border-radius:2px}.meter label span{color:#ccc}
#automation .meter label{filter:grayscale(1)}
summary{padding:15px 26px 15px 0;position:relative}summary:after{position:absolute;right:3px;top:15px}
dialog{background:#151515;color:#fafafa;border:1px solid #454545;border-radius:20px;padding:12px 18px 18px;max-height:calc(100svh - var(--top) - var(--bottom));overflow:auto}
dialog strong{font:650 20px/1.3 Manrope,sans-serif;letter-spacing:-.03em}
dialog form{margin-bottom:10px}dialog form button{margin-right:0}
nav{display:grid;gap:2px;counter-reset:chap}
nav button{counter-increment:chap;display:grid;grid-template-columns:2ch 1fr 18px;gap:12px;text-align:left;border:0;border-radius:8px;padding:10px 12px;font-size:15px;min-height:44px}
nav button:before{content:counter(chap,decimal-leading-zero);color:#ababab;font-size:11px;letter-spacing:.08em;font-weight:650;font-variant-numeric:tabular-nums}
nav button[aria-current=true]{background:#eaeaea;color:#111}
nav button[aria-current=true]:before{color:#555}
#postcard form{margin-bottom:0}#postcard img{max-height:51svh;border:1px solid #424242;border-radius:8px}
#postcard .pill,.home{min-height:44px}
@media(min-width:940px){.chapter{padding-block:125px}}
@media(max-width:360px){.pair>div{padding:12px 10px}.week{gap:0}.week button{font-size:11px}}
"""

POSTCARD_JS = r"""function postcard(d, v) {
  const modal = q('#postcard'), image = modal.querySelector('img'), link = modal.querySelector('a');
  const share = q('#share'), title = modal.querySelector('strong');
  const name = tr('Открытка года', 'Year postcard');
  if (title) title.textContent = name;
  modal.setAttribute?.('aria-label', name);
  modal.querySelector('button').ariaLabel = tr('Закрыть', 'Close');
  link.download = 'Execute-Forge-' + d.year + '.png';
  link.textContent = tr('Сохранить PNG', 'Save PNG');
  const noteNode=modal.querySelector('small');
  const saveTip = tr(
    'Если загрузка не началась, нажмите и удерживайте изображение.',
    'If the download doesn’t start, touch and hold the image.'
  );
  noteNode.textContent=saveTip;
  share.ariaLabel = tr('Создать открытку', 'Create postcard');
  let ready = false, failed = false, drawing = null;
  image.removeAttribute?.('src');image.alt='';
  link.removeAttribute?.('href');link.removeAttribute?.('role');link.onclick=link.onkeydown=null;
  if(modal.open)modal.close?.();

  function count(n) { return Number.isSafeInteger(n) && n >= 0 ? n : null; }
  function number(n) { const x = count(n); return x === null ? tr('н/д','N/A') : fmt(x); }
  function day(s) {
    if (typeof s !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(s)) return null;
    const value = new Date(s + 'T12:00:00Z');
    return Number.isFinite(value.valueOf()) && value.toISOString().slice(0, 10) === s ? value : null;
  }
  async function draw() {
    await document.fonts?.ready;
    if (share.onclick !== open) return;
    const canvas = document.createElement('canvas');
    canvas.width = 1080; canvas.height = 1350;
    const g = canvas.getContext('2d');
    if (!g) throw new Error('Canvas unavailable');
    g.textAlign='left';g.direction='ltr';g.textBaseline='alphabetic';
    const ground='#121212', paper='#f5f5f5', white='#ffffff', muted='#bababa', rule='#595959';
    function rect(x,y,w,h,fill) {
      if (w <= 0 || h <= 0) return;
      g.fillStyle=fill; g.fillRect(x,y,w,h);
    }
    function outline(x,y,w,h,stroke,fill) {
      const t=Math.min(stroke,w/2,h/2);
      rect(x,y,w,t,fill);rect(x,y+h-t,w,t,fill);
      rect(x,y+t,t,h-2*t,fill);rect(x+w-t,y+t,t,h-2*t,fill);
    }
    function text(value,x,y,size,weight,color,max,align='left',family='Manrope,sans-serif') {
      const str=String(value);
      function setFont(){g.font=weight+' '+size+'px '+family;}
      setFont();
      while (size>26 && g.measureText(str).width>max) {size-=2;setFont();}
      const width=Math.min(g.measureText(str).width,max);
      g.fillStyle=color;g.fillText(str,align==='right'?x-width:x,y,max);
    }
    rect(0,0,1080,1350,ground);
    rect(60,60,15,37,white);
    text('EXECUTE FORGE',92,94,40,750,white,590);
    text('USERBOT',1018,94,32,650,muted,220,'right');
    rect(60,127,958,2,rule);
    text(d.year,58,279,159,500,white,460,'left','Story,Georgia,serif');
    text(tr('Год в Telegram','A year on Telegram'),1018,261,40,550,muted,488,'right');
    rect(60,328,958,271,paper);
    text(tr('Сообщений отправлено','Messages sent'),86,395,39,550,'#333333',900);
    text(number(v.messages),80,551,136,750,ground,902);

    const outbound=Array.from({length:12},(_,i)=>count(d.months?.[i]));
    const begin=day(d.start),end=day(d.end),since=day(d.since);
    const incoming=Array(12).fill(0),recomputed=Array(12).fill(0);
    let both=!!(begin && end && begin<=end && begin.getUTCFullYear()===Number(d.year) &&
      end.getUTCFullYear()===Number(d.year) && Array.isArray(d.series) &&
      d.series.length===1+(end-begin)/86400000 && d.series.length<=366);
    if(both) {
      for(let i=0;i<d.series.length;i++){
        const row=d.series[i], a=count(row?.[0]), b=count(row?.[1]);
        if(a===null||b===null){both=false;break;}
        const month=new Date(+begin+86400000*i).getUTCMonth();
        incoming[month]+=b;recomputed[month]+=a;
        if(!Number.isSafeInteger(incoming[month])||!Number.isSafeInteger(recomputed[month])){both=false;break;}
      }
      if(both && outbound.some((n,i)=>n===null||n!==recomputed[i]))both=false;
    }
    const visible=outbound.map((n,i)=>{
      if(n===null || (end && (end.getUTCFullYear()<Number(d.year)||i>end.getUTCMonth())))return false;
      if(n>0 || (both&&incoming[i]>0))return true;
      if(since && (since.getUTCFullYear()>Number(d.year) ||
           (since.getUTCFullYear()===Number(d.year) && i<since.getUTCMonth())))return false;
      return true;
    });
    let maximum=0;
    for(let i=0;i<12;i++)if(visible[i])maximum=Math.max(maximum,outbound[i],both?incoming[i]:0);
    const sent=tr('Отправлено','Sent'), received=tr('Получено','Received');
    const points=visible.filter(Boolean).length;
    const topic=both?tr('Переписка по месяцам','Messages by month'):tr('Отправлено по месяцам','Sent per month');
    text(topic,60,687,43,750,paper,606);
    if(maximum>0) text(tr('Макс. ','Max. ')+number(maximum),1018,685,36,600,muted,302,'right');
    rect(62,733,34,18,paper);text(sent,108,753,41,600,muted,355);
    if(both){
      outline(486,733,34,18,3,paper);
      text(received,533,753,41,600,muted,450);
    }
    const baseline=970;
    if(maximum){
      for(let i=0;i<12;i++){
        if(!visible[i])continue;
        const x=65+80*i, n=outbound[i];
        if(n>0){
          const h=Math.max(1,Math.round(165*n/maximum));
          rect(x,baseline-h,both?31:52,h,paper);
        }
        if(both && incoming[i]>0){
          const h=Math.max(1,Math.round(165*incoming[i]/maximum));
          outline(x+35,baseline-h,31,h,4,paper);
        }
      }
    }else{
      text(points?tr('Нет записанных сообщений','No messages recorded'):tr('Помесячных данных нет','No monthly observations'),
           62,873,37,550,muted,940);
    }
    for(let i=0;i<12;i++){
      if(!visible[i] || ((maximum>0 || points<12) && outbound[i]===0 && (!both||incoming[i]===0))){
        text(visible[i]?'0':'×',73+80*i,baseline-12,26,550,muted,48);
      }
    }
    rect(60,baseline+2,958,2,rule);
    const names=tr('янв фев мар апр май июн июл авг сен окт ноя дек',
                   'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec').split(' ');
    [0,3,6,9,11].forEach(i=>text(names[i],62+80*i,1023,36,550,muted,79));
    const dated = tr('Только данные с датами','Dated observations only');
    const coverage=points<12?tr('× вне наблюдения','× not observed'):'';
    const unplaced=count(d.undated?.messages);
    const note=unplaced>0?tr('Без даты: ','Undated: ')+number(unplaced):dated;
    text([note,coverage].filter(Boolean).join('   ·   '),62,1079,33,550,muted,952);
    rect(60,1117,958,2,rule);
    text(number(d.active),60,1232,85,750,paper,455);
    text(number(v.active),571,1232,85,750,paper,442);
    text(tr('Дней с отправками','Days you sent messages'),62,1294,37,550,muted,455);
    text(tr('Диалогов','Chats'),573,1294,37,550,muted,440);
    image.alt=[d.year,sent,number(v.messages),tr('Дней с отправками','Days you sent messages'),number(d.active),
      tr('Диалогов','Chats'),number(v.active),topic,tr('Максимум: ','Maximum: ')+(points?number(maximum):tr('н/д','N/A')),coverage].filter(Boolean).join(' · ');
    const png=canvas.toDataURL('image/png');
    if(typeof png!=='string' || !png.startsWith('data:image/png;base64,'))throw new Error('PNG unavailable');
    link.href=image.src=png;
    if(image.style)image.style.display='';
    link.download='Execute-Forge-'+d.year+'.png';
    link.textContent=tr('Сохранить PNG','Save PNG');
    link.removeAttribute?.('role');link.onclick=link.onkeydown=null;
    noteNode.textContent=saveTip;ready=true;failed=false;
  }
  async function open(){
    if(!ready){
      if(!drawing)drawing=draw().catch(()=>{
        if(share.onclick!==open)return;
        failed=true;
        image.removeAttribute?.('src'); if(image.style)image.style.display='none';
        noteNode.textContent=tr('Не удалось создать PNG на этом устройстве. Попробуйте ещё раз.',
          'Could not create the PNG on this device. Try again.');
        link.removeAttribute?.('download');link.setAttribute?.('role','button');link.href='#postcard';
        link.textContent=tr('Повторить','Try again');
        link.onclick=e=>{e?.preventDefault?.();return open();};
        link.onkeydown=e=>{if(e.key===' '&&!e.altKey&&!e.metaKey&&!e.ctrlKey&&!e.shiftKey){e.preventDefault();if(!e.repeat)link.click()}};
      }).finally(()=>{drawing=null;});
      await drawing;
    }
    if(share.onclick===open && (ready||failed) && !modal.open)modal.showModal();
  }
  share.onclick=open;
}
"""
SETUP_COVER = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Statistics/WebApp.jpg"
SETUP_GUIDE = "https://github.com/i-execute/Modules/blob/main/Storage/Statistics/SETUP.md"
FULLSCREEN_JS = """(() => {
  if (!app || app.isFullscreen) return;
  const expand = () => { try { app.expand?.(); } catch (_) {} };
  const failed = () => { app.offEvent?.("fullscreenFailed", failed); expand(); };
  try {
    if (!app.isVersionAtLeast?.("8.0") || typeof app.requestFullscreen !== "function") return expand();
    app.onEvent?.("fullscreenFailed", failed);
    app.requestFullscreen();
  } catch (_) { failed(); }
})()"""
ROOT_ROUTER = """<!doctype html><meta charset="utf-8"><meta name="referrer" content="no-referrer">
<title>Execute Forge</title><h1>Userbot</h1><a id="open" href="/Feroku/Statistics/index.html">Statistics</a>
<script>
const page = document.getElementById("open");
const search = new URLSearchParams(location.search);
const hash = new URLSearchParams(location.hash.slice(1));
const data = new URLSearchParams(hash.get("tgWebAppData") || "");
const route = data.get("start_param") || search.get("tgWebAppStartParam") || hash.get("tgWebAppStartParam");
page.href = "/Feroku/Statistics/index.html" + location.search + location.hash;
if (route === "statistics") location.replace(page.href);
</script>"""
ROOT_HASH = hashlib.sha256(ROOT_ROUTER.encode()).hexdigest()
ROOT_HASHES = {ROOT_HASH, "c5c5e35c65404a5605e3c538ef2c212407dbfd46aac7c64c9f05621b382aed90", "f4b04d4daff986c7c9ac42771866ec94bfd123d80b0dcdafbdb0c819b729e38c"}
HEALTH = "Feroku/Statistics/v7"
WEB_URL = "https://raw.githubusercontent.com/i-execute/Modules/ba39ba618b006ac77f0fc7138cbcbfaecdaa975a/Storage/Statistics/WEB/"
WEB_FILES = (
    "index.html", "style.css", "winter.js", "story.js",
    "serif-latin.woff2", "serif-cyrillic.woff2", "sans-latin.woff2", "sans-cyrillic.woff2",
    "Cormorant-LICENSE.txt", "Manrope-LICENSE.txt",
)
WEB_HASH = "dae81607dcce6ea9aef58c91dc02082cd696579889c2625b54c123753dedc98c"
