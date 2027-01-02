# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (2, 10, 18)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Deleter/MetaBanner.jpeg
# pallet = #2d355b

import secrets
import asyncio
import logging
import os
import random
import re
import shutil
import time
from array import array
from datetime import timedelta, timezone, datetime

from telethon.errors import FloodWaitError
from telethon.tl.functions.channels import LeaveChannelRequest
from telethon.tl.functions.messages import EditForumTopicRequest, GetHistoryRequest, ReportSpamRequest
from telethon.tl.types import (
    Message, MessageEmpty, User, ChannelParticipantsAdmins,
    ChannelParticipantCreator, ChannelParticipantAdmin,
    ChatParticipantCreator, ChatParticipantAdmin,
)

from telethon.tl.types import InputRichMessageHTML
from telethon.tl import types as _topic_types, functions as _topic_functions
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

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


SAYONARA_URL = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Deleter/Sayonara.mp4"

WIPE_CHUNK = 10000
WIPE_BATCH = 100
WIPE_PARALLEL = 8
WIPE_DELAY = 0.2
WIPE_PROGRESS_EVERY = 3


def _rss_bytes():
    try:
        with open("/proc/self/statm") as fh:
            return int(fh.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except Exception:
        return 0


class _IdSpool:
    def __init__(self, ram_limit, base_dir):
        self.dir = _tmp_job(base_dir, "wipe")
        self.limit = ram_limit
        self.queue = asyncio.Queue()
        self.mem = 0
        self.on_disk = 0
        self.spilled = 0
        self.seq = 0

    def push(self, ids):
        size = len(ids) * ids.itemsize
        if self.mem + size > self.limit or _rss_bytes() > self.limit:
            self.seq += 1
            path = _tmp_file(self.dir, f"{self.seq:07d}.bin")
            with open(path, "wb") as fh:
                ids.tofile(fh)
            self.on_disk += 1
            self.spilled += 1
            self.queue.put_nowait(path)
        else:
            self.mem += size
            self.queue.put_nowait(ids)

    def load(self, item):
        if isinstance(item, str):
            ids = array("q")
            with open(item, "rb") as fh:
                ids.frombytes(fh.read())
            os.remove(item)
            self.on_disk -= 1
            return ids
        self.mem -= len(item) * item.itemsize
        return item

    def close(self):
        shutil.rmtree(self.dir, ignore_errors=True)



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/Deleter-{uid}"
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


def _tmp_file(folder, name):
    name = os.path.basename(name).strip(". ") or "file"
    stem, ext = os.path.splitext(name)
    if name.lower().endswith(".tar.gz"):
        stem, ext = name[:-7], name[-7:]
    stem = stem.encode()[:190].decode(errors="ignore") or "file"
    if len(ext.encode()) > 48:
        ext = ".bin"
    while True:
        path = os.path.join(folder, f"{stem}_{secrets.token_hex(3)}{ext}")
        if not os.path.lexists(path):
            return path


def _tmp_job(folder, name="work"):
    while True:
        path = os.path.join(folder, f"{name}_{secrets.token_hex(3)}")
        try:
            os.mkdir(path, 0o700)
            return path
        except FileExistsError:
            continue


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
class Deleter(loader.Module):
    """Swift deleting messages"""

    strings = {
        "fetching_chat": "Loading chat…",
        "checking_access": "Checking permissions…",
        "name": "Deleter",
        "reloaded": "<blockquote><b>Deleter reloaded</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nTimezone: <b>UTC{timezone:+}</b>\nWipe memory limit: <b>{ram_limit} MB</b>\nEverything works</blockquote>",
        "greeting": "<blockquote><b>Deleter is ready</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nTimezone: <b>UTC{timezone:+}</b>\nWipe memory limit: <b>{ram_limit} MB</b>\nUse <code>{prefix}del</code> to manage and schedule message deletion.\nEverything works</blockquote>",
        "help": (
            "<b>Deleter - swift message deletion</b>\n"
            "<b>Own messages:</b>\n"
            "<blockquote>"
            "<code>{prefix}del me</code> - delete all your messages in current chat/topic\n"
            "<code>{prefix}del me -f</code> - delete all your messages and leave the chat\n"
            "<code>{prefix}del [n]</code> - delete last n your messages\n"
            "<code>{prefix}del [n]</code> (reply) - delete n your messages before replied message\n"
            "<code>{prefix}del now</code> - delete your messages from last 5 minutes\n"
            "<code>{prefix}del today</code> - delete your messages since 00:00 today"
            "</blockquote>\n"
            "<b>Other users:</b>\n"
            "<blockquote>"
            "<code>{prefix}del @username</code> - delete all messages from specified user in this chat/topic\n"
            "<code>{prefix}del before</code> (reply) - delete all messages from everyone before replied message in this topic\n"
            "<code>{prefix}del after</code> (reply) - delete all messages from everyone after replied message in this topic\n"
            "<code>{prefix}del</code> - <b>Wipe Entire Chat</b> button: in a forum topic wipes only that topic, otherwise the whole chat"
            "</blockquote>\n"
            "<b>Purger:</b>\n"
            "<blockquote>"
            "<code>{prefix}purge</code> - enable auto-delete of new messages in current chat/topic, survives restarts, disabled only via its inline form"
            "</blockquote>"
        ),
        "main_menu": (
            "<b>Deleter Control Panel</b>\n"
            "<blockquote>Select action:</blockquote>"
        ),
        "btn_usage": "Usage",
        "btn_del_today": "Clear today",
        "btn_wipe": "Wipe chat",
        "btn_back": "Back",
        "btn_confirm": "Confirm",
        "btn_cancel": "Cancel",
        "btn_stop": "Stop",
        "btn_close": "Close",
        "purger_activated": (
            "<blockquote><b>Purger Mode Active</b>\n"
            "Deleted: <b>{deleted}</b>\n"
            "Reports sent: <b>{reported}</b>\n"
            "Chat admins are ignored; everyone else is reported as spam.</blockquote>"
        ),
        "purge_report_batch": (
            "<blockquote><b>Purger Spam Reports</b>\n"
            "{lines}\n"
            "Reported: <b>{ok}</b> | Failed: <b>{fail}</b></blockquote>"
        ),
        "purge_report_line_ok": "<a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code> Report: ok",
        "purge_report_line_fail": "<a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code> Report: error <code>{error}</code>",
        "purge_delete_line": "Chat <code>{chat}</code> failed to delete message <code>{mid}</code>",
        "purge_overflow_line": "...and <b>{count}</b> more events",
        "purger_stopped": (
            "<b>Purger Stopped</b>\n"
            "<blockquote>Auto-delete disabled for this chat.</blockquote>"
        ),
        "del_today_confirm": (
            "<b>Are you sure?</b>\n"
            "<blockquote>This will delete ALL messages from everyone in this chat since 00:00 today.</blockquote>"
        ),
        "del_today_progress": (
            "<b>Deleting messages...</b>\n"
            "<blockquote>Deleted: {count}</blockquote>"
        ),
        "del_today_done": (
            "<b>Done</b>\n"
            "<blockquote>Deleted {count} messages from today.</blockquote>"
        ),
        "wipe_confirm": (
            "<b>Wipe Entire Chat</b>\n"
            "<blockquote>Target chat: <b>{chat_title}</b>\n"
            "Chat ID: <code>{chat_id}</code>\n"
            "Type: <b>{chat_type}</b>\n"
            "Scope: <b>{scope}</b>\n"
            "ALL messages from ALL members will be fetched and deleted permanently. "
            "This action cannot be undone.</blockquote>"
        ),
        "wipe_progress_collect": (
            "<b>Fetching messages...</b>\n"
            "<blockquote>Chat: <b>{chat_title}</b>\n"
            "Collected: <code>{collected}</code>\n"
            "Spool on disk: <code>{disk}</code>\n"
            "Elapsed: <code>{elapsed}</code></blockquote>"
        ),
        "wipe_progress_delete": (
            "<b>Deleting messages...</b>\n"
            "<blockquote>Chat: <b>{chat_title}</b>\n"
            "Total collected: <code>{collected}</code>\n"
            "Deleted: <code>{deleted}</code>\n"
            "Failed: <code>{failed}</code>\n"
            "Speed: <code>{speed}</code> msg/s\n"
            "Elapsed: <code>{elapsed}</code></blockquote>"
        ),
        "btn_wipe_run": "Wipe Now",
        "btn_input_chat_id": "Enter Chat ID",
        "prompt_chat_id": "Chat ID or username",
        "wipe_chat_not_found": "<b>Error:</b>\n<blockquote>Could not resolve chat <code>{chat}</code></blockquote>",
        "wipe_progress": (
            "<b>Wiping chat...</b>\n"
            "<blockquote>Collected: <code>{collected}</code>\n"
            "Deleted: <code>{deleted}</code>\n"
            "Failed: <code>{failed}</code>\n"
            "Chunks on disk: <code>{disk}</code> (spilled total: <code>{spilled}</code>)\n"
            "Speed: <code>{speed}</code> msg/s\n"
            "Elapsed: <code>{elapsed}</code></blockquote>"
        ),
        "wipe_done": (
            "<b>Chat wiped</b>\n"
            "<blockquote>Chat: {chat}\n"
            "Collected: <code>{collected}</code>\n"
            "Deleted: <code>{deleted}</code>\n"
            "Failed: <code>{failed}</code>\n"
            "Chunks spilled to disk: <code>{spilled}</code>\n"
            "Time: <code>{elapsed}</code></blockquote>"
        ),
        "wipe_stopped": (
            "<b>Wipe stopped</b>\n"
            "<blockquote>Deleted: <code>{deleted}</code>\n"
            "Temporary chunks removed.</blockquote>"
        ),
        "wipe_running": "Wipe is already running in this chat",
        "scope_chat": "entire chat",
        "scope_topic": "topic <code>#{topic_id}</code> only",
        "wipe_no_rights": "<b>Error:</b>\n<blockquote>No right to delete messages of other members in this chat</blockquote>",
        "wipe_last_error": "\n<b>Last error:</b> <code>{error}</code>",
        "no_count": "<b>Error:</b> Provide a valid number of messages",
        "no_reply": "<b>Error:</b> Reply to a message",
        "no_user": "<b>Error:</b> User not found",
        "no_perms": "<b>Error:</b> Not enough permissions to delete some messages",
        "error": "<b>Error:</b>\n<blockquote>{error}</blockquote>",
        "done_me": (
            "<b>All your {count} messages in chat</b>\n"
            "<blockquote>{chat}</blockquote>\n"
            "<b>have been deleted.</b>"
        ),
        "done_leave": (
            "<b>Left chat:</b>\n"
            "<blockquote>{chat}</blockquote>\n"
            "<b>Deleted messages:</b> <code>{count}</code>\n"
            "<b>First message date:</b> <code>{first_date}</code>\n"
            "<b>Last message date:</b> <code>{last_date}</code>"
        ),
    }

    strings_ru = {
        "fetching_chat": "Загружаю чат…",
        "checking_access": "Проверяю права…",
        "reloaded": "<blockquote><b>Deleter перезагружен</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nЧасовой пояс: <b>UTC{timezone:+}</b>\nЛимит памяти для очистки: <b>{ram_limit} MB</b>\nВсё работает</blockquote>",
        "greeting": "<blockquote><b>Deleter готов к работе</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nЧасовой пояс: <b>UTC{timezone:+}</b>\nЛимит памяти для очистки: <b>{ram_limit} MB</b>\nИспользуйте <code>{prefix}del</code> для управления удалением сообщений.\nВсё работает</blockquote>",
        "help": (
            "<b>Deleter - быстрое удаление сообщений</b>\n"
            "<b>Свои сообщения:</b>\n"
            "<blockquote>"
            "<code>{prefix}del me</code> - удалить все свои сообщения в текущем чате/топике\n"
            "<code>{prefix}del me -f</code> - удалить все свои сообщения и покинуть чат\n"
            "<code>{prefix}del [n]</code> - удалить последние n своих сообщений\n"
            "<code>{prefix}del [n]</code> (реплай) - удалить n своих сообщений до указанного сообщения\n"
            "<code>{prefix}del now</code> - удалить свои сообщения за последние 5 минут\n"
            "<code>{prefix}del today</code> - удалить свои сообщения с 00:00 сегодня"
            "</blockquote>\n"
            "<b>Другие пользователи:</b>\n"
            "<blockquote>"
            "<code>{prefix}del @username</code> - удалить все сообщения указанного пользователя в этом чате/топике\n"
            "<code>{prefix}del before</code> (реплай) - удалить все сообщения от всех до указанного сообщения в этом топике\n"
            "<code>{prefix}del after</code> (реплай) - удалить все сообщения от всех после указанного сообщения в этом топике\n"
            "<code>{prefix}del</code> - кнопка <b>Полная очистка чата</b>: в топике форума чистит только топик, иначе весь чат"
            "</blockquote>\n"
            "<b>Purger:</b>\n"
            "<blockquote>"
            "<code>{prefix}purge</code> - включить авто-удаление новых сообщений в текущем чате/топике, переживает перезагрузки, выключается только через инлайн форму"
            "</blockquote>"
        ),
        "main_menu": (
            "<b>Панель управления Deleter</b>\n"
            "<blockquote>Выберите действие:</blockquote>"
        ),
        "btn_usage": "Инструкция",
        "btn_del_today": "За сегодня",
        "btn_wipe": "Очистить чат",
        "btn_back": "Назад",
        "btn_confirm": "Подтвердить",
        "btn_cancel": "Отмена",
        "btn_stop": "Остановить",
        "btn_close": "Закрыть",
        "purger_activated": (
            "<blockquote><b>Режим Purger активен</b>\n"
            "Удалено: <b>{deleted}</b>\n"
            "Жалоб отправлено: <b>{reported}</b>\n"
            "Админы чата игнорируются; на остальных отправляется репорт спам.</blockquote>"
        ),
        "purge_report_batch": (
            "<blockquote><b>Purger: жалобы на спам</b>\n"
            "{lines}\n"
            "Отправлено: <b>{ok}</b> | С ошибкой: <b>{fail}</b></blockquote>"
        ),
        "purge_report_line_ok": "<a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code> Жалоба: ок",
        "purge_report_line_fail": "<a href='tg://user?id={uid}'>{name}</a> <code>{uid}</code> Жалоба: ошибка <code>{error}</code>",
        "purge_delete_line": "Чат <code>{chat}</code> не удалось удалить сообщение <code>{mid}</code>",
        "purge_overflow_line": "...и ещё <b>{count}</b> событий",
        "purger_stopped": (
            "<b>Purger остановлен</b>\n"
            "<blockquote>Авто-удаление отключено для этого чата.</blockquote>"
        ),
        "del_today_confirm": (
            "<b>Вы уверены?</b>\n"
            "<blockquote>Будут удалены ВСЕ сообщения от всех в этом чате с 00:00 сегодня.</blockquote>"
        ),
        "del_today_progress": (
            "<b>Удаление сообщений...</b>\n"
            "<blockquote>Удалено: {count}</blockquote>"
        ),
        "del_today_done": (
            "<b>Готово</b>\n"
            "<blockquote>Удалено {count} сообщений за сегодня.</blockquote>"
        ),
        "wipe_confirm": (
            "<b>Полная очистка чата</b>\n"
            "<blockquote>Целевой чат: <b>{chat_title}</b>\n"
            "ID чата: <code>{chat_id}</code>\n"
            "Тип: <b>{chat_type}</b>\n"
            "Область: <b>{scope}</b>\n"
            "ВСЕ сообщения от ВСЕХ участников будут выгружены и безвозвратно удалены. "
            "Это действие нельзя отменить.</blockquote>"
        ),
        "wipe_progress_collect": (
            "<b>Выгрузка сообщений...</b>\n"
            "<blockquote>Чат: <b>{chat_title}</b>\n"
            "Собрано: <code>{collected}</code>\n"
            "Чанков на диске: <code>{disk}</code>\n"
            "Прошло: <code>{elapsed}</code></blockquote>"
        ),
        "wipe_progress_delete": (
            "<b>Удаление сообщений...</b>\n"
            "<blockquote>Чат: <b>{chat_title}</b>\n"
            "Всего собрано: <code>{collected}</code>\n"
            "Удалено: <code>{deleted}</code>\n"
            "Ошибок: <code>{failed}</code>\n"
            "Скорость: <code>{speed}</code> сообщ/с\n"
            "Прошло: <code>{elapsed}</code></blockquote>"
        ),
        "btn_wipe_run": "Удалить сейчас",
        "btn_input_chat_id": "Ввести ID чата",
        "prompt_chat_id": "ID чата или юзернейм",
        "wipe_chat_not_found": "<b>Ошибка:</b>\n<blockquote>Не удалось найти чат <code>{chat}</code></blockquote>",
        "wipe_progress": (
            "<b>Очистка чата...</b>\n"
            "<blockquote>Собрано: <code>{collected}</code>\n"
            "Удалено: <code>{deleted}</code>\n"
            "Ошибок: <code>{failed}</code>\n"
            "Чанков на диске: <code>{disk}</code> (всего выгружено: <code>{spilled}</code>)\n"
            "Скорость: <code>{speed}</code> сообщ/с\n"
            "Прошло: <code>{elapsed}</code></blockquote>"
        ),
        "wipe_done": (
            "<b>Чат очищен</b>\n"
            "<blockquote>Чат: {chat}\n"
            "Собрано: <code>{collected}</code>\n"
            "Удалено: <code>{deleted}</code>\n"
            "Ошибок: <code>{failed}</code>\n"
            "Чанков выгружено на диск: <code>{spilled}</code>\n"
            "Время: <code>{elapsed}</code></blockquote>"
        ),
        "wipe_stopped": (
            "<b>Очистка остановлена</b>\n"
            "<blockquote>Удалено: <code>{deleted}</code>\n"
            "Временные чанки удалены.</blockquote>"
        ),
        "wipe_running": "Очистка уже идет в этом чате",
        "scope_chat": "весь чат",
        "scope_topic": "только топик <code>#{topic_id}</code>",
        "wipe_no_rights": "<b>Ошибка:</b>\n<blockquote>Нет права удалять сообщения других участников в этом чате</blockquote>",
        "wipe_last_error": "\n<b>Последняя ошибка:</b> <code>{error}</code>",
        "no_count": "<b>Ошибка:</b> Укажите корректное количество сообщений",
        "no_reply": "<b>Ошибка:</b> Ответьте на сообщение",
        "no_user": "<b>Ошибка:</b> Пользователь не найден",
        "no_perms": "<b>Ошибка:</b> Недостаточно прав для удаления некоторых сообщений",
        "error": "<b>Ошибка:</b>\n<blockquote>{error}</blockquote>",
        "done_me": (
            "<b>Все ваши {count} сообщения в чате</b>\n"
            "<blockquote>{chat}</blockquote>\n"
            "<b>удалены.</b>"
        ),
        "done_leave": (
            "<b>Вышел из чата:</b>\n"
            "<blockquote>{chat}</blockquote>\n"
            "<b>Удалено сообщений:</b> <code>{count}</code>\n"
            "<b>Дата первого сообщения:</b> <code>{first_date}</code>\n"
            "<b>Дата последнего сообщения:</b> <code>{last_date}</code>"
        ),
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "TIMEZONE_OFFSET",
                3,
                doc="UTC timezone offset. Used for .del today command",
                validator=loader.validators.Integer(),
            ),
            loader.ConfigValue(
                "WIPE_RAM_LIMIT_MB",
                256,
                doc="RAM limit in MB for chat wipe. When the userbot process or the collected id buffer exceeds it, id chunks are written to /tmp instead of memory",
                validator=loader.validators.Integer(minimum=16, maximum=2048),
            ),
        )
        self._wipe_tasks = {}
        self._deleter_topic = None
        self._asset_channel = None
        self._purger_tasks = {}
        self._purger_chats = set()
        self._purger_locks = {}
        self._purger_protected = {}
        self._purge_del_tasks = set()
        self._admin_cache = {}
        self._reported = {}
        self._report_queue = None
        self._report_task = None
        self._purge_overflow_logged = set()
        self._purge_log_buf = []
        self._purge_log_overflow = 0
        self._purge_log_task = None
        self._name_cache = {}
        self._purge_stats = {}
        self._purge_stats_tasks = {}
        self._purge_forms = {}
        self._purge_last_text = {}

    async def _send_ui(self, chat_id, text, reply_to=None):
        markup = _rich_html(text)
        if getattr(getattr(self._client, "feroku_me", None), "premium", False):
            return await self._client.send_rich_message(chat_id, html=markup, reply_to=reply_to)
        if chat_id == "me":
            chat_id = self._client.tg_id
        return await self.inline.form(message=chat_id, text=text, rich_message=markup, reply_to=reply_to, silent=True)

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        self._client = client
        self._db = db
        self._owner = await client.get_me()
        self._tg_id = self._owner.id if self._owner else getattr(client, "tg_id", None)

        for key in list(self.get("purger_chats", {}) or {}):
            try:
                self._start_purger(int(key))
            except Exception as e:
                logger.error("[Deleter] Failed to restore purger for %s: %s", key, e)

        self._report_queue = asyncio.Queue(maxsize=10000)
        self._report_task = asyncio.ensure_future(self._report_worker())
        self._purge_log_task = asyncio.ensure_future(self._purge_log_flusher())

        self._asset_channel = db.get("feroku.forums", "channel_id", None) or db.get("heroku.forums", "channel_id", None)

        if not self._asset_channel:
            logger.warning("[Deleter] forum channel_id not found in DB, attempting create new one...")
            return

        try:
            self._deleter_topic = await utils.asset_forum_topic(
                self._client,
                self._db,
                self._asset_channel,
                "Deleter",
                description="Logs of message deletion by Deleter module.",
                icon_emoji_id=5386654279341747455,
            )
            await _apply_topic_icon(self._client, self._asset_channel, self._deleter_topic, 5386654279341747455)
        except Exception as e:
            logger.error("[Deleter] Failed to create/get forum topic: %s", e)
            return

        chat_id = int(f"-100{self._asset_channel}")
        greeting_key = f"deleter_greeted_{self._asset_channel}_{self._deleter_topic.id}"
        already_greeted = self.get(greeting_key, False)
        values = {
            "version": ".".join(map(str, __version__)),
            "timezone": int(self.config["TIMEZONE_OFFSET"]),
            "ram_limit": self.config["WIPE_RAM_LIMIT_MB"],
            "prefix": self.get_prefix(),
        }
        if already_greeted:
            await self._send_lifecycle(chat_id, self.strings["reloaded"].format(**values))
        else:
            if await self._send_lifecycle(
                chat_id,
                self.strings["greeting"].format(**values),
            ):
                self.set(greeting_key, True)

    async def _refresh_deleter_topic(self):
        self._deleter_topic = await utils.asset_forum_topic(
            self._client,
            self._db,
            self._asset_channel,
            "Deleter",
            description="Logs of message deletion by Deleter module.",
            icon_emoji_id=5386654279341747455,
        )
        await _apply_topic_icon(self._client, self._asset_channel, self._deleter_topic, 5386654279341747455)

    async def _send_lifecycle(self, chat_id, text):
        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, chat_id, self._deleter_topic.id, text, with_video=True),
                self._refresh_deleter_topic,
            )
        except Exception as exc:
            logger.warning("Topic notification failed: %s", type(exc).__name__)
        else:
            return True

    async def _send_log(self, text: str):
        if not self._deleter_topic or not self._asset_channel:
            try:
                me = await self._client.get_me()
                await self._send_ui(me.id, text)
            except Exception as e:
                logger.error("[Deleter] Failed to send fallback log to Saved Messages: %s", e)
            return

        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, int(f"-100{self._asset_channel}"), self._deleter_topic.id, text),
                self._refresh_deleter_topic,
            )
        except Exception as e:
            logger.error("[Deleter] Failed to send log to topic: %s", e)
            try:
                me = await self._client.get_me()
                await self._send_ui(me.id, text)
            except Exception as e2:
                logger.error("[Deleter] Failed to send fallback log: %s", e2)

    async def _bulk_delete(self, client, chat_id, msg_ids: list) -> tuple:
        deleted = 0
        failed = 0

        if not msg_ids:
            return deleted, failed

        chunk_size = random.randint(90, 110)
        first_chunk = msg_ids[:chunk_size]
        rest = msg_ids[chunk_size:]

        try:
            await client.delete_messages(chat_id, first_chunk)
            deleted += len(first_chunk)
        except Exception:
            failed += len(first_chunk)

        chunk = []
        chunk_size = random.randint(90, 110)

        for mid in rest:
            chunk.append(mid)
            if len(chunk) >= chunk_size:
                await asyncio.sleep(random.uniform(0.5, 1.5))
                try:
                    await client.delete_messages(chat_id, chunk)
                    deleted += len(chunk)
                except Exception:
                    failed += len(chunk)
                chunk.clear()
                chunk_size = random.randint(90, 110)

        if chunk:
            await asyncio.sleep(random.uniform(0.5, 1.5))
            try:
                await client.delete_messages(chat_id, chunk)
                deleted += len(chunk)
            except Exception:
                failed += len(chunk)

        return deleted, failed

    def _main_markup(self):
        return [
            [
                {"text": self.strings["btn_del_today"], "callback": self._cb_del_today_confirm, "style": "danger"},
                {"text": self.strings["btn_wipe"], "callback": self._cb_wipe_confirm, "style": "danger"},
            ],
            [{"text": self.strings["btn_usage"], "callback": self._cb_usage, "style": "primary"}],
        ]

    async def _cb_main_menu(self, call: InlineCall):
        await self._edit_rich(call, self.strings["main_menu"], reply_markup=self._main_markup())

    async def _cb_usage(self, call: InlineCall):
        prefix = self.get_prefix()
        await self._edit_rich(
            call,
            self.strings["help"].format(prefix=prefix),
            reply_markup=[
                [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "primary"}],
            ],
        )

    async def on_unload(self):
        try:
            for task in self._purger_tasks.values():
                task.cancel()
            self._purger_tasks.clear()
            self._purger_chats.clear()
            for task in self._purge_stats_tasks.values():
                task.cancel()
            self._purge_stats_tasks.clear()
            for task in list(self._purge_del_tasks):
                task.cancel()
            self._purge_del_tasks.clear()
            if self._report_task and not self._report_task.done():
                self._report_task.cancel()
            if self._purge_log_task and not self._purge_log_task.done():
                self._purge_log_task.cancel()
            wipes = list(self._wipe_tasks.values())
            for task in wipes:
                task.cancel()
            await asyncio.gather(*wipes, return_exceptions=True)
            self._wipe_tasks.clear()
        finally:
            if getattr(self, "_tmp_uid", None):
                await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    def _purger_lock(self, chat_id: int) -> asyncio.Lock:
        lock = self._purger_locks.get(chat_id)
        if lock is None:
            lock = asyncio.Lock()
            self._purger_locks[chat_id] = lock
        return lock

    def _purger_save(self, chat_id: int, last_id: int, create: bool = False):
        chats = dict(self.get("purger_chats", {}) or {})
        key = str(chat_id)
        if key not in chats and not create:
            return
        chats[key] = last_id
        self.set("purger_chats", chats)

    def _purger_forget(self, chat_id: int):
        chats = dict(self.get("purger_chats", {}) or {})
        chats.pop(str(chat_id), None)
        self.set("purger_chats", chats)

    def _start_purger(self, chat_id: int):
        self._purger_chats.add(chat_id)
        self._purge_stats.setdefault(chat_id, {"deleted": 0, "reported": 0})
        task = self._purger_tasks.get(chat_id)
        if task and not task.done():
            return
        self._purger_tasks[chat_id] = asyncio.ensure_future(self._purge_sweeper(chat_id))

    def _stop_purger(self, chat_id: int):
        self._purger_chats.discard(chat_id)
        task = self._purger_tasks.pop(chat_id, None)
        if task and not task.done():
            task.cancel()
        stats_task = self._purge_stats_tasks.pop(chat_id, None)
        if stats_task and not stats_task.done():
            stats_task.cancel()
        self._purge_stats.pop(chat_id, None)
        self._purge_forms.pop(chat_id, None)
        self._purge_last_text.pop(chat_id, None)
        self._purge_overflow_logged.discard(chat_id)
        self._admin_cache.pop(chat_id, None)
        self._purger_protected.pop(chat_id, None)
        self._purger_forget(chat_id)

    async def _cb_stop_purger(self, call: InlineCall, chat_id: int):
        self._stop_purger(chat_id)
        topics = dict(self.get("purger_topics", {}) or {})
        topics.pop(str(chat_id), None)
        self.set("purger_topics", topics)
        await self._edit_rich(
            call,
            self.strings["purger_stopped"],
            reply_markup=[
                [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}],
            ],
        )

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    async def _purge_sweeper(self, chat_id: int):
        """Reliability backbone: re-reads real chat history every 0.7s so nothing survives even when update delivery dies"""
        try:
            last_id = (self.get("purger_chats", {}) or {}).get(str(chat_id)) or 0
            while chat_id in self._purger_chats:
                try:
                    topics = set((self.get("purger_topics", {}) or {}).get(str(chat_id)) or [])
                    protected = self._purger_protected.get(chat_id, set())
                    admins = await self._get_admins(chat_id)
                    top_id = last_id
                    batch = []
                    async for msg in self._client.iter_messages(chat_id, min_id=last_id):
                        if msg.id > top_id:
                            top_id = msg.id
                        if topics and self._msg_topic_id(msg) not in topics:
                            continue
                        if msg.id in protected or getattr(msg, "out", False):
                            continue
                        sid = getattr(msg, "sender_id", None)
                        if sid and sid > 0:
                            if sid in admins:
                                continue
                            self._queue_report(sid, chat_id)
                        batch.append(msg.id)
                        if len(batch) >= 100:
                            self._fire_delete(chat_id, batch)
                            batch = []
                    if batch:
                        self._fire_delete(chat_id, batch)
                    if top_id != last_id:
                        last_id = top_id
                        self._purger_save(chat_id, top_id)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error("[Deleter] Purge sweep error: %s", e)
                    await asyncio.sleep(3)
                await asyncio.sleep(0.7)
        except asyncio.CancelledError:
            pass

    @loader.watcher()
    async def watcher(self, message: Message):
        try:
            if not isinstance(message, Message) or getattr(message, "out", False):
                return
            chat_id = getattr(message, "chat_id", None)
            if chat_id is None or chat_id not in self._purger_chats:
                return
            msg_id = getattr(message, "id", None)
            if not msg_id or msg_id in self._purger_protected.get(chat_id, ()):
                return
            topics = (self.get("purger_topics", {}) or {}).get(str(chat_id))
            if topics and self._msg_topic_id(message) not in set(topics):
                return
            sender = getattr(message, "sender_id", None)
            if sender and sender > 0:
                if sender in await self._get_admins(chat_id):
                    return
                self._queue_report(sender, chat_id)
            self._fire_delete(chat_id, [msg_id])
        except Exception as e:
            logger.error("[Deleter] Purge watcher error: %s", e)

    def _purge_panel_text(self, chat_id: int) -> str:
        stats = self._purge_stats.get(chat_id, {"deleted": 0, "reported": 0})
        return self.strings["purger_activated"].format(**stats)

    async def _purge_stats_loop(self, chat_id: int):
        """Edits the purge panel every 5s with live counters until purger stops"""
        markup = [
            [{"text": self.strings["btn_stop"], "callback": self._cb_stop_purger, "args": (chat_id,), "style": "danger"}],
        ]
        try:
            while chat_id in self._purger_chats:
                await asyncio.sleep(5)
                form = self._purge_forms.get(chat_id)
                if not form:
                    continue
                text = self._purge_panel_text(chat_id)
                if text == self._purge_last_text.get(chat_id):
                    continue
                try:
                    await self._edit_rich(form, text, reply_markup=markup)
                    self._purge_last_text[chat_id] = text
                except Exception as e:
                    logger.error("[Deleter] Purge stats edit error: %s", e)
        except asyncio.CancelledError:
            pass

    def _fire_delete(self, chat_id: int, ids: list):
        """Instant delete dispatch: no queue, no delay; capped task set guards RAM, sweeper re-catches anything skipped"""
        if len(self._purge_del_tasks) >= 5000:
            self._purge_log_overflow += len(ids)
            return
        task = asyncio.ensure_future(self._delete_chunk(chat_id, list(ids)))
        self._purge_del_tasks.add(task)
        task.add_done_callback(self._purge_del_tasks.discard)

    async def _delete_chunk(self, chat_id: int, ids: list) -> bool:
        """Delete with flood retry; on persistent failure bisect down to single messages"""
        try:
            await self._client.delete_messages(chat_id, ids)
            if chat_id in self._purge_stats:
                self._purge_stats[chat_id]["deleted"] += len(ids)
            return True
        except FloodWaitError as e:
            try:
                await asyncio.sleep(min(int(getattr(e, "seconds", 5)), 60) + 1)
                await self._client.delete_messages(chat_id, ids)
                if chat_id in self._purge_stats:
                    self._purge_stats[chat_id]["deleted"] += len(ids)
                return True
            except Exception:
                pass
        except Exception as e:
            logger.error("[Deleter] Purge delete chunk error: %s", e)
        if len(ids) > 1:
            mid = len(ids) // 2
            ok_left = await self._delete_chunk(chat_id, ids[:mid])
            ok_right = await self._delete_chunk(chat_id, ids[mid:])
            return ok_left and ok_right
        self._purge_log_buf.append(("delfail", chat_id, ids[0]))
        return False

    async def _get_admins(self, chat_id: int) -> set:
        """Cached admin roster (5 min TTL); channel filter with basic-group fallback"""
        now = time.time()
        entry = self._admin_cache.get(chat_id)
        if entry and entry[0] > now:
            return entry[1]
        ids = {self._tg_id} if self._tg_id else set()
        try:
            async for u in self._client.iter_participants(chat_id, filter=ChannelParticipantsAdmins):
                ids.add(u.id)
        except Exception:
            try:
                async for u in self._client.iter_participants(chat_id):
                    p = getattr(u, "participant", None)
                    if isinstance(p, (ChannelParticipantCreator, ChannelParticipantAdmin,
                                      ChatParticipantCreator, ChatParticipantAdmin)):
                        ids.add(u.id)
            except Exception:
                pass
        self._admin_cache[chat_id] = [now + 300, ids]
        if len(self._admin_cache) > 200:
            for k in [k for k, v in self._admin_cache.items() if v[0] <= now]:
                self._admin_cache.pop(k, None)
            while len(self._admin_cache) > 200:
                self._admin_cache.pop(next(iter(self._admin_cache)))
        return ids

    def _queue_report(self, user_id: int, chat_id: int = None):
        """Dedup + bounded queue for ReportSpam; each user reported once per 24h, fully in background"""
        if self._report_queue is None:
            return
        now = time.time()
        if now - self._reported.get(user_id, 0) < 86400:
            return
        self._reported[user_id] = now
        if len(self._reported) > 10000:
            cutoff = now - 86400
            for k in [k for k, v in self._reported.items() if v < cutoff]:
                self._reported.pop(k, None)
            while len(self._reported) > 10000:
                self._reported.pop(next(iter(self._reported)))
        try:
            self._report_queue.put_nowait((user_id, chat_id))
        except asyncio.QueueFull:
            pass

    async def _report_worker(self):
        """Background ReportSpam sender; never blocks deletion; results go to the grouped log buffer"""
        while True:
            try:
                user_id, chat_id = await self._report_queue.get()
                ok, err = True, ""
                try:
                    await self._client(ReportSpamRequest(peer=user_id))
                except FloodWaitError as e:
                    await asyncio.sleep(min(int(getattr(e, "seconds", 5)), 60) + 1)
                    try:
                        await self._client(ReportSpamRequest(peer=user_id))
                    except Exception as e2:
                        ok, err = False, str(e2)
                except Exception as e:
                    ok, err = False, str(e)
                if ok and chat_id in self._purge_stats:
                    self._purge_stats[chat_id]["reported"] += 1
                self._purge_log_buf.append(("report", user_id, ok, err[:120]))
                await asyncio.sleep(0.2)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("[Deleter] Report worker error: %s", e)
                await asyncio.sleep(1)

    async def _resolve_name(self, user_id: int) -> str:
        cached = self._name_cache.get(user_id)
        if cached:
            return cached
        name = str(user_id)
        try:
            ent = await self._client.get_entity(user_id)
            name = getattr(ent, "first_name", None) or getattr(ent, "title", None) or name
        except Exception:
            pass
        if len(self._name_cache) > 5000:
            self._name_cache.clear()
        self._name_cache[user_id] = name
        return name

    async def _purge_log_flusher(self):
        """Groups purge events into one topic message per 5s window; on flood the send simply waits, buffer keeps aggregating"""
        while True:
            try:
                await asyncio.sleep(5)
                if not self._purge_log_buf and not self._purge_log_overflow:
                    continue
                entries, self._purge_log_buf = self._purge_log_buf[:300], self._purge_log_buf[300:]
                overflow, self._purge_log_overflow = self._purge_log_overflow, 0
                lines, ok_count, fail_count = [], 0, 0
                for entry in entries:
                    if entry[0] == "report":
                        _, uid, ok, err = entry
                        name = await self._resolve_name(uid)
                        if ok:
                            ok_count += 1
                            lines.append(self.strings["purge_report_line_ok"].format(
                                name=utils.escape_html(name), uid=uid))
                        else:
                            fail_count += 1
                            lines.append(self.strings["purge_report_line_fail"].format(
                                name=utils.escape_html(name), uid=uid, error=utils.escape_html(err)))
                    else:
                        _, chat_id, mid = entry
                        lines.append(self.strings["purge_delete_line"].format(chat=chat_id, mid=mid))
                if overflow:
                    lines.append(self.strings["purge_overflow_line"].format(count=overflow))
                for i in range(0, len(lines), 25):
                    part = lines[i:i + 25]
                    text = self.strings["purge_report_batch"].format(
                        lines="\n".join(part), ok=ok_count, fail=fail_count)
                    try:
                        await self._send_log(text)
                    except Exception as e:
                        logger.error("[Deleter] Purge log send error: %s", e)
                    if i + 25 < len(lines):
                        await asyncio.sleep(1.5)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("[Deleter] Purge log flusher error: %s", e)
                await asyncio.sleep(2)

    async def _cb_del_today_confirm(self, call: InlineCall):
        await self._edit_rich(
            call,
            self.strings["del_today_confirm"],
            reply_markup=[
                [
                    {"text": self.strings["btn_confirm"], "callback": self._cb_del_today_execute, "style": "danger"},
                    {"text": self.strings["btn_cancel"], "callback": self._cb_main_menu, "style": "primary"},
                ],
            ],
        )

    async def _cb_del_today_execute(self, call: InlineCall):
        chat_id = call.form["chat"]

        offset = self.config["TIMEZONE_OFFSET"]
        tz = timezone(timedelta(hours=offset))
        now = datetime.now(tz)
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)

        await self._edit_rich(call, self.strings["del_today_progress"].format(count=0))

        try:
            ids = []
            count = 0

            async for msg in self._client.iter_messages(chat_id):
                msg_local = msg.date.astimezone(tz)
                if msg_local < midnight:
                    break

                ids.append(msg.id)
                count += 1

                if count % 100 == 0:
                    await self._edit_rich(call, self.strings["del_today_progress"].format(count=count))

            if ids:
                await self._bulk_delete(self._client, chat_id, ids)

            await self._edit_rich(
                call,
                self.strings["del_today_done"].format(count=count),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "primary"}],
                ],
            )

        except Exception as e:
            logger.error("[Deleter] del today execute error: %s", e)
            await self._edit_rich(
                call,
                self.strings["error"].format(error=escape_attribute(str(e))),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "primary"}],
                ],
            )

    async def _get_chat_info(self, chat_id):
        try:
            entity = await self._client.get_entity(chat_id)
            title = getattr(entity, "title", None) or getattr(entity, "first_name", None) or str(chat_id)
            if getattr(entity, "broadcast", False):
                ctype = "Channel"
            elif getattr(entity, "megagroup", False):
                ctype = "Supergroup"
            elif getattr(entity, "gigagroup", False):
                ctype = "Gigagroup"
            elif isinstance(entity, User):
                ctype = "Private Chat"
            else:
                ctype = "Group"
            cid = utils.get_chat_id(entity)
            return entity, title, cid, ctype
        except Exception:
            return None, str(chat_id), chat_id, "Unknown"

    async def _cb_wipe_confirm(self, call: InlineCall, target_chat=None, topic_id=None):
        if target_chat is None:
            await self._edit_rich(call, self.strings["fetching_chat"], reply_markup=[])
            target_chat = call.form["chat"]
            if topic_id is None:
                topic_id = call.form.get("top_msg_id")
        _, title, cid, ctype = await self._get_chat_info(target_chat)
        if topic_id:
            scope = self.strings["scope_topic"].format(topic_id=topic_id)
        else:
            scope = self.strings["scope_chat"]
        text = self.strings["wipe_confirm"].format(
            chat_title=utils.escape_html(title),
            chat_id=cid,
            chat_type=ctype,
            scope=scope,
        )
        markup = [
            [
                {"text": self.strings["btn_wipe_run"], "callback": self._cb_wipe_execute, "args": (cid, topic_id), "style": "danger"},
            ],
            [
                {"text": self.strings["btn_input_chat_id"], "input": self.strings["prompt_chat_id"], "handler": self._ih_wipe_chat_id, "style": "primary"},
                {"text": self.strings["btn_cancel"], "callback": self._cb_main_menu, "style": "primary"},
            ],
        ]
        await self._edit_rich(call, text, reply_markup=markup)

    async def _ih_wipe_chat_id(self, call: InlineCall, raw_id: str):
        await self._edit_rich(call, self.strings["fetching_chat"], reply_markup=[])
        raw_id = raw_id.strip()
        target = raw_id
        if re.match(r"^-?\d+$", raw_id):
            target = int(raw_id)
        try:
            entity = await self._client.get_entity(target)
            await self._cb_wipe_confirm(call, target_chat=utils.get_chat_id(entity), topic_id=None)
        except Exception:
            await self._edit_rich(
                call,
                self.strings["wipe_chat_not_found"].format(chat=utils.escape_html(raw_id)),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_wipe_confirm, "style": "primary"}],
                ],
            )

    async def _wipe_allowed(self, chat_id):
        try:
            entity = await self._client.get_entity(chat_id)
        except Exception:
            return True
        if isinstance(entity, User):
            return True
        try:
            perms = await self._client.get_permissions(entity, "me")
            return bool(perms.is_creator or perms.delete_messages)
        except Exception:
            return True

    async def _cb_wipe_execute(self, call: InlineCall, chat_id=None, topic_id=None):
        if chat_id is None:
            chat_id = call.form["chat"]
        task = self._wipe_tasks.get(chat_id)
        if task and not task.done():
            await call.answer(self.strings["wipe_running"], show_alert=True)
            return
        await self._edit_rich(call, self.strings["checking_access"], reply_markup=[])
        if not await self._wipe_allowed(chat_id):
            await self._edit_rich(
                call,
                self.strings["wipe_no_rights"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "primary"}]],
            )
            return
        protected = {call.form.get("message_id")} - {None}
        self._wipe_tasks[chat_id] = asyncio.ensure_future(self._wipe_run(call, chat_id, protected, topic_id))

    async def _cb_wipe_stop(self, call: InlineCall, chat_id):
        task = self._wipe_tasks.get(chat_id)
        if task and not task.done():
            task.cancel()
        else:
            await call.delete()

    def _wipe_text(self, key, state, spool, chat=""):
        elapsed = max(time.monotonic() - state["started"], 0.001)
        chat_title = state.get("chat_title") or chat or "Chat"
        actual_key = key
        if key == "wipe_progress":
            actual_key = "wipe_progress_delete" if state.get("phase") == "delete" else "wipe_progress_collect"
        text = self.strings[actual_key].format(
            chat=chat,
            chat_title=utils.escape_html(chat_title),
            collected=state["collected"],
            deleted=state["deleted"],
            failed=state["failed"],
            disk=spool.on_disk if spool else 0,
            spilled=spool.spilled if spool else 0,
            speed=int(state["deleted"] / elapsed),
            elapsed=str(timedelta(seconds=int(elapsed))),
        )
        if state.get("error") and key != "wipe_stopped":
            text += self.strings["wipe_last_error"].format(error=utils.escape_html(state["error"][:200]))
        return text

    async def _wipe_collect(self, peer, spool, protected, state, topic_id=None):
        offset = 0
        buf = array("q")
        while True:
            try:
                res = await self._client(GetHistoryRequest(
                    peer=peer,
                    offset_id=offset,
                    offset_date=None,
                    add_offset=0,
                    limit=WIPE_BATCH,
                    max_id=0,
                    min_id=0,
                    hash=0,
                ))
            except FloodWaitError as e:
                await asyncio.sleep(e.seconds + 1)
                continue
            ids = [
                m.id for m in res.messages
                if not isinstance(m, MessageEmpty)
                and (topic_id is None or self._msg_topic_id(m) == topic_id)
            ]
            if not ids:
                break
            offset = min(m.id for m in res.messages if not isinstance(m, MessageEmpty))
            state["collected"] += len(ids)
            buf.extend(i for i in ids if i not in protected)
            while len(buf) >= WIPE_CHUNK:
                spool.push(buf[:WIPE_CHUNK])
                buf = buf[WIPE_CHUNK:]
            if offset <= 1:
                break
        if buf:
            spool.push(buf)
        spool.queue.put_nowait(None)

    async def _wipe_delete_part(self, peer, part, sem, state):
        async with sem:
            for _ in range(6):
                try:
                    res = await self._client.delete_messages(peer, part, revoke=True)
                    affected = sum(getattr(r, "pts_count", 0) or 0 for r in (res or []))
                    state["deleted"] += affected or len(part)
                    return
                except FloodWaitError as e:
                    await asyncio.sleep(e.seconds + 1)
                except Exception as e:
                    state["error"] = str(e)
                    break
            state["failed"] += len(part)

    async def _wipe_delete(self, peer, spool, state):
        sem = asyncio.Semaphore(WIPE_PARALLEL)
        while True:
            item = await spool.queue.get()
            if item is None:
                break
            ids = spool.load(item)
            await asyncio.gather(*(
                self._wipe_delete_part(peer, ids[i:i + WIPE_BATCH].tolist(), sem, state)
                for i in range(0, len(ids), WIPE_BATCH)
            ))
            del ids
            await asyncio.sleep(WIPE_DELAY)

    async def _wipe_progress(self, call, chat_id, spool, state):
        markup = [[{"text": self.strings["btn_stop"], "callback": self._cb_wipe_stop, "args": (chat_id,), "style": "danger"}]]
        while True:
            try:
                await self._edit_rich(call, self._wipe_text("wipe_progress", state, spool), reply_markup=markup)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            await asyncio.sleep(WIPE_PROGRESS_EVERY)

    async def _wipe_run(self, call, chat_id, protected, topic_id=None):
        state = {
            "phase": "collect",
            "collected": 0,
            "deleted": 0,
            "failed": 0,
            "error": None,
            "started": time.monotonic(),
        }
        spool = None
        ticker = None
        back = [[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]]
        try:
            peer = await self._client.get_input_entity(chat_id)
            _, title, cid, ctype = await self._get_chat_info(chat_id)
            if topic_id:
                state["chat_title"] = f"{title} (topic #{topic_id})"
            else:
                state["chat_title"] = title

            spool = _IdSpool(int(self.config["WIPE_RAM_LIMIT_MB"]) * 1024 * 1024, base_dir=self._tmp)
            ticker = asyncio.ensure_future(self._wipe_progress(call, chat_id, spool, state))

            await self._wipe_collect(peer, spool, protected, state, topic_id)

            state["phase"] = "delete"
            await self._wipe_delete(peer, spool, state)

            ticker.cancel()
            text = self._wipe_text("wipe_done", state, spool, chat=utils.escape_html(title))
            try:
                await self._edit_rich(call, text, reply_markup=back)
            except Exception:
                pass
            await self._send_log(text)
        except asyncio.CancelledError:
            try:
                await self._edit_rich(call, self._wipe_text("wipe_stopped", state, spool), reply_markup=back)
            except Exception:
                pass
        except Exception as e:
            logger.error("[Deleter] wipe error: %s", e)
            try:
                await self._edit_rich(call, self.strings["error"].format(error=utils.escape_html(str(e))), reply_markup=back)
            except Exception:
                pass
        finally:
            if ticker:
                ticker.cancel()
            if spool:
                spool.close()
            if self._wipe_tasks.get(chat_id) is asyncio.current_task():
                self._wipe_tasks.pop(chat_id, None)

    @loader.command(
        ru_doc="Быстрое удаление сообщений",
        en_doc="Swift message deletion",
    )
    async def _del_impl(self, message: Message):
        """Swift message deletion"""
        args = utils.get_args_raw(message)
        args_list = args.split() if args else []

        if not args_list:
            await self._form_rich(
                text=self.strings["main_menu"],
                message=message,
                reply_markup=self._main_markup(),
                silent=True,
            )
            return

        cmd = args_list[0].lower()

        if cmd == "me":
            leave = "-f" in args_list
            await self._delete_me(message, leave=leave)
        elif cmd == "before":
            await self._delete_before(message)
        elif cmd == "after":
            await self._delete_after(message)
        elif cmd == "now":
            await self._delete_now(message)
        elif cmd == "today":
            await self._delete_today(message)
        elif cmd.startswith("@"):
            await self._delete_user(message, cmd)
        elif cmd.isdigit():
            await self._delete_own_n(message, int(cmd))
        else:
            try:
                entity = await message.client.get_entity(cmd)
                if isinstance(entity, User):
                    await self._delete_user_by_entity(message, entity)
                    return
            except Exception:
                pass

            await self._form_rich(
                text=self.strings["main_menu"],
                message=message,
                reply_markup=self._main_markup(),
                silent=True,
            )

    @loader.command(
        ru_doc="Включить Purger в текущем чате",
        en_doc="Enable Purger in current chat",
    )
    async def purge(self, message: Message):
        """Enable Purger in current chat"""
        chat_id = message.chat_id
        topic_id = self._topic_from_message(message)
        async with self._purger_lock(chat_id):
            if chat_id not in self._purger_chats:
                top = 0
                try:
                    async for m in self._client.iter_messages(chat_id, limit=1):
                        top = m.id
                except Exception as e:
                    logger.error("[Deleter] Purge init history peek error: %s", e)
                self._purger_save(chat_id, top, create=True)
            self._start_purger(chat_id)

            form = await self._form_rich(
                text=self._purge_panel_text(chat_id),
                message=message,
                reply_markup=[
                    [{"text": self.strings["btn_stop"], "callback": self._cb_stop_purger, "args": (chat_id,), "style": "danger"}],
                ],
                silent=True,
            )

            if form:
                self._purge_forms[chat_id] = form
                form_id = (getattr(form, "form", None) or {}).get("message_id")
                if form_id:
                    self._purger_protected.setdefault(chat_id, set()).add(form_id)
                self._purge_last_text[chat_id] = self._purge_panel_text(chat_id)
                task = self._purge_stats_tasks.get(chat_id)
                if not task or task.done():
                    self._purge_stats_tasks[chat_id] = asyncio.ensure_future(self._purge_stats_loop(chat_id))
            if topic_id:
                topics = dict(self.get("purger_topics", {}) or {})
                topics.setdefault(str(chat_id), [])
                if topic_id not in topics[str(chat_id)]:
                    topics[str(chat_id)].append(topic_id)
                self.set("purger_topics", topics)

    async def _get_chat_name(self, message: Message) -> str:
        try:
            entity = await message.client.get_entity(message.chat_id)
            if hasattr(entity, "title") and entity.title:
                return entity.title
            if hasattr(entity, "first_name"):
                name = entity.first_name or ""
                if hasattr(entity, "last_name") and entity.last_name:
                    name = name + " " + entity.last_name
                return name.strip() or str(message.chat_id)
        except Exception:
            pass
        return str(message.chat_id)

    def _topic_from_message(self, message):
        try:
            if message.is_private:
                return None
            reply_to = getattr(message, "reply_to", None)
            if not reply_to:
                return None
            if not getattr(reply_to, "forum_topic", False):
                return None
            top = getattr(reply_to, "reply_to_top_id", None)
            if top:
                return top
            return getattr(reply_to, "reply_to_msg_id", None)
        except Exception:
            return None

    def _msg_topic_id(self, msg):
        reply_to = getattr(msg, "reply_to", None)
        if not reply_to or not getattr(reply_to, "forum_topic", False):
            return None
        return getattr(reply_to, "reply_to_top_id", None) or getattr(reply_to, "reply_to_msg_id", None)

    async def _delete_me(self, message: Message, leave: bool = False):
        chat_id = message.chat_id
        client = message.client
        cmd_msg_id = message.id
        topic_id = self._topic_from_message(message)

        await message.delete()
        chat_name = await self._get_chat_name(message)
        if topic_id:
            chat_name = f"{chat_name} (topic #{topic_id})"

        try:
            if leave:
                await self._delete_me_and_leave(client, chat_id, chat_name, cmd_msg_id, topic_id)
            else:
                await self._delete_me_simple(client, chat_id, chat_name, topic_id)
        except Exception as e:
            logger.error("[Deleter] del me error: %s", e)
            await self._send_log(self.strings["error"].format(error=escape_attribute(str(e))))

    async def _delete_me_simple(self, client, chat_id, chat_name: str, topic_id=None):
        try:
            ids = []
            kwargs = {"entity": chat_id, "from_user": "me"}
            if topic_id:
                kwargs["reply_to"] = topic_id
            async for msg in client.iter_messages(**kwargs):
                ids.append(msg.id)

            total_count = len(ids)

            if not ids:
                await self._send_log(
                    self.strings["done_me"].format(chat=chat_name, count=0)
                )
                return

            await self._bulk_delete(client, chat_id, ids)

            await self._send_log(
                self.strings["done_me"].format(chat=chat_name, count=total_count)
            )

        except Exception as e:
            logger.error("[Deleter] _delete_me_simple error: %s", e)
            await self._send_log(self.strings["error"].format(error=escape_attribute(str(e))))

    async def _delete_me_and_leave(self, client, chat_id, chat_name: str, cmd_msg_id: int, topic_id=None):
        try:
            ids_to_delete = []
            first_date = None
            last_date = None

            kwargs = {"entity": chat_id, "from_user": "me"}
            if topic_id:
                kwargs["reply_to"] = topic_id
            async for msg in client.iter_messages(**kwargs):
                if msg.id == cmd_msg_id:
                    continue
                ids_to_delete.append(msg.id)
                if last_date is None:
                    last_date = msg.date
                first_date = msg.date

            count = len(ids_to_delete)

            if not topic_id:
                try:
                    await client.send_file(chat_id, SAYONARA_URL)
                except Exception as e:
                    logger.error("[Deleter] Failed to send Sayonara: %s", e)

            if ids_to_delete:
                await self._bulk_delete(client, chat_id, ids_to_delete)

            if not topic_id:
                await self._leave_chat(client, chat_id)

            def fmt_date(d):
                if d is None:
                    return "-"
                return d.strftime("%Y-%m-%d %H:%M:%S UTC")

            log_text = self.strings["done_leave"].format(
                chat=chat_name,
                count=count,
                first_date=fmt_date(first_date),
                last_date=fmt_date(last_date),
            )
            await self._send_log(log_text)

        except Exception as e:
            logger.error("[Deleter] _delete_me_and_leave error: %s", e)
            await self._send_log(self.strings["error"].format(error=escape_attribute(str(e))))

    async def _leave_chat(self, client, chat_id):
        try:
            await client(LeaveChannelRequest(chat_id))
        except Exception:
            try:
                await client.kick_participant(chat_id, "me")
            except Exception as e:
                logger.error("[Deleter] leave error: %s", e)

    async def _delete_command(self, message: Message) -> list:
        try:
            await message.delete()
        except Exception as exc:
            logger.warning("[Deleter] Retrying command deletion in batch: %s", exc)
            return [message.id]
        return []

    async def _delete_own_n(self, message: Message, count: int):
        if count <= 0:
            return await _answer_ui(message, self.strings["no_count"])

        chat_id = message.chat_id
        cmd_msg_id = message.id

        try:
            ids = await self._delete_command(message)
            kwargs = {"entity": chat_id, "from_user": "me"}
            topic_id = self._topic_from_message(message)
            if topic_id:
                kwargs["reply_to"] = topic_id
            target = len(ids) + count
            if message.is_reply:
                kwargs["max_id"] = message.reply_to_msg_id

            async for msg in message.client.iter_messages(**kwargs):
                if msg.id != cmd_msg_id:
                    ids.append(msg.id)
                    if len(ids) >= target:
                        break

            deleted, failed = await self._bulk_delete(message.client, chat_id, ids)

            if failed:
                await self._send_ui(chat_id, self.strings["no_perms"])
        except Exception as e:
            logger.error("[Deleter] del n error: %s", e)
            await self._send_ui(chat_id, self.strings["error"].format(error=escape_attribute(str(e))))

    async def _delete_before(self, message: Message):
        if not message.is_reply:
            return await _answer_ui(message, self.strings["no_reply"])

        reply_id = message.reply_to_msg_id
        chat_id = message.chat_id
        cmd_msg_id = message.id

        try:
            ids = await self._delete_command(message)
            topic_id = self._topic_from_message(message)
            kwargs = {"entity": chat_id, "max_id": reply_id}
            if topic_id:
                kwargs["reply_to"] = topic_id
            async for msg in message.client.iter_messages(**kwargs):
                if msg.id != cmd_msg_id:
                    ids.append(msg.id)

            deleted, failed = await self._bulk_delete(message.client, chat_id, ids)

            if failed:
                await self._send_ui(chat_id, self.strings["no_perms"])
        except Exception as e:
            logger.error("[Deleter] del before error: %s", e)
            await self._send_ui(chat_id, self.strings["error"].format(error=escape_attribute(str(e))))

    async def _delete_after(self, message: Message):
        if not message.is_reply:
            return await _answer_ui(message, self.strings["no_reply"])

        reply_id = message.reply_to_msg_id
        chat_id = message.chat_id
        cmd_msg_id = message.id

        try:
            ids = await self._delete_command(message)
            topic_id = self._topic_from_message(message)
            kwargs = {"entity": chat_id, "min_id": reply_id}
            if topic_id:
                kwargs["reply_to"] = topic_id
            async for msg in message.client.iter_messages(**kwargs):
                if msg.id != cmd_msg_id:
                    ids.append(msg.id)

            deleted, failed = await self._bulk_delete(message.client, chat_id, ids)

            if failed:
                await self._send_ui(chat_id, self.strings["no_perms"])
        except Exception as e:
            logger.error("[Deleter] del after error: %s", e)
            await self._send_ui(chat_id, self.strings["error"].format(error=escape_attribute(str(e))))

    async def _delete_now(self, message: Message):
        chat_id = message.chat_id
        cmd_msg_id = message.id
        cmd_time = message.date
        cutoff = cmd_time - timedelta(minutes=5)

        try:
            ids = await self._delete_command(message)
            topic_id = self._topic_from_message(message)
            kwargs = {"entity": chat_id, "from_user": "me"}
            if topic_id:
                kwargs["reply_to"] = topic_id
            async for msg in message.client.iter_messages(**kwargs):
                if msg.id == cmd_msg_id:
                    continue
                if msg.date < cutoff:
                    break
                ids.append(msg.id)

            deleted, failed = await self._bulk_delete(message.client, chat_id, ids)

            if failed:
                await self._send_ui(chat_id, self.strings["no_perms"])
        except Exception as e:
            logger.error("[Deleter] del now error: %s", e)
            await self._send_ui(chat_id, self.strings["error"].format(error=escape_attribute(str(e))))

    async def _delete_today(self, message: Message):
        chat_id = message.chat_id
        cmd_msg_id = message.id

        offset = self.config["TIMEZONE_OFFSET"]
        tz = timezone(timedelta(hours=offset))
        now = datetime.now(tz)
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)

        try:
            ids = await self._delete_command(message)
            topic_id = self._topic_from_message(message)
            kwargs = {"entity": chat_id, "from_user": "me"}
            if topic_id:
                kwargs["reply_to"] = topic_id
            async for msg in message.client.iter_messages(**kwargs):
                if msg.id == cmd_msg_id:
                    continue
                msg_local = msg.date.astimezone(tz)
                if msg_local < midnight:
                    break
                ids.append(msg.id)

            deleted, failed = await self._bulk_delete(message.client, chat_id, ids)

            if failed:
                await self._send_ui(chat_id, self.strings["no_perms"])
        except Exception as e:
            logger.error("[Deleter] del today error: %s", e)
            await self._send_ui(chat_id, self.strings["error"].format(error=escape_attribute(str(e))))

    async def _delete_user(self, message: Message, username: str):
        try:
            entity = await message.client.get_entity(username)
            if not isinstance(entity, User):
                return await _answer_ui(message, self.strings["no_user"])
        except Exception:
            return await _answer_ui(message, self.strings["no_user"])

        await self._delete_user_by_entity(message, entity)

    async def _delete_user_by_entity(self, message: Message, entity):
        chat_id = message.chat_id
        cmd_msg_id = message.id

        try:
            ids = await self._delete_command(message)
            topic_id = self._topic_from_message(message)
            kwargs = {"entity": chat_id, "from_user": entity.id}
            if topic_id:
                kwargs["reply_to"] = topic_id
            async for msg in message.client.iter_messages(**kwargs):
                if msg.id != cmd_msg_id:
                    ids.append(msg.id)

            deleted, failed = await self._bulk_delete(message.client, chat_id, ids)

            if failed:
                await self._send_ui(chat_id, self.strings["no_perms"])
        except Exception as e:
            logger.error("[Deleter] del user error: %s", e)
            await self._send_ui(chat_id, self.strings["error"].format(error=escape_attribute(str(e))))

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


setattr(Deleter, "del", Deleter._del_impl)
try:
    delattr(Deleter, "_del_impl")
except AttributeError:
    pass
