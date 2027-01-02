# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (3, 2, 16)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Logger/MetaBanner.jpeg
# pallet = #2d355b

import logging
import asyncio
import re
from telethon.tl.types import PeerUser, Channel, User
from telethon.tl.functions.messages import EditForumTopicRequest
from telethon.errors import FloodWaitError
from telethon.tl import types as _topic_types, functions as _topic_functions
from .. import loader, utils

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
class Logger(loader.Module):
    """Command logger for userbot"""

    strings = {
        "name": "Logger",
        "reloaded": "<blockquote><b>Logger reloaded</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nRegistered commands: <b>{commands}</b>\nEverything works</blockquote>",
        "greeting": "<blockquote><b>Logger is ready</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nRegistered commands: <b>{commands}</b>\nCurrent prefix: <code>{prefix}</code>\nThis topic will receive their activity logs.\nEverything works</blockquote>",
        "username_row": "@{uname}",
        "owner_attention": "<blockquote><b><a href='tg://user?id={owner_id}'>{owner_name}</a>, attention please</b></blockquote>\n",
        "log_dm_user": (
            "<blockquote><b>DIRECT MESSAGE</b>\n"
            "<b>Command:</b> <code>{cmd}</code>\n"
            "<b>From:</b> {from_name}\n"
            "{from_uname}"
            "<b>Chat:</b> {to_name}\n"
            "{to_uname}</blockquote>"
        ),
        "log_dm_bot": (
            "<blockquote><b>DIRECT MESSAGE (BOT)</b>\n"
            "<b>Command:</b> <code>{cmd}</code>\n"
            "<b>From:</b> {from_name}\n"
            "{from_uname}"
            "<b>Bot:</b> {to_name}\n"
            "{to_uname}</blockquote>"
        ),
        "log_group": (
            "<blockquote><b>GROUP</b>\n"
            "<b>Command:</b> <code>{cmd}</code>\n"
            "<b>From:</b> {from_name}\n"
            "{from_uname}"
            "<b>Group:</b> {chat_name} [<code>{chat_id}</code>]{chat_uname}\n"
            "<a href='{msg_link}'>Open message</a></blockquote>"
        ),
        "log_channel": (
            "<blockquote><b>CHANNEL</b>\n"
            "<b>Command:</b> <code>{cmd}</code>\n"
            "<b>Channel:</b> {chat_name} [<code>{chat_id}</code>]{chat_uname}\n"
            "<a href='{msg_link}'>Open message</a></blockquote>"
        ),
    }

    strings_ru = {
        "reloaded": "<blockquote><b>Logger перезагружен</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nЗарегистрировано команд: <b>{commands}</b>\nВсё работает</blockquote>",
        "greeting": "<blockquote><b>Logger готов к работе</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nЗарегистрировано команд: <b>{commands}</b>\nТекущий префикс: <code>{prefix}</code>\nВ этот топик будут приходить логи активности.\nВсё работает</blockquote>",
        "username_row": "@{uname}",
        "owner_attention": "<blockquote><b><a href='tg://user?id={owner_id}'>{owner_name}</a>, минуточку внимания</b></blockquote>\n",
        "log_dm_user": (
            "<blockquote><b>DIRECT MESSAGE</b>\n"
            "<b>Команда:</b> <code>{cmd}</code>\n"
            "<b>От:</b> {from_name}\n"
            "{from_uname}"
            "<b>Чат:</b> {to_name}\n"
            "{to_uname}</blockquote>"
        ),
        "log_dm_bot": (
            "<blockquote><b>DIRECT MESSAGE (BOT)</b>\n"
            "<b>Команда:</b> <code>{cmd}</code>\n"
            "<b>От:</b> {from_name}\n"
            "{from_uname}"
            "<b>Бот:</b> {to_name}\n"
            "{to_uname}</blockquote>"
        ),
        "log_group": (
            "<blockquote><b>GROUP</b>\n"
            "<b>Команда:</b> <code>{cmd}</code>\n"
            "<b>От:</b> {from_name}\n"
            "{from_uname}"
            "<b>Группа:</b> {chat_name} [<code>{chat_id}</code>]{chat_uname}\n"
            "<a href='{msg_link}'>Открыть сообщение</a></blockquote>"
        ),
        "log_channel": (
            "<blockquote><b>CHANNEL</b>\n"
            "<b>Команда:</b> <code>{cmd}</code>\n"
            "<b>Канал:</b> {chat_name} [<code>{chat_id}</code>]{chat_uname}\n"
            "<a href='{msg_link}'>Открыть сообщение</a></blockquote>"
        ),
    }

    def __init__(self):
        self._owner = None
        self._logger_topic = None
        self._asset_channel = None
        self._flood_lock = asyncio.Lock()
        self._owner_usernames = set()

    def _escape(self, text):
        if not text:
            return ""
        return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    def _get_username(self, entity):
        if hasattr(entity, "username") and entity.username:
            return entity.username
        if hasattr(entity, "usernames") and entity.usernames:
            for uname_obj in entity.usernames:
                if getattr(uname_obj, "active", False):
                    return uname_obj.username
        return None

    def _get_all_usernames(self, entity):
        usernames = []
        if hasattr(entity, "username") and entity.username:
            usernames.append(entity.username)
        if hasattr(entity, "usernames") and entity.usernames:
            for uname_obj in entity.usernames:
                if getattr(uname_obj, "active", False) and uname_obj.username:
                    usernames.append(uname_obj.username)
        return usernames

    def _get_display_name(self, entity):
        if isinstance(entity, Channel):
            return self._escape(getattr(entity, "title", None) or "Channel")
        first = getattr(entity, "first_name", "") or ""
        last = getattr(entity, "last_name", "") or ""
        return self._escape(f"{first} {last}".strip() or "User")

    def _get_full_name(self, entity) -> str:
        if not entity:
            return "Unknown"
        first = getattr(entity, "first_name", "") or ""
        last = getattr(entity, "last_name", "") or ""
        return f"{first} {last}".strip() or "Unknown"

    def _format_username_row(self, entity, is_owner=False):
        username = self._get_username(entity)
        if not username:
            return ""
        if is_owner:
            return f"<code>@{username}</code>\n"
        return self.strings["username_row"].format(uname=username) + "\n"

    def _get_topic_id(self, message):
        reply_to = getattr(message, "reply_to", None)
        if reply_to:
            if getattr(reply_to, "forum_topic", False):
                return getattr(reply_to, "reply_to_top_id", None) or getattr(
                    reply_to, "reply_to_msg_id", None
                )
        return None

    def _build_message_link(self, chat, message):
        username = self._get_username(chat)
        chat_id = chat.id
        msg_id = message.id
        topic_id = self._get_topic_id(message)
        if username:
            if topic_id:
                return f"https://t.me/{username}/{topic_id}/{msg_id}"
            return f"https://t.me/{username}/{msg_id}"
        else:
            if topic_id:
                return f"https://t.me/c/{chat_id}/{topic_id}/{msg_id}"
            return f"https://t.me/c/{chat_id}/{msg_id}"

    def _is_channel_post(self, message, sender):
        if message.post:
            return True
        if isinstance(sender, Channel) and not getattr(sender, "megagroup", False):
            return True
        return False

    async def _send_with_flood_wait(self, coro_func, *args, **kwargs):
        max_retries = 5
        for attempt in range(max_retries):
            try:
                return await coro_func(*args, **kwargs)
            except FloodWaitError as e:
                wait_time = e.seconds + 1
                logger.warning(f"[Logger] FloodWait {wait_time}s, retrying...")
                await asyncio.sleep(wait_time)
            except Exception as e:
                error_str = str(e).lower()
                if "flood" in error_str and "retry after" in error_str:
                    match = re.search(r"retry after (\d+)", error_str)
                    if match:
                        wait_time = int(match.group(1)) + 1
                        await asyncio.sleep(wait_time)
                        continue
                raise
        return None

    async def _send_lifecycle(self, chat_id, text):
        try:
            await self._send_topic_rich(chat_id, text, with_video=True)
        except Exception as exc:
            logger.error("[Logger] Failed to send greeting: %s", type(exc).__name__)
        else:
            return True

    async def _send_topic_rich(self, chat_id, text, with_video=False):
        return await _retry_topic_send(
            lambda: self._send_with_flood_wait(
                _send_rich_topic, self.inline.bot.client, chat_id, self._logger_topic.id, text, with_video
            ),
            self._refresh_logger_topic,
        )

    async def client_ready(self):
        self._owner = await self._client.get_me()
        self._owner_usernames = set(self._get_all_usernames(self._owner))

        self._asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)

        if not self._asset_channel:
            logger.warning("[Logger] forum channel_id not found in DB, logging will be disabled.")
            return

        try:
            self._logger_topic = await utils.asset_forum_topic(
                self._client,
                self._db,
                self._asset_channel,
                "Logger",
                description="All userbot commands will be logged here.",
                icon_emoji_id=5386654279341747455,
            )
            await _apply_topic_icon(self._client, self._asset_channel, self._logger_topic, 5386654279341747455)
        except Exception as e:
            logger.error(f"[Logger] Failed to create/get forum topic: {e}")
            return

        chat_id = int(f"-100{self._asset_channel}")
        greeting_key = f"logger_greeted_{self._asset_channel}_{self._logger_topic.id}"
        already_greeted = self.get(greeting_key, False)

        values = {
            "version": ".".join(map(str, __version__)),
            "commands": len(self.allmodules.commands),
            "prefix": utils.escape_html(self.get_prefix()),
        }
        if already_greeted:
            await self._send_lifecycle(chat_id, self.strings["reloaded"].format(**values))
        else:
            if await self._send_lifecycle(
                chat_id,
                self.strings["greeting"].format(**values),
            ):
                self.set(greeting_key, True)

    async def _refresh_logger_topic(self):
        self._logger_topic = await utils.asset_forum_topic(
            self._client,
            self._db,
            self._asset_channel,
            "Logger",
            description="All userbot commands will be logged here.",
            icon_emoji_id=5386654279341747455,
        )
        await _apply_topic_icon(self._client, self._asset_channel, self._logger_topic, 5386654279341747455)

    async def _send_log(self, text: str):
        if not self._logger_topic or not self._asset_channel:
            return
        try:
            await self._send_topic_rich(int(f"-100{self._asset_channel}"), text)
        except Exception as e:
            logger.error(f"[Logger] Failed to send log: {e}")

    @loader.watcher(only_commands=True)
    async def watcher(self, message):
        try:
            if not self._logger_topic or not self._asset_channel:
                return

            if message.chat_id == self._asset_channel:
                return

            is_dm = isinstance(message.peer_id, PeerUser)
            sender = await message.get_sender()
            if not sender:
                return

            chat = await self._client.get_entity(message.peer_id)

            is_channel = self._is_channel_post(message, sender)
            is_owner = (not is_channel) and (sender.id == self._owner.id)

            sender_name = self._get_display_name(sender)
            sender_uname = self._format_username_row(sender, is_owner=is_owner)

            chat_name = self._get_display_name(chat)
            chat_username = self._get_username(chat)
            chat_uname = f" @{chat_username}" if chat_username else ""

            cmd_text = self._escape(message.raw_text)

            owner_prefix = ""
            if not is_owner and not is_channel:
                owner_name = self._get_full_name(self._owner)
                owner_prefix = self.strings["owner_attention"].format(
                    owner_id=self._owner.id,
                    owner_name=self._escape(owner_name),
                )

            if is_dm:
                is_bot_chat = isinstance(chat, User) and getattr(chat, "bot", False)
                template = (
                    self.strings["log_dm_bot"]
                    if is_bot_chat
                    else self.strings["log_dm_user"]
                )
                log_text = template.format(
                    cmd=cmd_text,
                    from_name=sender_name,
                    from_uname=sender_uname,
                    to_name=chat_name,
                    to_uname=self._format_username_row(chat),
                )
            elif is_channel:
                msg_link = self._build_message_link(chat, message)
                log_text = self.strings["log_channel"].format(
                    cmd=cmd_text,
                    chat_name=chat_name,
                    chat_id=chat.id,
                    chat_uname=chat_uname,
                    msg_link=msg_link,
                )
            else:
                msg_link = self._build_message_link(chat, message)
                log_text = self.strings["log_group"].format(
                    cmd=cmd_text,
                    from_name=sender_name,
                    from_uname=sender_uname,
                    chat_name=chat_name,
                    chat_id=chat.id,
                    chat_uname=chat_uname,
                    msg_link=msg_link,
                )

            log_text = owner_prefix + log_text
            await self._send_log(log_text)

        except Exception as e:
            logger.error(f"[Logger] Watcher error: {e}")
